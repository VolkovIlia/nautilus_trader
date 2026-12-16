//! Immutable request-to-evidence index for offline historical replay.
//! A cache hit is an archived observation, not a claim of current completeness.
use anyhow::Context;
use sha2::{Digest, Sha256};

#[derive(Clone, Debug)]
pub struct HistoryCache {
    directory: std::path::PathBuf,
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl HistoryCache {
    pub fn new(directory: std::path::PathBuf) -> anyhow::Result<Self> {
        anyhow::ensure!(
            directory.is_dir(),
            "history cache requires an existing directory"
        );
        Ok(Self { directory })
    }

    pub fn directory(&self) -> &std::path::Path {
        &self.directory
    }

    /// Keep filesystem work (including fsync and archive validation) off the
    /// runtime workers driving live market and execution streams.
    #[cfg(unix)]
    pub(crate) async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Self) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let cache = self.clone();
        tokio::task::spawn_blocking(move || work(&cache))
            .await
            .context("historical cache worker failed")?
    }

    /// The network future is polled only on a miss. A concurrent publisher
    /// can win during the fetch, so validate its observation like any hit.
    #[cfg(unix)]
    pub(crate) async fn resolve<T: Send + 'static>(
        &self,
        key: String,
        load: impl Fn(&Self, &str) -> anyhow::Result<T> + Send + 'static,
        fetch: impl Future<Output = anyhow::Result<T>>,
        persist: impl FnOnce(&Self, &T) -> anyhow::Result<String> + Send + 'static,
    ) -> anyhow::Result<T> {
        let (hit, key, load) = self
            .blocking(move |cache| {
                let hit = cache
                    .lookup(&key)?
                    .map(|hash| load(cache, &hash))
                    .transpose()?;
                Ok((hit, key, load))
            })
            .await?;

        if let Some(history) = hit {
            return Ok(history);
        }
        let history = fetch.await?;
        self.blocking(move |cache| {
            let hash = persist(cache, &history)?;
            let winner = cache.publish(&key, &hash)?;
            if winner == hash {
                return Ok(history);
            }
            load(cache, &winner)
        })
        .await
    }

    /// Namespace and canonical request fields must include provider identity,
    /// environment, mapping and exact time bounds.
    pub fn key<T: serde::Serialize>(namespace: &str, request: &T) -> anyhow::Result<String> {
        crate::common::segment(namespace)?;
        Ok(hash(&serde_json::to_vec(&(
            "russian-history/v1",
            namespace,
            request,
        ))?))
    }

    /// A corrupt index is an error, not a cache miss.
    pub fn lookup(&self, key: &str) -> anyhow::Result<Option<String>> {
        use std::{fs, io::Read};
        anyhow::ensure!(valid_digest(key), "invalid historical cache key");
        let path = self.directory.join(format!("{key}.history-index"));
        match fs::symlink_metadata(&path) {
            Ok(meta) => anyhow::ensure!(
                meta.file_type().is_file() && meta.len() == 64,
                "invalid historical index"
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let mut value = String::new();
        fs::File::open(path)?.take(65).read_to_string(&mut value)?;
        anyhow::ensure!(valid_digest(&value), "corrupt historical index digest");
        Ok(Some(value))
    }

    /// Publish only after the corresponding immutable evidence file is durable.
    /// The first completed writer wins; later callers must load that winner.
    #[cfg(unix)]
    pub fn publish(&self, key: &str, digest: &str) -> anyhow::Result<String> {
        use std::{
            fs,
            io::Write,
            os::unix::fs::OpenOptionsExt,
            sync::atomic::{AtomicU64, Ordering},
        };
        static NONCE: AtomicU64 = AtomicU64::new(0);
        anyhow::ensure!(
            valid_digest(key) && valid_digest(digest),
            "invalid historical index identity"
        );
        let dir = fs::File::open(&self.directory)?;
        let target = self.directory.join(format!("{key}.history-index"));
        let (temporary, mut file) = (0..128)
            .find_map(|_| {
                let path = self.directory.join(format!(
                    ".history-index-{}-{}.tmp",
                    std::process::id(),
                    NONCE.fetch_add(1, Ordering::Relaxed)
                ));

                match fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&path)
                {
                    Ok(file) => Some(Ok((path, file))),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                    Err(e) => Some(Err(e)),
                }
            })
            .context("history index temporary filename exhausted")??;
        let result = (|| -> anyhow::Result<String> {
            file.write_all(digest.as_bytes())?;
            file.sync_all()?;
            drop(file);

            match fs::hard_link(&temporary, &target) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
            let winner = self
                .lookup(key)?
                .context("missing published historical index")?;
            dir.sync_all()?;
            Ok(winner)
        })();
        let cleanup = fs::remove_file(&temporary);
        let winner = result?;
        cleanup?;
        dir.sync_all()?;
        Ok(winner)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn historical_cache_workers_preserve_first_observation_during_fetch() {
        let dir = tempfile::tempdir().unwrap();
        let cache = HistoryCache::new(dir.path().to_path_buf()).unwrap();
        let key = HistoryCache::key("moex", &42).unwrap();
        let runtime = std::thread::current().id();
        let load = move |_: &HistoryCache, hash: &str| {
            assert_ne!(runtime, std::thread::current().id());
            Ok(hash.to_owned())
        };
        let persist = move |_: &HistoryCache, value: &String| {
            assert_ne!(runtime, std::thread::current().id());
            Ok(value.clone())
        };
        let fetch = async {
            assert_eq!(runtime, std::thread::current().id());
            let winner = cache
                .resolve(key.clone(), load, async { Ok("a".repeat(64)) }, persist)
                .await?;
            assert_eq!(winner, "a".repeat(64));
            Ok("b".repeat(64))
        };
        let actual = cache
            .resolve(key.clone(), load, fetch, persist)
            .await
            .unwrap();
        assert_eq!(actual, "a".repeat(64));
        let hit = cache
            .resolve(
                key,
                load,
                async { anyhow::bail!("unexpected fetch") },
                persist,
            )
            .await
            .unwrap();
        assert_eq!(hit, actual);
    }

    #[tokio::test]
    async fn cancelling_historical_cache_fetch_does_not_publish() {
        let dir = tempfile::tempdir().unwrap();
        let cache = HistoryCache::new(dir.path().to_path_buf()).unwrap();
        let key = HistoryCache::key("tbank", &42).unwrap();
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let request = cache.resolve(
            key.clone(),
            |_, hash| Ok(hash.to_owned()),
            async {
                entered.send(()).unwrap();
                std::future::pending().await
            },
            |_, value| Ok(value.clone()),
        );
        tokio::select! {
            result = request => panic!("unexpected completion {result:?}"),
            ready = waiting => ready.unwrap(),
        }
        assert!(cache.lookup(&key).unwrap().is_none());
    }

    #[rstest::rstest]
    fn request_identity_and_first_writer_are_stable() {
        let directory = tempfile::tempdir().unwrap();
        let cache = HistoryCache::new(directory.path().to_path_buf()).unwrap();
        let key = HistoryCache::key("moex", &("TQBR", "SBER", 1, 2)).unwrap();
        assert_ne!(
            key,
            HistoryCache::key("moex", &("TQTF", "SBER", 1, 2)).unwrap()
        );
        assert_ne!(
            key,
            HistoryCache::key("tbank", &("TQBR", "SBER", 1, 2)).unwrap()
        );
        assert!(cache.lookup(&key).unwrap().is_none());
        assert_eq!(
            cache.publish(&key, &"a".repeat(64)).unwrap(),
            "a".repeat(64)
        );
        assert_eq!(
            cache.publish(&key, &"b".repeat(64)).unwrap(),
            "a".repeat(64)
        );
        std::fs::write(
            directory.path().join(format!("{key}.history-index")),
            b"invalid",
        )
        .unwrap();
        assert!(cache.lookup(&key).is_err());
        assert!(cache.publish(&key, &"c".repeat(64)).is_err());
    }
}
