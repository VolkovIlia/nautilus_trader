//! Immutable request-to-evidence index for offline historical replay.
//! A cache hit is an archived observation, not a claim of current completeness.
use anyhow::{Context, ensure};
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
        ensure!(
            directory.is_dir(),
            "history cache requires an existing directory"
        );
        Ok(Self { directory })
    }

    pub fn directory(&self) -> &std::path::Path {
        &self.directory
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
        ensure!(valid_digest(key), "invalid historical cache key");
        let path = self.directory.join(format!("{key}.history-index"));
        match fs::symlink_metadata(&path) {
            Ok(meta) => ensure!(
                meta.file_type().is_file() && meta.len() == 64,
                "invalid historical index"
            ),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let mut value = String::new();
        fs::File::open(path)?.take(65).read_to_string(&mut value)?;
        ensure!(valid_digest(&value), "corrupt historical index digest");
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
        ensure!(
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
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => None,
                    Err(error) => Some(Err(error)),
                }
            })
            .context("history index temporary filename exhausted")??;
        let result = (|| -> anyhow::Result<String> {
            file.write_all(digest.as_bytes())?;
            file.sync_all()?;
            drop(file);

            match fs::hard_link(&temporary, &target) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.into()),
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
