// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use nautilus_common::{cache::Cache, messages::ExecutionReport, msgbus::TypedIntoHandler};
use nautilus_execution::engine::SnapshotAnchorer;
use nautilus_system::{KernelEventStore, RegisteredComponents, event_store::EventStoreConfig};

use super::*;
use crate::dispatch_fixtures::stub_exec_event;

#[derive(Debug)]
struct ReplayKernelEventStore {
    fail_restore: bool,
    replay: bool,
    halt: Option<Rc<Cell<bool>>>,
}

impl KernelEventStore for ReplayKernelEventStore {
    fn restore_parent_cache(
        &mut self,
        _instance_id: UUID4,
        _cache: &mut Cache,
    ) -> anyhow::Result<()> {
        if self.fail_restore {
            anyhow::bail!("replay restore failed");
        }

        Ok(())
    }

    fn open(
        &mut self,
        _instance_id: UUID4,
        _components: &RegisteredComponents,
        _environment: Environment,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(self.replay || self.halt.is_some(), "live store open failed");
        Ok(())
    }

    fn snapshot_anchorer(&self) -> Option<SnapshotAnchorer> {
        None
    }

    fn seal(&mut self, _ts_init: UnixNanos) {}

    fn run_id(&self) -> Option<&str> {
        Some("replay-child")
    }

    fn parent_run_id(&self) -> Option<&str> {
        Some("seed-run")
    }

    fn is_event_store_replay_configured(&self) -> bool {
        self.replay
    }

    fn halt_probe(&self) -> Option<Rc<dyn Fn() -> bool>> {
        let signal = self.halt.clone()?;
        Some(Rc::new(move || signal.get()))
    }

    fn is_halted(&self) -> bool {
        self.halt.as_ref().is_some_and(|signal| signal.get())
    }
}

fn live_node_with_replay_store(fail_restore: bool) -> LiveNode {
    live_node_with_store(fail_restore, true)
}

fn live_node_with_store(fail_restore: bool, replay: bool) -> LiveNode {
    build_store_node(fail_restore, replay, None)
}

fn build_store_node(fail_restore: bool, replay: bool, halt: Option<Rc<Cell<bool>>>) -> LiveNode {
    // load_state must be true: the kernel rejects event-store replay otherwise,
    // and LiveNodeConfig defaults it to false.
    let builder = LiveNodeBuilder::new(TraderId::default(), Environment::Live)
        .unwrap()
        .with_exec_engine_config(LiveExecutionEngineConfig {
            reconciliation: false,
            ..Default::default()
        })
        .with_load_state(true)
        .with_name("TestKernel");
    let builder = if halt.is_some() {
        builder.with_delay_post_stop_secs(0)
    } else {
        builder
    };
    let builder =
        builder.with_event_store(move |_instance_id: UUID4, _clock: Rc<RefCell<dyn Clock>>| {
            Ok(Box::new(ReplayKernelEventStore {
                fail_restore,
                replay,
                halt,
            }) as Box<dyn KernelEventStore>)
        });

    builder.build().unwrap()
}

#[rstest]
#[tokio::test]
async fn test_journal_halt_denies_dispatch_before_first_supervisor_poll() {
    use nautilus_common::messages::execution::SubmitOrder;

    let signal = Rc::new(Cell::new(false));
    let mut node = build_store_node(false, false, Some(signal.clone()));
    node.start().await.unwrap();
    let instrument = crypto_perpetual_ethusdt();
    let order = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(instrument.id())
        .quantity(Quantity::from(1))
        .build();
    let submit = SubmitOrder::from_order(
        &order,
        order.trader_id(),
        None,
        None,
        UUID4::new(),
        UnixNanos::default(),
    );
    let kernel = node.kernel();
    kernel
        .cache()
        .borrow_mut()
        .add_instrument(instrument.into())
        .unwrap();
    signal.set(true);
    kernel
        .exec_engine()
        .borrow()
        .execute(TradingCommand::SubmitOrder(submit));
    let denied = kernel
        .cache()
        .borrow()
        .order_owned(&order.client_order_id())
        .unwrap();
    assert!(
        matches!(denied.last_event(), OrderEventAny::Denied(event) if event.reason == "Event store halted")
    );
    assert!(kernel.shutdown_reason().is_none());
    let error = node.stop().await.unwrap_err();
    assert!(format!("{error:#}").contains("event store halted"));
    assert_eq!(node.state(), NodeState::Stopped);
}

#[rstest]
#[tokio::test]
async fn test_journal_halt_stops_live_node(#[values(false, true)] during_startup: bool) {
    let signal = Rc::new(Cell::new(during_startup));
    let mut node = build_store_node(false, false, Some(signal.clone()));
    let handle = node.handle();
    let fail = async {
        if !during_startup {
            while !handle.is_running() {
                tokio::task::yield_now().await;
            }

            signal.set(true);
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(node.run_with_mode(NodeRunMode::Hosted), fail)
    })
    .await
    .expect("journal failure should stop an idle node");
    assert!(format!("{:#}", result.unwrap_err()).contains("event store halted"));
    assert_eq!(handle.state(), NodeState::Stopped);
    assert!(node.kernel().ts_shutdown().is_some());

    if !during_startup {
        assert_eq!(
            node.kernel().shutdown_reason().as_deref(),
            Some("Event store halted")
        );
    }
}

#[rstest]
#[tokio::test]
async fn test_event_store_failure_stops_live_startup(
    #[values(false, true)] integrated: bool,
    #[values(false, true)] fail_restore: bool,
) {
    let mut node = live_node_with_store(fail_restore, false);
    let result = if integrated {
        node.run().await
    } else {
        node.start().await
    };
    let err = result.unwrap_err();
    let expected = if fail_restore {
        "replay restore failed"
    } else {
        "live store open failed"
    };
    assert!(format!("{err:#}").contains(expected), "{err:#}");
    assert_eq!(node.state(), NodeState::Stopped);
    assert!(node.kernel().ts_started().is_none());
    assert!(!node.kernel().trader.borrow().is_running());
}

#[rstest]
#[tokio::test]
async fn test_event_store_replay_startup(
    #[values(false, true)] integrated: bool,
    #[values(false, true)] fail_restore: bool,
) {
    let mut node = live_node_with_replay_store(fail_restore);
    let handle = node.handle();
    let sender = get_exec_event_sender();
    assert!(!sender.is_closed());

    if integrated {
        node.run().await.unwrap();
    } else {
        node.start().await.unwrap();
    }

    let expected = if fail_restore {
        NodeState::Stopped
    } else {
        NodeState::Running
    };

    assert_eq!(handle.state(), expected);
    assert_eq!(handle.is_running(), !fail_restore);
    assert!(node.kernel().is_event_store_replay_configured());
    assert_eq!(node.kernel().is_event_store_replay(), !fail_restore);
    assert_eq!(sender.is_closed(), integrated);

    if !fail_restore {
        node.stop().await.unwrap();
        assert_eq!(handle.state(), NodeState::Stopped);
        assert!(node.kernel().ts_shutdown().is_some());
        assert!(!node.kernel().trader.borrow().is_running());
    }
}

#[rstest]
#[case::standalone(false)]
#[case::integrated(true)]
#[tokio::test]
async fn test_event_store_replay_preserves_stop_request(#[case] integrated: bool) {
    let mut node = live_node_with_replay_store(false);
    msgbus::register_execution_report_endpoint(
        MessagingSwitchboard::exec_engine_reconcile_execution_report(),
        TypedIntoHandler::from(|_: ExecutionReport| panic!("Live report dispatched during replay")),
    );

    let sender = get_exec_event_sender();
    sender.send(stub_exec_event()).unwrap();
    let handle = node.handle();
    handle.stop();

    if integrated {
        node.run().await.unwrap();
    } else {
        node.start().await.unwrap();
    }

    assert_eq!(handle.state(), NodeState::Stopped);
    assert!(handle.should_stop());
    assert!(node.kernel().is_event_store_replay());
    assert_eq!(sender.is_closed(), integrated);
}

#[cfg(all(unix, not(madsim)))]
#[tokio::test]
async fn test_run_event_store_replay_leaves_process_signal_disposition() {
    use std::{os::unix::process::ExitStatusExt, process::Command};

    const REPLAY_CHILD: &str = "NAUTILUS_LIVE_REPLAY_SIGNAL_CHILD";

    if std::env::var_os(REPLAY_CHILD).is_some() {
        let mut node = live_node_with_replay_store(false);
        node.run().await.unwrap();
        assert_eq!(node.state(), NodeState::Running);
        assert!(node.kernel().is_event_store_replay());

        let status = Command::new("kill")
            .args(["-s", "TERM", &std::process::id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
        std::future::pending::<()>().await;
    }

    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "node::serial_tests::replay::test_run_event_store_replay_leaves_process_signal_disposition",
        ])
        .env(REPLAY_CHILD, "1")
        .spawn()
        .unwrap();

    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }

            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;

    if status.is_err() {
        let _ = child.kill();
        child.wait().unwrap();
    }

    assert_eq!(
        status
            .expect("replay child did not exit after SIGTERM")
            .signal(),
        Some(15)
    );
}

#[rstest]
fn test_build_rejects_event_store_config_without_factory(#[values(false, true)] builder: bool) {
    let config = LiveNodeConfig {
        event_store: Some(EventStoreConfig::default()),
        ..Default::default()
    };

    let result = if builder {
        LiveNodeBuilder::from_config(config).unwrap().build()
    } else {
        LiveNode::build("TestNode".to_string(), Some(config))
    };

    assert!(result.unwrap_err().to_string().contains("with_event_store"));
}
