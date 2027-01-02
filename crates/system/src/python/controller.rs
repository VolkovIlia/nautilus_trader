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

use std::{
    cell::RefCell,
    rc::{Rc, Weak},
};

use nautilus_common::{
    actor::data_actor::{DataActorConfig, ImportableActorConfig},
    python::actor::PyDataActor,
};
use nautilus_core::python::to_pyruntime_err;
use nautilus_model::identifiers::{ActorId, StrategyId};
use nautilus_trading::ImportableStrategyConfig;
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::{controller::Controller, trader::Trader};

/// Provides a trading controller for managing actors and strategies at runtime.
///
/// Subclass this to author a controller in Python. The trader reference is bound when the
/// controller is registered, so control methods are only available from that point on.
#[gen_stub_pyclass(module = "nautilus_trader.trading")]
#[pyclass(
    module = "nautilus_trader.trading",
    name = "Controller",
    extends = PyDataActor,
    subclass,
    unsendable
)]
#[derive(Debug, Default)]
pub struct PyController {
    trader: Option<Weak<RefCell<Trader>>>,
}

impl PyController {
    pub(crate) fn bind_trader(&mut self, trader: &Rc<RefCell<Trader>>) {
        self.trader = Some(Rc::downgrade(trader));
    }
}

/// Returns a Rust controller carrying this controller's identity, which
/// [`Controller::remove_actor`] needs to refuse removing the controller itself.
///
/// Drops `slf` before returning so synchronous detached callbacks invoked by controller actions
/// can borrow `self` mutably in Python without hitting a PyO3 borrow error.
fn controller_for(slf: PyRef<'_, PyController>) -> PyResult<Controller> {
    let trader = slf
        .trader
        .as_ref()
        .ok_or_else(|| to_pyruntime_err("Controller is not registered with a trader"))?
        .upgrade()
        .ok_or_else(|| to_pyruntime_err("Controller trader is no longer available"))?;

    let actor_id = slf.as_super().actor_id()?;
    drop(slf);

    Ok(Controller::new(
        trader,
        Some(DataActorConfig {
            actor_id: Some(actor_id),
            ..Default::default()
        }),
    ))
}

#[gen_stub_pymethods]
#[pymethods]
#[allow(
    clippy::needless_pass_by_value,
    reason = "PyO3 and the stub generator only recognize an owned `PyRef<'_, Self>` as the receiver"
)]
impl PyController {
    #[new]
    #[gen_stub(override_return_type(type_repr = "typing.Self", imports = ("typing",)))]
    #[pyo3(signature = (config=None))]
    fn py_new(config: Option<Py<PyAny>>) -> PyClassInitializer<Self> {
        PyClassInitializer::from(PyDataActor::from_py_config(config)).add_subclass(Self::default())
    }

    #[pyo3(name = "create_actor_from_config", signature = (actor_config, start=true))]
    fn py_create_actor_from_config(
        slf: PyRef<'_, Self>,
        actor_config: ImportableActorConfig,
        start: bool,
    ) -> PyResult<ActorId> {
        controller_for(slf)?
            .create_actor_from_config(&actor_config, start)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "create_strategy_from_config", signature = (strategy_config, start=true))]
    fn py_create_strategy_from_config(
        slf: PyRef<'_, Self>,
        strategy_config: ImportableStrategyConfig,
        start: bool,
    ) -> PyResult<StrategyId> {
        controller_for(slf)?
            .create_strategy_from_config(&strategy_config, start)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "start_actor")]
    fn py_start_actor(slf: PyRef<'_, Self>, actor_id: ActorId) -> PyResult<()> {
        controller_for(slf)?
            .start_actor(&actor_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "start_actor_from_id")]
    fn py_start_actor_from_id(slf: PyRef<'_, Self>, actor_id: ActorId) -> PyResult<()> {
        Self::py_start_actor(slf, actor_id)
    }

    #[pyo3(name = "stop_actor")]
    fn py_stop_actor(slf: PyRef<'_, Self>, actor_id: ActorId) -> PyResult<()> {
        controller_for(slf)?
            .stop_actor(&actor_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "stop_actor_from_id")]
    fn py_stop_actor_from_id(slf: PyRef<'_, Self>, actor_id: ActorId) -> PyResult<()> {
        Self::py_stop_actor(slf, actor_id)
    }

    #[pyo3(name = "resume_actor")]
    fn py_resume_actor(slf: PyRef<'_, Self>, actor_id: ActorId) -> PyResult<()> {
        controller_for(slf)?
            .resume_actor(&actor_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "resume_actor_from_id")]
    fn py_resume_actor_from_id(slf: PyRef<'_, Self>, actor_id: ActorId) -> PyResult<()> {
        Self::py_resume_actor(slf, actor_id)
    }

    #[pyo3(name = "remove_actor")]
    fn py_remove_actor(slf: PyRef<'_, Self>, actor_id: ActorId) -> PyResult<()> {
        controller_for(slf)?
            .remove_actor(&actor_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "remove_actor_from_id")]
    fn py_remove_actor_from_id(slf: PyRef<'_, Self>, actor_id: ActorId) -> PyResult<()> {
        Self::py_remove_actor(slf, actor_id)
    }

    #[pyo3(name = "start_strategy")]
    fn py_start_strategy(slf: PyRef<'_, Self>, strategy_id: StrategyId) -> PyResult<()> {
        controller_for(slf)?
            .start_strategy(&strategy_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "start_strategy_from_id")]
    fn py_start_strategy_from_id(slf: PyRef<'_, Self>, strategy_id: StrategyId) -> PyResult<()> {
        Self::py_start_strategy(slf, strategy_id)
    }

    #[pyo3(name = "stop_strategy")]
    fn py_stop_strategy(slf: PyRef<'_, Self>, strategy_id: StrategyId) -> PyResult<()> {
        controller_for(slf)?
            .stop_strategy(&strategy_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "stop_strategy_from_id")]
    fn py_stop_strategy_from_id(slf: PyRef<'_, Self>, strategy_id: StrategyId) -> PyResult<()> {
        Self::py_stop_strategy(slf, strategy_id)
    }

    #[pyo3(name = "resume_strategy")]
    fn py_resume_strategy(slf: PyRef<'_, Self>, strategy_id: StrategyId) -> PyResult<()> {
        controller_for(slf)?
            .resume_strategy(&strategy_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "resume_strategy_from_id")]
    fn py_resume_strategy_from_id(slf: PyRef<'_, Self>, strategy_id: StrategyId) -> PyResult<()> {
        Self::py_resume_strategy(slf, strategy_id)
    }

    #[pyo3(name = "market_exit_strategy")]
    fn py_market_exit_strategy(slf: PyRef<'_, Self>, strategy_id: StrategyId) -> PyResult<()> {
        controller_for(slf)?
            .exit_market(&strategy_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "market_exit_strategy_from_id")]
    fn py_market_exit_strategy_from_id(
        slf: PyRef<'_, Self>,
        strategy_id: StrategyId,
    ) -> PyResult<()> {
        Self::py_market_exit_strategy(slf, strategy_id)
    }

    #[pyo3(name = "remove_strategy")]
    fn py_remove_strategy(slf: PyRef<'_, Self>, strategy_id: StrategyId) -> PyResult<()> {
        controller_for(slf)?
            .remove_strategy(&strategy_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "remove_strategy_from_id")]
    fn py_remove_strategy_from_id(slf: PyRef<'_, Self>, strategy_id: StrategyId) -> PyResult<()> {
        Self::py_remove_strategy(slf, strategy_id)
    }
}

/// Binds the registered trader to a user-authored Python controller instance.
pub(crate) fn bind_controller_trader(
    python_controller: &Py<PyAny>,
    trader: &Rc<RefCell<Trader>>,
) -> anyhow::Result<()> {
    Python::attach(|py| -> anyhow::Result<()> {
        let mut controller = python_controller
            .bind(py)
            .extract::<PyRefMut<PyController>>()
            .map_err(|e| {
                anyhow::anyhow!(
                    "Controller must inherit from `nautilus_trader.trading.Controller`: {e}"
                )
            })?;

        controller.bind_trader(trader);

        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, collections::HashMap, ffi::CString, rc::Rc};

    use nautilus_common::{
        actor::{
            DataActor,
            data_actor::{DataActorConfig, DataActorCore},
        },
        cache::Cache,
        clock::VirtualClock,
        component::{Component, component_state},
        enums::{ComponentState, Environment},
        msgbus::{MessageBus, set_message_bus},
        nautilus_actor,
        python::actor::PyDataActor,
    };
    use nautilus_core::UUID4;
    use nautilus_model::identifiers::{ActorId, ComponentId, StrategyId, TraderId};
    use nautilus_portfolio::portfolio::Portfolio;
    use nautilus_trading::{
        python::strategy::{PyStrategy, PyStrategyInner},
        strategy::StrategyConfig,
    };
    use pyo3::{prelude::*, types::PyDict};
    use rstest::rstest;

    use super::{PyController, bind_controller_trader};
    use crate::{clock_factory::ClockFactory, trader::Trader};

    #[derive(Debug)]
    struct ManagedActor {
        core: DataActorCore,
    }

    nautilus_actor!(ManagedActor);

    impl DataActor for ManagedActor {}

    #[rstest]
    fn test_py_controller_releases_self_borrow_for_sync_component_state_callback() {
        Python::initialize();

        let trader_id = TraderId::new("TESTER-001");
        let instance_id = UUID4::new();

        let msgbus = Rc::new(RefCell::new(MessageBus::new(
            trader_id,
            instance_id,
            None,
            None,
        )));

        set_message_bus(msgbus);

        let cache = Rc::new(RefCell::new(Cache::default()));
        let clock_factory = ClockFactory::new(|| Rc::new(RefCell::new(VirtualClock::new())));

        let portfolio = Rc::new(RefCell::new(Portfolio::new(
            clock_factory.create_component_clock(),
            cache.clone(),
            None,
        )));

        let trader = Rc::new(RefCell::new(Trader::new(
            trader_id,
            instance_id,
            Environment::Backtest,
            clock_factory,
            cache,
            portfolio,
        )));

        let managed_id = ActorId::from("ManagedActor-001");
        let managed_component_id = ComponentId::from(managed_id);

        Trader::add_actor_with_callbacks(
            &trader,
            ManagedActor {
                core: DataActorCore::new(DataActorConfig {
                    actor_id: Some(managed_id),
                    ..Default::default()
                }),
            },
        )
        .unwrap();

        let controller_id = ActorId::from("PySyncController-001");

        Python::attach(|py| {
            let globals = PyDict::new(py);
            globals
                .set_item("Controller", py.get_type::<PyController>())
                .unwrap();

            let code = CString::new(
                "
class ObservingController(Controller):
    def __init__(self, target_id):
        super().__init__()
        self.target_id = target_id
        self.states = []
        self.errors = []

    def on_component_state(self, event):
        self.states.append(event.state)
        try:
            self.unsubscribe_component_state(self.target_id)
        except Exception as exc:
            self.errors.append(repr(exc))
",
            )
            .unwrap();
            py.run(code.as_c_str(), Some(&globals), None).unwrap();

            let cls = globals.get_item("ObservingController").unwrap().unwrap();
            let instance = cls.call1((managed_component_id,)).unwrap();

            {
                let mut py_actor = instance.extract::<PyRefMut<PyDataActor>>().unwrap();
                py_actor.set_actor_id(controller_id).unwrap();
                py_actor.set_python_instance(&instance).unwrap();
            }

            let py_controller = instance.clone().unbind();
            bind_controller_trader(&py_controller, &trader).unwrap();
            Trader::add_python_actor_with_callbacks(&trader, &py_controller, controller_id)
                .unwrap();

            trader.borrow_mut().initialize().unwrap();
            trader.borrow_mut().start().unwrap();

            instance
                .call_method1("subscribe_component_state", (managed_component_id,))
                .unwrap();

            instance.call_method1("stop_actor", (managed_id,)).unwrap();

            let states: Vec<ComponentState> =
                instance.getattr("states").unwrap().extract().unwrap();
            let errors: Vec<String> = instance.getattr("errors").unwrap().extract().unwrap();

            assert!(
                errors.is_empty(),
                "unexpected Python callback errors: {errors:?}"
            );
            assert_eq!(states, vec![ComponentState::Stopping]);
        });
    }

    #[rstest]
    fn test_py_controller_resume_strategy_lifecycle_and_reentrancy() {
        Python::initialize();

        let trader_id = TraderId::new("TESTER-001");
        let instance_id = UUID4::new();

        let msgbus = Rc::new(RefCell::new(MessageBus::new(
            trader_id,
            instance_id,
            None,
            None,
        )));

        set_message_bus(msgbus);

        let cache = Rc::new(RefCell::new(Cache::default()));
        let clock_factory = ClockFactory::new(|| Rc::new(RefCell::new(VirtualClock::new())));

        let portfolio = Rc::new(RefCell::new(Portfolio::new(
            clock_factory.create_component_clock(),
            cache.clone(),
            None,
        )));

        let trader = Rc::new(RefCell::new(Trader::new(
            trader_id,
            instance_id,
            Environment::Backtest,
            clock_factory,
            cache.clone(),
            portfolio.clone(),
        )));

        let stopped_id = StrategyId::from("PyStoppedStrat-001");
        let degraded_id = StrategyId::from("PyDegradedStrat-002");
        let fail_id = StrategyId::from("PyFailResumeStrat-003");
        let reentrant_stop_id = StrategyId::from("PyStopInResumeStrat-004");
        let controller_id = ActorId::from("PyResumeController-001");

        Python::attach(|py| {
            let globals = PyDict::new(py);
            globals
                .set_item("ComponentState", py.get_type::<ComponentState>())
                .unwrap();
            globals
                .set_item("Controller", py.get_type::<PyController>())
                .unwrap();
            globals
                .set_item("Strategy", py.get_type::<PyStrategy>())
                .unwrap();

            let code = CString::new(
                r#"
class ResumeObserverController(Controller):
    def __init__(self, target_ids):
        super().__init__()
        self.target_ids = target_ids
        self.unsubscribe_on_resume_id = target_ids[0]
        self.events = {str(target_id): [] for target_id in target_ids}
        self.callback_errors = []
        self.reentry_count = 0

    def on_start(self):
        for target_id in self.target_ids:
            self.subscribe_component_state(target_id)

    def on_component_state(self, event):
        key = str(event.component_id)
        if key in self.events:
            self.events[key].append(event.state)
        if key == str(self.unsubscribe_on_resume_id) and event.state == ComponentState.RESUMING:
            try:
                self.unsubscribe_component_state(self.unsubscribe_on_resume_id)
                self.subscribe_component_state(self.unsubscribe_on_resume_id)
                self.reentry_count += 1
            except Exception as exc:
                self.callback_errors.append(repr(exc))

class ProbeStrategy(Strategy):
    def __new__(cls, config, *_args, **_kwargs):
        return super().__new__(cls, config)

    def __init__(self, config, token, fail_resume=False, stop_in_resume=False):
        super().__init__(config)
        self.token = token
        self.fail_resume = fail_resume
        self.stop_in_resume = stop_in_resume
        self.remove_self_controller = None
        self.remove_self_error = None
        self.starts = 0
        self.stops = 0
        self.degrades = 0
        self.resumes = 0

    def on_start(self):
        self.starts += 1

    def on_stop(self):
        self.stops += 1
        if self.remove_self_controller is not None:
            controller = self.remove_self_controller
            self.remove_self_controller = None
            try:
                controller.remove_strategy(self.strategy_id)
            except RuntimeError as exc:
                self.remove_self_error = str(exc)

    def on_degrade(self):
        self.degrades += 1

    def on_resume(self):
        self.resumes += 1
        if self.stop_in_resume:
            self.stop()
        if self.fail_resume:
            raise RuntimeError("python on_resume failed")
"#,
            )
            .unwrap();
            py.run(code.as_c_str(), Some(&globals), None).unwrap();

            let target_ids = vec![
                ComponentId::from(stopped_id),
                ComponentId::from(degraded_id),
                ComponentId::from(fail_id),
                ComponentId::from(reentrant_stop_id),
            ];
            let controller_cls = globals
                .get_item("ResumeObserverController")
                .unwrap()
                .unwrap();
            let controller = controller_cls.call1((target_ids,)).unwrap();

            {
                let mut py_actor = controller.extract::<PyRefMut<PyDataActor>>().unwrap();
                py_actor.set_actor_id(controller_id).unwrap();
                py_actor.set_python_instance(&controller).unwrap();
            }

            let py_controller = controller.clone().unbind();
            bind_controller_trader(&py_controller, &trader).unwrap();
            Trader::add_python_actor_with_callbacks(&trader, &py_controller, controller_id)
                .unwrap();

            Trader::initialize_with_callbacks(&trader).unwrap();
            Trader::start_with_component_callbacks(&trader).unwrap();

            let strategy_cls = globals.get_item("ProbeStrategy").unwrap().unwrap();

            let register_strategy =
                |id: StrategyId, token: i64, fail_resume: bool, stop_in_resume: bool| {
                    let config = Py::new(
                        py,
                        StrategyConfig {
                            strategy_id: Some(id),
                            ..Default::default()
                        },
                    )
                    .unwrap();

                    let instance = strategy_cls
                        .call1((config, token, fail_resume, stop_in_resume))
                        .unwrap();
                    let clock = trader
                        .borrow_mut()
                        .create_component_clock(ComponentId::from(id));

                    {
                        let mut py_strategy = instance.extract::<PyRefMut<PyStrategy>>().unwrap();
                        py_strategy.set_python_instance(&instance).unwrap();
                        py_strategy
                            .register(trader_id, clock, cache.clone(), portfolio.clone())
                            .unwrap();
                        py_strategy.register_in_global_registries().unwrap();
                    }

                    trader
                        .borrow_mut()
                        .add_strategy_id_with_subscriptions::<PyStrategyInner>(id)
                        .unwrap();
                    instance
                };

            let stopped_strat = register_strategy(stopped_id, 101, false, false);
            let degraded_strat = register_strategy(degraded_id, 202, false, false);
            let fail_strat = register_strategy(fail_id, 303, true, false);
            let reentrant_strat = register_strategy(reentrant_stop_id, 404, false, true);

            for id in [stopped_id, degraded_id, fail_id, reentrant_stop_id] {
                controller.call_method1("start_strategy", (id,)).unwrap();
            }

            controller
                .call_method1("stop_strategy", (stopped_id,))
                .unwrap();

            {
                let _mut_outer = trader.borrow_mut();
                let busy_err = controller
                    .call_method1("resume_strategy", (stopped_id,))
                    .unwrap_err();
                assert!(busy_err.to_string().contains("Trader is busy"));
            }

            controller
                .call_method1("resume_strategy", (stopped_id,))
                .unwrap();
            assert_eq!(
                component_state(&stopped_id.inner()).unwrap(),
                ComponentState::Running
            );
            assert_eq!(
                stopped_strat
                    .getattr("token")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                101
            );
            assert_eq!(
                stopped_strat
                    .getattr("starts")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                stopped_strat
                    .getattr("stops")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                stopped_strat
                    .getattr("resumes")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            let repeated_err = controller
                .call_method1("resume_strategy", (stopped_id,))
                .unwrap_err();
            assert!(repeated_err.to_string().contains("RUNNING -> RESUME"));
            assert_eq!(
                stopped_strat
                    .getattr("resumes")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            degraded_strat.call_method0("degrade").unwrap();
            assert_eq!(
                component_state(&degraded_id.inner()).unwrap(),
                ComponentState::Degraded
            );
            controller
                .call_method1("resume_strategy_from_id", (degraded_id,))
                .unwrap();
            assert_eq!(
                component_state(&degraded_id.inner()).unwrap(),
                ComponentState::Running
            );
            assert_eq!(
                degraded_strat
                    .getattr("token")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                202
            );
            assert_eq!(
                degraded_strat
                    .getattr("starts")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                degraded_strat
                    .getattr("degrades")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                degraded_strat
                    .getattr("resumes")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            controller
                .call_method1("stop_strategy", (fail_id,))
                .unwrap();
            let fail_err = controller
                .call_method1("resume_strategy", (fail_id,))
                .unwrap_err();
            assert!(fail_err.to_string().contains("python on_resume failed"));
            assert_eq!(
                component_state(&fail_id.inner()).unwrap(),
                ComponentState::Resuming
            );
            assert_eq!(
                fail_strat
                    .getattr("starts")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                fail_strat
                    .getattr("resumes")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            // Stopping after a failed resume must re-acquire the registry borrow guard
            fail_strat
                .setattr("remove_self_controller", &controller)
                .unwrap();
            fail_strat.call_method0("stop").unwrap();
            assert_eq!(
                component_state(&fail_id.inner()).unwrap(),
                ComponentState::Stopped
            );
            let remove_self_err: Option<String> = fail_strat
                .getattr("remove_self_error")
                .unwrap()
                .extract()
                .unwrap();
            assert!(
                remove_self_err
                    .as_deref()
                    .is_some_and(|msg| msg.contains("already mutably borrowed")),
                "expected registry borrow rejection during stop after failed resume, was {remove_self_err:?}"
            );

            controller
                .call_method1("stop_strategy", (reentrant_stop_id,))
                .unwrap();
            let reentrant_err = controller
                .call_method1("resume_strategy", (reentrant_stop_id,))
                .unwrap_err();
            assert!(
                reentrant_err
                    .to_string()
                    .contains("STOPPED -> RESUME_COMPLETED")
            );
            assert_eq!(
                component_state(&reentrant_stop_id.inner()).unwrap(),
                ComponentState::Stopped
            );
            assert_eq!(
                reentrant_strat
                    .getattr("starts")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                reentrant_strat
                    .getattr("stops")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                2
            );
            assert_eq!(
                reentrant_strat
                    .getattr("resumes")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            let unknown_err = controller
                .call_method1("resume_strategy", (StrategyId::from("UnknownPyStrat-001"),))
                .unwrap_err();
            assert!(
                unknown_err
                    .to_string()
                    .contains("Cannot resume strategy, UnknownPyStrat-001 not found")
            );

            let callback_errors: Vec<String> = controller
                .getattr("callback_errors")
                .unwrap()
                .extract()
                .unwrap();
            assert!(
                callback_errors.is_empty(),
                "unexpected synchronous controller callback errors: {callback_errors:?}"
            );
            assert_eq!(
                controller
                    .getattr("reentry_count")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            let events_map: HashMap<String, Vec<ComponentState>> =
                controller.getattr("events").unwrap().extract().unwrap();
            assert_eq!(
                events_map[&stopped_id.to_string()],
                vec![
                    ComponentState::Ready,
                    ComponentState::Starting,
                    ComponentState::Running,
                    ComponentState::Stopping,
                    ComponentState::Stopped,
                    ComponentState::Resuming,
                    ComponentState::Running,
                ]
            );
            assert_eq!(
                events_map[&degraded_id.to_string()],
                vec![
                    ComponentState::Ready,
                    ComponentState::Starting,
                    ComponentState::Running,
                    ComponentState::Degrading,
                    ComponentState::Degraded,
                    ComponentState::Resuming,
                    ComponentState::Running,
                ]
            );
            assert_eq!(
                events_map[&fail_id.to_string()],
                vec![
                    ComponentState::Ready,
                    ComponentState::Starting,
                    ComponentState::Running,
                    ComponentState::Stopping,
                    ComponentState::Stopped,
                    ComponentState::Resuming,
                    ComponentState::Stopping,
                    ComponentState::Stopped,
                ]
            );
            assert_eq!(
                events_map[&reentrant_stop_id.to_string()],
                vec![
                    ComponentState::Ready,
                    ComponentState::Starting,
                    ComponentState::Running,
                    ComponentState::Stopping,
                    ComponentState::Stopped,
                    ComponentState::Resuming,
                    ComponentState::Stopping,
                    ComponentState::Stopped,
                ]
            );

            controller
                .call_method1("remove_strategy", (stopped_id,))
                .unwrap();
            let removed_err = controller
                .call_method1("resume_strategy_from_id", (stopped_id,))
                .unwrap_err();
            assert!(
                removed_err
                    .to_string()
                    .contains(&format!("Cannot resume strategy, {stopped_id} not found"))
            );

            Trader::stop_with_callbacks(&trader).unwrap();
            Trader::dispose_with_callbacks(&trader).unwrap();
        });
    }

    #[rstest]
    fn test_py_controller_resume_actor_lifecycle_and_reentrancy() {
        Python::initialize();

        let trader_id = TraderId::default();
        let instance_id = UUID4::new();

        let msgbus = Rc::new(RefCell::new(MessageBus::new(
            trader_id,
            instance_id,
            None,
            None,
        )));

        set_message_bus(msgbus);

        let cache = Rc::new(RefCell::new(Cache::default()));
        let clock_factory = ClockFactory::new(|| Rc::new(RefCell::new(VirtualClock::new())));

        let portfolio = Rc::new(RefCell::new(Portfolio::new(
            clock_factory.create_component_clock(),
            cache.clone(),
            None,
        )));

        let trader = Rc::new(RefCell::new(Trader::new(
            trader_id,
            instance_id,
            Environment::Backtest,
            clock_factory,
            cache,
            portfolio,
        )));

        let stopped_id = ActorId::from("PyStoppedActor-001");
        let degraded_id = ActorId::from("PyDegradedActor-002");
        let fail_id = ActorId::from("PyFailResumeActor-003");
        let reentrant_stop_id = ActorId::from("PyStopInResumeActor-004");
        let controller_id = ActorId::from("PyResumeActorController-001");

        Python::attach(|py| {
            let globals = PyDict::new(py);
            globals
                .set_item("ComponentState", py.get_type::<ComponentState>())
                .unwrap();
            globals
                .set_item("Controller", py.get_type::<PyController>())
                .unwrap();
            globals
                .set_item("DataActor", py.get_type::<PyDataActor>())
                .unwrap();

            let code = CString::new(
                r#"
class ResumeActorObserverController(Controller):
    def __init__(self, target_ids):
        super().__init__()
        self.target_ids = target_ids
        self.unsubscribe_on_resume_id = target_ids[0]
        self.events = {str(target_id): [] for target_id in target_ids}
        self.callback_errors = []
        self.reentry_count = 0

    def on_start(self):
        for target_id in self.target_ids:
            self.subscribe_component_state(target_id)

    def on_component_state(self, event):
        key = str(event.component_id)
        if key in self.events:
            self.events[key].append(event.state)
        if key == str(self.unsubscribe_on_resume_id) and event.state == ComponentState.RESUMING:
            try:
                self.unsubscribe_component_state(self.unsubscribe_on_resume_id)
                self.subscribe_component_state(self.unsubscribe_on_resume_id)
                self.reentry_count += 1
            except Exception as exc:
                self.callback_errors.append(repr(exc))

class ProbeActor(DataActor):
    def __new__(cls, config, *_args, **_kwargs):
        return super().__new__(cls, config)

    def __init__(self, config, token, fail_resume=False, stop_in_resume=False):
        super().__init__(config)
        self.token = token
        self.fail_resume = fail_resume
        self.stop_in_resume = stop_in_resume
        self.starts = 0
        self.stops = 0
        self.degrades = 0
        self.resumes = 0

    def on_start(self):
        self.starts += 1

    def on_stop(self):
        self.stops += 1

    def on_degrade(self):
        self.degrades += 1

    def on_resume(self):
        self.resumes += 1
        if self.stop_in_resume:
            self.stop()
        if self.fail_resume:
            raise RuntimeError("python actor on_resume failed")
"#,
            )
            .unwrap();
            py.run(code.as_c_str(), Some(&globals), None).unwrap();

            let target_ids = vec![
                ComponentId::from(stopped_id),
                ComponentId::from(degraded_id),
                ComponentId::from(fail_id),
                ComponentId::from(reentrant_stop_id),
            ];
            let controller_cls = globals
                .get_item("ResumeActorObserverController")
                .unwrap()
                .unwrap();
            let controller = controller_cls.call1((target_ids,)).unwrap();

            {
                let mut py_actor = controller.extract::<PyRefMut<PyDataActor>>().unwrap();
                py_actor.set_actor_id(controller_id).unwrap();
                py_actor.set_python_instance(&controller).unwrap();
            }

            let py_controller = controller.clone().unbind();
            bind_controller_trader(&py_controller, &trader).unwrap();
            Trader::add_python_actor_with_callbacks(&trader, &py_controller, controller_id)
                .unwrap();

            Trader::initialize_with_callbacks(&trader).unwrap();
            Trader::start_with_component_callbacks(&trader).unwrap();

            let actor_cls = globals.get_item("ProbeActor").unwrap().unwrap();

            let register_actor =
                |id: ActorId, token: i64, fail_resume: bool, stop_in_resume: bool| {
                    let config = Py::new(
                        py,
                        DataActorConfig {
                            actor_id: Some(id),
                            ..Default::default()
                        },
                    )
                    .unwrap();

                    let instance = actor_cls
                        .call1((config, token, fail_resume, stop_in_resume))
                        .unwrap();

                    {
                        let mut py_actor = instance.extract::<PyRefMut<PyDataActor>>().unwrap();
                        py_actor.set_actor_id(id).unwrap();
                        py_actor.set_python_instance(&instance).unwrap();
                    }

                    let py_actor = instance.clone().unbind();
                    Trader::add_python_actor_with_callbacks(&trader, &py_actor, id).unwrap();
                    instance
                };

            let stopped_actor = register_actor(stopped_id, 101, false, false);
            let degraded_actor = register_actor(degraded_id, 202, false, false);
            let fail_actor = register_actor(fail_id, 303, true, false);
            let reentrant_actor = register_actor(reentrant_stop_id, 404, false, true);

            for id in [stopped_id, degraded_id, fail_id, reentrant_stop_id] {
                controller.call_method1("start_actor", (id,)).unwrap();
            }

            controller
                .call_method1("stop_actor", (stopped_id,))
                .unwrap();

            {
                let _mut_outer = trader.borrow_mut();
                let busy_err = controller
                    .call_method1("resume_actor", (stopped_id,))
                    .unwrap_err();
                assert!(busy_err.to_string().contains("Trader is busy"));
            }

            controller
                .call_method1("resume_actor", (stopped_id,))
                .unwrap();
            assert_eq!(
                component_state(&stopped_id.inner()).unwrap(),
                ComponentState::Running
            );
            assert_eq!(
                stopped_actor
                    .getattr("token")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                101
            );
            assert_eq!(
                stopped_actor
                    .getattr("starts")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                stopped_actor
                    .getattr("stops")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                stopped_actor
                    .getattr("resumes")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            degraded_actor.call_method0("degrade").unwrap();
            controller
                .call_method1("resume_actor_from_id", (degraded_id,))
                .unwrap();
            assert_eq!(
                component_state(&degraded_id.inner()).unwrap(),
                ComponentState::Running
            );
            assert_eq!(
                degraded_actor
                    .getattr("degrades")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                degraded_actor
                    .getattr("resumes")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            controller.call_method1("stop_actor", (fail_id,)).unwrap();
            let fail_err = controller
                .call_method1("resume_actor", (fail_id,))
                .unwrap_err();
            assert!(
                fail_err
                    .to_string()
                    .contains("python actor on_resume failed")
            );
            assert_eq!(
                component_state(&fail_id.inner()).unwrap(),
                ComponentState::Resuming
            );
            assert_eq!(
                fail_actor
                    .getattr("resumes")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            controller
                .call_method1("stop_actor", (reentrant_stop_id,))
                .unwrap();
            let reentrant_err = controller
                .call_method1("resume_actor", (reentrant_stop_id,))
                .unwrap_err();
            assert!(
                reentrant_err
                    .to_string()
                    .contains("STOPPED -> RESUME_COMPLETED")
            );
            assert_eq!(
                component_state(&reentrant_stop_id.inner()).unwrap(),
                ComponentState::Stopped
            );
            assert_eq!(
                reentrant_actor
                    .getattr("starts")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                reentrant_actor
                    .getattr("stops")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                2
            );
            assert_eq!(
                reentrant_actor
                    .getattr("resumes")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            let unknown_err = controller
                .call_method1("resume_actor", (ActorId::from("UnknownPyActor-001"),))
                .unwrap_err();
            assert!(
                unknown_err
                    .to_string()
                    .contains("Cannot resume actor, UnknownPyActor-001 not found")
            );

            let callback_errors: Vec<String> = controller
                .getattr("callback_errors")
                .unwrap()
                .extract()
                .unwrap();
            assert!(
                callback_errors.is_empty(),
                "unexpected synchronous controller callback errors: {callback_errors:?}"
            );
            assert_eq!(
                controller
                    .getattr("reentry_count")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            let events_map: HashMap<String, Vec<ComponentState>> =
                controller.getattr("events").unwrap().extract().unwrap();
            assert_eq!(
                events_map[&stopped_id.to_string()],
                vec![
                    ComponentState::Ready,
                    ComponentState::Starting,
                    ComponentState::Running,
                    ComponentState::Stopping,
                    ComponentState::Stopped,
                    ComponentState::Resuming,
                    ComponentState::Running,
                ]
            );
            assert_eq!(
                events_map[&degraded_id.to_string()],
                vec![
                    ComponentState::Ready,
                    ComponentState::Starting,
                    ComponentState::Running,
                    ComponentState::Degrading,
                    ComponentState::Degraded,
                    ComponentState::Resuming,
                    ComponentState::Running,
                ]
            );
            assert_eq!(
                events_map[&fail_id.to_string()],
                vec![
                    ComponentState::Ready,
                    ComponentState::Starting,
                    ComponentState::Running,
                    ComponentState::Stopping,
                    ComponentState::Stopped,
                    ComponentState::Resuming,
                ]
            );
            assert_eq!(
                events_map[&reentrant_stop_id.to_string()],
                vec![
                    ComponentState::Ready,
                    ComponentState::Starting,
                    ComponentState::Running,
                    ComponentState::Stopping,
                    ComponentState::Stopped,
                    ComponentState::Resuming,
                    ComponentState::Stopping,
                    ComponentState::Stopped,
                ]
            );

            controller
                .call_method1("remove_actor", (stopped_id,))
                .unwrap();
            let removed_err = controller
                .call_method1("resume_actor_from_id", (stopped_id,))
                .unwrap_err();
            assert!(
                removed_err
                    .to_string()
                    .contains(&format!("Cannot resume actor, {stopped_id} not found"))
            );

            Trader::stop_with_callbacks(&trader).unwrap();
            assert_eq!(
                component_state(&fail_id.inner()).unwrap(),
                ComponentState::Stopped
            );
            Trader::dispose_with_callbacks(&trader).unwrap();
        });
    }
}
