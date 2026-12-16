// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};

/// Configuration for `OrderEmulator` instances.
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.execution", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.execution")
)]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, bon::Builder)]
#[serde(deny_unknown_fields)]
pub struct OrderEmulatorConfig {
    /// If debug mode is active (will provide extra debug logging).
    #[serde(default)]
    #[builder(default)]
    pub debug: bool,
    /// Hold local OCO siblings while one member is released or at the venue.
    #[serde(default)]
    #[builder(default)]
    pub serialize_oco_releases: bool,
    /// Only release local OTO children after their parent has closed with a fill.
    #[serde(default)]
    #[builder(default)]
    pub require_closed_oto_parent: bool,
    /// Maximum age of an exchange price when releasing or trailing an emulated order.
    /// The default allows any age. Quotes and trades have independent timestamps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_trigger_age_ns: Option<NonZeroU64>,
}
