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

//! Bounded entry and exit predicates for bar-driven strategies.

use nautilus_model::types::Price;
use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    All,
    Any,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Condition {
    FastAboveSlow,
    FastBelowSlow,
    CloseAboveFast,
    CloseBelowFast,
    CloseAboveSlow,
    CloseBelowSlow,
    CloseAboveChannel,
    CloseBelowChannel,
    RsiBelow(u8),
    RsiAbove(u8),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    mode: Mode,
    conditions: Vec<Condition>,
}

impl Group {
    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=8).contains(&self.conditions.len()),
            "expected one to eight predicates"
        );

        for (i, item) in self.conditions.iter().enumerate() {
            anyhow::ensure!(!self.conditions[..i].contains(item), "duplicate predicate");
            if let Condition::RsiAbove(level) | Condition::RsiBelow(level) = item {
                anyhow::ensure!(*level <= 100, "RSI threshold outside 0..=100");
            }
        }
        Ok(())
    }

    fn matches(&self, inputs: &Inputs) -> bool {
        let test = |item: &Condition| match item {
            Condition::FastAboveSlow => inputs.fast > inputs.slow,
            Condition::FastBelowSlow => inputs.fast < inputs.slow,
            Condition::CloseAboveFast => inputs.close > inputs.fast,
            Condition::CloseBelowFast => inputs.close < inputs.fast,
            Condition::CloseAboveSlow => inputs.close > inputs.slow,
            Condition::CloseBelowSlow => inputs.close < inputs.slow,
            Condition::CloseAboveChannel => inputs.close > inputs.upper,
            Condition::CloseBelowChannel => inputs.close < inputs.lower,
            Condition::RsiAbove(level) => inputs.rsi > f64::from(*level),
            Condition::RsiBelow(level) => inputs.rsi < f64::from(*level),
        };

        match self.mode {
            Mode::All => self.conditions.iter().all(test),
            Mode::Any => self.conditions.iter().any(test),
        }
    }
}

#[derive(Debug)]
struct Inputs {
    close: Decimal,
    fast: Decimal,
    slow: Decimal,
    rsi: f64,
    upper: Decimal,
    lower: Decimal,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    entry: Group,
    exit: Group,
}

/// Immutable, validated bar predicates. These return signals and never place orders.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(frozen, module = "nautilus_trader.trading", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.trading")
)]
pub struct IndicatorRules(Definition);

impl IndicatorRules {
    /// Parse entry and exit groups. Each mode is `all` or `any`.
    ///
    /// # Errors
    /// Returns an error if predicates are unknown, repeated, out of range or oversized.
    pub fn from_json(json: &str) -> anyhow::Result<Self> {
        anyhow::ensure!(json.len() <= 4096, "oversized indicator rules");
        let value: serde_json::Value = serde_json::from_str(json)?;
        anyhow::ensure!(
            value["entry"].is_object() && value["exit"].is_object(),
            "expected entry and exit objects"
        );
        let rules: Definition = serde_json::from_str(json)?;
        rules.entry.validate()?;
        rules.exit.validate()?;
        Ok(Self(rules))
    }

    /// Return independent entry and exit decisions using initialized indicators.
    /// Both channel boundaries must precede the current bar.
    ///
    /// # Errors
    /// Returns an error if an input is invalid or the channel is inverted.
    pub fn evaluate(
        &self,
        close: Price,
        fast: f64,
        slow: f64,
        rsi: f64,
        prior_upper: f64,
        prior_lower: f64,
    ) -> anyhow::Result<(bool, bool)> {
        anyhow::ensure!(
            (0.0..=100.0).contains(&rsi) && prior_lower <= prior_upper,
            "invalid RSI or channel"
        );
        anyhow::ensure!(!close.is_sentinel(), "invalid close");
        let inputs = Inputs {
            close: close.as_decimal(),
            fast: Decimal::try_from(fast)?,
            slow: Decimal::try_from(slow)?,
            rsi,
            upper: Decimal::try_from(prior_upper)?,
            lower: Decimal::try_from(prior_lower)?,
        };
        Ok((self.0.entry.matches(&inputs), self.0.exit.matches(&inputs)))
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::types::price::ERROR_PRICE;
    use rstest::rstest;

    use super::*;

    const RULES: &str = r#"{"entry":{"mode":"all","conditions":["fast_above_slow","close_above_channel",{"rsi_below":70}]},"exit":{"mode":"any","conditions":["close_below_fast",{"rsi_above":80}]}}"#;

    #[rstest]
    #[case("100.01",69.0,(true,false))]
    #[case("100.00",69.0,(false,false))]
    #[case("100.01",70.0,(false,false))]
    #[case("100.01",81.0,(false,true))]
    #[case("98.99",69.0,(false,true))]
    fn rules_match_boundaries(
        #[case] close: &str,
        #[case] rsi: f64,
        #[case] expected: (bool, bool),
    ) {
        let rules = IndicatorRules::from_json(RULES).unwrap();
        assert_eq!(
            rules
                .evaluate(Price::from(close), 99.0, 98.0, rsi, 100.0, 95.0)
                .unwrap(),
            expected
        );
    }

    #[rstest]
    fn rejects_invalid_rules_and_inputs() {
        for value in [
            RULES.replace("70", "101"),
            RULES.replace("fast_above_slow", "execute"),
            RULES.replace("fast_above_slow", "close_above_channel"),
            RULES.replace("entry", "orders"),
            RULES.replace("all", "none"),
            RULES.repeat(60),
        ] {
            assert!(IndicatorRules::from_json(&value).is_err());
        }
        let rules = IndicatorRules::from_json(RULES).unwrap();
        let close = Price::from("99.00");
        assert!(
            rules
                .evaluate(ERROR_PRICE, 99.0, 98.0, 70.0, 100.0, 95.0)
                .is_err()
        );
        assert!(
            rules
                .evaluate(close, f64::NAN, 98.0, 70.0, 100.0, 95.0)
                .is_err()
        );
        assert!(
            rules
                .evaluate(close, 99.0, 98.0, 70.0, 95.0, 100.0)
                .is_err()
        );
        assert!(
            rules
                .evaluate(close, 99.0, 98.0, 101.0, 100.0, 95.0)
                .is_err()
        );
    }
}
