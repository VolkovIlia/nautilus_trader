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

//! Checked translation of native commands into an isolated futures order lane.

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::{OrderSide, OrderType, TimeInForce},
    financial::{
        CashOrderIntent, ExactMoney, FinancialProjection, FuturesOrderIntent, PositionTreatment,
        QuoteConvention, Side, TermsBook, VariationFormula,
    },
    identifiers::{ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TraderId},
};
use rust_decimal::Decimal;

use super::{CancelOrder, SubmitOrder};

/// Explicit owner identity for an isolated simulated futures account.
#[derive(Clone, Debug)]
pub struct FuturesCommandLane {
    pub trader_id: TraderId,
    pub strategy_id: StrategyId,
    pub client_id: Option<ClientId>,
}

impl FuturesCommandLane {
    /// Return the scoped order key used by native mixed and futures reservations.
    ///
    /// # Errors
    /// Returns an error if the identity cannot be encoded within the lane limit.
    pub fn financial_order_id(
        &self,
        instrument: InstrumentId,
        id: ClientOrderId,
    ) -> anyhow::Result<String> {
        let key = serde_json::to_string(&(
            self.trader_id,
            self.strategy_id,
            self.client_id,
            instrument,
            id,
        ))?;
        anyhow::ensure!(key.len() <= 480, "futures order identity too long");
        Ok(key)
    }

    /// Return the scoped position key used by native mixed and futures reservations.
    ///
    /// # Errors
    /// Returns an error if the identity cannot be encoded within the lane limit.
    pub fn financial_position_id(
        &self,
        instrument: InstrumentId,
        position: PositionId,
    ) -> anyhow::Result<String> {
        let position_id = serde_json::to_string(&(
            self.trader_id,
            self.strategy_id,
            self.client_id,
            instrument,
            position,
        ))?;
        anyhow::ensure!(
            position_id.len() <= 480,
            "futures position identity too long"
        );
        Ok(position_id)
    }

    /// Translate a native explicit-position GTD limit instruction. No defaults
    /// are inferred for terms, variation formula or fees.
    /// # Errors
    /// Returns an error if it encounters unsupported instructions, wrong ownership, clocks and
    /// terms.
    pub fn submit_intent(
        &self,
        command: &SubmitOrder,
        book: &TermsBook,
        formula: VariationFormula,
        fee_bound: ExactMoney,
        now: UnixNanos,
    ) -> anyhow::Result<FuturesOrderIntent> {
        self.submit_mixed_intent(
            command,
            None,
            book,
            PositionTreatment::Futures(formula),
            fee_bound,
            now,
        )
    }

    /// Translate a native stock, premium-option or margined-option GTD limit instruction.
    ///
    /// # Errors
    /// Returns an error if it encounters unsupported instructions, wrong ownership, clocks or
    /// terms.
    pub fn submit_cash_intent(
        &self,
        command: &SubmitOrder,
        book: &TermsBook,
        treatment: PositionTreatment,
        fee_bound: ExactMoney,
        now: UnixNanos,
    ) -> anyhow::Result<CashOrderIntent> {
        anyhow::ensure!(
            !matches!(treatment, PositionTreatment::Futures(_)),
            "unexpected futures treatment"
        );
        let order = self.submit_mixed_intent(command, None, book, treatment, fee_bound, now)?;
        Ok(CashOrderIntent {
            id: order.id,
            position_id: order.position_id,
            instrument: order.instrument,
            terms_id: order.terms_id,
            source_sha256: order.source_sha256,
            treatment,
            side: order.side,
            quantity: order.quantity,
            limit: order.limit,
            fee_bound: order.fee_bound,
            at: order.at,
            expires_at: order.expires_at,
        })
    }

    /// Translate a non-bond limit. Reduce-only requires an open cycle. The caller
    /// must still reserve the order against the same projection before admission.
    ///
    /// # Errors
    /// Returns an error if it encounters an incompatible quotation, cycle, owner, or instruction.
    pub fn submit_mixed_intent(
        &self,
        command: &SubmitOrder,
        projection: Option<&FinancialProjection>,
        book: &TermsBook,
        treatment: PositionTreatment,
        fee_bound: ExactMoney,
        now: UnixNanos,
    ) -> anyhow::Result<FuturesOrderIntent> {
        let quote = book
            .resolve(command.instrument_id, now, now)?
            .money
            .quotation;
        let formula = match (treatment, quote) {
            (PositionTreatment::Futures(formula), QuoteConvention::Points { .. }) => formula,
            (
                PositionTreatment::Spot | PositionTreatment::PremiumOption,
                QuoteConvention::CurrencyPerUnit,
            )
            | (
                PositionTreatment::PremiumOption | PositionTreatment::MarginedOption(_),
                QuoteConvention::Points { .. },
            ) => VariationFormula::PriceDifferenceCurrentPointValue,
            _ => anyhow::bail!("invalid order treatment or quotation"),
        };
        let order = self.limit_intent(command, book, formula, fee_bound, now)?;

        if command.order_init.reduce_only {
            let projection = projection.context("reduce-only requires a dated position")?;
            self.validate_reduction(command, projection)?;
            anyhow::ensure!(
                projection
                    .position(&order.position_id)
                    .is_some_and(|p| p.treatment() == treatment),
                "reduce-only position treatment mismatch"
            );
        }
        Ok(order)
    }

    /// Check the exact strategy-owned cycle before a mixed reduce-only reservation.
    ///
    /// # Errors
    /// Returns an error if it encounters missing title, increases, flips or owner mismatches.
    pub fn validate_reduction(
        &self,
        command: &SubmitOrder,
        projection: &FinancialProjection,
    ) -> anyhow::Result<()> {
        let init = &command.order_init;
        let id = command
            .position_id
            .context("missing reduce-only position")?;
        let key = self.financial_position_id(command.instrument_id, id)?;
        let position = projection
            .position(&key)
            .context("missing reduce-only cycle")?;
        let quantity = init.quantity.as_decimal();
        let held = position.quantity();
        anyhow::ensure!(
            init.reduce_only
                && self.trader_id == command.trader_id
                && self.strategy_id == command.strategy_id
                && self.client_id == command.client_id
                && init.trader_id == command.trader_id
                && init.strategy_id == command.strategy_id
                && init.client_order_id == command.client_order_id
                && init.instrument_id == command.instrument_id
                && position.instrument() == command.instrument_id
                && quantity > Decimal::ZERO
                && quantity <= held.abs()
                && match init.order_side {
                    OrderSide::Sell => held > Decimal::ZERO,
                    OrderSide::Buy => held < Decimal::ZERO,
                },
            "reduce-only order does not reduce the identified mixed position"
        );
        Ok(())
    }

    fn limit_intent(
        &self,
        command: &SubmitOrder,
        book: &TermsBook,
        formula: VariationFormula,
        fee_bound: ExactMoney,
        now: UnixNanos,
    ) -> anyhow::Result<FuturesOrderIntent> {
        let init = &command.order_init;
        anyhow::ensure!(
            command.trader_id == self.trader_id
                && command.strategy_id == self.strategy_id
                && command.client_id == self.client_id
                && init.trader_id == command.trader_id
                && init.strategy_id == command.strategy_id
                && init.instrument_id == command.instrument_id
                && init.client_order_id == command.client_order_id,
            "futures command ownership mismatch"
        );
        anyhow::ensure!(
            !now.is_zero()
                && init.ts_event <= init.ts_init
                && init.ts_init <= command.ts_init
                && command.ts_init <= now,
            "invalid futures command clock"
        );
        anyhow::ensure!(
            init.order_type == OrderType::Limit
                && init.time_in_force == TimeInForce::Gtd
                && command.params.is_none()
                && command.exec_algorithm_id.is_none()
                && !init.reconciliation
                && !init.post_only
                && !init.quote_quantity
                && init.activation_price.is_none()
                && init.trigger_price.is_none()
                && init.trigger_type.is_none()
                && init.limit_offset.is_none()
                && init.trailing_offset.is_none()
                && init.trailing_offset_type.is_none()
                && init.display_qty.is_none()
                && init.emulation_trigger.is_none()
                && init.trigger_instrument_id.is_none()
                && init.contingency_type.is_none()
                && init.order_list_id.is_none()
                && init.linked_order_ids.as_ref().is_none_or(Vec::is_empty)
                && init.parent_order_id.is_none()
                && init.exec_algorithm_id.is_none()
                && init.exec_algorithm_params.is_none()
                && init.exec_spawn_id.is_none(),
            "unsupported native futures instructions"
        );
        let expires_at = init.expire_time.context("missing futures expiration")?;
        anyhow::ensure!(now < expires_at, "expired futures instruction");
        let position = command
            .position_id
            .context("explicit futures position cycle required")?;
        let position_id = self.financial_position_id(command.instrument_id, position)?;
        let terms = book.resolve(command.instrument_id, now, now)?;
        anyhow::ensure!(
            terms.money.currency == fee_bound.currency && fee_bound.amount_nanos >= 0,
            "invalid dated limit fee ceiling"
        );
        Ok(FuturesOrderIntent {
            id: self.financial_order_id(command.instrument_id, command.client_order_id)?,
            position_id,
            instrument: command.instrument_id,
            terms_id: terms.id.clone(),
            source_sha256: terms.source_sha256.clone(),
            formula,
            side: match init.order_side {
                OrderSide::Buy => Side::Buy,
                OrderSide::Sell => Side::Sell,
            },
            quantity: init.quantity.as_decimal(),
            limit: init.price.context("missing futures limit")?.as_decimal(),
            fee_bound,
            at: now,
            expires_at,
        })
    }

    /// Translate cancellation without interpreting a broker acknowledgement.
    /// # Errors
    /// Returns an error if it encounters mismatched owner, clock or unsupported cancellation
    /// flags.
    pub fn cancel_key(&self, command: &CancelOrder, now: UnixNanos) -> anyhow::Result<String> {
        anyhow::ensure!(
            !now.is_zero()
                && command.ts_init <= now
                && command.trader_id == self.trader_id
                && command.strategy_id == self.strategy_id
                && command.client_id == self.client_id
                && command.params.is_none(),
            "invalid futures cancellation identity or clock"
        );
        self.financial_order_id(command.instrument_id, command.client_order_id)
    }
}
