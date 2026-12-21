//! Common account and lifecycle checks for read-only derivative prices.

use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{financial::DatedTerms, identifiers::ClientOrderId};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use super::{InstrumentManifest, TBankInstrumentUniverse, VerifiedInstrument};
use crate::{
    accounts::AccountAccess,
    orders::{OrderInstruction, PreparedOrder},
    production_cash::ProductionOrderPreviewRequest,
    tbank::{Environment, TBankClient},
};

pub(super) struct DerivativePrice<'a> {
    pub(super) item: VerifiedInstrument,
    pub(super) order: PreparedOrder,
    pub(super) terms: &'a DatedTerms,
    first: AccountAccess,
}

impl<'a> DerivativePrice<'a> {
    pub(super) async fn prepare(
        client: &TBankClient,
        account: &str,
        provider: &'a TBankInstrumentUniverse,
        manifest: &InstrumentManifest,
        request: &ProductionOrderPreviewRequest,
        units: i64,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        let first = client.account_access(account).await?;
        let item = client.verify_instrument(manifest, &provider.book).await?;
        provider.check_listing(&item)?;
        let at = get_atomic_clock_realtime().get_time_ns();
        item.require_derivative_window(at)?;
        let terms = provider.book.resolve(request.instrument_id, at, at)?;
        let order = PreparedOrder::prepare(
            account,
            UUID4::new(),
            ClientOrderId::from("DERIVATIVE-PRICE"),
            &item,
            terms,
            request.side,
            OrderInstruction::LimitDay,
            Decimal::from(units),
            Some(request.price),
            at,
            max_age_ns,
        )?;
        Ok(Self {
            item,
            order,
            terms,
            first,
        })
    }

    pub(super) async fn confirm(
        self,
        client: &TBankClient,
        provider: &TBankInstrumentUniverse,
        max_age_ns: u64,
    ) -> anyhow::Result<()> {
        let Self {
            first,
            item,
            order,
            terms,
        } = self;
        let manifest = &item.manifest;
        let at = order.prepared_at();
        let last = client.account_access(order.account()).await?;
        let end = last.window.received_at;
        first.window.validate(end, max_age_ns, max_age_ns)?;
        last.window.validate(end, max_age_ns, max_age_ns)?;
        item.require_derivative_window(end)?;
        anyhow::ensure!(
            first.full_access == last.full_access
                && first.opened_at == last.opened_at
                && first.window.received_at <= item.observed_at
                && at <= last.window.started_at
                && manifest
                    .expected_activation
                    .is_some_and(|start| start <= at)
                && manifest.expected_expiry.is_some_and(|expiry| end < expiry)
                && provider.book.resolve(order.instrument(), end, end)?.id == terms.id,
            "account or contract changed during derivative estimate"
        );
        provider.retain_live_details([&item])?;
        Ok(())
    }
}

impl TBankClient {
    pub(crate) async fn derivative_order_price(
        &self,
        order: &PreparedOrder,
        lots: i64,
    ) -> anyhow::Result<Value> {
        anyhow::ensure!(
            (1..=order.lots()).contains(&lots),
            "invalid derivative estimate size"
        );
        let (service, method) = match self.environment() {
            Environment::Sandbox => ("SandboxService", "GetSandboxOrderPrice"),
            Environment::Production => ("OrdersService", "GetOrderPrice"),
        };
        let request = order.request_body()?;
        self.post(
            service,
            method,
            json!({
                "accountId":order.account(), "instrumentId":order.uid(), "price":request["price"],
                "direction":request["direction"], "quantity":lots.to_string(),
            }),
        )
        .await
    }
}
