//! Broker-reported account reconciliation for scoped execution clients.

mod derivative;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
    sync::Arc,
};

use anyhow::Context;
#[cfg(test)]
pub(crate) use derivative::tests::{check_local_contract_replay, contract_replay_snapshot};
use nautilus_common::clients::ClientConnectionIssue;
use nautilus_core::{Params, UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::{AccountType, OrderSide},
    events::AccountState,
    financial::{
        DatedTerms, PostedOptionCash, PostedVariationMargin, QuantityUnit, ReportedBondValuation,
        TermsBook,
    },
    identifiers::{AccountId, InstrumentId, VenueOrderId},
    reports::{
        ExecutionFillFact, FillCommission, FillReport, OrderStatusReport,
        mass_status::OptionDelivery,
    },
    types::{AccountBalance, Currency, Money},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::{
    accounts::{AccountObservation, FuturesMarginObservation},
    execution::SandboxOrderClient,
    execution_client::TBankSandboxExecutionConfig,
    lifecycle::{self, ACCOUNT_EVIDENCE},
    order_journal::OrderJournal,
    orders::{BrokerOrderObservation, BrokerOrderStatus, OrderInstruction, PreparedOrder},
    provider::{InstrumentFamily, InstrumentManifest, VerifiedInstrument},
    reports::{self, SandboxSettlement},
    tbank::TBankClient,
};

struct ClassOperations {
    rows: BTreeMap<String, Value>,
    fees: HashMap<String, String>,
}

impl ClassOperations {
    fn new(account: &str, rows: Vec<Value>) -> anyhow::Result<Self> {
        let mut operations = BTreeMap::new();
        let mut fees = HashMap::new();

        for row in rows {
            let id = row
                .get("id")
                .and_then(Value::as_str)
                .context("missing broker operation ID")?;
            anyhow::ensure!(
                !id.is_empty() && row["brokerAccountId"] == account,
                "operation account mismatch"
            );

            if row["type"] == "OPERATION_TYPE_BROKER_FEE" {
                let parent = row["parentOperationId"]
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .context("missing class fee parent")?;
                anyhow::ensure!(
                    fees.insert(parent.to_owned(), id.to_owned()).is_none(),
                    "duplicate class fee debit"
                );
            }
            anyhow::ensure!(
                operations.insert(id.to_owned(), row).is_none(),
                "duplicate account operation"
            );
        }
        Ok(Self {
            rows: operations,
            fees,
        })
    }

    // A changed fee, trade or clearing identity can leave the same net
    // positions and balance. Compare both reads independently of pagination.
    fn verify_derivative_operations(self, rows: Vec<Value>) -> anyhow::Result<()> {
        anyhow::ensure!(
            crate::accounts::contract_operations(self.rows.into_values())?
                == crate::accounts::contract_operations(rows)?,
            "derivative operations changed during sandbox recovery"
        );
        Ok(())
    }

    fn delivery_prefix(
        &self,
        baseline: &crate::history_recovery::ReconciledSpotHistory,
        matched: &mut HashSet<String>,
    ) -> anyhow::Result<Vec<Value>> {
        let mut rows = Vec::new();
        for (id, row) in &self.rows {
            if lifecycle::timestamp(&row["date"])? <= baseline.as_of {
                anyhow::ensure!(matched.insert(id.clone()), "duplicate delivery operation");
                rows.push(row.clone());
            }
        }
        Ok(rows)
    }

    fn proof(
        &self,
        verified: &VerifiedInstrument,
        book: &TermsBook,
        order: &PreparedOrder,
        observation: &BrokerOrderObservation,
        through: UnixNanos,
    ) -> anyhow::Result<reports::SandboxSettlementEvidence> {
        let id = &observation.venue_order_id;
        let operation = self
            .rows
            .get(id)
            .context(ClientConnectionIssue::MissingExecutionOperation)?;
        let debit = self.fees.get(id).and_then(|fee| self.rows.get(fee));
        crate::reconciliation::verify_operation_window(
            order.prepared_at(),
            through,
            operation,
            debit,
        )?;
        let terms = book.resolve(order.instrument(), order.prepared_at(), order.prepared_at())?;
        reports::check_listing_and_debit(verified, operation, debit)?;
        reports::SandboxSettlementEvidence::new(verified, terms, operation.clone(), debit)
    }
}

struct SettlementQuery<'a> {
    journal: OrderJournal,
    instruments: &'a [VerifiedInstrument],
    book: TermsBook,
}

impl<'a> SettlementQuery<'a> {
    fn open(
        path: &Path,
        account: &str,
        instruments: &'a [VerifiedInstrument],
        terms: Vec<DatedTerms>,
    ) -> anyhow::Result<Self> {
        let verified = ClassScope::validate_sandbox_scope(instruments)?;
        anyhow::ensure!(
            matches!(
                verified.manifest.family,
                InstrumentFamily::Bond
                    | InstrumentFamily::Future
                    | InstrumentFamily::Option
                    | InstrumentFamily::Currency
            ),
            "unsupported sandbox settlement family"
        );
        let journal = OrderJournal::read_terminal_sandbox(path, account)?;

        for request in journal.requests() {
            let order = journal.order(request).context("missing sandbox order")?;
            let verified = instruments
                .iter()
                .find(|item| item.manifest.mapping.instrument == order.instrument())
                .context("sandbox journal outside instrument scope")?;
            anyhow::ensure!(
                order.matches_listing(verified)
                    && order.price_precision() == verified.manifest.mapping.price_precision
                    && order.size_precision() == verified.manifest.mapping.size_precision
                    && order.terms_id() == verified.terms_id,
                "sandbox journal outside instrument scope"
            );
        }
        Ok(Self {
            journal,
            instruments,
            book: TermsBook::new(terms)?,
        })
    }

    fn fills(self, rows: Vec<Value>, through: UnixNanos) -> anyhow::Result<Vec<FillReport>> {
        let Self {
            journal,
            instruments,
            book,
        } = self;
        let operations = ClassOperations::new(journal.account(), rows)?;
        let mut settlements = Vec::new();

        for request in journal.requests() {
            let observation = journal
                .latest(request)
                .context("missing terminal sandbox observation")?;
            if observation.lots_executed > 0 {
                let order = journal.order(request).context("missing sandbox order")?;
                let verified = instruments
                    .iter()
                    .find(|item| item.manifest.mapping.instrument == order.instrument())
                    .context("sandbox journal outside instrument scope")?;
                let proof = operations.proof(verified, &book, order, observation, through)?;
                settlements.push((request, proof));
            }
        }
        let mut fills = journal.replay_settlements(settlements)?;
        // An order observation can predate the operation supplying its trade IDs.
        // Only this completed query makes the combined evidence available.
        let verified_at = clock();

        for fill in &mut fills {
            anyhow::ensure!(
                fill.ts_event <= verified_at && fill.ts_init <= verified_at,
                "sandbox execution evidence is ahead of the query clock"
            );
            fill.ts_init = verified_at;
        }
        Ok(fills)
    }
}

impl TBankSandboxExecutionConfig {
    fn settlement_query(&self) -> anyhow::Result<SettlementQuery<'_>> {
        let config = &self.reconciliation;
        SettlementQuery::open(
            &config.journal_path,
            &config.broker_account,
            &config.instruments,
            self.terms.clone(),
        )
    }

    /// Replay a sandbox bond, currency, future or option from its original publication.
    ///
    /// Supply the exact instrument object bytes covered by the dated terms digest.
    /// No credentials, current listing or network connection are required.
    ///
    /// # Errors
    /// Returns an error if evidence conflicts, orders are pending or the journal is locked.
    pub fn replay_archived_fills(
        broker_account: &str,
        journal_path: &Path,
        manifest: &InstrumentManifest,
        terms: Vec<DatedTerms>,
        instrument_bytes: &[u8],
        operations: Vec<Value>,
    ) -> anyhow::Result<Vec<FillReport>> {
        anyhow::ensure!(
            operations.len() <= 10_000,
            "sandbox operation archive exceeds query budget"
        );
        let verified = manifest.retained_settlement_reference(&terms, instrument_bytes)?;
        SettlementQuery::open(
            journal_path,
            broker_account,
            std::slice::from_ref(&verified),
            terms,
        )?
        .fills(operations, clock())
    }

    /// Replay terminal sandbox fills against trusted archived operation items.
    /// The unlocked journal is read without modification. This is scoped to retained orders.
    ///
    /// # Errors
    /// Returns an error if evidence is inconsistent, incomplete or outside the instrument scope.
    pub fn replay_settled_fills(&self, operations: Vec<Value>) -> anyhow::Result<Vec<FillReport>> {
        anyhow::ensure!(
            operations.len() <= 10_000,
            "sandbox operation archive exceeds query budget"
        );
        self.settlement_query()?.fills(operations, clock())
    }

    /// Refresh terminal sandbox fills from broker operations without changing the journal.
    /// Requires an unlocked journal with an established opening snapshot.
    ///
    /// # Errors
    /// Returns an error if history is unavailable, evidence conflicts or orders remain unresolved.
    pub async fn refresh_settled_fills(&self) -> anyhow::Result<Vec<FillReport>> {
        let query = self.settlement_query()?;
        let opened_at = query
            .journal
            .rest_spot_baseline()
            .context("missing sandbox opening snapshot")?
            .opened_at;
        let config = &self.reconciliation;
        let client = TBankClient::new(
            crate::tbank::Environment::Sandbox,
            config.token.clone(),
            config.timeout_secs,
        )?;
        let through = clock();
        let rows = crate::reconciliation::account_operations(
            &client,
            query.journal.account(),
            opened_at,
            through,
            config.max_operation_pages,
        )
        .await?;
        query.fills(rows, through)
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ClassRefresh {
    Full,
    Current,
}

impl ClassRefresh {
    // The active inventory is independently checked on both sides of the
    // cut. Only a dated cancellation without any economic effect is final
    // enough to reuse between full broker reads.
    fn needs_read(self, latest: Option<&BrokerOrderObservation>) -> bool {
        matches!(self, Self::Full)
            || !latest.is_some_and(|obs| {
                obs.status == BrokerOrderStatus::Cancelled
                    && obs.order_date.is_some()
                    && obs.lots_executed == 0
                    && obs.stages.is_empty()
                    && obs
                        .actual_commission
                        .is_none_or(|fee| fee.amount_nanos == 0)
            })
    }
}

pub(crate) struct SandboxRiskCut {
    pub before: AccountObservation,
    pub after: AccountObservation,
    pub deposits: Vec<crate::history_recovery::CashTransferPosting>,
}

pub(crate) struct ClassCut {
    pub sandbox_contracts: Option<HashMap<InstrumentId, Decimal>>,
    pub sandbox_risk: Option<Box<SandboxRiskCut>>,
    pub production_inventory: Option<Box<AccountObservation>>,
    pub opening: Vec<ExecutionFillFact>,
    pub opening_at: UnixNanos,
    pub local_units: Decimal,
    pub orders: Vec<OrderStatusReport>,
    pub facts: Vec<ExecutionFillFact>,
    pub units: Decimal,
    pub balances: Vec<AccountBalance>,
    pub started_at: UnixNanos,
    pub at: UnixNanos,
    pub deliveries: BTreeMap<InstrumentId, OptionDelivery>,
    evidence: BTreeMap<String, Value>,
    bond: Option<Value>,
    futures_margin: Option<FuturesMarginObservation>,
    posted_margin: Option<PostedVariationMargin>,
    option_cash: Option<PostedOptionCash>,
    opening_info: Option<Params>,
}

impl ClassCut {
    pub(crate) fn answers_query(
        &self,
        requested_at: Option<UnixNanos>,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<bool> {
        self.require_fresh(now, max_age_ns)?;
        Ok(requested_at.is_some_and(|at| at <= self.started_at))
    }

    pub(crate) fn require_fresh(&self, now: UnixNanos, max_age_ns: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.started_at <= self.at
                && self.at <= now
                && now.as_u64() - self.started_at.as_u64() <= max_age_ns,
            "invalid or stale lifecycle cut"
        );
        Ok(())
    }

    pub(crate) fn account_state(&self, account: AccountId, scope: &ClassScope) -> AccountState {
        let mut info = Vec::new();
        // An empty reconciled ledger is distinct from an inventory-only snapshot.
        if !self.evidence.is_empty()
            || (scope.account_type() == AccountType::Margin
                && account.get_issuer().as_str() == "TBANK_SANDBOX")
        {
            info.push((ACCOUNT_EVIDENCE.to_owned(), json!(self.evidence)));
        }

        if let Some(statement) = &self.posted_margin {
            info.push((
                PostedVariationMargin::KEY.to_owned(),
                statement.encode(account, Currency::RUB(), self.at),
            ));
        }

        if let Some(statement) = &self.option_cash {
            info.push((
                PostedOptionCash::KEY.to_owned(),
                statement.encode(account, Currency::RUB(), self.at),
            ));
        }

        if let Some(bond) = &self.bond {
            info.push((ReportedBondValuation::KEY.to_owned(), bond.clone()));
        }

        if let Some(margin) = &self.futures_margin {
            info.push(margin.account_info());
        }
        AccountState::new(
            account,
            scope.account_type(),
            self.balances.clone(),
            vec![],
            true,
            UUID4::new(),
            self.at,
            self.at,
            scope.base_currency(),
        )
        .with_info(
            self.opening_info
                .clone()
                .or_else(|| (!info.is_empty()).then(|| Params::new(info.into_iter().collect()))),
        )
    }

    pub(crate) fn verify_evidence(&self, retained: &AccountState) -> anyhow::Result<()> {
        let Some(prior) = retained
            .info
            .as_ref()
            .and_then(|info| info.get(ACCOUNT_EVIDENCE))
        else {
            return Ok(());
        };
        let prior = prior
            .as_object()
            .context("invalid retained T-Bank lifecycle evidence")?;
        anyhow::ensure!(
            prior
                .iter()
                .all(|(id, evidence)| self.evidence.get(id) == Some(evidence)),
            "retained T-Bank lifecycle operation changed or disappeared"
        );
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ClassScope {
    pub max_short_lots: Option<i64>,
    pub verified: VerifiedInstrument,
    pub listings: Arc<[VerifiedInstrument]>,
    pub book: Arc<TermsBook>,
    pub asset_wallet: Option<Currency>,
    pub max_age_ns: u64,
    pub max_pages: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum ClassReservation {
    #[default]
    None,
    Buy {
        minimum_nanos: i128,
    },
    Short {
        remaining_lots: i64,
        per_lot: Decimal,
    },
    Cover {
        units: i64,
    },
    Sell {
        units: i64,
    },
    Deliver {
        asset: Currency,
        amount_nanos: i128,
        commission_nanos: i128,
    },
}

impl ClassReservation {
    fn confirm_priced_block(&mut self, locked: i128, priced: i128) -> anyhow::Result<()> {
        let Self::Buy { minimum_nanos } = self else {
            anyhow::bail!("expected an opening purchase");
        };
        anyhow::ensure!(
            locked > 0 && locked == priced && locked < *minimum_nanos,
            "derivative order prices disagree with blocked cash"
        );
        *minimum_nanos = priced;
        Ok(())
    }

    fn combine(self, other: Self) -> anyhow::Result<Self> {
        match (self, other) {
            (Self::None, next) => Ok(next),
            (Self::Buy { minimum_nanos: a }, Self::Buy { minimum_nanos: b }) => Ok(Self::Buy {
                minimum_nanos: a
                    .checked_add(b)
                    .context("class cash reservation overflow")?,
            }),
            (
                Self::Short {
                    remaining_lots: a,
                    per_lot,
                },
                Self::Short {
                    remaining_lots: b,
                    per_lot: other,
                },
            ) if per_lot == other => Ok(Self::Short {
                remaining_lots: a.checked_add(b).context("short reservation overflow")?,
                per_lot,
            }),
            (Self::Cover { units: a }, Self::Cover { units: b }) => Ok(Self::Cover {
                units: a.checked_add(b).context("short cover overflow")?,
            }),
            (Self::Sell { units: a }, Self::Sell { units: b }) => Ok(Self::Sell {
                units: a
                    .checked_add(b)
                    .context("class title reservation overflow")?,
            }),
            (
                Self::Deliver {
                    asset,
                    amount_nanos: a,
                    commission_nanos: left_fee,
                },
                Self::Deliver {
                    asset: other,
                    amount_nanos: b,
                    commission_nanos: right_fee,
                },
            ) if asset == other => Ok(Self::Deliver {
                asset,
                amount_nanos: a
                    .checked_add(b)
                    .context("class delivery reservation overflow")?,
                commission_nanos: left_fee
                    .checked_add(right_fee)
                    .context("delivery commission overflow")?,
            }),
            _ => anyhow::bail!("incompatible class reservations"),
        }
    }
}

// A single-instrument scope retains the original reservation rules. In a
// delivery portfolio only sales can lock several distinct asset wallets.
#[derive(Debug, Default)]
pub(crate) struct WorkingReservations {
    pub single: ClassReservation,
    pub sales: HashMap<Currency, ClassReservation>,
    purchases: Vec<(Currency, i128)>,
}

impl From<ClassReservation> for WorkingReservations {
    fn from(single: ClassReservation) -> Self {
        Self {
            single,
            ..Self::default()
        }
    }
}

// T-Bank sandbox blocks 0.05% of each outstanding delivery limit.
fn delivery_commission(principal: i128) -> anyhow::Result<i128> {
    anyhow::ensure!(
        principal > 0 && principal % 2000 == 0,
        "inexact delivery commission"
    );
    Ok(principal / 2000)
}

impl WorkingReservations {
    // When sales share a RUB block with purchases, prove the exact cost of
    // every buy before attributing the remainder to sale commissions.
    pub(crate) fn purchase_block(&self) -> anyhow::Result<i128> {
        self.purchases
            .iter()
            .try_fold(0_i128, |total, &(_, principal)| {
                let fee = delivery_commission(principal)?;
                total
                    .checked_add(principal)
                    .and_then(|sum| sum.checked_add(fee))
                    .context("delivery purchase overflow")
            })
    }

    fn add(&mut self, next: ClassReservation, wallet: Option<Currency>) -> anyhow::Result<()> {
        let Some(currency) = wallet else {
            self.single = self.single.combine(next)?;
            return Ok(());
        };

        match next {
            ClassReservation::Deliver { asset, .. } => {
                anyhow::ensure!(
                    asset == currency && self.purchases.iter().all(|(wallet, _)| *wallet != asset),
                    "conflicting delivery sale"
                );
                let prior = self.sales.entry(asset).or_default();
                *prior = prior.combine(next)?;
            }
            ClassReservation::Buy { minimum_nanos } => {
                anyhow::ensure!(
                    !self.sales.contains_key(&currency),
                    "conflicting delivery purchase"
                );
                self.single = self.single.combine(next)?;
                self.purchases.push((currency, minimum_nanos));
            }
            _ => anyhow::bail!("unexpected delivery reservation"),
        }
        Ok(())
    }
}

impl ClassScope {
    pub(crate) fn validate_sandbox_scope(
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<&VerifiedInstrument> {
        if instruments.len() > 1
            && instruments.iter().all(|item| {
                matches!(
                    item.manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                )
            })
        {
            let first = &instruments[0];
            crate::execution_client::reconciliation_ids(
                instruments.iter().map(|item| &item.manifest),
            )?;
            anyhow::ensure!(
                instruments
                    .iter()
                    .all(|item| item.manifest.mapping.instrument.venue
                        == first.manifest.mapping.instrument.venue),
                "derivative inventory crosses venues"
            );
            return Ok(first);
        }
        Self::validate_instruments(instruments)
    }

    pub(crate) fn multiple_contracts(&self) -> bool {
        self.is_derivative() && !self.listings.is_empty()
    }

    // With working orders the reconciliation sweep checks the full request
    // set on both sides of the inventory reads. Other callers require quiet.
    pub(crate) async fn sandbox_inventory(
        &self,
        client: &TBankClient,
        account: &str,
        reservations: &WorkingReservations,
    ) -> anyhow::Result<AccountObservation> {
        if self.multiple_contracts() {
            anyhow::ensure!(
                client.environment() == crate::tbank::Environment::Sandbox,
                "expected sandbox inventory"
            );

            if matches!(reservations.single, ClassReservation::Buy { .. }) {
                client.account_no_stops(account).await?;
                return client
                    .class_observation(account, self.instruments(), reservations)
                    .await;
            }
            client.require_quiet_derivative_account(account).await?;
            client
                .account_observation(account, self.instruments())
                .await
        } else {
            client
                .class_observation(account, self.instruments(), reservations)
                .await
        }
    }

    pub(crate) fn validate_instruments(
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<&VerifiedInstrument> {
        let first = instruments
            .first()
            .context("missing verified sandbox instrument")?;

        if instruments.len() > 1 {
            crate::execution_client::reconciliation_ids(
                instruments.iter().map(|item| &item.manifest),
            )?;
            let mut assets = HashSet::new();

            for item in instruments {
                anyhow::ensure!(
                    item.manifest.mapping.instrument.venue
                        == first.manifest.mapping.instrument.venue
                        && assets.insert(crate::accounts::delivery_asset(item)?),
                    "ambiguous sandbox delivery scope"
                );
            }
        }
        Ok(first)
    }

    pub(crate) fn instrument(&self) -> InstrumentId {
        self.verified.manifest.mapping.instrument
    }

    pub(crate) fn instruments(&self) -> &[VerifiedInstrument] {
        if self.listings.is_empty() {
            std::slice::from_ref(&self.verified)
        } else {
            &self.listings
        }
    }

    pub(crate) fn listing(&self, id: InstrumentId) -> anyhow::Result<&VerifiedInstrument> {
        self.instruments()
            .iter()
            .find(|item| item.manifest.mapping.instrument == id)
            .context("instrument outside sandbox execution scope")
    }

    pub(crate) fn select(&self, id: InstrumentId) -> anyhow::Result<Self> {
        let mut selected = self.clone();

        if self.instrument() != id {
            let index = self
                .listings
                .iter()
                .position(|row| row.manifest.mapping.instrument == id)
                .context("instrument outside sandbox execution scope")?;
            // Refresh uses the selected listing first and then its peers.
            // Keep the original account scope unchanged for other commands.
            let listings = Arc::make_mut(&mut selected.listings);
            listings.swap(0, index);
            selected.verified = listings[0].clone();
            if !self.multiple_contracts() {
                selected.asset_wallet = Some(crate::accounts::delivery_asset(&selected.verified)?);
            }
        }
        Ok(selected)
    }

    pub(crate) fn account_type(&self) -> AccountType {
        if self
            .instruments()
            .iter()
            .any(|item| item.manifest.family == InstrumentFamily::Future)
        {
            AccountType::Margin
        } else {
            AccountType::Cash
        }
    }

    pub(crate) fn base_currency(&self) -> Option<Currency> {
        self.asset_wallet.is_none().then_some(Currency::RUB())
    }

    fn reservation(
        &self,
        order: &PreparedOrder,
        executed: i64,
        margin: Option<Decimal>,
    ) -> anyhow::Result<ClassReservation> {
        let mapping = &self.verified.manifest.mapping;
        let terms =
            self.book
                .resolve(self.instrument(), order.prepared_at(), order.prepared_at())?;
        anyhow::ensure!(
            order.instruction() == OrderInstruction::LimitDay
                && order.matches_listing(&self.verified)
                && order.native_units(1)? == i64::from(mapping.lot_size)
                && order.terms_id() == terms.id
                && self.verified.terms_id == terms.id,
            "working class limit differs from retained instrument terms"
        );
        anyhow::ensure!(
            (0..order.lots()).contains(&executed)
                && (executed == 0
                    || self.verified.manifest.family != InstrumentFamily::Future
                    || order.has_futures_tick()),
            "invalid working class execution quantity"
        );
        let remaining = order.lots() - executed;
        let units = order.native_units(remaining)?;
        let size = Decimal::from(units);

        if order.short_strategy.is_some() {
            anyhow::ensure!(
                self.verified.manifest.family == InstrumentFamily::Future
                    && self.asset_wallet.is_none(),
                "unexpected short reservation"
            );
            order.verify_futures_tick(terms)?;
            return if order.opens_short() {
                Ok(ClassReservation::Short {
                    remaining_lots: remaining,
                    per_lot: margin
                        .filter(|v| *v > Decimal::ZERO)
                        .context("missing short futures collateral")?,
                })
            } else {
                Ok(ClassReservation::Cover { units })
            };
        }

        if order.side() == OrderSide::Sell {
            return match self.asset_wallet {
                Some(asset) => {
                    let price = order
                        .native_price()
                        .context("missing delivery sale price")?;
                    let principal = terms
                        .money
                        .consideration(price, size, QuantityUnit::Native)?
                        .amount_nanos;
                    Ok(ClassReservation::Deliver {
                        asset,
                        amount_nanos: i128::from(units) * 1_000_000_000,
                        commission_nanos: delivery_commission(principal)?,
                    })
                }
                None => Ok(ClassReservation::Sell { units }),
            };
        }
        let price = order.native_price().context("missing class limit")?;
        let minimum_nanos = match self.verified.manifest.family {
            InstrumentFamily::Future => {
                // Multi-contract recovery independently verifies the filled
                // guarantee. Only the remainder needs an order reserve.
                let lots = if self.multiple_contracts() {
                    remaining
                } else {
                    order.lots()
                };
                let amount = margin
                    .context("missing futures collateral")?
                    .checked_mul(Decimal::from(lots))
                    .context("futures collateral overflow")?;
                let mut nanos = amount;
                nanos.rescale(9);
                anyhow::ensure!(
                    nanos.scale() == 9 && nanos == amount,
                    "inexact futures collateral"
                );
                nanos.mantissa()
            }
            InstrumentFamily::Bond => {
                let accrued = self.verified.bond_accrued()?;
                anyhow::ensure!(accrued >= Decimal::ZERO, "invalid bond accrued interest");
                terms
                    .money
                    .bond_consideration(price, size, QuantityUnit::Native, accrued)?
                    .dirty()?
                    .amount_nanos
            }
            _ => {
                terms
                    .money
                    .consideration(price, size, QuantityUnit::Native)?
                    .amount_nanos
            }
        };
        anyhow::ensure!(minimum_nanos > 0, "invalid class limit reservation");
        Ok(ClassReservation::Buy { minimum_nanos })
    }

    pub(crate) fn working_intent<'a>(
        journal: &'a OrderJournal,
        active: &HashSet<String>,
    ) -> anyhow::Result<&'a PreparedOrder> {
        let pending = journal.pending();
        let [id] = pending.as_slice() else {
            anyhow::bail!("active sandbox class order requires exactly one retained intent");
        };
        anyhow::ensure!(
            active.len() == 1 && active.contains(&id.to_string()),
            "unexpected active class order"
        );
        journal.order(*id).context("missing class intent")
    }

    // Pending requests absent from GetOrders may have closed while offline.
    // The full order pass below must confirm each such terminal observation.
    fn working_requests(
        journal: &OrderJournal,
        active: &HashSet<String>,
    ) -> anyhow::Result<Vec<UUID4>> {
        let requests: Vec<_> = journal
            .pending()
            .into_iter()
            .filter(|id| active.contains(&id.to_string()))
            .collect();
        anyhow::ensure!(
            requests.len() == active.len(),
            "unrecognized active class order"
        );
        Ok(requests)
    }

    async fn active_inventory(
        &self,
        client: &TBankClient,
        owner: &SandboxOrderClient,
    ) -> anyhow::Result<(HashSet<String>, Vec<crate::orders::BrokerOrderObservation>)> {
        if !self.is_derivative() {
            return Ok((owner.active_requests().await?, Vec::new()));
        }
        let rows =
            crate::reconciliation::active_derivative_orders(client, owner.journal(), &self.book)
                .await?;
        let ids = rows.iter().map(|row| row.request_id.to_string()).collect();
        Ok((ids, rows))
    }

    // Each reconciliation pass prices all remaining lots of one contract
    // against the same broker reference. Never reuse it across observations.
    async fn purchase_margin(
        client: &TBankClient,
        item: &VerifiedInstrument,
        margins: &mut HashMap<InstrumentId, Decimal>,
    ) -> anyhow::Result<Decimal> {
        let id = item.manifest.mapping.instrument;
        if let Some(value) = margins.get(&id) {
            return Ok(*value);
        }
        let value = crate::live_instruments::futures_margin(client, item)
            .await?
            .0;
        margins.insert(id, value);
        Ok(value)
    }

    async fn working_reservation(
        &self,
        client: &TBankClient,
        owner: &mut SandboxOrderClient,
        active: &HashSet<String>,
    ) -> anyhow::Result<(
        WorkingReservations,
        HashMap<UUID4, crate::orders::BrokerOrderObservation>,
    )> {
        let requests = Self::working_requests(owner.journal(), active)?;
        let mut observed = HashMap::new();
        let mut reservation = WorkingReservations::default();
        let mut current = self.clone();
        let mut margin = None;

        let mut purchase_margins = HashMap::new();

        for initial in owner.recover_sandbox_orders(&requests).await? {
            let request = initial.request_id;
            let order = owner
                .journal()
                .order(request)
                .context("missing working intent")?;
            anyhow::ensure!(
                !initial.status.is_terminal(),
                "working class order closed during reservation"
            );

            if self.multiple_contracts() {
                owner.journal().verify_class_reservation(request)?;
                let selected = self.select(order.instrument())?;
                anyhow::ensure!(
                    order.side() == OrderSide::Buy
                        && order.short_strategy.is_none()
                        && matches!(
                            (initial.status, initial.lots_executed),
                            (BrokerOrderStatus::New, 0) | (BrokerOrderStatus::Partial, 1..)
                        ),
                    "expected a working derivative opening purchase"
                );
                let per_lot = if selected.verified.manifest.family == InstrumentFamily::Future {
                    Some(
                        Self::purchase_margin(client, &selected.verified, &mut purchase_margins)
                            .await?,
                    )
                } else {
                    None
                };
                reservation.add(
                    selected.reservation(order, initial.lots_executed, per_lot)?,
                    None,
                )?;
                observed.insert(request, initial);
                continue;
            }

            if observed.is_empty() && order.opens_short() {
                margin = Some(
                    crate::live_instruments::futures_margin(client, &self.verified)
                        .await?
                        .1,
                );
            } else if observed.is_empty() && order.side() == OrderSide::Buy && !order.covers_short()
            {
                match self.verified.manifest.family {
                    InstrumentFamily::Bond => {
                        current.verified = self.verified.refreshed(client, &self.book).await?;
                    }
                    InstrumentFamily::Future => {
                        margin = Some(
                            crate::live_instruments::futures_margin(client, &self.verified)
                                .await?
                                .0,
                        );
                    }
                    _ => {}
                }
            }

            let wallet = if self.listings.is_empty() {
                None
            } else {
                current = self.select(order.instrument())?;
                Some(current.asset_wallet.context("missing delivery wallet")?)
            };
            reservation.add(
                current.reservation(order, initial.lots_executed, margin)?,
                wallet,
            )?;
            observed.insert(request, initial);
        }
        Ok((reservation, observed))
    }

    async fn purchase_cost(
        client: &TBankClient,
        order: &PreparedOrder,
        remaining: i64,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
        purchase_margins: &mut HashMap<InstrumentId, Decimal>,
    ) -> anyhow::Result<(Money, Money)> {
        Ok(match item.manifest.family {
            InstrumentFamily::Future => {
                let reference = Self::purchase_margin(client, item, purchase_margins).await?;
                let quote = client
                    .estimate_futures_margin(order, remaining, terms, reference)
                    .await?;
                (quote.order_margin, quote.commission)
            }
            InstrumentFamily::Option => {
                let quote = client
                    .estimate_option_premium(order, remaining, item, terms)
                    .await?;
                (quote.broker_premium, quote.commission)
            }
            _ => anyhow::bail!("unexpected non-derivative reservation"),
        })
    }

    // A sandbox account can reserve price-specific margin below
    // GetFuturesMargin. Only accept that split when every remaining lot
    // independently prices to the exact block, including commissions.
    async fn confirm_order_block(
        &self,
        client: &TBankClient,
        journal: &OrderJournal,
        working: &HashMap<UUID4, crate::orders::BrokerOrderObservation>,
        inventory: &AccountObservation,
        reservation: &mut ClassReservation,
    ) -> anyhow::Result<()> {
        let ClassReservation::Buy { minimum_nanos } = reservation else {
            return Ok(());
        };
        let [block] = inventory.blocked_money.as_slice() else {
            return Ok(());
        };

        if !self.is_derivative() {
            return Ok(());
        }
        let orders = inventory.derivative_order_block()?;
        // A single-contract account can report the entire block as guarantee.
        let reserved = if orders == 0 && !self.multiple_contracts() {
            block.amount_nanos
        } else {
            orders
        };

        if reserved >= *minimum_nanos {
            return Ok(());
        }
        anyhow::ensure!(
            client.environment() == crate::tbank::Environment::Sandbox && orders > 0,
            "unverified derivative order wallet"
        );
        let mut priced = 0_i128;
        let mut future = false;

        let mut purchase_margins = HashMap::new();

        for (&request, observation) in working {
            let order = journal.order(request).context("missing working contract")?;
            anyhow::ensure!(
                matches!(
                    (observation.status, observation.lots_executed),
                    (BrokerOrderStatus::New, 0) | (BrokerOrderStatus::Partial, 1..)
                ) && observation.lots_executed < order.lots()
                    && order.side() == OrderSide::Buy
                    && order.short_strategy.is_none()
                    && order.instruction() == OrderInstruction::LimitDay,
                "unexpected working derivative order"
            );
            let remaining = order.lots() - observation.lots_executed;
            let item = self.listing(order.instrument())?;
            let at = order.prepared_at();
            let terms = self.book.resolve(order.instrument(), at, at)?;
            future |= item.manifest.family == InstrumentFamily::Future;
            let (amount, fee) =
                Self::purchase_cost(client, order, remaining, item, terms, &mut purchase_margins)
                    .await?;
            let fee = crate::execution::money_nanos(fee)?;
            priced = priced
                .checked_add(crate::execution::money_nanos(amount)?)
                .and_then(|total| total.checked_add(fee))
                .context("derivative order block overflow")?;
        }
        anyhow::ensure!(future, "expected working futures collateral");
        reservation.confirm_priced_block(orders, priced)
    }

    // The opening ledger and wallets must come from the same broker sweep.
    // In production the delivery route currently has no local order history.
    fn delivery_opening_cut(
        &self,
        account: AccountId,
        baseline: &crate::history_recovery::ReconciledSpotHistory,
        started_at: UnixNanos,
        inventory: &AccountObservation,
    ) -> anyhow::Result<ClassCut> {
        let instruments = self.instruments();
        let environment = if baseline.transfers.is_some() {
            crate::tbank::Environment::Production
        } else {
            crate::tbank::Environment::Sandbox
        };
        let (balances, positions) = inventory.delivery_snapshot(account, instruments)?;
        anyhow::ensure!(
            environment.account_id(&baseline.account)? == account
                && inventory.account == baseline.account
                && balances.iter().all(|row| row.locked.as_decimal().is_zero())
                && balances[0].total.as_decimal()
                    == Decimal::try_from_i128_with_scale(baseline.cash_nanos, 9)?
                && positions.len() == instruments.len()
                && positions.iter().all(|row| baseline
                    .positions
                    .get(&row.instrument_id)
                    .copied()
                    .unwrap_or_default()
                    == row.signed_decimal_qty)
                && baseline
                    .positions
                    .keys()
                    .all(|id| self.listing(*id).is_ok()),
            "delivery opening history differs from broker wallets"
        );
        let at = inventory.portfolio_window.received_at;
        anyhow::ensure!(
            started_at <= at && baseline.as_of <= at,
            "invalid delivery opening observation"
        );
        Ok(ClassCut {
            sandbox_contracts: None,
            sandbox_risk: None,
            production_inventory: None,
            opening: baseline.opening_execution_facts(account, instruments)?,
            opening_at: baseline.as_of,
            local_units: Decimal::ZERO,
            orders: Vec::new(),
            facts: Vec::new(),
            units: baseline
                .positions
                .get(&self.instrument())
                .copied()
                .unwrap_or_default(),
            balances,
            started_at,
            at,
            deliveries: BTreeMap::new(),
            evidence: BTreeMap::new(),
            bond: None,
            posted_margin: None,
            option_cash: None,
            opening_info: None,
            futures_margin: None,
        })
    }

    pub(crate) async fn reconcile(
        &self,
        client: &TBankClient,
        owner: &mut SandboxOrderClient,
        account: AccountId,
        refresh: ClassRefresh,
    ) -> anyhow::Result<ClassCut> {
        owner.journal().require_consistent_executions()?;
        anyhow::ensure!(
            client.environment() == owner.environment() && owner.account_id()? == account,
            "class account or environment mismatch"
        );

        if owner.environment() == crate::tbank::Environment::Production && self.is_derivative() {
            if !owner.journal().requests().is_empty() {
                return tokio::time::timeout(
                    std::time::Duration::from_nanos(self.max_age_ns),
                    Box::pin(self.local_contract_cut(client, owner, account)),
                )
                .await
                .context("production contract recovery timed out")?;
            }
            self.check_derivative_journal(owner.journal())?;
            let (mut cut, update) = self
                .production_derivative_cut(
                    client,
                    owner.journal().account(),
                    owner.journal().rest_spot_baseline(),
                    None,
                )
                .await?;
            owner.journal().preserve_opening_time(&mut cut.opening);
            if let Some(history) = update {
                cut.require_fresh(clock(), self.max_age_ns)?;
                owner.retain_observer_opening(history)?;
            }
            return Ok(cut);
        }

        if owner.environment() == crate::tbank::Environment::Production
            || (self.verified.manifest.family == InstrumentFamily::Currency
                && owner.journal().rest_spot_baseline().is_none())
        {
            let (current, facts) = owner
                .reconcile_delivery(
                    self.instruments(),
                    Arc::clone(&self.book),
                    self.max_age_ns,
                    self.max_pages,
                )
                .await?;
            let mut cut = self.delivery_opening_cut(
                account,
                &current.history,
                current.started_at,
                &current.inventory,
            )?;

            if owner.environment() == crate::tbank::Environment::Production {
                let journal = owner.journal();
                let baseline = journal
                    .rest_spot_baseline()
                    .context("missing delivery opening history")?;
                cut.opening = baseline.opening_execution_facts(account, self.instruments())?;
                cut.opening_at = baseline.as_of;
                cut.orders = Self::order_reports(journal, account, &journal.requests())?;
                cut.facts = facts;
                cut.local_units = cut
                    .units
                    .checked_sub(
                        baseline
                            .positions
                            .get(&self.instrument())
                            .copied()
                            .unwrap_or_default(),
                    )
                    .context("local delivery position overflow")?;
                anyhow::ensure!(
                    cut.local_units >= Decimal::ZERO,
                    "production delivery sale used opening inventory"
                );
                cut.production_inventory = Some(Box::new(current.inventory));
            }
            cut.require_fresh(clock(), self.max_age_ns)?;
            return Ok(cut);
        }
        let verified = self.instruments();
        let multiple = self.multiple_contracts();
        if multiple {
            self.check_contract_pending(owner.journal())?;
        }
        owner.verify_no_stops().await?;

        // A crash can leave two pending identities for one logical order.
        // Resolve them before summing reservations, including shared wallets.
        owner.reconcile_replacement().await?;
        let (active, initial_orders) = self.active_inventory(client, owner).await?;
        anyhow::ensure!(
            !multiple
                || active.is_empty()
                || owner.derivative_risk.is_none()
                || owner.derivative_mode.allows_day(),
            "working derivative orders require recovery or DAY mode"
        );
        let (mut reservation, reserved_orders) =
            self.working_reservation(client, owner, &active).await?;
        let before = self
            .sandbox_inventory(client, owner.journal().account(), &reservation)
            .await?;
        self.confirm_order_block(
            client,
            owner.journal(),
            &reserved_orders,
            &before,
            &mut reservation.single,
        )
        .await?;
        let split_purchase = !multiple
            && self.verified.manifest.family == InstrumentFamily::Future
            && matches!(reservation.single, ClassReservation::Buy { .. })
            && before.derivative_order_block()? > 0;
        let mut working = HashSet::new();
        for id in reserved_orders.keys() {
            working.insert(
                owner
                    .journal()
                    .order(*id)
                    .context("missing working contract")?
                    .instrument(),
            );
        }
        let contract_balance =
            |inventory: &AccountObservation,
             withdrawal: &crate::accounts::WithdrawalObservation| {
                match reservation.single {
                    ClassReservation::None => {
                        inventory.derivative_balance(verified, withdrawal, clock(), self.max_age_ns)
                    }
                    ClassReservation::Buy { minimum_nanos } => inventory.derivative_order_balance(
                        verified,
                        &working,
                        withdrawal,
                        minimum_nanos,
                        clock(),
                        self.max_age_ns,
                    ),
                    _ => anyhow::bail!("unsupported multi-contract reservation"),
                }
            };
        let first_balance = if multiple || split_purchase {
            let withdrawal = owner.withdrawal_observation().await?;
            Some(contract_balance(&before, &withdrawal)?)
        } else {
            None
        };
        let baseline = owner
            .journal()
            .rest_spot_baseline()
            .context("missing class opening history")?;
        let delivery_opening = self.verified.manifest.family == InstrumentFamily::Currency
            && !baseline.executions.is_empty();
        anyhow::ensure!(
            delivery_opening || (baseline.positions.is_empty() && baseline.executions.is_empty()),
            "non-delivery class opening history must be flat"
        );
        let opening_positions = baseline.positions.clone();
        let opened_at = baseline.opened_at;
        let initial_cash = baseline.cash_nanos;
        let baseline_at = baseline.as_of;
        let requests = owner.journal().requests();
        let mut executions = Vec::new();
        let mut working_venues = HashSet::new();
        let mut working_stages = Vec::new();
        let mut settlements = Vec::new();
        let operations_at = clock();
        let rows = crate::reconciliation::account_operations(
            client,
            owner.journal().account(),
            opened_at,
            operations_at,
            self.max_pages,
        )
        .await?;
        let operations = ClassOperations::new(owner.journal().account(), rows)?;
        let mut matched_ids = HashSet::new();

        // A pre-journal trade cannot also settle a native request. Reserve
        // both its operation and fee IDs before matching local orders.
        let (opening, opening_units) = if delivery_opening {
            let prefix = operations.delivery_prefix(baseline, &mut matched_ids)?;
            crate::history_recovery::verify_delivery_prefix(baseline, account, prefix, verified)?;
            let opening = baseline.opening_execution_facts(account, verified)?;
            for fact in &opening {
                anyhow::ensure!(
                    owner
                        .journal()
                        .request_for_venue(fact.venue_order_id.as_str())
                        .is_none()
                        && fact
                            .client_order_id
                            .is_some_and(|id| owner.journal().request_for_client(id).is_none()),
                    "delivery opening conflicts with local order"
                );
            }
            (
                opening,
                baseline
                    .positions
                    .get(&self.instrument())
                    .copied()
                    .unwrap_or_default(),
            )
        } else {
            (Vec::new(), Decimal::ZERO)
        };

        let reads: Vec<_> = requests
            .iter()
            .copied()
            .filter(|id| refresh.needs_read(owner.journal().latest(*id)))
            .collect();
        owner.recover_sandbox_orders(&reads).await?;

        for &request in &requests {
            let observation = owner
                .journal()
                .latest(request)
                .context("missing class order after recovery")?;
            let working = active.contains(&request.to_string());
            let order = owner
                .journal()
                .order(request)
                .context("missing scoped order intent")?;
            let listing = self.listing(order.instrument())?;
            anyhow::ensure!(
                order.matches_listing(listing)
                    && (order.instruction() != OrderInstruction::LimitFok
                        || matches!(
                            self.verified.manifest.family,
                            InstrumentFamily::Bond | InstrumentFamily::Currency
                        ))
                    && if working {
                        reserved_orders
                            .get(&request)
                            .is_some_and(|prior| same_working_order(prior, observation))
                            && (observation.status == BrokerOrderStatus::Partial
                                || (observation.status == BrokerOrderStatus::New
                                    && observation
                                        .actual_commission
                                        .is_none_or(|fee| fee.amount_nanos == 0)))
                    } else {
                        observation.status.is_terminal()
                    },
                "scoped class order changed or belongs to another instrument"
            );

            if observation.lots_executed == 0 {
                continue;
            }
            let proof = operations.proof(listing, &self.book, order, observation, operations_at)?;

            for id in proof.operation_ids() {
                anyhow::ensure!(
                    matched_ids.insert(id.to_owned()),
                    "duplicate executed operation ID"
                );
            }

            if working {
                let retained = owner
                    .journal()
                    .stages(request)
                    .context("missing class order")?;
                let (flow, stages) =
                    proof.working_execution(account, order, observation, listing, &retained)?;
                working_venues.insert(VenueOrderId::new_checked(&observation.venue_order_id)?);
                working_stages.push((request, stages));
                executions.push(flow);
                continue;
            }
            let settlement = proof.settlement(
                account,
                order,
                &owner.journal().settlement_observation(request)?,
            )?;
            settlements.push((request, proof));
            executions.push(settlement);
        }
        let first_fill = executions
            .iter()
            .flat_map(|s| &s.fills)
            .map(|fill| fill.ts_event)
            .min();
        let mut posted_cash = 0_i128;
        let mut deposit_cash = Decimal::ZERO;
        let mut deposits = Vec::new();
        let mut evidence = BTreeMap::new();
        let mut deliveries = BTreeMap::new();
        let mut option_cash = PostedOptionCash::default();

        for (id, row) in &operations.rows {
            if matched_ids.contains(id) {
                continue;
            }

            if row["type"] == "OPERATION_TYPE_INPUT" {
                let amount = crate::live_instruments::money(&row["payment"], Currency::RUB())?;
                anyhow::ensure!(
                    row["state"] == "OPERATION_STATE_EXECUTED"
                        && lifecycle::timestamp(&row["date"])? <= baseline_at
                        && amount > Decimal::ZERO,
                    "invalid opening deposit"
                );

                if owner.derivative_risk.is_some() {
                    let at = lifecycle::timestamp(&row["date"])?;
                    anyhow::ensure!(
                        at >= opened_at && amount.scale() == 9,
                        "invalid derivative deposit"
                    );
                    deposits.push(crate::history_recovery::CashTransferPosting {
                        operation_id: id.clone(),
                        at,
                        amount_nanos: amount.mantissa(),
                    });
                }
                deposit_cash = deposit_cash
                    .checked_add(amount)
                    .context("class deposit overflow")?;
            } else {
                let (listing, first_fill) = if multiple {
                    self.posting_scope(row, &executions)?
                } else {
                    (&self.verified, first_fill)
                };
                let posting = lifecycle::posting(
                    listing,
                    row,
                    owner.journal().account(),
                    baseline_at,
                    operations_at,
                    first_fill,
                )?;
                posted_cash = posted_cash
                    .checked_add(posting.amount_nanos)
                    .context("lifecycle cash overflow")?;

                if let Some(expiration) = posting.delivery {
                    let instrument = expiration.close.instrument_id;
                    anyhow::ensure!(
                        deliveries.insert(instrument, expiration).is_none(),
                        "duplicate option expiration for {instrument}"
                    );
                    option_cash.record(instrument, posting.amount_nanos)?;
                }
                evidence.insert(format!("operation:{id}"), posting.evidence);
            }
        }
        anyhow::ensure!(
            delivery_opening && deposit_cash.is_zero()
                || deposit_cash.scale() == 9 && initial_cash == deposit_cash.mantissa(),
            "opening class cash differs from confirmed deposits"
        );

        // Only terminal bond payments are immutable lifecycle evidence.
        for settlement in &executions {
            if let Some(interest) = settlement.accrued_interest {
                let first = settlement
                    .fills
                    .first()
                    .context("missing settlement fills")?;

                if working_venues.contains(&first.venue_order_id) {
                    continue;
                }
                let key = if settlement.fills.len() == 1 {
                    format!("trade:{}", first.trade_id)
                } else {
                    format!("bond_order:{}", first.venue_order_id)
                };
                evidence.insert(
                    key,
                    json!({
                        "accrued_interest_nanos": interest.amount_nanos.to_string(),
                        "dirty_payment_nanos": settlement.reported_payment.amount_nanos.to_string(),
                    }),
                );
            }
        }
        let withdrawal = if self.asset_wallet.is_some() {
            Some(owner.withdrawal_observation().await?)
        } else {
            None
        };
        let after = self
            .sandbox_inventory(client, owner.journal().account(), &reservation)
            .await?;
        let basis = (self.verified.manifest.family == InstrumentFamily::Bond
            && !executions.is_empty())
        .then(|| bond_basis(&executions, &self.book, posted_cash))
        .transpose()?;
        let mut ledger = if multiple {
            self.contract_ledger(initial_cash, executions)?
        } else {
            exact_ledger(initial_cash, executions, self.verified.manifest.family)?
        };

        if !deliveries.is_empty() {
            ledger.apply_expirations(&deliveries, &working)?;
        }
        let mut totals = HashMap::new();
        let (mut cash, mut units, fills) = if multiple {
            totals = ledger.quantities;
            (
                ledger.cash,
                totals.get(&self.instrument()).copied().unwrap_or_default(),
                ledger.fills,
            )
        } else if self.listings.is_empty() {
            if let Some(asset) = self.asset_wallet {
                ledger.verify_delivery_sale(self.instrument(), asset, reservation.single)?;
            }
            ledger.single(self.instrument())?
        } else {
            for item in verified {
                let id = item.manifest.mapping.instrument;
                let asset = crate::accounts::delivery_asset(item)?;
                if let Some(&sale) = reservation.sales.get(&asset) {
                    ledger.verify_delivery_sale(id, asset, sale)?;
                }
                let local = ledger.quantities.get(&id).copied().unwrap_or_default();
                let external = opening_positions.get(&id).copied().unwrap_or_default();
                totals.insert(
                    id,
                    local
                        .checked_add(external)
                        .context("delivery inventory overflow")?,
                );
            }
            anyhow::ensure!(
                ledger
                    .quantities
                    .keys()
                    .chain(opening_positions.keys())
                    .all(|id| totals.contains_key(id)),
                "unscoped delivery inventory"
            );
            (
                ledger.cash,
                ledger
                    .quantities
                    .get(&self.instrument())
                    .copied()
                    .unwrap_or_default(),
                ledger.fills,
            )
        };
        let local_units = units;

        if delivery_opening {
            let trades: HashSet<_> = opening
                .iter()
                .map(|fact| (fact.instrument_id, fact.trade_id))
                .collect();
            anyhow::ensure!(
                fills.iter().all(|fill| fill.ts_event > baseline_at
                    && !trades.contains(&(fill.instrument_id, fill.trade_id))),
                "local delivery fill overlaps opening history"
            );

            // Local sales must be covered by local purchases in exact_ledger.
            units = units
                .checked_add(opening_units)
                .context("delivery inventory overflow")?;
        }

        cash = cash
            .checked_add(posted_cash)
            .context("lifecycle balance overflow")?;

        let guarantee = if !multiple
            && !split_purchase
            && self.verified.manifest.family == InstrumentFamily::Future
        {
            Some(
                owner
                    .withdrawal_observation()
                    .await?
                    .verify_futures_guarantee(&after, clock(), self.max_age_ns)?,
            )
        } else {
            None
        };
        owner.verify_no_stops().await?;
        let (remaining, final_orders) = self.active_inventory(client, owner).await?;
        anyhow::ensure!(
            remaining == active,
            "broker order inventory changed during reconciliation"
        );

        let pending = owner.journal().pending();
        anyhow::ensure!(
            pending.len() == reserved_orders.len()
                && pending.iter().all(|id| reserved_orders.contains_key(id)),
            "retained class inventory changed during reconciliation"
        );

        for confirmed in owner.recover_sandbox_orders(&pending).await? {
            anyhow::ensure!(
                same_working_order(&reserved_orders[&confirmed.request_id], &confirmed),
                "working order changed during class reconciliation"
            );
        }

        for listed in initial_orders.iter().chain(&final_orders) {
            verify_listed_derivative(owner.journal(), listed, &working_stages)?;
        }
        // A final working-order read advances the journal receipt time.
        // List recovery verifies the complete report against that exact read.
        let orders = Self::order_reports(owner.journal(), account, &requests)?;
        before.verify_convergence(&after, clock(), self.max_age_ns, self.max_age_ns)?;
        let balances = if multiple || split_purchase {
            if split_purchase {
                totals.insert(self.instrument(), units);
            }
            let withdrawal = owner.withdrawal_observation().await?;
            after.verify_positions(&totals)?;
            let balance = contract_balance(&after, &withdrawal)?;
            anyhow::ensure!(
                Some(balance) == first_balance
                    && crate::execution::money_nanos(balance.total)? == cash,
                ClientConnectionIssue::ExecutionBalanceMismatch
            );
            vec![balance]
        } else if self.listings.is_empty() {
            self.verify_inventory(&after, cash, units, guarantee, reservation.single)?
        } else {
            let (balances, positions) = after.delivery_snapshot(account, verified)?;
            anyhow::ensure!(
                balances[0].total.as_decimal() == Decimal::try_from_i128_with_scale(cash, 9)?
                    && positions.len() == totals.len()
                    && positions
                        .iter()
                        .all(|report| totals.get(&report.instrument_id).copied()
                            == Some(report.quantity.as_decimal())),
                "delivery ledger differs from broker wallets"
            );
            balances
        };

        if let Some(withdrawal) = withdrawal {
            withdrawal.verify_delivery_reservations(
                &balances,
                before.portfolio_window.received_at,
                after.positions_window.started_at,
                self.max_age_ns,
            )?;
        }
        let bond = if let Some(basis) = basis {
            let (remaining_dirty_basis, realized_net) = basis.totals;
            let last = fills.last().context("missing bond execution")?;
            let observed_at = after.portfolio_window.received_at;
            anyhow::ensure!(
                last.ts_event <= observed_at
                    && cash
                        .checked_sub(initial_cash)
                        .and_then(|change| change.checked_add(remaining_dirty_basis))
                        == Some(realized_net),
                "bond accounting diverged from verified cash"
            );
            let mark = after.bond_marks.get(&self.instrument());
            Some(
                ReportedBondValuation {
                    account,
                    instrument: self.instrument(),
                    currency: Currency::RUB(),
                    quantity: units,
                    last_trade: last.trade_id,
                    last_fill_at: last.ts_event,
                    observed_at,
                    valid_until: after
                        .portfolio_window
                        .started_at
                        .as_u64()
                        .checked_add(self.max_age_ns)
                        .context("bond mark expiry overflow")?
                        .into(),
                    remaining_dirty_basis,
                    realized_net,
                    accrued_mark: if units.is_zero() {
                        Some(0)
                    } else {
                        mark.map(|amounts| amounts.accrued)
                    },
                    dirty_mark: if units.is_zero() {
                        Some(0)
                    } else {
                        mark.map(|amounts| amounts.dirty)
                    },
                }
                .to_value_with_trades(&basis.history),
            )
        } else {
            None
        };

        let started_at = before.positions_window.started_at;
        let at = after.portfolio_window.received_at;
        let futures_margin = after.futures_margin.clone();
        let sandbox_risk = owner.derivative_risk.as_ref().map(|_| {
            Box::new(SandboxRiskCut {
                before,
                after,
                deposits,
            })
        });
        let mut cut = ClassCut {
            sandbox_contracts: multiple.then_some(totals),
            sandbox_risk,
            production_inventory: None,
            opening,
            opening_at: baseline_at,
            local_units,
            bond,
            orders,
            facts: fills
                .iter()
                .map(|fill| cut_fact(fill, working_venues.get(&fill.venue_order_id).copied()))
                .collect(),
            units,
            balances,
            started_at,
            at,
            deliveries,
            evidence,
            posted_margin: None,
            option_cash: None,
            opening_info: None,
            futures_margin,
        };

        if self.is_derivative() {
            let through = clock();
            cut.require_fresh(through, self.max_age_ns)?;
            let confirmed = crate::reconciliation::account_operations(
                client,
                owner.journal().account(),
                opened_at,
                through,
                self.max_pages,
            )
            .await?;
            operations.verify_derivative_operations(confirmed)?;

            if !cut.deliveries.is_empty() {
                cut.option_cash = Some(option_cash);
            }

            if self.account_type() == AccountType::Margin {
                let event = cut.account_state(account, self);
                cut.posted_margin = Some(Self::verified_margin_statement(&event)?);
            }
            cut.require_fresh(clock(), self.max_age_ns)?;
        }

        owner.retain_class_executions(working_stages, settlements)?;
        Ok(cut)
    }

    fn verified_margin_statement(event: &AccountState) -> anyhow::Result<PostedVariationMargin> {
        let mut statement = PostedVariationMargin::default();
        for row in crate::history_recovery::VariationMarginPosting::from_account_state(event)? {
            statement.record(row.instrument_id, row.amount_nanos)?;
        }
        statement
            .amount_nanos(None)
            .context("variation margin total overflow")?;
        Ok(statement)
    }

    fn order_reports(
        journal: &OrderJournal,
        account: AccountId,
        requests: &[UUID4],
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        journal.verify_private_ownership()?;
        requests
            .iter()
            .map(|&id| {
                let order = journal.order(id).context("missing class order")?;
                let observed = journal.latest(id).context("missing class observation")?;
                journal.verify_private_progress(order, observed)?;
                reports::order_report(account, order, observed)
            })
            .collect()
    }

    fn verify_inventory(
        &self,
        inventory: &AccountObservation,
        rub: i128,
        units: Decimal,
        guarantee: Option<i128>,
        reservation: ClassReservation,
    ) -> anyhow::Result<Vec<AccountBalance>> {
        let wallet = |currency| {
            inventory
                .money
                .iter()
                .find(|row| row.currency == currency)
                .map_or(0, |row| row.amount_nanos)
        };
        let rub_currency = Currency::RUB();
        let blocked = |currency| {
            inventory
                .blocked_money
                .iter()
                .find(|row| row.currency == currency)
                .map_or(0, |row| row.amount_nanos)
        };
        let locked = blocked(rub_currency);
        // A short is a signed derivative position, never a source of deliverable
        // title. Require independent confirmation of the whole collateral block.
        let short = units < Decimal::ZERO;
        if short {
            anyhow::ensure!(
                self.verified.manifest.family == InstrumentFamily::Future
                    && self.asset_wallet.is_none()
                    && matches!(
                        reservation,
                        ClassReservation::None
                            | ClassReservation::Short { .. }
                            | ClassReservation::Cover { .. }
                    )
                    && locked > 0
                    && guarantee == Some(locked),
                "unverified short futures inventory"
            );
        }

        if let ClassReservation::Short {
            remaining_lots,
            per_lot,
        } = reservation
        {
            let lot = Decimal::from(self.verified.manifest.mapping.lot_size);
            let minimum = units
                .abs()
                .checked_div(lot)
                .and_then(|held| held.checked_add(Decimal::from(remaining_lots)))
                .and_then(|lots| lots.checked_mul(per_lot))
                .context("short collateral overflow")?;
            anyhow::ensure!(
                self.verified.manifest.family == InstrumentFamily::Future
                    && guarantee.is_some()
                    && units <= Decimal::ZERO
                    && units.checked_rem(lot) == Some(Decimal::ZERO)
                    && Decimal::try_from_i128_with_scale(locked, 9)? >= minimum,
                "insufficient short futures collateral"
            );
        }

        if let ClassReservation::Cover { units: pending } = reservation {
            anyhow::ensure!(
                short && Decimal::from(pending) <= units.abs(),
                "working purchase exceeds short inventory"
            );
        }
        let expected_title = match reservation {
            ClassReservation::Sell { units } => units,
            _ => 0,
        };
        let asset_lock = match reservation {
            ClassReservation::Deliver {
                asset,
                amount_nanos,
                commission_nanos,
            } => {
                anyhow::ensure!(
                    locked == commission_nanos,
                    "delivery commission reservation mismatch"
                );
                anyhow::ensure!(self.asset_wallet == Some(asset), "delivery wallet mismatch");
                amount_nanos
            }
            _ => 0,
        };
        let held = inventory
            .holdings
            .iter()
            .find(|row| row.instrument == self.instrument());
        anyhow::ensure!(
            held.map_or(0, |row| row.blocked) == expected_title
                && inventory
                    .holdings
                    .iter()
                    .all(|row| (short || row.unblocked >= 0) && row.instrument == self.instrument()),
            "unexplained class title reservation"
        );
        anyhow::ensure!(
            inventory
                .money
                .iter()
                .chain(&inventory.blocked_money)
                .all(|row| row.currency == rub_currency || Some(row.currency) == self.asset_wallet)
                && self
                    .asset_wallet
                    .is_none_or(|asset| blocked(asset) == asset_lock),
            "unscoped broker wallet or asset reservation"
        );

        if let ClassReservation::Buy { minimum_nanos } = reservation {
            anyhow::ensure!(
                locked >= minimum_nanos,
                "insufficient class buy reservation"
            );
        } else if guarantee.is_none() && !matches!(reservation, ClassReservation::Deliver { .. }) {
            anyhow::ensure!(locked == 0, "unexplained class cash block");
        }
        let total = if guarantee == Some(0) && locked > 0 {
            anyhow::ensure!(
                matches!(
                    reservation,
                    ClassReservation::Buy { .. } | ClassReservation::Short { .. }
                ) && units.is_zero(),
                "unexpected futures order block"
            );
            wallet(rub_currency)
                .checked_add(locked)
                .context("futures wallet overflow")?
        } else if let Some(collateral) = guarantee {
            anyhow::ensure!(collateral == locked, "futures guarantee changed");
            wallet(rub_currency)
        } else {
            wallet(rub_currency)
                .checked_add(locked)
                .context("class RUB wallet overflow")?
        };
        anyhow::ensure!(
            rub >= locked && total == rub,
            ClientConnectionIssue::ExecutionBalanceMismatch
        );
        let mut balances = vec![balance(rub_currency, rub, locked)?];

        if let Some(asset) = self.asset_wallet {
            inventory.verify_positions(&HashMap::new())?;
            let mapping = &self.verified.manifest.mapping;
            let position_uid = &self.verified.manifest.position_uid;
            let position = inventory
                .currency_rows
                .iter()
                .find(|row| row.uid == mapping.uid);
            anyhow::ensure!(
                position.is_none_or(|row| row.position_uid == *position_uid)
                    && position.map_or(Decimal::ZERO, |row| row.quantity) == units,
                "deliverable asset portfolio quantity disagrees with operations"
            );
            let amount = wallet(asset)
                .checked_add(asset_lock)
                .context("delivery wallet overflow")?;
            anyhow::ensure!(
                Decimal::try_from_i128_with_scale(amount, 9)? == units,
                "deliverable asset wallet differs from verified position"
            );
            balances.push(balance(asset, amount, asset_lock)?);
        } else {
            inventory.verify_positions(&HashMap::from([(self.instrument(), units)]))?;
        }
        Ok(balances)
    }
}

fn verify_listed_derivative(
    journal: &OrderJournal,
    listed: &crate::orders::BrokerOrderObservation,
    working_stages: &[(UUID4, Vec<crate::orders::BrokerFillStage>)],
) -> anyhow::Result<()> {
    let id = listed.request_id;
    let confirmed = journal
        .latest(id)
        .context("unconfirmed active derivative")?;
    anyhow::ensure!(
        same_working_order(listed, confirmed),
        "active derivative list differs from individual state"
    );
    confirmed.follows(listed)?;
    if listed.lots_executed > 0 {
        // The individual RPC may omit trades already established by
        // Operations. Compare both lists before committing those stages.
        let (_, stages) = working_stages
            .iter()
            .find(|(request, _)| *request == id)
            .context("missing active derivative execution prefix")?;
        crate::reports::verify_execution_prefix(
            journal.order(id).context("missing derivative intent")?,
            listed,
            stages,
        )?;
    }
    Ok(())
}

pub(crate) fn same_working_order(
    prior: &crate::orders::BrokerOrderObservation,
    current: &crate::orders::BrokerOrderObservation,
) -> bool {
    prior.request_id == current.request_id
        && prior.status == current.status
        && prior.venue_order_id == current.venue_order_id
        && prior.lots_requested == current.lots_requested
        && prior.lots_executed == current.lots_executed
        && prior.actual_commission == current.actual_commission
        && prior.order_date == current.order_date
}

fn bond_basis(
    executions: &[SandboxSettlement],
    terms: &TermsBook,
    posted_income: i128,
) -> anyhow::Result<crate::bond_valuation::BondBasis> {
    crate::bond_valuation::settled_basis(
        executions.iter().map(|row| {
            (
                row.fills.as_slice(),
                row.reported_payment,
                row.accrued_interest,
            )
        }),
        |fill| {
            Ok(terms
                .resolve(fill.instrument_id, fill.ts_event, fill.ts_event)?
                .money)
        },
        posted_income,
    )
}

#[derive(Debug)]
struct ClassLedger {
    cash: i128,
    quantities: HashMap<InstrumentId, Decimal>,
    fills: Vec<FillReport>,
}

impl ClassLedger {
    // Payments are already included in posted_cash. Only remove the exposure
    // of contracts with a matching final trade history and no working orders.
    fn apply_expirations(
        &mut self,
        deliveries: &BTreeMap<InstrumentId, OptionDelivery>,
        working: &HashSet<InstrumentId>,
    ) -> anyhow::Result<()> {
        for (instrument, delivery) in deliveries {
            anyhow::ensure!(
                delivery.close.instrument_id == *instrument
                    && !working.contains(instrument)
                    && delivery.signed_qty > Decimal::ZERO
                    && self.quantities.get(instrument) == Some(&delivery.signed_qty)
                    && self
                        .fills
                        .iter()
                        .rev()
                        .find(|fill| fill.instrument_id == *instrument)
                        .is_some_and(|last| last.ts_event <= delivery.close.ts_event),
                "option expiration differs from the retained trade inventory for {instrument}"
            );
        }

        for instrument in deliveries.keys() {
            self.quantities.remove(instrument);
        }
        Ok(())
    }

    fn single(mut self, id: InstrumentId) -> anyhow::Result<(i128, Decimal, Vec<FillReport>)> {
        let units = self.quantities.remove(&id).unwrap_or_default();
        anyhow::ensure!(self.quantities.is_empty(), "unscoped settlement instrument");
        Ok((self.cash, units, self.fills))
    }

    fn verify_delivery_sale(
        &self,
        id: InstrumentId,
        asset: Currency,
        reservation: ClassReservation,
    ) -> anyhow::Result<()> {
        if let ClassReservation::Deliver {
            asset: reserved,
            amount_nanos,
            ..
        } = reservation
        {
            let local = self.quantities.get(&id).copied().unwrap_or_default();
            anyhow::ensure!(
                asset == reserved
                    && amount_nanos > 0
                    && local >= Decimal::try_from_i128_with_scale(amount_nanos, 9)?,
                "working sale uses external delivery inventory"
            );
        }
        Ok(())
    }
}

fn exact_ledger(
    initial: i128,
    executions: Vec<SandboxSettlement>,
    family: InstrumentFamily,
) -> anyhow::Result<ClassLedger> {
    fold_ledger(initial, executions, |_| Ok(family))
}

fn fold_ledger(
    initial: i128,
    executions: Vec<SandboxSettlement>,
    family: impl Fn(InstrumentId) -> anyhow::Result<InstrumentFamily>,
) -> anyhow::Result<ClassLedger> {
    let mut cash = initial;
    let mut quantities = HashMap::new();
    let mut seen = HashSet::new();
    let mut fills = Vec::new();

    for settlement in executions {
        let first = settlement
            .fills
            .first()
            .context("missing settlement fills")?;
        anyhow::ensure!(
            settlement
                .fills
                .iter()
                .all(|fill| fill.instrument_id == first.instrument_id
                    && fill.account_id == first.account_id
                    && fill.venue_order_id == first.venue_order_id)
                && settlement.cash_principal.is_some()
                    == (family(first.instrument_id)? != InstrumentFamily::Future),
            "inconsistent settlement order or principal"
        );

        if let Some(principal) = settlement.cash_principal {
            anyhow::ensure!(
                principal.currency == Currency::RUB(),
                "non-RUB class principal"
            );
            cash = cash
                .checked_add(principal.amount_nanos)
                .context("class principal overflow")?;
        }
        fills.extend(settlement.fills);
    }
    fills.sort_unstable_by_key(|fill| (fill.ts_event, fill.instrument_id, fill.trade_id));

    for fill in &fills {
        anyhow::ensure!(
            seen.insert((fill.instrument_id, fill.trade_id)),
            "duplicate settlement trade identity"
        );
        let amount = fill.last_qty.as_decimal();
        anyhow::ensure!(
            fill.commission.currency == Currency::RUB()
                && matches!(fill.order_side, OrderSide::Buy | OrderSide::Sell)
                && amount > Decimal::ZERO,
            "invalid settlement fee currency, side or quantity"
        );
        let quantity = quantities
            .entry(fill.instrument_id)
            .or_insert(Decimal::ZERO);
        *quantity = quantity
            .checked_add(if fill.order_side == OrderSide::Buy {
                amount
            } else {
                -amount
            })
            .context("class position overflow")?;
        anyhow::ensure!(
            family(fill.instrument_id)? == InstrumentFamily::Future || *quantity >= Decimal::ZERO,
            "class inventory became short"
        );
        let mut fee = fill.commission.as_decimal();
        fee.rescale(9);
        anyhow::ensure!(
            fee == fill.commission.as_decimal() && fee.scale() == 9,
            "inexact settlement fee"
        );
        cash = cash
            .checked_sub(fee.mantissa())
            .context("class settlement cash overflow")?;
    }
    Ok(ClassLedger {
        cash,
        quantities,
        fills,
    })
}

// A cumulative debit can be reconciled against cash while the final
// per-trade allocation remains unknown for the working order.
fn cut_fact(fill: &FillReport, working_venue: Option<VenueOrderId>) -> ExecutionFillFact {
    let mut execution = fact(fill);

    if working_venue == Some(fill.venue_order_id) {
        execution.commission = FillCommission::Unknown;
    }
    execution
}

pub(crate) fn fact(fill: &FillReport) -> ExecutionFillFact {
    ExecutionFillFact {
        account_id: fill.account_id,
        instrument_id: fill.instrument_id,
        venue_order_id: fill.venue_order_id,
        trade_id: fill.trade_id,
        order_side: fill.order_side,
        last_qty: fill.last_qty,
        last_px: fill.last_px,
        commission: FillCommission::Final(fill.commission),
        liquidity_side: fill.liquidity_side,
        client_order_id: fill.client_order_id,
        venue_position_id: fill.venue_position_id,
        ts_event: fill.ts_event,
        ts_init: fill.ts_init,
    }
}

fn balance(currency: Currency, amount: i128, locked: i128) -> anyhow::Result<AccountBalance> {
    let money = |nanos| -> anyhow::Result<Money> {
        Ok(Money::from_decimal_exact(
            Decimal::try_from_i128_with_scale(nanos, 9)?,
            currency,
        )?)
    };
    Ok(AccountBalance::new_checked(
        money(amount)?,
        money(locked)?,
        money(amount - locked)?,
    )?)
}

pub(crate) fn clock() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

#[cfg(test)]
mod tests {
    use nautilus_model::{financial::ExactMoney, identifiers::StrategyId};
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn derivative_operations_must_stay_stable_during_sandbox_recovery() {
        let trade = json!({"id":"trade","brokerAccountId":"account","type":"OPERATION_TYPE_BUY",
            "cursor":"first", "tradesInfo":{"trades":[{"tradeId":"one"}]}});
        let fee = json!({"id":"fee","brokerAccountId":"account","type":"OPERATION_TYPE_BROKER_FEE",
            "parentOperationId":"trade","payment":{"units":"-1"}});
        let verify = |rows| {
            ClassOperations::new("account", vec![trade.clone(), fee.clone()])
                .unwrap()
                .verify_derivative_operations(rows)
        };
        let mut next = trade.clone();
        next["cursor"] = json!("next");
        verify(vec![fee.clone(), next.clone()]).unwrap();
        next["tradesInfo"]["trades"][0]["tradeId"] = json!("other");
        assert!(verify(vec![fee.clone(), next]).is_err());
        let mut replaced = fee.clone();
        replaced["id"] = json!("replacement");
        assert!(verify(vec![trade.clone(), replaced]).is_err());
        assert!(verify(vec![trade.clone()]).is_err());
        assert!(verify(vec![trade.clone(), fee.clone(), fee.clone()]).is_err());
        let credit = json!({"id":"credit","brokerAccountId":"account",
            "type":"OPERATION_TYPE_ACCRUING_VARMARGIN","payment":{"units":"1"}});
        let debit = json!({"id":"debit","brokerAccountId":"account",
            "type":"OPERATION_TYPE_WRITING_OFF_VARMARGIN","payment":{"units":"-1"}});
        assert!(verify(vec![trade.clone(), fee.clone(), credit, debit]).is_err());
    }

    #[rstest]
    fn lower_futures_block_requires_exact_pricing_including_fees() {
        let locked = 90_045_000_000;
        let reference = 100_000_000_000;
        let mut reserve = ClassReservation::Buy {
            minimum_nanos: reference,
        };

        for wrong in [0, 90_000_000_000, locked - 1, locked + 1] {
            assert!(reserve.confirm_priced_block(locked, wrong).is_err());
            assert!(
                matches!(reserve,ClassReservation::Buy{minimum_nanos} if minimum_nanos==reference)
            );
        }
        assert!(reserve.confirm_priced_block(0, 0).is_err());
        assert!(
            ClassReservation::None
                .confirm_priced_block(locked, locked)
                .is_err()
        );
        reserve.confirm_priced_block(locked, locked).unwrap();
        assert!(matches!(reserve,ClassReservation::Buy{minimum_nanos} if minimum_nanos==locked));
    }

    #[rstest]
    fn mixed_day_recovery_prices_each_contract_against_its_own_terms(
        #[values(false, true)] reverse: bool,
    ) {
        use nautilus_model::{financial::QuoteConvention, identifiers::ClientOrderId};

        let (mut future, mut points) = crate::orders::tests::fixture();
        let (mut option, mut premium) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        points.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(25, 2),
        };
        option.manifest.family = InstrumentFamily::Option;
        option.manifest.mapping.instrument = "OPT.MOEX".parse().unwrap();
        option.manifest.mapping.uid = "opt".into();
        option.manifest.position_uid = "opt-pos".into();
        option.terms_id = "premium".into();
        premium.instrument = option.manifest.mapping.instrument;
        premium.id = option.terms_id.clone();
        let mut listings = vec![future, option];
        if reverse {
            listings.reverse();
        }
        let scope = ClassScope {
            verified: listings[0].clone(),
            listings: listings.into(),
            max_short_lots: None,
            book: Arc::new(TermsBook::new(vec![points, premium]).unwrap()),
            asset_wallet: None,
            max_age_ns: 10,
            max_pages: 2,
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("contracts.journal");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let mut active = HashSet::new();
        let mut reservations = WorkingReservations::default();

        for item in scope.instruments() {
            let id = item.manifest.mapping.instrument;
            let terms = scope.book.resolve(id, 11.into(), 11.into()).unwrap();
            let order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from(item.manifest.mapping.uid.as_str()),
                item,
                terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(20),
                Some(Decimal::new(125, 2)),
                11.into(),
                5,
            )
            .unwrap();
            let selected = scope.select(id).unwrap();
            let margin =
                (item.manifest.family == InstrumentFamily::Future).then_some(Decimal::from(100));
            let ClassReservation::Buy { minimum_nanos } =
                selected.reservation(&order, 1, margin).unwrap()
            else {
                panic!("expected remaining purchase");
            };
            assert_eq!(
                minimum_nanos,
                if margin.is_some() {
                    100_000_000_000
                } else {
                    12_500_000_000
                }
            );
            reservations
                .add(selected.reservation(&order, 0, margin).unwrap(), None)
                .unwrap();
            assert!(
                scope
                    .instruments()
                    .iter()
                    .filter(|other| other.manifest.mapping.instrument != id)
                    .all(|other| scope
                        .select(other.manifest.mapping.instrument)
                        .unwrap()
                        .reservation(&order, 0, margin)
                        .is_err())
            );
            active.insert(order.request_id().to_string());
            journal.admit_submit(order).unwrap();
        }
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        scope.check_contract_pending(&journal).unwrap();
        assert_eq!(
            ClassScope::working_requests(&journal, &active)
                .unwrap()
                .len(),
            2
        );
        // Two futures lots at 100 RUB plus twenty premium units at 1.25 RUB.
        assert!(matches!(
            reservations.single,
            ClassReservation::Buy {
                minimum_nanos: 225_000_000_000
            }
        ));
        active.insert(UUID4::new().to_string());
        assert!(ClassScope::working_requests(&journal, &active).is_err());
    }

    #[rstest]
    #[case::positive(99, OrderSide::Buy)]
    #[case::zero(0, OrderSide::Buy)]
    #[case::negative(-99, OrderSide::Buy)]
    #[case::short(101, OrderSide::Sell)]
    fn working_futures_prefix_uses_point_evidence_and_never_posts_principal(
        #[case] points: i64,
        #[case] side: OrderSide,
    ) {
        use nautilus_common::messages::execution::GenerateFillReports;
        use nautilus_model::{financial::QuoteConvention, identifiers::ClientOrderId};

        use crate::orders::{BrokerOrderObservation, tests::bond_fixture};

        let (mut verified, mut terms) = bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(25, 2),
        };
        let request = UUID4::new();
        let mut order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("partial"),
            &verified,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(3),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();

        if side == OrderSide::Sell {
            order.short_strategy = Some(StrategyId::from("SHORT-001"));
        }
        let account = AccountId::from("TBANK_SANDBOX-account");
        let timestamp = "1970-01-01T00:00:00.000000012Z";
        let price = json!({"currency":"pt.", "units":points.to_string()});
        let (direction, operation_type, sign) = match side {
            OrderSide::Buy => ("ORDER_DIRECTION_BUY", "OPERATION_TYPE_BUY", 1_i64),
            OrderSide::Sell => ("ORDER_DIRECTION_SELL", "OPERATION_TYPE_SELL", -1_i64),
        };
        let raw = json!({
            "orderId":"venue", "orderRequestId":request.to_string(), "instrumentUid":"uid",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"3", "lotsExecuted":"1", "direction":direction,
            "orderType":"ORDER_TYPE_LIMIT", "executedCommission":{"currency":"rub","units":"1"},
            "stages":[{"tradeId":"A","quantity":"1","executionTime":timestamp,"price":price}]
        });
        let decode = |row| BrokerOrderObservation::decode(&order, row, 14.into());
        let mut changed = raw.clone();
        changed["stages"][0]["price"]["currency"] = json!("rub");
        assert!(decode(changed).is_err());
        let mut changed = raw.clone();
        changed["stages"][0]["price"]["nano"] = json!(1);
        assert!(decode(changed).is_err());
        let mut partial = decode(raw).unwrap();
        let retained = std::mem::take(&mut partial.stages);
        assert_eq!(
            retained[0].price.amount_nanos,
            i128::from(points) * 25_000_000_000
        );
        let operation = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
            "state":"OPERATION_STATE_EXECUTED","type":operation_type,
            "quantity":"3","quantityDone":"1","quantityRest":"2",
            "commission":{"currency":"rub","units":"-1"},
            "payment":{"currency":"rub","units":(-sign * points * 25).to_string()},
            "tradesInfo":{"trades":[{"num":"A","quantity":"1","date":timestamp,"price":price}]}
        });
        let debit = json!({"parentOperationId":"venue","brokerAccountId":"account","type":"OPERATION_TYPE_BROKER_FEE",
            "state":"OPERATION_STATE_EXECUTED","payment":{"currency":"rub","units":"-1"}});
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let prove = |trade: Value, mut fee: Value| {
            fee["id"] = json!("fee");
            ClassOperations::new("account", vec![fee, trade])?.proof(
                &verified,
                &book,
                &order,
                &partial,
                14.into(),
            )
        };
        prove(operation.clone(), debit.clone()).unwrap();

        for field in ["ticker", "classCode", "figi", "instrumentType"] {
            let mut other = debit.clone();
            other[field] = json!("foreign");
            assert!(prove(operation.clone(), other).is_err());
            let mut other = operation.clone();
            other[field] = json!("foreign");
            assert!(prove(other, debit.clone()).is_err());
        }
        let proof = reports::SandboxSettlementEvidence::new(
            &verified,
            &terms,
            operation.clone(),
            Some(&debit),
        )
        .unwrap();
        let mut foreign_fee = debit.clone();
        foreign_fee["positionUid"] = json!("other-position");
        let foreign = reports::SandboxSettlementEvidence::new(
            &verified,
            &terms,
            operation.clone(),
            Some(&foreign_fee),
        )
        .unwrap();
        assert!(
            foreign
                .working_execution(account, &order, &partial, &verified, &[])
                .is_err()
        );

        for id in [json!("venue"), json!(""), json!(" fee"), json!(null)] {
            let mut alias = debit.clone();
            alias["id"] = id;
            let invalid = reports::SandboxSettlementEvidence::new(
                &verified,
                &terms,
                operation.clone(),
                Some(&alias),
            )
            .unwrap();
            assert!(
                invalid
                    .working_execution(account, &order, &partial, &verified, &[])
                    .is_err()
            );
        }

        let (flow, stages) = proof
            .working_execution(account, &order, &partial, &verified, &[])
            .unwrap();
        assert_eq!(stages, retained);
        assert!(flow.cash_principal.is_none());

        if side == OrderSide::Sell {
            for family in [
                InstrumentFamily::Option,
                InstrumentFamily::Bond,
                InstrumentFamily::Currency,
            ] {
                assert!(exact_ledger(4_000_000_000_000, vec![flow.clone()], family).is_err());
            }
            let mut invalid = flow.clone();
            invalid.cash_principal = Some(invalid.reported_payment);
            assert!(
                exact_ledger(4_000_000_000_000, vec![invalid], InstrumentFamily::Future).is_err()
            );
        }
        let (cash, units, _) =
            exact_ledger(4_000_000_000_000, vec![flow], verified.manifest.family)
                .unwrap()
                .single(verified.manifest.mapping.instrument)
                .unwrap();
        assert_eq!(cash, 3_999_000_000_000);
        assert_eq!(units, Decimal::from(sign));
        let mut wrong_payment = operation;
        wrong_payment["payment"]["units"] = json!((1 - sign * points * 25).to_string());
        let mismatch =
            reports::SandboxSettlementEvidence::new(&verified, &terms, wrong_payment, Some(&debit))
                .unwrap();
        assert!(
            mismatch
                .working_execution(account, &order, &partial, &verified, &retained)
                .is_err()
        );
        let mut conflict = retained.clone();
        conflict[0].trade_id = "other".into();
        assert!(
            proof
                .working_execution(account, &order, &partial, &verified, &conflict)
                .is_err()
        );
        let mut changed = terms.clone();
        changed.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::ONE,
        };
        assert!(order.verify_futures_tick(&changed).is_err());
        let limit = json!({"initialSecurityPrice":{"currency":"pt.", "units":"100"}});
        order.verify_class_limit(&limit, &terms).unwrap();
        assert!(order.verify_class_limit(&limit, &changed).is_err());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("futures.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order.clone()).unwrap();
        journal.observe(partial.clone()).unwrap();
        let mut listed = partial.clone();
        listed.stages = retained.clone();
        let prefix = [(request, retained.clone())];
        verify_listed_derivative(&journal, &listed, &prefix).unwrap();
        assert!(verify_listed_derivative(&journal, &listed, &[]).is_err());
        listed.stages[0].trade_id = "foreign".into();
        assert!(verify_listed_derivative(&journal, &listed, &prefix).is_err());
        listed.stages.clear();
        verify_listed_derivative(&journal, &listed, &prefix).unwrap();
        listed.venue_order_id = "changed".into();
        assert!(verify_listed_derivative(&journal, &listed, &prefix).is_err());
        drop(journal);
        let book = Arc::new(TermsBook::new(vec![terms.clone()]).unwrap());
        let mut owner = SandboxOrderClient::reopen_class(
            &path,
            "account",
            "test-token".to_owned().into(),
            1,
            book.clone(),
        )
        .unwrap();

        if side == OrderSide::Sell {
            let scope = ClassScope {
                listings: Arc::default(),
                verified: verified.clone(),
                book: book.clone(),
                asset_wallet: None,
                max_short_lots: Some(3),
                max_age_ns: 10,
                max_pages: 1,
            };
            let restored = owner.journal().order(request).unwrap();
            assert!(scope.reservation(restored, 1, None).is_err());
            assert!(matches!(
                scope.reservation(restored, 1, Some(Decimal::from(125))).unwrap(),
                ClassReservation::Short { remaining_lots: 2, per_lot } if per_lot == Decimal::from(125)
            ));
        }
        owner
            .retain_class_executions(vec![(request, stages.clone())], Vec::new())
            .unwrap();
        let bytes = std::fs::read(&path).unwrap();
        owner
            .retain_class_executions(vec![(request, stages)], Vec::new())
            .unwrap();
        assert!(
            owner
                .retain_class_executions(vec![(request, conflict)], Vec::new())
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        drop(owner);
        let query = GenerateFillReports::new(
            UUID4::new(),
            30.into(),
            Some(terms.instrument),
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let facts = OrderJournal::read_sandbox_execution_facts(
            &path,
            "account",
            &query,
            std::slice::from_ref(&verified),
            false,
            &book,
        )
        .unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].last_px.as_decimal(), Decimal::from(points));
        assert_eq!(facts[0].commission, FillCommission::Unknown);
        partial.status = BrokerOrderStatus::Cancelled;
        partial.stages = retained;
        let settlement = proof.settlement(account, &order, &partial).unwrap();
        assert!(facts[0].same_execution(&fact(&settlement.fills[0])));
        assert_eq!(settlement.fills[0].commission, Money::from("1 RUB"));
    }

    #[rstest]
    fn short_future_requires_signed_broker_consensus_and_confirmed_collateral() {
        use nautilus_model::enums::PositionSide;

        use crate::accounts::{ObservationWindow, WithdrawalObservation, decode};

        let (mut verified, terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        let scope = ClassScope {
            listings: Arc::default(),
            max_short_lots: None,
            verified,
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            asset_wallet: None,
            max_age_ns: 10,
            max_pages: 2,
        };
        let window = |start: u64| ObservationWindow {
            started_at: start.into(),
            received_at: (start + 1).into(),
        };
        let instruments = std::slice::from_ref(&scope.verified);
        let wallet = json!([{"currency":"rub","units":"3999"}]);
        let lock = json!([{"currency":"rub","units":"500"}]);
        let read = |qty: &str| {
            decode(
                "account",
                json!({"accountId":"account","money":wallet,"blocked":lock,
                "futures":[{"instrumentUid":"uid","positionUid":"pos","balance":"-2"}]}),
                json!({"accountId":"account","positions":[
                {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                 "ticker":"RUB000UTSTOM","quantity":{"units":"3999"},"blockedLots":{"units":"500"}},
                {"instrumentUid":"uid","positionUid":"pos","instrumentType":"futures",
                 "quantity":{"units":qty}}]}),
                instruments,
                (window(12), window(13)),
            )
        };
        assert!(read("2").is_err());
        let inventory = read("-2").unwrap();
        let guarantee = WithdrawalObservation::decode(
            json!({"money":wallet,"blocked":lock,"blockedGuarantee":lock}),
            window(14),
        )
        .unwrap()
        .verify_futures_guarantee(&inventory, 16.into(), 10)
        .unwrap();
        let reports = inventory
            .security_position_reports(AccountId::from("TBANK_SANDBOX-account"), instruments, None)
            .unwrap();
        assert_eq!(reports[0].position_side, PositionSide::Short);
        assert_eq!(reports[0].signed_decimal_qty, Decimal::from(-2));
        let check = |qty, block, reservation| {
            scope.verify_inventory(
                &inventory,
                3_999_000_000_000,
                Decimal::from(qty),
                block,
                reservation,
            )
        };
        let none = ClassReservation::None;
        let balances = check(-2, Some(guarantee), none).unwrap();
        assert_eq!(balances[0].free.as_decimal(), Decimal::from(3499));
        assert_eq!(balances[0].locked.as_decimal(), Decimal::from(500));
        assert!(check(2, Some(guarantee), none).is_err());
        assert!(check(-1, Some(guarantee), none).is_err());
        for block in [None, Some(0), Some(guarantee - 1)] {
            assert!(check(-2, block, none).is_err());
        }
        assert!(check(-2, Some(guarantee), ClassReservation::Sell { units: 1 }).is_err());
        let sale = ClassReservation::Short {
            remaining_lots: 1,
            per_lot: Decimal::from(125),
        };
        let pair = sale.combine(sale).unwrap();
        check(-2, Some(guarantee), pair).unwrap();
        assert!(check(-2, Some(guarantee), pair.combine(sale).unwrap()).is_err());
        let cover = ClassReservation::Cover { units: 1 };
        check(-2, Some(guarantee), cover.combine(cover).unwrap()).unwrap();
        assert!(check(-2, Some(guarantee), ClassReservation::Cover { units: 3 }).is_err());
        assert!(sale.combine(cover).is_err());
        assert!(sale.combine(ClassReservation::Sell { units: 1 }).is_err());
    }

    #[rstest]
    fn class_refresh_reuses_only_dated_empty_cancellations() {
        let cancelled = BrokerOrderObservation {
            request_id: UUID4::new(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Cancelled,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 13.into(),
            order_date: Some(12.into()),
        };
        assert!(ClassRefresh::Full.needs_read(Some(&cancelled)));
        assert!(!ClassRefresh::Current.needs_read(Some(&cancelled)));
        assert!(ClassRefresh::Current.needs_read(None));

        for status in [
            BrokerOrderStatus::New,
            BrokerOrderStatus::Partial,
            BrokerOrderStatus::Filled,
            BrokerOrderStatus::Rejected,
        ] {
            let other = BrokerOrderObservation {
                status,
                ..cancelled.clone()
            };
            assert!(ClassRefresh::Current.needs_read(Some(&other)));
        }

        let mut changed = cancelled.clone();
        changed.order_date = None;
        assert!(ClassRefresh::Current.needs_read(Some(&changed)));
        changed = cancelled.clone();
        changed.lots_executed = 1;
        assert!(ClassRefresh::Current.needs_read(Some(&changed)));
        changed = cancelled;
        changed.actual_commission = Some(ExactMoney {
            currency: Currency::RUB(),
            amount_nanos: 1,
        });
        assert!(ClassRefresh::Current.needs_read(Some(&changed)));
    }

    #[rstest]
    fn class_restart_matches_remaining_requests_after_one_order_closes(
        #[values(false, true)] external: bool,
    ) {
        use nautilus_model::identifiers::ClientOrderId;

        use crate::{
            orders::{BrokerOrderObservation, tests::bond_fixture},
            private_stream::{PrivateTrade, PrivateTradeBatch},
        };

        let (verified, terms) = bond_fixture();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("working.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();

        for id in ["one", "two"] {
            let request = UUID4::new();
            let order = PreparedOrder::prepare(
                "account",
                request,
                ClientOrderId::from(id),
                &verified,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(2),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();
            journal.admit_submit(order).unwrap();
            journal
                .observe(BrokerOrderObservation {
                    request_id: request,
                    venue_order_id: id.into(),
                    status: BrokerOrderStatus::New,
                    lots_requested: 2,
                    lots_executed: 0,
                    actual_commission: None,
                    stages: vec![],
                    observed_at: 13.into(),
                    order_date: Some(12.into()),
                })
                .unwrap();
        }
        let pending = journal.pending();
        let mut active = pending
            .iter()
            .map(ToString::to_string)
            .collect::<HashSet<_>>();
        assert_eq!(
            ClassScope::working_requests(&journal, &active).unwrap(),
            pending
        );
        active.remove(&pending[0].to_string());
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        assert_eq!(
            ClassScope::working_requests(&journal, &active).unwrap(),
            vec![pending[1]]
        );
        let mut closed = journal.latest(pending[0]).unwrap().clone();
        closed.observed_at = 15.into();
        closed.status = BrokerOrderStatus::Cancelled;
        assert!(!same_working_order(
            journal.latest(pending[0]).unwrap(),
            &closed
        ));
        journal.observe(closed).unwrap();
        assert_eq!(journal.pending(), vec![pending[1]]);
        let account = AccountId::from("TBANK_SANDBOX-account");
        let mut confirmed = journal.latest(pending[1]).unwrap().clone();
        confirmed.observed_at = 17.into();
        journal.observe(confirmed).unwrap();
        let reports = ClassScope::order_reports(&journal, account, &pending).unwrap();
        assert_eq!(reports[0].ts_last, UnixNanos::from(15_u64));
        assert_eq!(reports[1].ts_last, UnixNanos::from(17_u64));
        assert_eq!(reports[1].ts_init, UnixNanos::from(17_u64));
        assert_eq!(reports[1].ts_accepted, UnixNanos::from(12_u64));
        active.insert(pending[0].to_string());
        assert!(ClassScope::working_requests(&journal, &active).is_err());

        let working = journal.latest(pending[1]).unwrap();
        let venue = if external {
            "external".to_owned()
        } else {
            working.venue_order_id.clone()
        };
        journal
            .observe_private(PrivateTradeBatch {
                session: UUID4::new(),
                ordinal: 1,
                stream_id: "trades".into(),
                account: "account".into(),
                venue_order_id: venue,
                instrument_uid: verified.manifest.mapping.uid.clone(),
                side: OrderSide::Buy,
                created_at: 18.into(),
                received_at: 19.into(),
                trades: vec![PrivateTrade {
                    trade_id: "new-trade".into(),
                    quantity: i64::from(verified.manifest.mapping.lot_size),
                    quote_nanos: 100_000_000_000,
                    execution_at: 18.into(),
                }],
            })
            .unwrap();
        drop(journal);

        let journal = OrderJournal::reopen(&path, "account").unwrap();
        let error = ClassScope::order_reports(&journal, account, &pending).unwrap_err();
        let expected = if external {
            "unresolved private trade inventory"
        } else {
            "order observation lags private trades"
        };
        assert!(error.to_string().contains(expected));
    }

    #[rstest]
    fn option_expirations_validate_the_whole_inventory_before_removing_units() {
        use nautilus_model::{
            data::InstrumentClose,
            enums::{InstrumentCloseType, LiquiditySide},
            identifiers::TradeId,
            types::{Price, Quantity},
        };

        let call = InstrumentId::from("CALL.MOEX");
        let put = InstrumentId::from("PUT.MOEX");
        let future = InstrumentId::from("FUT.MOEX");
        let fill = |instrument: InstrumentId, lots: u64, at: u64| {
            FillReport::new(
                AccountId::from("TBANK_SANDBOX-account"),
                instrument,
                VenueOrderId::from(instrument.symbol.as_str()),
                TradeId::from("same-number"),
                OrderSide::Buy,
                Quantity::from(lots),
                Price::from("2.00"),
                Money::from("1 RUB"),
                LiquiditySide::NoLiquiditySide,
                None,
                None,
                at.into(),
                at.into(),
                None,
            )
        };
        let delivery = |instrument, lots: i64, at: u64| OptionDelivery {
            close: InstrumentClose::new(
                instrument,
                Price::from("1.25"),
                InstrumentCloseType::ContractExpired,
                at.into(),
                40.into(),
            ),
            signed_qty: Decimal::from(lots),
        };
        let inventory = HashMap::from([
            (call, Decimal::ONE),
            (put, Decimal::TWO),
            (future, Decimal::from(3)),
        ]);
        let mut ledger = ClassLedger {
            cash: 10_000_000_000,
            quantities: inventory.clone(),
            fills: vec![fill(call, 1, 10), fill(put, 2, 20), fill(future, 3, 30)],
        };
        let active = HashSet::from([future]);
        let mut deliveries =
            BTreeMap::from([(call, delivery(call, 1, 11)), (put, delivery(put, 2, 21))]);
        assert!(
            ledger
                .apply_expirations(&deliveries, &HashSet::from([put]))
                .is_err()
        );
        assert_eq!(ledger.quantities, inventory);

        for invalid in [
            delivery(put, 1, 21),
            delivery(put, 2, 19),
            delivery(call, 2, 21),
        ] {
            deliveries.insert(put, invalid);
            assert!(ledger.apply_expirations(&deliveries, &active).is_err());
            assert_eq!(ledger.quantities, inventory);
        }
        deliveries.insert(put, delivery(put, 2, 21));
        ledger.apply_expirations(&deliveries, &active).unwrap();
        assert_eq!(
            ledger.quantities,
            HashMap::from([(future, Decimal::from(3))])
        );
        assert_eq!(ledger.cash, 10_000_000_000);
        assert_eq!(ledger.fills.len(), 3);
        assert!(ledger.apply_expirations(&deliveries, &active).is_err());
    }

    #[rstest]
    fn delivery_ledger_separates_local_inventory_and_combines_rub_cash() {
        use nautilus_model::{
            enums::LiquiditySide,
            identifiers::TradeId,
            types::{Price, Quantity},
        };
        let cny = InstrumentId::from("CNYRUB_TOM-CETS.MOEX");
        let gold = InstrumentId::from("GLDRUB_TOM-CETS.MOEX");
        let order = |id: &str, instrument, side, units: u64, payment: i128, at: u64| {
            let principal = ExactMoney {
                currency: Currency::RUB(),
                amount_nanos: payment * 1_000_000_000,
            };
            SandboxSettlement {
                fills: vec![FillReport::new(
                    AccountId::from("TBANK_SANDBOX-account"),
                    instrument,
                    VenueOrderId::from(id),
                    TradeId::from(id),
                    side,
                    Quantity::from(units),
                    Price::from(if instrument == cny {
                        "12.00"
                    } else {
                        "9000.00"
                    }),
                    Money::from("1 RUB"),
                    LiquiditySide::NoLiquiditySide,
                    None,
                    None,
                    at.into(),
                    at.into(),
                    None,
                )],
                reported_payment: principal,
                cash_principal: Some(principal),
                accrued_interest: None,
            }
        };
        let yuan = order("A", cny, OrderSide::Buy, 1000, -12000, 1);
        let xau = order("B", gold, OrderSide::Buy, 1, -9000, 3);
        let sale = order("C", gold, OrderSide::Sell, 1, 9000, 2);
        let replay = |flows| exact_ledger(30_000_000_000_000, flows, InstrumentFamily::Currency);
        assert!(replay(vec![yuan.clone(), xau.clone(), sale]).is_err());
        let mut same_number = xau.clone();
        same_number.fills[0].trade_id = yuan.fills[0].trade_id;
        assert!(replay(vec![yuan.clone(), same_number]).is_ok());
        assert!(replay(vec![yuan.clone(), yuan.clone()]).is_err());
        let ledger = replay(vec![xau, yuan]).unwrap();
        assert_eq!(ledger.cash, 8_998_000_000_000);
        assert_eq!(ledger.quantities[&cny], Decimal::from(1000));
        assert_eq!(ledger.quantities[&gold], Decimal::ONE);
        let asset = Currency::from("XAU");
        let sale = |amount_nanos| ClassReservation::Deliver {
            asset,
            amount_nanos,
            commission_nanos: 4_500_000_000,
        };
        ledger
            .verify_delivery_sale(gold, asset, sale(1_000_000_000))
            .unwrap();
        assert!(
            ledger
                .verify_delivery_sale(gold, asset, sale(2_000_000_000))
                .is_err()
        );
        assert!(
            ledger
                .verify_delivery_sale(cny, Currency::from("CNY"), sale(1_000_000_000))
                .is_err()
        );
        assert!(ledger.single(gold).is_err());
    }

    #[rstest]
    fn class_reservations_cannot_cross_sides_wallets_or_overflow() {
        let buy = ClassReservation::Buy { minimum_nanos: 1 };
        let sell = ClassReservation::Sell { units: 1 };
        let asset = |code: &str| ClassReservation::Deliver {
            asset: Currency::from(code),
            amount_nanos: 1_000_000_000,
            commission_nanos: 0,
        };
        assert!(buy.combine(sell).is_err());
        assert!(sell.combine(asset("CNY")).is_err());
        assert!(asset("CNY").combine(asset("XAU")).is_err());
        assert!(
            buy.combine(ClassReservation::Buy {
                minimum_nanos: i128::MAX
            })
            .is_err()
        );
        assert!(
            sell.combine(ClassReservation::Sell { units: i64::MAX })
                .is_err()
        );
    }

    #[rstest]
    #[case::bond(InstrumentFamily::Bond, "pt.", "100", 2004)]
    #[case::premium(InstrumentFamily::Option, "rub", "100", 200)]
    #[case::currency(InstrumentFamily::Currency, "rub", "1", 2)]
    #[case::collateral(InstrumentFamily::Future, "pt.", "100", 500)]
    fn working_class_buy_recovers_only_the_verified_block(
        #[case] family: InstrumentFamily,
        #[case] currency: &str,
        #[case] price: &str,
        #[case] required: i64,
    ) {
        use nautilus_model::{financial::QuoteConvention, identifiers::ClientOrderId};

        use crate::{
            accounts::{ObservationWindow, decode_scoped},
            orders::tests::bond_fixture,
        };

        let (mut verified, mut terms) = bond_fixture();
        verified.manifest.family = family;
        terms.money.quotation = match family {
            InstrumentFamily::Currency => QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            },
            InstrumentFamily::Future => QuoteConvention::Points {
                tick_value: Decimal::ONE,
            },
            InstrumentFamily::Option => QuoteConvention::CurrencyPerUnit,
            InstrumentFamily::Bond => terms.money.quotation,
            _ => unreachable!(),
        };
        let future = family == InstrumentFamily::Future;
        let scope = ClassScope {
            listings: Arc::default(),
            max_short_lots: None,
            verified,
            book: Arc::new(TermsBook::new(vec![terms.clone()]).unwrap()),
            asset_wallet: (family == InstrumentFamily::Currency).then(|| "CNY".parse().unwrap()),
            max_age_ns: 10,
            max_pages: 2,
        };
        let prepare = |instruction, side| {
            PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("client"),
                &scope.verified,
                &terms,
                side,
                instruction,
                Decimal::from(2),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap()
        };
        let order = prepare(OrderInstruction::LimitDay, OrderSide::Buy);
        let margin = future.then_some(Decimal::from(250));
        let reserve = scope.reservation(&order, 0, margin).unwrap();
        assert!(scope.reservation(&order, -1, margin).is_err());
        assert!(scope.reservation(&order, order.lots(), margin).is_err());
        let remaining = scope.reservation(&order, 1, margin);

        if future {
            let mut cover = prepare(OrderInstruction::LimitDay, OrderSide::Buy);
            cover.short_strategy = Some(StrategyId::from("SHORT-001"));
            assert!(matches!(
                scope.reservation(&cover, 1, None).unwrap(),
                ClassReservation::Cover { units: 1 }
            ));
            assert!(matches!(
                remaining.unwrap(),
                ClassReservation::Buy {
                    minimum_nanos: 500_000_000_000
                }
            ));
        } else {
            let ClassReservation::Buy { minimum_nanos } = remaining.unwrap() else {
                panic!("expected residual cash reservation");
            };
            assert_eq!(minimum_nanos, i128::from(required) * 500_000_000);
            let sell = prepare(OrderInstruction::LimitDay, OrderSide::Sell);
            match scope.reservation(&sell, 1, None).unwrap() {
                ClassReservation::Deliver {
                    asset,
                    amount_nanos,
                    commission_nanos,
                } => {
                    assert_eq!(commission_nanos, 500_000);
                    assert_eq!(scope.asset_wallet, Some(asset));
                    assert_eq!(amount_nanos, 1_000_000_000);
                }
                ClassReservation::Sell { units } => {
                    assert!(scope.asset_wallet.is_none());
                    assert_eq!(units, 1);
                }
                _ => panic!("missing residual sell reservation"),
            }
        }

        assert!(
            scope
                .reservation(
                    &prepare(OrderInstruction::LimitIoc, OrderSide::Buy),
                    0,
                    margin
                )
                .is_err()
        );
        let check = |currency: &str, units: &str| {
            order.verify_class_limit(
                &json!({"initialSecurityPrice":{"currency":currency,"units":units}}),
                &terms,
            )
        };
        check(currency, price).unwrap();
        assert!(check(currency, "101").is_err());
        assert!(check("usd", price).is_err());

        if family == InstrumentFamily::Bond {
            check("rub", "1000").unwrap();
            assert!(check("rub", "1002").is_err());
        }
        let window = ObservationWindow {
            started_at: 12.into(),
            received_at: 13.into(),
        };
        let wallet_view = |locked: i64, total: i64, collateral: bool| {
            let wallet = if collateral { total } else { total - locked };
            decode_scoped("account", json!({
                "accountId":"account","money":[{"currency":"rub","units":wallet.to_string()}],
                "blocked":[{"currency":"rub","units":locked.to_string()}]
            }), json!({"accountId":"account","positions":[{
                "instrumentUid":"rub-uid","positionUid":"rub-pos","instrumentType":"currency",
                "ticker":"RUB000UTSTOM","quantity":{"units":total.to_string()},"blockedLots":{"units":locked.to_string()}
            }]}), std::slice::from_ref(&scope.verified), (window, window), Some(&reserve.into())).unwrap()
        };

        if future {
            use crate::accounts::WithdrawalObservation;

            let available = wallet_view(500, 3000, false);
            let withdrawal = |total: i64, block: i64, guarantee: i64| {
                WithdrawalObservation::decode(
                    json!({
                        "money":[{"currency":"rub","units":total.to_string()}],
                        "blocked":[{"currency":"rub","units":block.to_string()}],
                        "blockedGuarantee":[{"currency":"rub","units":guarantee.to_string()}]
                    }),
                    ObservationWindow {
                        started_at: 14.into(),
                        received_at: 15.into(),
                    },
                )
                .unwrap()
                .verify_futures_guarantee(&available, 16.into(), 5)
            };
            let guarantee = withdrawal(3000, 500, 0).unwrap();
            assert_eq!(guarantee, 0);
            assert!(withdrawal(2500, 500, 500).is_err());
            assert!(withdrawal(3000, 499, 0).is_err());
            assert!(withdrawal(3000, 500, 1).is_err());
            assert!(withdrawal(3001, 500, 0).is_err());
            let check_cash = |reservation| {
                scope.verify_inventory(
                    &available,
                    3_000_000_000_000,
                    Decimal::ZERO,
                    Some(guarantee),
                    reservation,
                )
            };
            let balance = check_cash(reserve).unwrap();
            assert_eq!(balance[0].free.as_decimal(), Decimal::from(2500));
            assert_eq!(balance[0].locked.as_decimal(), Decimal::from(500));
            assert!(check_cash(ClassReservation::None).is_err());
        }
        let inventory = |locked| wallet_view(locked, 3000, future);
        let verify = |locked: i64| {
            scope.verify_inventory(
                &inventory(locked),
                3_000_000_000_000,
                Decimal::ZERO,
                future.then_some(i128::from(locked) * 1_000_000_000),
                reserve,
            )
        };
        let peer = scope.reservation(&order, 1, margin).unwrap();
        let group = reserve.combine(peer).unwrap();
        let minimum = if future {
            required * 2
        } else {
            required + required / 2
        };
        let check_group = |locked: i64| {
            scope.verify_inventory(
                &wallet_view(locked, 6000, future),
                6_000_000_000_000,
                Decimal::ZERO,
                future.then_some(i128::from(locked) * 1_000_000_000),
                group,
            )
        };
        assert!(check_group(minimum - 1).is_err());
        assert_eq!(
            check_group(minimum).unwrap()[0].locked.as_decimal(),
            Decimal::from(minimum)
        );
        let balances = verify(required).unwrap();
        assert_eq!(balances[0].locked.as_decimal(), Decimal::from(required));
        assert_eq!(
            balances[0].free.as_decimal(),
            Decimal::from(3000 - required)
        );
        assert!(verify(required - 1).is_err());
        assert!(
            scope
                .verify_inventory(
                    &inventory(required),
                    3_000_000_000_001,
                    Decimal::ZERO,
                    None,
                    reserve
                )
                .is_err()
        );
    }

    fn yuan_scope() -> ClassScope {
        use nautilus_model::financial::QuoteConvention;
        let (mut verified, mut terms) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Currency;
        verified.manifest.mapping.lot_size = 1000;
        verified.manifest.ticker = "CNYRUB_TOM".into();
        verified.source =
            json!({"instrument":{"currency":"rub","nominal":{"currency":"cny","units":"1"}}});
        terms.money.lot_size = Decimal::from(1000);
        terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
            quote_nominal: Decimal::ONE,
        };
        let asset = Currency::from("CNY");
        ClassScope {
            listings: Arc::default(),
            max_short_lots: None,
            verified,
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            asset_wallet: Some(asset),
            max_age_ns: 10,
            max_pages: 2,
        }
    }

    #[rstest]
    fn production_delivery_opening_checks_environment_cash_and_wallets() {
        use crate::{
            accounts::{ObservationWindow, decode_scoped},
            history_recovery::replay_delivery,
            tbank::Environment,
        };

        let scope = yuan_scope();
        let account = Environment::Production.account_id("account").unwrap();
        let window = |a: u64, b: u64| ObservationWindow {
            started_at: a.into(),
            received_at: b.into(),
        };
        let inventory = decode_scoped(
            "account",
            json!({"accountId":"account","money":[{"currency":"rub","units":"100"}]}),
            json!({"accountId":"account","positions":[
                {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                "ticker":"RUB000UTSTOM","quantity":{"units":"100"}}
            ]}),
            scope.instruments(),
            (window(11, 12), window(13, 14)),
            None,
        )
        .unwrap();
        let rows = vec![json!({
            "id":"deposit","brokerAccountId":"account","date":"1970-01-01T00:00:00.000000005Z",
            "type":"OPERATION_TYPE_INPUT","state":"OPERATION_STATE_EXECUTED",
            "payment":{"currency":"rub","units":"100"}
        })];
        let mut history = replay_delivery(
            account,
            Environment::Production,
            1.into(),
            10.into(),
            rows,
            &inventory,
            scope.instruments(),
        )
        .unwrap();
        let read = |history: &crate::history_recovery::ReconciledSpotHistory| {
            scope.delivery_opening_cut(account, history, 2.into(), &inventory)
        };
        let cut = read(&history).unwrap();
        let state = cut.account_state(account, &scope);
        assert_eq!(state.base_currency, None);
        assert_eq!(state.balances.len(), 2);
        assert_eq!(state.balances[0].total.as_decimal(), Decimal::from(100));
        assert_eq!(state.balances[1].currency, Currency::from("CNY"));
        assert!(state.balances[1].total.as_decimal().is_zero());
        history.cash_nanos += 1;
        assert!(read(&history).is_err());
        history.cash_nanos -= 1;
        history.positions.insert(scope.instrument(), Decimal::ONE);
        assert!(read(&history).is_err());
        history.positions.clear();
        history.transfers = None;
        assert!(read(&history).is_err());
    }

    #[rstest]
    #[case("1")]
    #[case("1000")]
    fn delivery_sale_reconciles_lots_units_and_separate_rub_commission(#[case] reported: &str) {
        use crate::accounts::{ObservationWindow, WithdrawalObservation, decode_scoped};

        let scope = yuan_scope();
        let asset = Currency::from("CNY");
        let reserve = |commission_nanos| ClassReservation::Deliver {
            asset,
            amount_nanos: 1_000_000_000_000,
            commission_nanos,
        };
        let fee = 6_400_000_000;
        let window = |a: u64, b: u64| ObservationWindow {
            started_at: a.into(),
            received_at: b.into(),
        };
        let blocked = json!([{"currency":"cny","units":"1000"},{"currency":"rub","units":"6","nano":400_000_000}]);
        let positions = json!({"accountId":"account","money":[{"currency":"cny","units":"1000"},
            {"currency":"rub","units":"93","nano":600_000_000}],"blocked":blocked});
        let read = |units: &str| {
            decode_scoped(
                "account",
                positions.clone(),
                json!({"accountId":"account","positions":[
                    {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                    "ticker":"RUB000UTSTOM","quantity":{"units":"100"},"blockedLots":{"units":"6","nano":400_000_000}},
                    {"instrumentUid":"uid","positionUid":"pos","instrumentType":"currency","ticker":"CNYRUB_TOM",
                    "quantity":{"units":"2000"},"blockedLots":{"units":units}}
                ]}),
                std::slice::from_ref(&scope.verified),
                (window(1, 2), window(2, 3)),
                Some(&reserve(fee).into()),
            )
        };
        // A second wallet must not change the lot size used for the CNY lock.
        let mut gold = scope.verified.clone();
        gold.manifest.mapping.instrument = InstrumentId::from("GLDRUB_TOM-CETS.MOEX");
        gold.manifest.mapping.uid = "gold".into();
        gold.manifest.mapping.lot_size = 1;
        gold.manifest.position_uid = "gold-pos".into();
        gold.manifest.ticker = "GLDRUB_TOM".into();
        gold.source["instrument"]["nominal"]["currency"] = json!("xau");
        let basket = [gold, scope.verified.clone()];
        let mixed = |gold_units: &str, reservation: ClassReservation| {
            let mut wallets = positions.clone();
            wallets["money"]
                .as_array_mut()
                .unwrap()
                .push(json!({"currency":"xau","units":"3"}));
            decode_scoped(
                "account",
                wallets,
                json!({"accountId":"account","positions":[
                    {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                    "ticker":"RUB000UTSTOM","quantity":{"units":"100"},"blockedLots":{"units":"6","nano":400_000_000}},
                    {"instrumentUid":"gold","positionUid":"gold-pos","instrumentType":"currency","ticker":"GLDRUB_TOM","quantity":{"units":gold_units}},
                    {"instrumentUid":"uid","positionUid":"pos","instrumentType":"currency","ticker":"CNYRUB_TOM","quantity":{"units":"2000"},"blockedLots":{"units":reported}}
                ]}),
                &basket,
                (window(1, 2), window(2, 3)),
                Some(&WorkingReservations::from(reservation)),
            )
        };
        let gold_sale = ClassReservation::Deliver {
            asset: Currency::from("XAU"),
            amount_nanos: 1_000_000_000,
            commission_nanos: 5_000_000_000,
        };
        let concurrent = |first, second, gold_locked: &str| {
            let mut group = WorkingReservations::default();

            for leg in [first, second] {
                let wallet = match leg {
                    ClassReservation::Deliver { asset, .. } => asset,
                    _ => Currency::from("XAU"),
                };
                group.add(leg, Some(wallet))?;
            }
            decode_scoped(
                "account",
                json!({"accountId":"account","money":[{"currency":"cny","units":"1000"},
                    {"currency":"rub","units":"88","nano":600_000_000}],
                    "blocked":[{"currency":"cny","units":"1000"},{"currency":"rub","units":"11","nano":400_000_000},
                    {"currency":"xau","units":"1"}]}),
                json!({"accountId":"account","positions":[
                    {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                    "ticker":"RUB000UTSTOM","quantity":{"units":"100"},"blockedLots":{"units":"11","nano":400_000_000}},
                    {"instrumentUid":"gold","positionUid":"gold-pos","instrumentType":"currency","ticker":"GLDRUB_TOM","quantity":{"units":"1"},"blockedLots":{"units":gold_locked}},
                    {"instrumentUid":"uid","positionUid":"pos","instrumentType":"currency","ticker":"CNYRUB_TOM","quantity":{"units":"2000"},"blockedLots":{"units":reported}}
                ]}),
                &basket,
                (window(1, 2), window(2, 3)),
                Some(&group),
            )
        };
        concurrent(gold_sale, reserve(fee), "1").unwrap();
        concurrent(reserve(fee), gold_sale, "1").unwrap();
        assert!(concurrent(reserve(fee - 1), gold_sale, "1").is_err());
        assert!(concurrent(gold_sale, reserve(fee), "0").is_err());
        assert!(concurrent(gold_sale, gold_sale, "1").is_err());
        let buy = ClassReservation::Buy { minimum_nanos: 1 };
        assert!(concurrent(gold_sale, buy, "1").is_err());
        assert!(concurrent(buy, gold_sale, "1").is_err());

        let rotation = |principal, reverse: bool| {
            let mut group = WorkingReservations::default();
            let mut legs = [
                (reserve(fee), asset),
                (
                    ClassReservation::Buy {
                        minimum_nanos: principal,
                    },
                    Currency::from("XAU"),
                ),
            ];

            if reverse {
                legs.reverse();
            }

            for (leg, wallet) in legs {
                group.add(leg, Some(wallet))?;
            }
            let mut wallets = positions.clone();
            wallets["money"][1] = json!({"currency":"rub","units":"83","nano":595_000_000});
            wallets["blocked"][1] = json!({"currency":"rub","units":"16","nano":405_000_000});
            decode_scoped(
                "account",
                wallets,
                json!({"accountId":"account","positions":[
                    {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                    "ticker":"RUB000UTSTOM","quantity":{"units":"100"},"blockedLots":{"units":"16","nano":405_000_000}},
                    {"instrumentUid":"uid","positionUid":"pos","instrumentType":"currency","ticker":"CNYRUB_TOM","quantity":{"units":"2000"},"blockedLots":{"units":reported}}
                ]}),
                &basket,
                (window(1, 2), window(2, 3)),
                Some(&group),
            )
        };

        for reverse in [true, false] {
            rotation(10_000_000_000, reverse).unwrap();
            assert!(rotation(10_000_002_000, reverse).is_err());
            assert!(rotation(9_999_998_000, reverse).is_err());
            assert!(rotation(9_999_999_999, reverse).is_err());
        }

        let mut fractional = WorkingReservations::default();
        for minimum_nanos in [9_999_999_999, 10_000_000_001] {
            fractional
                .add(
                    ClassReservation::Buy { minimum_nanos },
                    Some(Currency::from("XAU")),
                )
                .unwrap();
        }
        assert!(fractional.purchase_block().is_err());

        mixed("3", reserve(fee)).unwrap();
        assert!(mixed("4", reserve(fee)).is_err());
        assert!(mixed("3", ClassReservation::None).is_err());
        assert!(
            mixed(
                "3",
                ClassReservation::Deliver {
                    asset: Currency::from("XAU"),
                    amount_nanos: 1_000_000_000_000,
                    commission_nanos: fee
                }
            )
            .is_err()
        );

        assert!(read("2").is_err());
        let inventory = read(reported).unwrap();
        let verify = |amount| {
            scope.verify_inventory(
                &inventory,
                100_000_000_000,
                Decimal::from(2000),
                None,
                reserve(amount),
            )
        };
        assert!(verify(fee - 1).is_err());
        let balances = verify(fee).unwrap();
        assert_eq!(balances[0].locked.as_decimal(), Decimal::new(64, 1));
        assert_eq!(balances[1].locked.as_decimal(), Decimal::from(1000));
        let check = |total: &str| {
            WithdrawalObservation::decode(
                json!({
                    "money":[{"currency":"rub","units":"100"},{"currency":"cny","units":total}],
                    "blocked":blocked,
                }),
                window(3, 4),
            )
            .unwrap()
            .verify_delivery_reservations(
                &balances,
                inventory.portfolio_window.received_at,
                5.into(),
                5,
            )
        };
        check("2000").unwrap();
        assert!(check("1000").is_err());
    }

    #[rstest]
    #[case::bond(InstrumentFamily::Bond, "bond")]
    #[case::option(InstrumentFamily::Option, "option")]
    #[case::future(InstrumentFamily::Future, "futures")]
    #[case::asset(InstrumentFamily::Currency, "currency")]
    fn working_class_sale_requires_matching_title_in_both_broker_views(
        #[case] family: InstrumentFamily,
        #[case] name: &str,
    ) {
        use crate::accounts::{ObservationWindow, decode_scoped};

        let (mut verified, terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = family;
        let asset = (family == InstrumentFamily::Currency).then(|| "CNY".parse().unwrap());
        if asset.is_some() {
            verified.source =
                json!({"instrument":{"currency":"rub","nominal":{"currency":"cny","units":"1"}}});
        }
        let scope = ClassScope {
            listings: Arc::default(),
            max_short_lots: None,
            verified,
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            asset_wallet: asset,
            max_age_ns: 10,
            max_pages: 2,
        };
        let reserve = match asset {
            Some(asset) => ClassReservation::Deliver {
                asset,
                amount_nanos: 2_000_000_000,
                commission_nanos: 0,
            },
            None => ClassReservation::Sell { units: 2 },
        };
        let window = ObservationWindow {
            started_at: 12.into(),
            received_at: 13.into(),
        };
        let mut positions =
            json!({"accountId":"account","money":[{"currency":"rub","units":"10"}]});

        if asset.is_some() {
            positions["money"]
                .as_array_mut()
                .unwrap()
                .push(json!({"currency":"cny","units":"1"}));
            positions["blocked"] = json!([{"currency":"cny","units":"2"}]);
        } else {
            let key = match family {
                InstrumentFamily::Future => "futures",
                InstrumentFamily::Option => "options",
                _ => "securities",
            };
            positions[key] =
                json!([{"instrumentUid":"uid","positionUid":"pos","balance":"1","blocked":"2"}]);
        }
        let read = |blocked: &str| {
            decode_scoped(
                "account",
                positions.clone(),
                json!({
                    "accountId":"account","positions":[
                        {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                         "ticker":"RUB000UTSTOM","quantity":{"units":"10"}},
                        {"instrumentUid":"uid","positionUid":"pos","instrumentType":name,
                         "ticker":"TEST","quantity":{"units":"3"},"blockedLots":{"units":blocked}}]
                }),
                std::slice::from_ref(&scope.verified),
                (window, window),
                Some(&reserve.into()),
            )
        };
        assert!(read("1").is_err());
        let inventory = read("2").unwrap();
        let verify = |reservation| {
            scope.verify_inventory(
                &inventory,
                10_000_000_000,
                Decimal::from(3),
                (family == InstrumentFamily::Future).then_some(0),
                reservation,
            )
        };
        assert!(verify(ClassReservation::None).is_err());
        let one = match asset {
            Some(asset) => ClassReservation::Deliver {
                asset,
                amount_nanos: 1_000_000_000,
                commission_nanos: 0,
            },
            None => ClassReservation::Sell { units: 1 },
        };
        assert!(verify(one).is_err());
        assert_eq!(
            verify(one.combine(one).unwrap()).unwrap(),
            verify(reserve).unwrap()
        );
        let balances = verify(reserve).unwrap();
        if asset.is_some() {
            assert_eq!(balances[1].locked.as_decimal(), Decimal::from(2));
            assert_eq!(balances[1].free.as_decimal(), Decimal::ONE);
        }
    }

    #[rstest]
    #[case::future(InstrumentFamily::Future)]
    #[case::option(InstrumentFamily::Option)]
    fn derivative_split_fee_survives_sparse_cancellation_and_reordered_trades(
        #[case] family: InstrumentFamily,
    ) {
        use nautilus_model::{financial::QuoteConvention, identifiers::ClientOrderId};

        use crate::orders::tests::bond_fixture;

        let (mut verified, mut terms) = bond_fixture();
        verified.manifest.family = family;
        let (currency, payment) = if family == InstrumentFamily::Future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
            ("pt.", "-725")
        } else {
            terms.money.quotation = QuoteConvention::CurrencyPerUnit;
            ("rub", "-29")
        };
        let request = UUID4::new();
        let order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("split"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(4),
            Some(Decimal::TEN),
            11.into(),
            5,
        )
        .unwrap();
        let account = AccountId::from("TBANK_SANDBOX-account");
        let at = "1970-01-01T00:00:00.000000012Z";
        let mut status = json!({
            "orderId":"venue","orderRequestId":request.to_string(),"instrumentUid":"uid",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"4","lotsExecuted":"3","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT","executedCommission":{"currency":"rub","units":"1"},
            "stages":[{"tradeId":"A","quantity":"1","executionTime":at,
                "price":{"currency":currency,"units":"9"}}]
        });
        let partial = BrokerOrderObservation::decode(&order, status.clone(), 15.into()).unwrap();
        let mut operation = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
            "quantity":"4","quantityDone":"3","quantityRest":"1",
            "commission":{"currency":"rub","units":"-1"},"payment":{"currency":"rub","units":payment},
            "tradesInfo":{"trades":[
                {"num":"B","quantity":"2","date":at,"price":{"currency":currency,"units":"10"}},
                {"num":"A","quantity":"1","date":at,"price":{"currency":currency,"units":"9"}}
            ]}
        });
        let debit = json!({"id":"fee","parentOperationId":"venue","brokerAccountId":"account",
            "type":"OPERATION_TYPE_BROKER_FEE","state":"OPERATION_STATE_EXECUTED",
            "payment":{"currency":"rub","units":"-1"}});
        let proof = |row: &Value, fee: &Value| {
            reports::SandboxSettlementEvidence::new(&verified, &terms, row.clone(), Some(fee))
                .unwrap()
        };
        let evidence = proof(&operation, &debit);
        let (flow, stages) = evidence
            .working_execution(account, &order, &partial, &verified, &partial.stages)
            .unwrap();
        assert_eq!(
            flow.cash_principal.is_none(),
            family == InstrumentFamily::Future
        );
        assert_eq!(stages.len(), 2);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("split.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order.clone()).unwrap();
        journal.observe(partial).unwrap();
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        status["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        status["stages"] = json!([]);
        let terminal = BrokerOrderObservation::decode(&order, status, 17.into()).unwrap();
        journal.observe(terminal).unwrap();
        let saved = std::fs::read(&path).unwrap();
        let mut wrong = debit.clone();
        wrong["payment"]["nano"] = json!(-1);
        assert!(
            journal
                .retain_sandbox_settlements(vec![(request, proof(&operation, &wrong))])
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), saved);
        journal
            .retain_sandbox_settlements(vec![(request, evidence)])
            .unwrap();
        drop(journal);
        let settled = std::fs::read(&path).unwrap();
        operation["tradesInfo"]["trades"]
            .as_array_mut()
            .unwrap()
            .reverse();
        let replay = || {
            OrderJournal::reopen(&path, "account")
                .unwrap()
                .replay_settlements(vec![(request, proof(&operation, &debit))])
                .unwrap()
        };

        for _ in 0..2 {
            let fills = replay();
            assert_eq!(fills.len(), 2);
            assert_eq!(fills[0].trade_id.as_str(), "A");
            assert_eq!(
                fills[0].commission.as_decimal(),
                Decimal::new(333_333_333, 9)
            );
            assert_eq!(fills[1].trade_id.as_str(), "B");
            assert_eq!(
                fills[1].commission.as_decimal(),
                Decimal::new(666_666_667, 9)
            );
            assert_eq!(std::fs::read(&path).unwrap(), settled);
        }
    }

    #[rstest]
    #[case::futures(true, true)]
    #[case::options(false, false)]
    #[case::future_option(true, false)]
    #[case::option_future(false, true)]
    fn derivative_settlement_batch_replays_per_contract(#[case] first: bool, #[case] second: bool) {
        use nautilus_model::{financial::QuoteConvention, identifiers::ClientOrderId};

        use crate::{execution_client::TBankReconciliationConfig, orders::tests::bond_fixture};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("contracts.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let mut instruments = Vec::new();
        let mut terms = Vec::new();
        let mut rows = Vec::new();
        let mut proofs = Vec::new();

        for (code, future) in [("A", first), ("B", second)] {
            let (mut item, mut dated) = bond_fixture();
            let (currency, payment) = if future {
                item.manifest.family = InstrumentFamily::Future;
                dated.money.quotation = QuoteConvention::Points {
                    tick_value: Decimal::new(25, 2),
                };
                ("pt.", -250_i64)
            } else {
                item.manifest.family = InstrumentFamily::Option;
                dated.money.quotation = QuoteConvention::CurrencyPerUnit;
                ("rub", -10)
            };
            dated.instrument = format!("{code}.MOEX").parse().unwrap();
            item.manifest.mapping.instrument = dated.instrument;
            item.manifest.mapping.uid = code.into();
            item.manifest.position_uid = format!("position-{code}");
            item.terms_id = code.into();
            dated.id = item.terms_id.clone();
            let request = UUID4::new();
            let order = PreparedOrder::prepare(
                "account",
                request,
                ClientOrderId::from(code),
                &item,
                &dated,
                OrderSide::Buy,
                OrderInstruction::LimitIoc,
                Decimal::ONE,
                Some(Decimal::from(11)),
                11.into(),
                5,
            )
            .unwrap();
            let obs = BrokerOrderObservation::decode(&order, json!({
                "orderId":code,"orderRequestId":request.to_string(),"instrumentUid":code,
                "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL","lotsRequested":"1",
                "lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY","orderType":"ORDER_TYPE_LIMIT",
                "executedCommission":{"currency":"rub","units":"0"}
            }),20.into()).unwrap();
            journal.admit_submit(order).unwrap();
            journal
                .observe_with_ioc_total(obs, Some(-i128::from(payment) * 1_000_000_000))
                .unwrap();
            let row = json!({
                "id":code,"brokerAccountId":"account","instrumentUid":code,"positionUid":item.manifest.position_uid,
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
                "quantity":"1","quantityDone":"1","quantityRest":"0",
                "commission":{"currency":"rub","units":"0"},"payment":{"currency":"rub","units":payment.to_string()},
                "tradesInfo":{"trades":[{"num":"42","quantity":"1",
                    "date":"1970-01-01T00:00:00.000000013Z","price":{"currency":currency,"units":"10"}}]}
            });
            proofs.push((
                request,
                reports::SandboxSettlementEvidence::new(&item, &dated, row.clone(), None).unwrap(),
            ));
            rows.push(row);
            instruments.push(item);
            terms.push(dated);
        }
        let before = std::fs::read(&path).unwrap();

        for different_venue in [true, false] {
            let mut item = instruments[1].clone();
            let mut dated = terms[1].clone();

            if different_venue {
                dated.instrument = "B.OTHER".parse().unwrap();
                item.manifest.mapping.instrument = dated.instrument;
            } else {
                item.manifest.family = InstrumentFamily::Currency;
            }
            let foreign =
                reports::SandboxSettlementEvidence::new(&item, &dated, rows[1].clone(), None)
                    .unwrap();
            assert!(!proofs[0].1.shares_scope(&foreign));
            assert!(!foreign.shares_scope(&proofs[0].1));
        }

        for change in ["position", "grid", "available", "start", "end"] {
            let mut item = instruments[1].clone();
            let mut dated = terms[1].clone();
            let mut row = rows[1].clone();

            match change {
                "position" => {
                    item.manifest.position_uid = "foreign".into();
                    row["positionUid"] = json!("foreign");
                }
                "grid" => {
                    item.min_price_increment = Decimal::new(5, 2);
                    dated.money.price_increment = item.min_price_increment;
                }
                "available" => dated.available_at = 12.into(),
                "start" => dated.effective_from = 12.into(),
                "end" => dated.effective_to = Some(11.into()),
                _ => unreachable!(),
            }
            let mut invalid = proofs.clone();
            invalid[1].1 =
                reports::SandboxSettlementEvidence::new(&item, &dated, row, None).unwrap();
            assert!(
                journal.retain_sandbox_settlements(invalid).is_err(),
                "{change}"
            );
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
        let mut invalid = proofs.clone();
        let mut conflict = rows[1].clone();
        conflict["payment"]["nano"] = json!(-1);
        invalid[1].1 =
            reports::SandboxSettlementEvidence::new(&instruments[1], &terms[1], conflict, None)
                .unwrap();
        assert!(journal.retain_sandbox_settlements(invalid).is_err());
        drop(journal);
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments,
            },
            terms,
            max_age_ns: 100,
        };
        rows.reverse();
        let fills = config.replay_settled_fills(rows.clone()).unwrap();
        assert_eq!(fills.len(), 2);
        assert_ne!(fills[0].instrument_id, fills[1].instrument_id);
        assert_eq!(fills[0].trade_id, fills[1].trade_id);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        journal.retain_sandbox_settlements(proofs.clone()).unwrap();
        drop(journal);
        let after = std::fs::read(&path).unwrap();
        let record: Value = serde_json::from_slice(&after[before.len()..]).unwrap();
        assert_eq!(record["SandboxSettlements"].as_array().unwrap().len(), 2);
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        journal.retain_sandbox_settlements(proofs).unwrap();
        drop(journal);
        let replay = config.replay_settled_fills(rows).unwrap();
        assert_eq!(replay.len(), fills.len());

        for (original, recovered) in fills.iter().zip(&replay) {
            assert!(fact(original).same_execution(&fact(recovered)));
        }
        assert_eq!(std::fs::read(&path).unwrap(), after);
    }

    #[rstest]
    fn sandbox_settlement_batch_is_atomic_on_conflict_and_replay() {
        use nautilus_model::identifiers::ClientOrderId;

        use crate::{
            order_journal::OrderJournal,
            orders::{
                BrokerOrderObservation, OrderInstruction, PreparedOrder, tests::bond_fixture,
            },
        };

        let (verified, mut terms) = bond_fixture();
        let source = serde_json::to_vec(&json!({
            "uid":"uid", "positionUid":"pos", "ticker":"TEST", "classCode":"TQBR",
            "exchange":"MOEX", "currency":"rub", "lot":1,
            "minPriceIncrement":{"nano":10_000_000},
            "nominal":{"currency":"rub","units":"1000"}
        }))
        .unwrap();
        terms.source_sha256 = crate::tbank::evidence_digest(&source);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("batch.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let submit = |journal: &mut OrderJournal, venue: &str| {
            let request = UUID4::new();
            let order = PreparedOrder::prepare(
                "account",
                request,
                ClientOrderId::from(venue),
                &verified,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::ONE,
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();
            let observation = BrokerOrderObservation::decode(&order, json!({
                "orderId":venue,"orderRequestId":request.to_string(),"instrumentUid":"uid",
                "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL","lotsRequested":"1",
                "lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY","orderType":"ORDER_TYPE_LIMIT",
                "executedCommission":{"currency":"rub","units":"0"}
            }),20.into()).unwrap();
            journal.admit_submit(order).unwrap();
            journal.observe(observation).unwrap();
            request
        };
        let operation = |venue: &str, trade: &str| {
            json!({
                "id":venue,"brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
                "quantity":"1","quantityDone":"1","quantityRest":"0",
                "commission":{"currency":"rub","units":"0"},"payment":{"currency":"rub","units":"-1002"},
                "accruedInt":{"currency":"rub","units":"2"},
                "tradesInfo":{"trades":[{"num":trade,"quantity":"1",
                    "date":"1970-01-01T00:00:00.000000013Z","price":{"currency":"rub","units":"1000"}}]}
            })
        };
        let proof = |venue: &str, trade: &str| {
            reports::SandboxSettlementEvidence::new(
                &verified,
                &terms,
                operation(venue, trade),
                None,
            )
            .unwrap()
        };
        let a = submit(&mut journal, "first");
        let first = (a, proof("first", "A"));
        journal
            .retain_sandbox_settlements(vec![first.clone()])
            .unwrap();
        let b = submit(&mut journal, "second");
        let c = submit(&mut journal, "third");
        let second = (b, proof("second", "B"));
        let third = (c, proof("third", "C"));
        let before = std::fs::read(&path).unwrap();

        for invalid in [
            vec![
                second.clone(),
                third.clone(),
                (a, proof("first", "changed")),
            ],
            vec![first.clone(), second.clone()],
            vec![first.clone(), second.clone(), second.clone()],
            vec![first.clone(), second.clone(), (c, proof("third", "B"))],
            vec![first.clone(), second.clone(), (c, proof("third", "A"))],
            vec![first.clone(), second.clone(), (c, proof("wrong", "C"))],
        ] {
            assert!(journal.retain_sandbox_settlements(invalid).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
        let config = TBankSandboxExecutionConfig {
            reconciliation: crate::execution_client::TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified.clone()],
            },
            terms: vec![terms.clone()],
            max_age_ns: 100,
        };
        let rows = vec![
            operation("third", "C"),
            operation("second", "B"),
            operation("first", "A"),
        ];
        let archived = |account: &str, bytes: &[u8], items: Vec<Value>| {
            TBankSandboxExecutionConfig::replay_archived_fills(
                account,
                &path,
                &verified.manifest,
                vec![terms.clone()],
                bytes,
                items,
            )
        };
        assert!(archived("account", &source, rows.clone()).is_err());
        assert!(config.replay_settled_fills(rows.clone()).is_err());
        drop(journal);

        // Only the first settlement is on disk. Replaying all three must
        // check it against the archive without persisting the other two.
        let started = clock();
        let fills = config.replay_settled_fills(rows.clone()).unwrap();
        let completed = clock();
        assert!(fills.iter().all(|fill| {
            fill.ts_event == UnixNanos::from(13_u64)
                && started <= fill.ts_init
                && fill.ts_init <= completed
                && fill.ts_init == fills[0].ts_init
        }));
        assert_eq!(
            fills
                .iter()
                .map(|fill| fill.trade_id.to_string())
                .collect::<Vec<_>>(),
            ["A", "B", "C"]
        );
        let offline = archived("account", &source, rows.clone()).unwrap();
        assert_eq!(offline.len(), fills.len());

        for (original, report) in fills.iter().zip(&offline) {
            let mut expected = fact(original);
            expected.ts_init = report.ts_init;
            assert_eq!(expected, fact(report));
        }

        assert!(archived("wrong", &source, rows.clone()).is_err());
        assert!(archived("account", &source, rows[1..].to_vec()).is_err());
        let mut changed = source;
        changed.push(b' ');
        assert!(archived("account", &changed, rows.clone()).is_err());
        let missing = config.replay_settled_fills(rows[1..].to_vec()).unwrap_err();
        assert_eq!(
            missing.downcast_ref::<ClientConnectionIssue>(),
            Some(&ClientConnectionIssue::MissingExecutionOperation)
        );

        for (index, replacement) in [
            (0, operation("third", "B")),
            (0, operation("third", "A")),
            (2, operation("first", "changed")),
            (1, operation("third", "B")),
        ] {
            let mut invalid = rows.clone();
            invalid[index] = replacement;
            assert!(config.replay_settled_fills(invalid).is_err());
        }
        let mut foreign = rows.clone();
        foreign[0]["brokerAccountId"] = json!("foreign");
        assert!(config.replay_settled_fills(foreign).is_err());
        // A posting can arrive later than the order status, but never
        // after the operation query cutoff. Check old and new settlements.
        let replay_at_cutoff = |rows| config.settlement_query().unwrap().fills(rows, 21.into());
        for index in [0, 2] {
            let mut dated = rows.clone();
            dated[index]["date"] = json!("1970-01-01T00:00:00.000000021Z");
            assert_eq!(replay_at_cutoff(dated.clone()).unwrap().len(), 3);

            for invalid in [
                json!("1970-01-01T00:00:00.000000022Z"),
                json!("1970-01-01T00:00:00Z"),
                json!("malformed"),
                Value::Null,
            ] {
                dated[index]["date"] = invalid;
                assert!(replay_at_cutoff(dated.clone()).is_err());
            }
        }
        let mut wrong_fee = rows.clone();
        wrong_fee[0]["commission"]["units"] = json!("-1");
        assert!(config.replay_settled_fills(wrong_fee).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        let all = vec![first, second, third];
        journal.retain_sandbox_settlements(all.clone()).unwrap();
        drop(journal);
        let recovered = config.replay_settled_fills(rows).unwrap();
        assert_eq!(fills.len(), recovered.len());
        for (original, replay) in fills.iter().zip(&recovered) {
            assert!(replay.ts_init >= original.ts_init);
            let mut expected = fact(original);
            expected.ts_init = replay.ts_init;
            assert_eq!(expected, fact(replay));
        }
        let after = std::fs::read(&path).unwrap();
        let record: serde_json::Value = serde_json::from_slice(&after[before.len()..]).unwrap();
        assert_eq!(record["SandboxSettlements"].as_array().unwrap().len(), 2);
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        journal.retain_sandbox_settlements(all).unwrap();
        drop(journal);
        assert_eq!(std::fs::read(&path).unwrap(), after);
        std::fs::write(&path, &after[..after.len() - 1]).unwrap();
        assert!(OrderJournal::reopen(&path, "account").is_err());
    }

    #[rstest]
    #[case::full(false, false)]
    #[case::cancelled_remainder(true, false)]
    #[case::sparse_fill(false, true)]
    #[case::sparse_cancel(true, true)]
    fn sandbox_split_bond_settlement_survives_reopen(
        #[case] cancelled: bool,
        #[case] sparse: bool,
    ) {
        use nautilus_common::messages::execution::GenerateFillReports;
        use nautilus_model::{
            identifiers::{ClientOrderId, VenueOrderId},
            types::{Price, Quantity},
        };

        use crate::{
            order_journal::OrderJournal,
            orders::{
                BrokerOrderObservation, OrderInstruction, PreparedOrder, tests::bond_fixture,
            },
        };

        let (verified, terms) = bond_fixture();
        let account = AccountId::from("TBANK_SANDBOX-account");
        let request = UUID4::new();
        let requested = if cancelled { 4 } else { 3 };
        let order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("bond"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(requested),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        let observation = BrokerOrderObservation::decode(&order, json!({
            "orderId":"venue", "orderRequestId":request.to_string(), "instrumentUid":"uid",
            "executionReportStatus":if cancelled { "EXECUTION_REPORT_STATUS_CANCELLED" } else { "EXECUTION_REPORT_STATUS_FILL" },
            "lotsRequested":requested.to_string(),"lotsExecuted":"3","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT","executedCommission":{"currency":"rub","units":"1"},
            "stages":[{"tradeId":"A","quantity":"1","executionTime":"1970-01-01T00:00:00.000000012Z",
            "price":{"currency":"rub","units":"990"}}]
        }),20.into()).unwrap();
        let mut operation = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
            "quantity":requested.to_string(),"quantityDone":"3","quantityRest":(requested-3).to_string(),
            "commission":{"currency":"rub","units":"-1"},"payment":{"currency":"rub","units":"-2996"},
            "accruedInt":{"currency":"rub","units":"6"},
            "tradesInfo":{"trades":[
                {"num":"B","quantity":"2","date":"1970-01-01T00:00:00.000000013Z","price":{"currency":"rub","units":"1000"}},
                {"num":"A","quantity":"1","date":"1970-01-01T00:00:00.000000012Z","price":{"currency":"rub","units":"990"}}
            ]}
        });
        let debit = json!({"parentOperationId":"venue","brokerAccountId":"account","type":"OPERATION_TYPE_BROKER_FEE",
            "state":"OPERATION_STATE_EXECUTED","payment":{"currency":"rub","units":"-1"}});
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bonds.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order).unwrap();
        let mut observation = observation;

        let mut pending = Vec::new();

        if sparse {
            let partial = BrokerOrderObservation {
                status: BrokerOrderStatus::Partial,
                lots_executed: 1,
                actual_commission: None,
                observed_at: 13.into(),
                order_date: Some(11.into()),
                ..observation.clone()
            };
            journal.observe(partial).unwrap();
            assert!(journal.settlement_observation(request).is_err());
            drop(journal);
            journal = OrderJournal::reopen(&path, "account").unwrap();
            pending = journal
                .class_execution_facts(
                    request,
                    &verified,
                    &TermsBook::new(vec![terms.clone()]).unwrap(),
                )
                .unwrap();
            assert_eq!(pending.len(), 1);
            let mut row = operation.clone();
            row["quantityDone"] = json!("1");
            row["quantityRest"] = json!((requested - 1).to_string());
            row["payment"]["units"] = json!("-992");
            row["accruedInt"]["units"] = json!("2");
            row["tradesInfo"]["trades"]
                .as_array_mut()
                .unwrap()
                .remove(0);
            let proof =
                reports::SandboxSettlementEvidence::new(&verified, &terms, row, Some(&debit))
                    .unwrap();
            let retained = journal.order(request).unwrap();
            let mut working = journal.latest(request).unwrap().clone();
            assert!(
                proof
                    .working_cash_flow(account, retained, &working, &pending)
                    .is_err()
            );
            working.actual_commission = observation.actual_commission;
            assert!(proof.settlement(account, retained, &working).is_err());
            assert!(
                proof
                    .working_cash_flow(account, retained, &working, &[])
                    .is_err()
            );
            let mut changed = pending.clone();
            changed[0].last_px = Price::from("98.00");
            assert!(
                proof
                    .working_cash_flow(account, retained, &working, &changed)
                    .is_err()
            );
            let flow = proof
                .working_cash_flow(account, retained, &working, &pending)
                .unwrap();
            let fill = &flow.fills[0];
            assert_eq!(cut_fact(fill, Some(fill.venue_order_id)), pending[0]);
            assert_eq!(cut_fact(fill, None), fact(fill));
            let (cash, units, _) =
                exact_ledger(4_000_000_000_000, vec![flow], verified.manifest.family)
                    .unwrap()
                    .single(verified.manifest.mapping.instrument)
                    .unwrap();
            assert_eq!(cash, 3_007_000_000_000);
            assert_eq!(units, Decimal::ONE);
            assert_eq!(pending[0].commission, FillCommission::Unknown);
            observation.stages.clear();
        }
        journal.observe(observation).unwrap();
        let mut query = GenerateFillReports::new(
            UUID4::new(),
            30.into(),
            Some(terms.instrument),
            Some(VenueOrderId::from("venue")),
            None,
            None,
            None,
            None,
            None,
        );
        assert!(journal.retained_fill_reports(&query).is_err());
        let proof = |row| {
            reports::SandboxSettlementEvidence::new(&verified, &terms, row, Some(&debit)).unwrap()
        };
        journal
            .retain_sandbox_settlements(vec![(request, proof(operation.clone()))])
            .unwrap();
        assert!(OrderJournal::read_fill_reports(&path, "account", None, &query).is_err());
        drop(journal);
        let retained = std::fs::read(&path).unwrap();

        for _ in 0..2 {
            let mut journal = OrderJournal::reopen(&path, "account").unwrap();
            journal
                .retain_sandbox_settlements(vec![(request, proof(operation.clone()))])
                .unwrap();
            let mut changed = operation.clone();
            for row in changed["tradesInfo"]["trades"].as_array_mut().unwrap() {
                if row["num"] == "B" {
                    row["num"] = json!("NEW");
                }
            }
            assert!(
                journal
                    .retain_sandbox_settlements(vec![(request, proof(changed))])
                    .is_err()
            );
            assert_eq!(std::fs::read(&path).unwrap(), retained);
            let order = journal.order(request).unwrap();
            let observation = &journal.settlement_observation(request).unwrap();
            assert_eq!(observation.stages.len(), 1);
            if sparse {
                assert!(journal.latest(request).unwrap().stages.is_empty());
                assert_eq!(observation.order_date, Some(11.into()));
            }
            let settle = |op| {
                reports::sandbox_settlement(
                    account,
                    order,
                    observation,
                    &verified,
                    &terms,
                    op,
                    Some(&debit),
                )
            };
            // The operation still balances if a different trade replaces A.
            // The earlier authenticated stage must prevent that substitution.
            let mut substituted = operation.clone();
            let trades = substituted["tradesInfo"]["trades"].as_array_mut().unwrap();
            let first = trades.iter_mut().find(|row| row["num"] == "A").unwrap();
            first["num"] = json!("C");
            assert!(settle(substituted).is_err());
            let settlement = settle(operation.clone()).unwrap();
            assert_eq!(
                settlement.accrued_interest.unwrap().amount_nanos,
                6_000_000_000
            );
            assert!(
                exact_ledger(
                    4_000_000_000_000,
                    vec![settlement.clone(), settlement.clone()],
                    verified.manifest.family,
                )
                .is_err()
            );
            let book = TermsBook::new(vec![terms.clone()]).unwrap();
            assert_eq!(
                bond_basis(std::slice::from_ref(&settlement), &book, 0)
                    .unwrap()
                    .totals,
                (2_996_000_000_000, -1_000_000_000)
            );
            let (cash, units, fills) = exact_ledger(
                4_000_000_000_000,
                vec![settlement],
                verified.manifest.family,
            )
            .unwrap()
            .single(verified.manifest.mapping.instrument)
            .unwrap();
            assert_eq!(cash, 1_003_000_000_000);
            assert_eq!(units, Decimal::from(3));
            assert_eq!(fills.len(), 2);
            if sparse {
                assert!(pending[0].same_execution(&fact(&fills[0])));
            }
            let offline = journal.retained_fill_reports(&query).unwrap();
            assert!(offline.iter().map(fact).eq(fills.iter().map(fact)));
            assert_eq!(fills[0].last_px, Price::from("99.00"));
            assert_eq!(fills[1].last_qty, Quantity::from(2));
            assert_eq!(
                fills[0].commission.as_decimal(),
                Decimal::new(333_333_333, 9)
            );
            assert_eq!(
                fills[1].commission.as_decimal(),
                Decimal::new(666_666_667, 9)
            );
            assert!(
                reports::sandbox_execution(
                    account,
                    order,
                    observation,
                    &verified,
                    &terms,
                    operation.clone(),
                    Some(&debit)
                )
                .is_err()
            );

            for (key, value) in [
                ("/quantityDone", "2"),
                ("/accruedInt/units", "2"),
                ("/payment/units", "-2995"),
                (
                    "/tradesInfo/trades/0/num",
                    operation["tradesInfo"]["trades"][1]["num"]
                        .as_str()
                        .unwrap(),
                ),
                ("/tradesInfo/trades/0/price/units", "1001"),
            ] {
                let mut wrong = operation.clone();
                *wrong.pointer_mut(key).unwrap() = json!(value);
                assert!(settle(wrong).is_err(), "{key}");
            }
            operation["tradesInfo"]["trades"]
                .as_array_mut()
                .unwrap()
                .reverse();
        }

        query.start = Some(13.into());
        query.end = query.start;
        let selected = OrderJournal::read_fill_reports(&path, "account", None, &query).unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].trade_id.as_str(), "B");
        assert_eq!(
            selected[0].commission.as_decimal(),
            Decimal::new(666_666_667, 9)
        );
        query.venue_order_id = Some(VenueOrderId::from("unknown"));
        assert!(OrderJournal::read_fill_reports(&path, "account", None, &query).is_err());
        query.venue_order_id = Some(VenueOrderId::from("venue"));
        query.instrument_id = Some(InstrumentId::from("UNKNOWN.MOEX"));
        assert!(OrderJournal::read_fill_reports(&path, "account", None, &query).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), retained);
    }

    #[rstest]
    fn bond_basis_releases_partial_title_and_carries_paid_income_across_cycles() {
        use nautilus_model::{
            enums::LiquiditySide,
            identifiers::{TradeId, VenueOrderId},
            types::{Price, Quantity},
        };
        let (_, terms) = crate::orders::tests::bond_fixture();
        let instrument = terms.instrument;
        let book = TermsBook::new(vec![terms]).unwrap();
        let currency = Currency::RUB();
        let rub = |amount: i128| ExactMoney {
            currency,
            amount_nanos: amount * 1_000_000_000,
        };
        let execution =
            |id: &str, at: u64, side, qty: u64, price: &str, accrued, payment| SandboxSettlement {
                fills: vec![FillReport::new(
                    AccountId::from("TBANK_SANDBOX-account"),
                    instrument,
                    VenueOrderId::from(id),
                    TradeId::from(id),
                    side,
                    Quantity::from(qty),
                    Price::from(price),
                    Money::from("1 RUB"),
                    LiquiditySide::NoLiquiditySide,
                    None,
                    None,
                    at.into(),
                    at.into(),
                    None,
                )],
                reported_payment: rub(payment),
                cash_principal: Some(rub(payment)),
                accrued_interest: Some(rub(accrued)),
            };
        let mut operations = vec![
            execution("B", 13, OrderSide::Sell, 1, "101.00", 3, 1013),
            execution("A", 12, OrderSide::Buy, 3, "100.00", 6, -3006),
        ];
        let coupon = 12_000_000_000;
        assert_eq!(
            bond_basis(&operations, &book, coupon).unwrap().totals,
            (2_004_000_000_000, 21_000_000_000)
        );
        operations.push(execution("C", 14, OrderSide::Sell, 2, "100.00", 8, 2008));
        assert_eq!(
            bond_basis(&operations, &book, coupon).unwrap().totals,
            (0, 24_000_000_000)
        );
        operations.push(execution("D", 15, OrderSide::Buy, 1, "99.00", 1, -991));
        assert_eq!(
            bond_basis(&operations, &book, coupon).unwrap().totals,
            (991_000_000_000, 23_000_000_000)
        );
        let history = bond_basis(&operations, &book, coupon).unwrap().history;
        assert_eq!(history.income, coupon);
        assert_eq!(history.open, -1_000_000_000);
        assert_eq!(history.closed.len(), 1);
        assert_eq!(history.closed[0].0.len(), 3);
        assert_eq!(history.closed[0].1, UnixNanos::from(14));
        assert_eq!(history.closed[0].2, 12_000_000_000);
        operations[1].reported_payment.amount_nanos += 1;
        assert!(bond_basis(&operations, &book, coupon).is_err());
    }

    #[rstest]
    fn preserves_retained_lifecycle_history() {
        let credit =
            json!({"amount_nanos": "1000000000", "type": "OPERATION_TYPE_ACCRUING_VARMARGIN"});
        let mut cut = ClassCut {
            sandbox_contracts: None,
            sandbox_risk: None,
            production_inventory: None,
            opening: Vec::new(),
            opening_at: UnixNanos::default(),
            local_units: Decimal::ONE,
            orders: vec![],
            facts: vec![],
            units: Decimal::ONE,
            balances: vec![],
            started_at: 1_u64.into(),
            at: 2_u64.into(),
            deliveries: BTreeMap::new(),
            evidence: BTreeMap::from([("operation:credit".to_owned(), credit.clone())]),
            bond: None,
            posted_margin: None,
            option_cash: None,
            opening_info: None,
            futures_margin: None,
        };
        assert!(cut.answers_query(Some(1.into()), 3.into(), 2).unwrap());
        assert!(!cut.answers_query(Some(2.into()), 3.into(), 2).unwrap());
        assert!(!cut.answers_query(None, 3.into(), 2).unwrap());
        assert!(cut.answers_query(Some(1.into()), 4.into(), 2).is_err());
        assert!(cut.answers_query(Some(1.into()), 1.into(), 2).is_err());
        let retained = AccountState::new(
            AccountId::from("TBANK_SANDBOX-test"),
            AccountType::Margin,
            vec![],
            vec![],
            true,
            UUID4::new(),
            1_u64.into(),
            1_u64.into(),
            Some(Currency::RUB()),
        )
        .with_info(Some(Params::new(
            [(
                ACCOUNT_EVIDENCE.to_owned(),
                json!({"operation:credit": credit}),
            )]
            .into(),
        )));

        assert!(cut.verify_evidence(&retained).is_ok());
        cut.evidence.insert(
            "operation:later".to_owned(),
            json!({"amount_nanos": "-500000000"}),
        );
        assert!(cut.verify_evidence(&retained).is_ok());
        cut.evidence.get_mut("operation:credit").unwrap()["amount_nanos"] = json!("500000000");
        assert!(cut.verify_evidence(&retained).is_err());
        cut.evidence.remove("operation:credit");
        assert!(cut.verify_evidence(&retained).is_err());
    }
}
