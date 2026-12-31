//! Native simulated bond execution backed by the live provider's dated publications.

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    rc::Rc,
    sync::{Arc, Mutex},
};

use anyhow::Context;
use nautilus_common::messages::execution::{
    CancelOrder, SubmitOrder,
    bond::{
        BondCommandLane, BondDaySchedule, BondDaySession, BondExecutionCandidate,
        BondStrategyEvidence, BondSubmissionEvidence, NativeBondExecution, SandboxBondRoute,
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    financial::{
        CashAuthority, ExactMoney, FinancialProjection, PublishedBondQuote, ReservedBondOrder,
        TermsBook,
    },
    identifiers::{AccountId, InstrumentId, TradeId},
    types::{Currency, Price},
};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};

use super::{BondPublication, TBankInstrumentUniverse, evidence_digest};

struct PublishedEvidence {
    publications: Arc<Mutex<HashMap<InstrumentId, BondPublication>>>,
    instrument: InstrumentId,
    book: Rc<TermsBook>,
    fee: ExactMoney,
    max_age_ns: u64,
    schedule: Option<BondDaySchedule>,
}

impl PublishedEvidence {
    fn quote(
        &self,
        id: InstrumentId,
        price: Price,
        now: UnixNanos,
    ) -> anyhow::Result<Option<PublishedBondQuote>> {
        anyhow::ensure!(id == self.instrument, "wrong sandbox bond issue");
        let publications = self
            .publications
            .lock()
            .map_err(|_| anyhow::anyhow!("bond publication lock poisoned"))?;
        let current = publications
            .get(&id)
            .context("missing live RUB bond publication")?;
        anyhow::ensure!(
            current.book.publications(id).eq(self.book.publications(id))
                && current.bond.currency() == Currency::RUB()
                && current.bond.nominal_currency() == Currency::RUB(),
            "sandbox bond terms changed"
        );
        current.bond.validate_observation_price(price)?;
        if !current.is_fresh(now, self.max_age_ns)? {
            return Ok(None);
        }
        current
            .published_quote(&current.bond, price.as_decimal(), now, self.max_age_ns)
            .map(Some)
    }
}

impl BondStrategyEvidence for PublishedEvidence {
    fn day_schedule(&self) -> Option<&BondDaySchedule> {
        self.schedule.as_ref()
    }

    fn limit_terms(
        &self,
        instrument: InstrumentId,
        price: Price,
        now: UnixNanos,
    ) -> anyhow::Result<(&TermsBook, PublishedBondQuote, ExactMoney)> {
        let quote = self
            .quote(instrument, price, now)?
            .context("stale sandbox bond publication")?;
        Ok((&self.book, quote, self.fee))
    }

    fn submission(
        &self,
        command: &SubmitOrder,
        now: UnixNanos,
    ) -> anyhow::Result<BondSubmissionEvidence> {
        let price = command
            .order_init
            .price
            .context("missing simulated bond limit")?;
        let (_, quote, _) = self.limit_terms(command.instrument_id, price, now)?;
        let source_sha256 = evidence_digest(&serde_json::to_vec(&(
            "sandbox-bond-submit",
            command,
            &quote,
            self.fee,
        ))?);
        Ok(BondSubmissionEvidence {
            quote,
            fee_bound: self.fee,
            source_sha256,
        })
    }

    fn replacement(
        &self,
        order: &ReservedBondOrder,
        price: Price,
        _remaining: Decimal,
        now: UnixNanos,
    ) -> anyhow::Result<PublishedBondQuote> {
        anyhow::ensure!(
            order.fee_bound.currency == self.fee.currency
                && (order.fee_bound == self.fee || order.fee_bound.amount_nanos == 0),
            "unexpected sandbox bond replacement fee"
        );
        self.quote(order.limit.instrument, price, now)?
            .context("stale sandbox bond publication")
    }

    fn automatic_execution_enabled(&self) -> bool {
        true
    }

    fn partial_execution_enabled(&self) -> bool {
        true
    }

    fn execution(
        &self,
        candidate: &BondExecutionCandidate<'_>,
    ) -> anyhow::Result<Option<NativeBondExecution>> {
        let order = candidate.reservation;
        anyhow::ensure!(
            candidate.quantity > Decimal::ZERO
                && candidate.quantity <= order.delta.abs()
                && candidate
                    .quantity
                    .checked_rem(order.bond.lot_size())
                    .is_some_and(|r| r.is_zero())
                && order.fee_bound.currency == self.fee.currency
                && (order.fee_bound == self.fee || order.fee_bound.amount_nanos == 0)
                && order.bond.id() == candidate.instrument,
            "invalid simulated bond reservation"
        );
        let Some(quote) = self.quote(candidate.instrument, candidate.clean_price, candidate.now)?
        else {
            return Ok(None);
        };
        anyhow::ensure!(
            quote.settlement_at == order.limit.settlement_at
                && quote.terms_id == order.limit.terms_id
                && quote.accrued_per_bond == order.limit.accrued_per_bond,
            "sandbox bond settlement changed"
        );
        let digest = Sha256::digest(serde_json::to_vec(&(
            "sandbox-bond-fill",
            &order.source_sha256,
            order.reservation_sequence,
            candidate.client_order_id,
            order.delta,
            candidate.quantity,
            &quote,
            order.fee_bound,
        ))?);
        let source_sha256 = format!("{digest:x}");
        Ok(Some(NativeBondExecution {
            command_id: UUID4::from_bytes(digest[..16].try_into()?),
            instrument: candidate.instrument,
            client_order_id: candidate.client_order_id,
            trade_id: TradeId::new_checked(&source_sha256[..32])?,
            quote,
            // The first fill consumes the fixed order fee. The ledger carries the remainder.
            commission: order.fee_bound,
            source_sha256,
            max_age_ns: self.max_age_ns,
        }))
    }

    fn cancellation(&self, command: &CancelOrder) -> anyhow::Result<String> {
        anyhow::ensure!(
            command.instrument_id == self.instrument,
            "wrong sandbox bond cancellation"
        );
        Ok(evidence_digest(&serde_json::to_vec(&(
            "sandbox-bond-cancel",
            command,
        ))?))
    }
}

impl TBankInstrumentUniverse {
    /// Build native sandbox routes from one ISS-backed provider load.
    /// The first fill charges the fixed RUB commission once, even for a partial fill.
    /// Refreshes must preserve the wallet's dated terms. The latest publication
    /// must be fresh at both reservation and execution. Cancellation needs no quote.
    ///
    /// # Errors
    /// Returns an error if wallet ownership or fees are invalid, publications
    /// are missing or mixed, issues repeat or principal is not in RUB.
    pub fn sandbox_bond_routes(
        &self,
        instruments: &[InstrumentId],
        account: AccountId,
        projection: &Rc<RefCell<FinancialProjection>>,
        lane: &BondCommandLane,
        commission: ExactMoney,
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<SandboxBondRoute>> {
        self.sandbox_bond_routes_with_sessions(
            instruments,
            account,
            projection,
            lane,
            commission,
            max_age_ns,
            Vec::new(),
        )
    }

    /// Build calculated routes with explicit DAY validity windows per listing.
    /// Issues without a schedule retain GTD support only.
    ///
    /// # Errors
    /// Returns an error if the route, listing or schedule is invalid.
    #[expect(clippy::too_many_arguments)]
    pub fn sandbox_bond_routes_with_sessions(
        &self,
        instruments: &[InstrumentId],
        account: AccountId,
        projection: &Rc<RefCell<FinancialProjection>>,
        lane: &BondCommandLane,
        commission: ExactMoney,
        max_age_ns: u64,
        day_sessions: Vec<BondDaySession>,
    ) -> anyhow::Result<Vec<SandboxBondRoute>> {
        let mut grouped = HashMap::<_, Vec<_>>::new();

        for row in day_sessions {
            anyhow::ensure!(
                instruments.contains(&row.instrument),
                "unknown sandbox DAY instrument"
            );
            grouped.entry(row.instrument).or_default().push(row);
        }
        let mut schedules = grouped
            .into_iter()
            .map(|(id, rows)| BondDaySchedule::new(id, rows).map(|schedule| (id, schedule)))
            .collect::<anyhow::Result<HashMap<_, _>>>()?;
        let ledger = projection.try_borrow()?;
        anyhow::ensure!(
            !instruments.is_empty()
                && lane.scope.environment == "sandbox"
                && lane.scope.account == account.to_string()
                && lane.client_id.is_some()
                && ledger.scope() == &lane.scope
                && ledger.cash_authority() == CashAuthority::Calculated
                && ledger.is_single_currency_bond_book(Currency::RUB())
                && ledger
                    .balance(Currency::RUB())
                    .is_some_and(|cash| cash >= 0)
                && commission.currency == Currency::RUB()
                && commission.amount_nanos >= 0
                && (1..=120_000_000_000).contains(&max_age_ns),
            "invalid sandbox bond wallet, fee or freshness limit"
        );
        let publications = self
            .bond_publications
            .lock()
            .map_err(|_| anyhow::anyhow!("bond publication lock poisoned"))?;
        let mut seen = HashSet::new();
        let mut load = None;
        let mut versions = Vec::new();

        for &id in instruments {
            let publication = publications
                .get(&id)
                .with_context(|| format!("missing live RUB bond publication for {id}"))?;
            let first = load.get_or_insert(&publication.load);
            anyhow::ensure!(
                seen.insert(id)
                    && Arc::ptr_eq(first, &publication.load)
                    && publication.bond.currency() == Currency::RUB()
                    && publication.bond.nominal_currency() == Currency::RUB(),
                "expected distinct RUB bonds from one provider load"
            );
            versions.extend(publication.book.publications(id).cloned());
        }
        let book = Rc::new(TermsBook::new(versions)?);
        Ok(instruments
            .iter()
            .map(|&instrument| SandboxBondRoute {
                instrument,
                account,
                projection: projection.clone(),
                lane: lane.clone(),
                book: book.clone(),
                evidence: Rc::new(PublishedEvidence {
                    publications: self.bond_publications.clone(),
                    instrument,
                    book: book.clone(),
                    fee: commission,
                    schedule: schedules.remove(&instrument),
                    max_age_ns,
                }),
                max_age_ns,
            })
            .collect())
    }
}
