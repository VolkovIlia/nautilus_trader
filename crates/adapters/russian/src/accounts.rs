//! Account-scoped broker observations. No cash or position is invented from
//! absent metadata, and portfolio valuation is not a cash balance.
//! Protocol: RussianInvestments/investAPI@3eaf23a25f598fe483c913184acdbd9132bc68d2.

pub(crate) mod spot;

mod averages;
mod derivatives;
mod discovery;
mod sandbox;

use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::Context;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    financial::ExactMoney,
    identifiers::{AccountId, InstrumentId, TraderId},
    position::Position,
    reports::{FillReport, PositionStatusReport},
    types::{AccountBalance, Currency, Money},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};

pub(crate) use self::{
    derivatives::contract_operations,
    discovery::{ListingEvidence, account_family, income_instrument},
};
use crate::{
    bond_valuation::BondSettlements,
    broker_report::{BrokerReportCoverage, BrokerReportTask, validate_tasks},
    class_recovery::{ClassReservation, WorkingReservations},
    common::segment,
    history_recovery,
    provider::{InstrumentFamily, TBankInstrumentUniverse, VerifiedInstrument},
    reconciliation,
    tbank::{Environment, Quotation, TBankClient, integer},
};

/// Explicit receipt window, not a venue-effective account timestamp.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObservationWindow {
    pub started_at: UnixNanos,
    pub received_at: UnixNanos,
}

impl ObservationWindow {
    pub(crate) fn validate(
        self,
        as_of: UnixNanos,
        max_age_ns: u64,
        max_rpc_ns: u64,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.started_at <= self.received_at
                && self.received_at <= as_of
                && as_of.as_u64() - self.started_at.as_u64() <= max_age_ns
                && self.received_at.as_u64() - self.started_at.as_u64() <= max_rpc_ns,
            "stale, future or excessively slow account observation"
        );
        Ok(())
    }
}

/// Complete reported inventory row. Quantity is in native security units,
/// not lots. Imported history and acquisition basis are deliberately unknown.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Holding {
    pub instrument: InstrumentId,
    pub uid: String,
    pub position_uid: String,
    pub terms_id: String,
    pub unblocked: i64,
    pub blocked: i64,
    pub quantity: i64,
}

/// Portfolio currency rows are retained separately from reported currency money.
/// Their instrument UID is not an ISO currency code.
#[derive(Clone, Debug, PartialEq)]
pub struct ReportedCurrency {
    pub uid: String,
    pub position_uid: String,
    pub quantity: Decimal,
}

/// Current reported account access.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AccountAccess {
    pub account: String,
    pub full_access: bool,
    pub opened_at: Option<UnixNanos>,
    pub window: ObservationWindow,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct BondMarkAmounts {
    pub dirty: i128,
    pub accrued: i128,
}

/// A pair of independently read broker responses. No atomic broker snapshot is implied.
#[derive(Clone, Debug)]
pub struct AccountObservation {
    pub account: String,
    pub positions_window: ObservationWindow,
    pub portfolio_window: ObservationWindow,
    pub holdings: Vec<Holding>,
    pub money: Vec<ExactMoney>,
    pub blocked_money: Vec<ExactMoney>,
    pub currency_rows: Vec<ReportedCurrency>,
    // Only the explicit RUB ticker identifies a settlement wallet. Preserve
    // its UID and monetary block independently of the Positions snapshot.
    pub(crate) portfolio_rub: Option<(String, i128)>,
    /// Reconciled long-only securities and delivery assets, excluding settlement RUB.
    pub reported_cash_exposure_rub_nanos: Option<i128>,
    // RUB nanounits of accrued interest omitted by a clean broker total.
    // None means held bonds could not be reconciled for a purchase limit.
    pub(crate) bond_exposure_adjustment: Option<i128>,
    /// Signed daily yield from this portfolio response, when quoted in RUB.
    /// This is informational and does not establish opening equity.
    pub reported_daily_yield_rub_nanos: Option<i128>,
    pub reported_portfolio_value: Option<ExactMoney>,
    pub(crate) reported_averages: HashMap<InstrumentId, Decimal>,
    pub(crate) bond_marks: HashMap<InstrumentId, BondMarkAmounts>,
    pub(crate) futures_margin: Option<FuturesMarginObservation>,
}

#[derive(Clone, Debug)]
pub(crate) struct FuturesMarginObservation {
    pub account_indicative: Option<i128>,
    pub account_scheduled: Option<i128>,
    pub position_indicative: Option<i128>,
    pub position_scheduled: Option<i128>,
    positions: BTreeMap<InstrumentId, VariationMargin>,
}

#[derive(Clone, Debug)]
struct VariationMargin {
    indicative: Option<i128>,
    scheduled: Option<i128>,
}

impl FuturesMarginObservation {
    pub(crate) fn has_variation(&self) -> bool {
        [
            self.account_indicative,
            self.account_scheduled,
            self.position_indicative,
            self.position_scheduled,
        ]
        .into_iter()
        .chain(
            self.positions
                .values()
                .flat_map(|row| [row.indicative, row.scheduled]),
        )
        .flatten()
        .any(|amount| amount != 0)
    }

    pub(crate) fn account_info(&self) -> (String, Value) {
        let nanos = |amount: Option<i128>| amount.map(|value| value.to_string());
        let positions = self
            .positions
            .iter()
            .map(|(id, margin)| {
                (
                    id.to_string(),
                    json!({
                        "indicative_nanos": nanos(margin.indicative),
                        "scheduled_nanos": nanos(margin.scheduled),
                    }),
                )
            })
            .collect::<BTreeMap<_, _>>();
        (
            "tbank.futures_margin.v1".to_owned(),
            json!({
                "account_indicative_nanos": nanos(self.account_indicative),
                "account_scheduled_nanos": nanos(self.account_scheduled),
                "position_indicative_nanos": nanos(self.position_indicative),
                "position_scheduled_nanos": nanos(self.position_scheduled),
                "positions": positions,
            }),
        )
    }
}

#[derive(Deserialize)]
pub(crate) struct WireMoney {
    currency: String,
    #[serde(flatten)]
    value: Quotation,
}
impl WireMoney {
    pub(crate) fn exact(self) -> anyhow::Result<ExactMoney> {
        let d = self.value.decimal()?;
        // Quotation decoding is exactly scale 9, not floating point.
        anyhow::ensure!(d.scale() == 9, "unexpected money precision");
        Ok(ExactMoney {
            currency: self.currency.to_ascii_uppercase().parse::<Currency>()?,
            amount_nanos: d.mantissa(),
        })
    }
}
#[derive(Deserialize)]
struct Accounts {
    accounts: Vec<WireAccount>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireAccount {
    id: String,
    status: String,
    access_level: String,
    opened_date: Option<jiff::Timestamp>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PositionRow {
    instrument_uid: String,
    position_uid: String,
    balance: Option<Value>,
    blocked: Option<Value>,
    #[serde(default)]
    exchange_blocked: bool,
    #[serde(default)]
    instrument_type: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Positions {
    account_id: String,
    #[serde(default)]
    limits_loading_in_progress: bool,
    #[serde(default)]
    money: Vec<WireMoney>,
    #[serde(default)]
    blocked: Vec<WireMoney>,
    #[serde(default)]
    securities: Vec<PositionRow>,
    #[serde(default)]
    futures: Vec<PositionRow>,
    #[serde(default)]
    options: Vec<PositionRow>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PortfolioRow {
    instrument_uid: String,
    position_uid: String,
    instrument_type: String,
    #[serde(default)]
    ticker: String,
    #[serde(default)]
    class_code: String,
    quantity: Quotation,
    #[serde(default)]
    blocked: bool,
    blocked_lots: Option<Quotation>,
    average_position_price: Option<Value>,
    current_price: Option<Value>,
    current_nkd: Option<Value>,
    var_margin: Option<WireMoney>,
    var_margin_settled: Option<WireMoney>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Portfolio {
    account_id: String,
    #[serde(default)]
    positions: Vec<PortfolioRow>,
    #[serde(default)]
    virtual_positions: Vec<Value>,
    total_amount_portfolio: Option<WireMoney>,
    total_var_margin: Option<WireMoney>,
    total_var_margin_settled: Option<WireMoney>,
}

// Decode independently so markets without a RUB cash valuation can still reconcile.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CashValuation {
    total_amount_shares: WireMoney,
    total_amount_bonds: WireMoney,
    total_amount_etf: WireMoney,
    total_amount_currencies: WireMoney,
    total_amount_futures: Option<WireMoney>,
    total_amount_options: Option<WireMoney>,
    total_amount_sp: Option<WireMoney>,
}

// Some broker totals include accrued interest and others report only clean value.
fn bond_marks(
    rows: &[(InstrumentId, PortfolioRow, i64)],
    exposure: i128,
) -> Option<HashMap<InstrumentId, BondMarkAmounts>> {
    let rub = |value: &Value| {
        let amount = serde_json::from_value::<WireMoney>(value.clone())
            .ok()?
            .exact()
            .ok()?;
        (amount.currency == Currency::RUB() && amount.amount_nanos >= 0)
            .then_some(amount.amount_nanos)
    };
    let mut marks = HashMap::new();
    let mut clean_total = 0_i128;
    let mut dirty_total = 0_i128;

    for (instrument, row, quantity) in rows {
        let clean = rub(row.current_price.as_ref()?)?.checked_mul(i128::from(*quantity))?;
        let accrued = rub(row.current_nkd.as_ref()?)?.checked_mul(i128::from(*quantity))?;
        let dirty = clean.checked_add(accrued)?;

        if clean <= 0
            || marks
                .insert(*instrument, BondMarkAmounts { dirty, accrued })
                .is_some()
        {
            return None;
        }
        clean_total = clean_total.checked_add(clean)?;
        dirty_total = dirty_total.checked_add(dirty)?;
    }
    (clean_total == exposure || dirty_total == exposure).then_some(marks)
}

// Portfolio prices are RUB per custody unit. The exchange quote nominal
// applies to order prices only. An absent mark must not turn a holding into cash.
fn delivery_mark(row: &PortfolioRow, item: &VerifiedInstrument, quantity: Decimal) -> Option<i128> {
    if quantity.is_zero() {
        return Some(0);
    }

    if row.ticker != item.manifest.ticker
        || row.blocked
        || !quantity.is_integer()
        || quantity.is_sign_negative()
    {
        return None;
    }
    let price = serde_json::from_value::<WireMoney>(row.current_price.clone()?)
        .ok()?
        .exact()
        .ok()?;

    if price.currency != Currency::RUB() || price.amount_nanos <= 0 {
        return None;
    }
    price
        .amount_nanos
        .checked_mul(i128::try_from(quantity).ok()?)
}

impl CashValuation {
    fn exposure(
        self,
        account: &AccountObservation,
        by_uid: &HashMap<&str, &VerifiedInstrument>,
        verified: &[VerifiedInstrument],
        delivery: Option<i128>,
    ) -> Option<i128> {
        fn rub(value: WireMoney) -> Option<i128> {
            let money = value.exact().ok()?;
            (money.currency == Currency::RUB() && money.amount_nanos >= 0)
                .then_some(money.amount_nanos)
        }

        for other in [
            self.total_amount_futures,
            self.total_amount_options,
            self.total_amount_sp,
        ]
        .into_iter()
        .flatten()
        {
            if rub(other)? != 0 {
                return None;
            }
        }
        let mut held = Vec::new();

        for holding in &account.holdings {
            let family = by_uid.get(holding.uid.as_str())?.manifest.family;
            if holding.unblocked < 0
                || !matches!(
                    family,
                    InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
                )
            {
                return None;
            }

            if holding.quantity > 0 {
                held.push(family);
            }
        }
        let mut marked = 0_i128;

        for (family, value) in [
            (InstrumentFamily::Share, self.total_amount_shares),
            (InstrumentFamily::Bond, self.total_amount_bonds),
            (InstrumentFamily::Fund, self.total_amount_etf),
        ] {
            let amount = rub(value)?;
            if held.contains(&family) != (amount > 0) {
                return None;
            }
            marked = marked.checked_add(amount)?;
        }
        let delivery = delivery?;
        let has_delivery = verified
            .iter()
            .any(|item| item.manifest.family == InstrumentFamily::Currency);

        if has_delivery {
            account.delivery_positions(verified).ok()?;
            account.delivery_rub_balance().ok()?;
        }
        let wallet = account
            .money
            .iter()
            .chain(&account.blocked_money)
            .filter(|money| !has_delivery || money.currency == Currency::RUB())
            .try_fold(0_i128, |sum, money| {
                if money.currency != Currency::RUB() || money.amount_nanos < 0 {
                    return None;
                }
                sum.checked_add(money.amount_nanos)
            })?;
        marked = marked.checked_add(delivery)?;
        let equity = account.reported_portfolio_value.as_ref()?;
        (equity.currency == Currency::RUB()
            && rub(self.total_amount_currencies)? == wallet.checked_add(delivery)?
            && marked.checked_add(wallet)? == equity.amount_nanos)
            .then_some(marked)
    }
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

fn cash(rows: Vec<WireMoney>, blocked: bool) -> anyhow::Result<Vec<ExactMoney>> {
    let mut seen = HashSet::new();
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let m = row.exact()?;
        anyhow::ensure!(seen.insert(m.currency), "duplicate reported currency");
        anyhow::ensure!(!blocked || m.amount_nanos >= 0, "negative blocked money");
        result.push(m);
    }
    result.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
    Ok(result)
}

fn access(account: &str, value: Value, window: ObservationWindow) -> anyhow::Result<AccountAccess> {
    account_rows(value, window, Some(account))?
        .pop()
        .context("configured broker account absent")
}

fn account_rows(
    value: Value,
    window: ObservationWindow,
    selected: Option<&str>,
) -> anyhow::Result<Vec<AccountAccess>> {
    let response: Accounts = serde_json::from_value(value)?;
    let mut seen = HashSet::new();
    let mut result = Vec::new();

    for row in response.accounts {
        anyhow::ensure!(
            !row.id.is_empty() && seen.insert(row.id.clone()),
            "duplicate or missing account identity"
        );

        if let Some(account) = selected {
            if row.id != account {
                continue;
            }
        } else if row.status != "ACCOUNT_STATUS_OPEN" {
            continue;
        }
        anyhow::ensure!(row.status == "ACCOUNT_STATUS_OPEN", "account is not open");
        let full_access = match row.access_level.as_str() {
            "ACCOUNT_ACCESS_LEVEL_FULL_ACCESS" => true,
            "ACCOUNT_ACCESS_LEVEL_READ_ONLY" => false,
            _ => anyhow::bail!("account access unavailable"),
        };
        let opened_at = row
            .opened_date
            .map(nautilus_core::datetime::try_datetime_to_unix_nanos)
            .transpose()?;
        result.push(AccountAccess {
            account: row.id,
            full_access,
            opened_at,
            window,
        });
    }
    Ok(result)
}

fn open_account_rows(
    value: Value,
    window: ObservationWindow,
    environment: crate::tbank::Environment,
) -> anyhow::Result<Vec<(AccountId, AccountAccess)>> {
    anyhow::ensure!(
        window.started_at <= window.received_at,
        "account observation clock regressed"
    );
    account_rows(value, window, None)?
        .into_iter()
        .map(|row| {
            anyhow::ensure!(
                row.opened_at
                    .is_none_or(|opened| opened <= window.received_at),
                "account opening is later than the observation"
            );
            Ok((environment.account_id(&row.account)?, row))
        })
        .collect()
}

fn family_name(family: InstrumentFamily) -> &'static str {
    match family {
        InstrumentFamily::Share => "share",
        InstrumentFamily::Fund => "etf",
        InstrumentFamily::Currency => "currency",
        InstrumentFamily::Bond => "bond",
        InstrumentFamily::Future => "futures",
        InstrumentFamily::Option => "option",
    }
}

// Despite the API field name blocked_lots, the Operations contract reports
// blocked security units (not lots). Never multiply these values by lot size.
// Exchange/depository restrictions are distinct and remain unsupported.
fn verify_portfolio_blocked_units(
    exchange_blocked: bool,
    blocked_units: Option<&Quotation>,
    expected: i64,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !exchange_blocked && expected >= 0,
        "exchange-blocked or invalid portfolio holding"
    );
    let observed = blocked_units
        .map(Quotation::decimal)
        .transpose()?
        .unwrap_or(Decimal::ZERO);
    anyhow::ensure!(
        observed == Decimal::from(expected),
        "portfolio and Positions blocked units disagree"
    );
    Ok(())
}

pub(crate) fn decode(
    account: &str,
    positions: Value,
    portfolio: Value,
    verified: &[VerifiedInstrument],
    windows: (ObservationWindow, ObservationWindow),
) -> anyhow::Result<AccountObservation> {
    decode_scoped(account, positions, portfolio, verified, windows, None)
}

// Unlike a general account read, class recovery has one settlement wallet
// and at most one deliverable asset. Inspect tickers before normalization
// discards them. A blocked RUB row also passes the reservation checks below,
// which distinguish futures collateral from a separate order reserve.
fn verify_class_wallets(
    portfolio: &Portfolio,
    verified: &[VerifiedInstrument],
    money: &[ExactMoney],
    blocked: &[ExactMoney],
    contract_orders: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        contract_orders
            || verified.len() == 1
            || (!verified.is_empty()
                && verified
                    .iter()
                    .all(|item| item.manifest.family == InstrumentFamily::Currency)),
        "expected a single instrument, derivative purchases or a delivery portfolio"
    );
    let rub = Currency::RUB();
    let wallet = money
        .iter()
        .find(|row| row.currency == rub)
        .context("missing class RUB wallet")?;
    let locked = blocked
        .iter()
        .find(|row| row.currency == rub)
        .map_or(0, |row| row.amount_nanos);
    let mut found = false;

    for row in portfolio
        .positions
        .iter()
        .filter(|row| row.instrument_type == "currency")
    {
        anyhow::ensure!(
            row.current_price
                .as_ref()
                .is_none_or(|price| price["currency"] == "rub"),
            "unexpected class portfolio quote currency"
        );

        if row.ticker == "RUB000UTSTOM" {
            anyhow::ensure!(
                !found
                    && verified
                        .iter()
                        .all(|item| row.instrument_uid != item.manifest.mapping.uid
                            && row.position_uid != item.manifest.position_uid),
                "duplicate or conflicting class RUB identity"
            );
            let reserved = row
                .blocked_lots
                .as_ref()
                .map(Quotation::decimal)
                .transpose()?
                .unwrap_or_default();
            anyhow::ensure!(
                reserved == Decimal::try_from_i128_with_scale(locked, 9)?
                    && (locked != 0
                        || row.quantity.decimal()?
                            == Decimal::try_from_i128_with_scale(wallet.amount_nanos, 9)?),
                "class RUB portfolio differs from Positions"
            );
            found = true;
        } else {
            anyhow::ensure!(
                verified.iter().any(|item| {
                    let manifest = &item.manifest;
                    manifest.family == InstrumentFamily::Currency
                        && row.instrument_uid == manifest.mapping.uid
                        && row.position_uid == manifest.position_uid
                        && row.ticker == manifest.ticker
                }),
                "unscoped class portfolio currency"
            );
        }
    }
    anyhow::ensure!(found, "missing class RUB portfolio row");
    Ok(())
}

// A broker wallet is fungible across boards. Never attribute it to a
// listing from its symbol, or use the settlement currency as delivery.
pub(crate) fn delivery_asset(item: &VerifiedInstrument) -> anyhow::Result<Currency> {
    let source = &item.source["instrument"];
    anyhow::ensure!(
        item.manifest.family == InstrumentFamily::Currency
            && item.manifest.mapping.size_precision == 0
            && source["currency"]
                .as_str()
                .is_some_and(|code| code.eq_ignore_ascii_case("rub")),
        "expected integral RUB-settled delivery"
    );
    let nominal: WireMoney = serde_json::from_value(source["nominal"].clone())?;
    let asset = nominal.currency.to_ascii_uppercase().parse()?;
    crate::live_instruments::delivery_multiplier(asset, Currency::RUB(), nominal.value.decimal()?)?;
    Ok(asset)
}

// Delivery positions can report blockedLots in exchange lots or in
// native units. Positions.blocked is the independent native-unit authority.
fn delivery_block_matches(reported: Decimal, reserved: Decimal, lot: u32) -> bool {
    lot > 0
        && reported >= Decimal::ZERO
        && reported.is_integer()
        && (reported == reserved || reported.checked_mul(Decimal::from(lot)) == Some(reserved))
}

fn delivery_amounts(
    asset: Currency,
    money: &[ExactMoney],
    blocked: &[ExactMoney],
) -> anyhow::Result<(Decimal, Decimal)> {
    let amount = |rows: &[ExactMoney]| {
        rows.iter()
            .find(|row| row.currency == asset)
            .map_or(0, |row| row.amount_nanos)
    };
    let free = amount(money);
    let reserved = amount(blocked);
    let total = free
        .checked_add(reserved)
        .context("delivery wallet overflow")?;
    let units = Decimal::try_from_i128_with_scale(total, 9)?;
    anyhow::ensure!(
        free >= 0 && reserved >= 0 && units.is_integer(),
        "invalid delivery units"
    );
    Ok((units, Decimal::try_from_i128_with_scale(reserved, 9)?))
}

pub(crate) fn decode_scoped(
    account: &str,
    positions: Value,
    portfolio: Value,
    verified: &[VerifiedInstrument],
    windows: (ObservationWindow, ObservationWindow),
    class: Option<&WorkingReservations>,
) -> anyhow::Result<AccountObservation> {
    decode_inventory(
        account, positions, portfolio, verified, windows, class, None,
    )
}

pub(crate) fn decode_inventory(
    account: &str,
    positions: Value,
    portfolio: Value,
    verified: &[VerifiedInstrument],
    windows: (ObservationWindow, ObservationWindow),
    class: Option<&WorkingReservations>,
    priced_purchases: Option<i128>,
) -> anyhow::Result<AccountObservation> {
    let p: Positions = serde_json::from_value(positions)?;
    let valuation = CashValuation::deserialize(&portfolio).ok();
    // A missing or malformed optional metric must never become zero P&L.
    let reported_daily_yield_rub_nanos = portfolio
        .get("dailyYield")
        .and_then(|value| WireMoney::deserialize(value).ok())
        .and_then(|money| money.exact().ok())
        .filter(|money| money.currency == Currency::RUB())
        .map(|money| money.amount_nanos);
    let f: Portfolio = serde_json::from_value(portfolio)?;
    anyhow::ensure!(
        p.account_id == account && f.account_id == account,
        "broker account echo mismatch"
    );
    anyhow::ensure!(
        !p.limits_loading_in_progress && f.virtual_positions.is_empty(),
        "incomplete limits or virtual positions"
    );
    let mut by_uid = HashMap::new();
    let mut native_ids = HashSet::new();
    let mut position_ids = HashSet::new();

    for item in verified {
        anyhow::ensure!(
            by_uid
                .insert(item.manifest.mapping.uid.as_str(), item)
                .is_none()
                && native_ids.insert(item.manifest.mapping.instrument)
                && position_ids.insert(item.manifest.position_uid.as_str()),
            "duplicate verified identity"
        );
    }
    let money = cash(p.money, false)?;
    let blocked_money = cash(p.blocked, true)?;

    let contract_orders = class.is_some_and(|group| {
        group.sales.is_empty()
            && matches!(group.single, ClassReservation::Buy { .. })
            && !verified.is_empty()
            && verified.iter().all(|item| {
                matches!(
                    item.manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                )
            })
    });

    if class.is_some() {
        verify_class_wallets(&f, verified, &money, &blocked_money, contract_orders)?;
    }
    let read_delivery = class.is_none()
        && verified
            .iter()
            .any(|item| item.manifest.family == InstrumentFamily::Currency);
    let reservation = class.map_or_else(ClassReservation::default, |group| group.single);
    let mixed = class.filter(|group| !group.sales.is_empty());
    let mut holdings = Vec::new();
    let mut seen_uid = HashSet::new();
    let mut seen_position = HashSet::new();

    for (derivative_family, rows) in [
        (None, p.securities),
        (Some(InstrumentFamily::Future), p.futures),
        (Some(InstrumentFamily::Option), p.options),
    ] {
        for row in rows {
            let item = by_uid
                .get(row.instrument_uid.as_str())
                .context("unmapped broker holding")?;
            let family = item.manifest.family;
            let expected = matches!(family, InstrumentFamily::Future | InstrumentFamily::Option)
                .then_some(family);
            anyhow::ensure!(
                item.manifest.position_uid == row.position_uid
                    && expected == derivative_family
                    && (row.instrument_type.is_empty()
                        || row.instrument_type == family_name(family)),
                "holding identity or family mismatch"
            );
            anyhow::ensure!(
                !row.exchange_blocked,
                "exchange-blocked holding requires explicit handling"
            );
            anyhow::ensure!(
                seen_uid.insert(row.instrument_uid.clone())
                    && seen_position.insert(row.position_uid.clone()),
                "duplicate broker holding"
            );
            // Proto3 JSON permits omission of zero scalar fields.
            let unblocked = row.balance.as_ref().map(integer).transpose()?.unwrap_or(0);
            let blocked = row.blocked.as_ref().map(integer).transpose()?.unwrap_or(0);
            anyhow::ensure!(blocked >= 0, "negative blocked holding");
            let quantity = unblocked
                .checked_add(blocked)
                .context("holding quantity overflow")?;
            holdings.push(Holding {
                instrument: item.manifest.mapping.instrument,
                uid: row.instrument_uid,
                position_uid: row.position_uid,
                terms_id: item.terms_id.clone(),
                unblocked,
                blocked,
                quantity,
            });
        }
    }
    let holdings_by_uid: HashMap<_, _> = holdings.iter().map(|h| (h.uid.as_str(), h)).collect();
    let mut portfolio_uids = HashSet::new();
    let mut portfolio_positions = HashSet::new();
    let mut currency_rows = Vec::new();
    let mut portfolio_rub = None;
    let mut rub_reservation_matched = false;
    let mut delivery_matched = false;
    let margin_amount = |value: Option<WireMoney>| -> anyhow::Result<Option<i128>> {
        value
            .map(|row| {
                let amount = row.exact()?;
                anyhow::ensure!(
                    amount.currency == Currency::RUB(),
                    "non-RUB futures margin observation"
                );
                Ok(amount.amount_nanos)
            })
            .transpose()
    };
    let mut futures_margin = if verified.iter().any(|item| {
        matches!(
            item.manifest.family,
            InstrumentFamily::Future | InstrumentFamily::Option
        )
    }) {
        Some(FuturesMarginObservation {
            account_indicative: margin_amount(f.total_var_margin)?,
            account_scheduled: margin_amount(f.total_var_margin_settled)?,
            position_indicative: None,
            position_scheduled: None,
            positions: BTreeMap::new(),
        })
    } else {
        None
    };

    let mut reported_averages = HashMap::new();
    let mut bond_rows = Vec::new();
    let mut delivery = Some(0_i128);

    for row in f.positions {
        anyhow::ensure!(
            !row.instrument_uid.is_empty()
                && !row.position_uid.is_empty()
                && portfolio_uids.insert(row.instrument_uid.clone())
                && portfolio_positions.insert(row.position_uid.clone()),
            "duplicate or missing portfolio identity"
        );
        let quantity = row.quantity.decimal()?;
        if row.instrument_type == "currency" {
            if let Some(item) = by_uid.get(row.instrument_uid.as_str())
                && item.manifest.family == InstrumentFamily::Currency
            {
                delivery = delivery
                    .and_then(|total| total.checked_add(delivery_mark(&row, item, quantity)?));
            }
            let blocked = row
                .blocked_lots
                .as_ref()
                .map(Quotation::decimal)
                .transpose()?
                .unwrap_or_default();

            // A read-only position query can prove a blocked quantity from
            // both inventories, but cannot attribute it to a working order.
            // Class execution still requires the journal reservation below.
            if (class.is_none() || mixed.is_some())
                && let Some(item) = by_uid.get(row.instrument_uid.as_str())
                && item.manifest.family == InstrumentFamily::Currency
            {
                let asset = delivery_asset(item)?;
                let (total, reserved) = delivery_amounts(asset, &money, &blocked_money)?;
                anyhow::ensure!(
                    quantity == total
                        && row.ticker == item.manifest.ticker
                        && row.position_uid == item.manifest.position_uid
                        && !row.blocked
                        && row
                            .current_price
                            .as_ref()
                            .is_none_or(|price| price["currency"] == "rub")
                        && delivery_block_matches(
                            blocked,
                            reserved,
                            item.manifest.mapping.lot_size
                        ),
                    "delivery portfolio identity or reservation mismatch"
                );
            } else if blocked.is_zero() {
                verify_portfolio_blocked_units(row.blocked, row.blocked_lots.as_ref(), 0)?;
            } else {
                let (currency, matched, lot_size) =
                    match (reservation, by_uid.get(row.instrument_uid.as_str())) {
                        (
                            ClassReservation::Deliver {
                                asset,
                                amount_nanos,
                                ..
                            },
                            Some(item),
                        ) => {
                            anyhow::ensure!(
                                delivery_asset(item)? == asset
                                    && row.position_uid == item.manifest.position_uid
                                    && blocked_money
                                        .iter()
                                        .any(|balance| balance.currency == asset
                                            && balance.amount_nanos == amount_nanos),
                                "delivery reservation differs from retained asset"
                            );
                            (asset, &mut delivery_matched, item.manifest.mapping.lot_size)
                        }
                        _ => {
                            anyhow::ensure!(
                                row.ticker == "RUB000UTSTOM"
                                    && (matches!(
                                        reservation,
                                        ClassReservation::Buy { .. }
                                            | ClassReservation::Short { .. }
                                            | ClassReservation::Deliver { .. }
                                    ) || money.len() == 1 && blocked_money.len() == 1
                                        || read_delivery
                                        || mixed.is_some()),
                                "blocked portfolio currency lacks one scoped RUB wallet"
                            );
                            (Currency::RUB(), &mut rub_reservation_matched, 1)
                        }
                    };
                let reserve = blocked_money
                    .iter()
                    .find(|row| row.currency == currency)
                    .context("missing currency reservation")?;
                let available = money
                    .iter()
                    .find(|row| row.currency == currency)
                    .map_or(0, |row| row.amount_nanos);
                let future_guarantee_scope = holdings.iter().any(|holding| {
                    holding.quantity != 0
                        && by_uid
                            .get(holding.uid.as_str())
                            .is_some_and(|item| item.manifest.family == InstrumentFamily::Future)
                }) || matches!(verified, [instrument] if instrument.manifest.family == InstrumentFamily::Future)
                    && matches!(
                        reservation,
                        ClassReservation::Buy { .. } | ClassReservation::Short { .. }
                    );
                // Futures Positions already reports total RUB alongside the
                // guarantee block. Class recovery independently checks WithdrawLimits.
                let total = if future_guarantee_scope {
                    available
                } else {
                    available
                        .checked_add(reserve.amount_nanos)
                        .context("broker recovery wallet total overflow")?
                };
                // An unfilled futures entry can lock cash separately from position
                // collateral. Positions then reports free RUB, Portfolio reports
                // total RUB. WithdrawLimits must independently prove the split.
                let order_only = future_guarantee_scope
                    && matches!(
                        reservation,
                        ClassReservation::Buy { .. } | ClassReservation::Short { .. }
                    )
                    && holdings.iter().all(|holding| holding.quantity == 0)
                    && currency == Currency::RUB()
                    && available
                        .checked_add(reserve.amount_nanos)
                        .and_then(|value| Decimal::try_from_i128_with_scale(value, 9).ok())
                        == Some(quantity);
                // A separate order block can reduce Positions.money without deducting position collateral.
                // Keep the split provisional until WithdrawLimits confirms both parts.
                let split = (contract_orders || priced_purchases.is_some())
                    && future_guarantee_scope
                    && currency == Currency::RUB()
                    && available >= 0
                    && quantity > Decimal::try_from_i128_with_scale(available, 9)?
                    && quantity
                        < Decimal::try_from_i128_with_scale(
                            available
                                .checked_add(reserve.amount_nanos)
                                .context("derivative wallet overflow")?,
                            9,
                        )?;
                anyhow::ensure!(
                    !row.blocked
                        && !*matched
                        && (currency != Currency::RUB()
                            || money.iter().any(|row| row.currency == currency))
                        && if currency == Currency::RUB() {
                            blocked == Decimal::try_from_i128_with_scale(reserve.amount_nanos, 9)?
                        } else {
                            delivery_block_matches(
                                blocked,
                                Decimal::try_from_i128_with_scale(reserve.amount_nanos, 9)?,
                                lot_size,
                            )
                        }
                        && (split
                            || order_only
                            || quantity == Decimal::try_from_i128_with_scale(total, 9)?),
                    "portfolio currency reservation differs from Positions"
                );
                *matched = true;
            }
            anyhow::ensure!(
                !seen_uid.contains(&row.instrument_uid)
                    && !seen_position.contains(&row.position_uid),
                "portfolio currency conflicts with security inventory"
            );

            if row.ticker == "RUB000UTSTOM"
                && row
                    .current_price
                    .as_ref()
                    .is_none_or(|price| price["currency"] == "rub")
            {
                anyhow::ensure!(portfolio_rub.is_none(), "duplicate RUB portfolio wallet");
                // Quotation::decimal decodes at scale 9, including fractions of a kopeck.
                portfolio_rub = Some((row.instrument_uid.clone(), blocked.mantissa()));
            }
            currency_rows.push(ReportedCurrency {
                uid: row.instrument_uid,
                position_uid: row.position_uid,
                quantity,
            });
        } else {
            let h = holdings_by_uid
                .get(row.instrument_uid.as_str())
                .context("portfolio holding lacks Positions authority")?;
            let item = by_uid
                .get(row.instrument_uid.as_str())
                .context("unmapped portfolio row")?;
            anyhow::ensure!(
                h.blocked == 0
                    || matches!(
                        item.manifest.family,
                        InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
                    )
                    || matches!(reservation, ClassReservation::Sell { units } if units == h.blocked && verified.len() == 1),
                "encumbered non-spot holdings unsupported"
            );
            verify_portfolio_blocked_units(row.blocked, row.blocked_lots.as_ref(), h.blocked)?;
            anyhow::ensure!(
                row.position_uid == h.position_uid
                    && quantity == Decimal::from(h.quantity)
                    && row.instrument_type == family_name(item.manifest.family),
                "portfolio inventory disagrees with Positions"
            );

            if h.quantity != 0
                && let Some(price) = row.reported_average(item)
            {
                reported_averages.insert(h.instrument, price);
            }

            if item.manifest.family == InstrumentFamily::Bond && h.quantity != 0 {
                bond_rows.push((h.instrument, row, h.quantity));
            } else if matches!(
                item.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            ) && let Some(margin) = &mut futures_margin
            {
                let position = VariationMargin {
                    indicative: margin_amount(row.var_margin)?,
                    scheduled: margin_amount(row.var_margin_settled)?,
                };
                // The original scalar fields describe a single contract only.
                if verified.len() == 1 {
                    margin.position_indicative = position.indicative;
                    margin.position_scheduled = position.scheduled;
                }
                anyhow::ensure!(
                    margin.positions.insert(h.instrument, position).is_none(),
                    "duplicate derivative margin observation"
                );
            }
        }
    }

    anyhow::ensure!(
        match reservation {
            ClassReservation::Deliver {
                commission_nanos, ..
            } => delivery_matched && rub_reservation_matched == (commission_nanos > 0),
            ClassReservation::Buy { .. } | ClassReservation::Short { .. } =>
                rub_reservation_matched,
            _ => true,
        },
        "missing class reservation in portfolio"
    );

    for h in &holdings {
        anyhow::ensure!(
            h.quantity == 0 || portfolio_uids.contains(&h.uid),
            "nonzero holding absent from portfolio"
        );
    }
    holdings.sort_unstable_by(|a, b| a.uid.cmp(&b.uid));
    currency_rows.sort_unstable_by(|a, b| a.uid.cmp(&b.uid));
    let mut observation = AccountObservation {
        reported_cash_exposure_rub_nanos: None,
        bond_exposure_adjustment: bond_rows.is_empty().then_some(0),
        account: account.into(),
        positions_window: windows.0,
        portfolio_window: windows.1,
        holdings,
        money,
        blocked_money,
        currency_rows,
        portfolio_rub,
        reported_daily_yield_rub_nanos,
        reported_portfolio_value: f.total_amount_portfolio.map(WireMoney::exact).transpose()?,
        futures_margin,
        reported_averages,
        bond_marks: HashMap::new(),
    };

    if let Some(group) = mixed {
        let sales = &group.sales;
        anyhow::ensure!(
            verified.len() > 1 && observation.holdings.is_empty(),
            "invalid delivery sale scope"
        );
        observation.delivery_positions(verified)?;
        let mut expected_rub = group.purchase_block()?;

        for (&currency, sale) in sales {
            let ClassReservation::Deliver {
                asset,
                amount_nanos,
                commission_nanos,
            } = *sale
            else {
                anyhow::bail!("invalid delivery reservation");
            };
            anyhow::ensure!(
                currency == asset
                    && currency != Currency::RUB()
                    && amount_nanos > 0
                    && commission_nanos > 0
                    && observation
                        .blocked_money
                        .iter()
                        .any(|row| row.currency == asset && row.amount_nanos == amount_nanos),
                "delivery asset reservation mismatch"
            );
            expected_rub = expected_rub
                .checked_add(commission_nanos)
                .context("delivery fee overflow")?;
        }
        anyhow::ensure!(
            rub_reservation_matched
                && observation.blocked_money.iter().all(|row| {
                    if row.currency == Currency::RUB() {
                        row.amount_nanos == expected_rub
                    } else {
                        row.amount_nanos == 0 || sales.contains_key(&row.currency)
                    }
                }),
            "unexplained delivery reservation"
        );
    } else if class.is_some() && verified.len() > 1 && !contract_orders {
        observation.delivery_positions(verified)?;
        let locked = observation
            .blocked_money
            .iter()
            .find(|row| row.currency == Currency::RUB())
            .map_or(0, |row| row.amount_nanos);
        anyhow::ensure!(
            match reservation {
                ClassReservation::None => locked == 0,
                ClassReservation::Buy { minimum_nanos } => locked >= minimum_nanos,
                ClassReservation::Deliver {
                    commission_nanos, ..
                } => locked == commission_nanos,
                _ => false,
            },
            "unexplained delivery cash block"
        );
        anyhow::ensure!(
            observation.holdings.is_empty() && observation.blocked_money.iter().all(|row|
                row.amount_nanos == 0 || row.currency == Currency::RUB()
                || matches!(reservation, ClassReservation::Deliver {asset, ..} if asset == row.currency)),
            "unexplained delivery holding or reservation"
        );
    }

    if read_delivery && rub_reservation_matched {
        // A mixed wallet can include both an order's RUB block and delivery
        // units. Prove the complete wallet scope before accepting this split.
        observation.delivery_positions(verified)?;
        observation.delivery_rub_balance()?;
    }

    if let Some(valuation) = valuation {
        let bonds = valuation.total_amount_bonds.value.decimal().ok();
        observation.reported_cash_exposure_rub_nanos =
            valuation.exposure(&observation, &by_uid, verified, delivery);

        if observation.reported_cash_exposure_rub_nanos.is_some()
            && let Some(amount) = bonds
            && let Some(marks) = bond_marks(&bond_rows, amount.mantissa())
        {
            // Preserve the reported total for the equity comparison. Gross
            // limits require dirty values for both holdings and new purchases.
            observation.bond_exposure_adjustment = marks
                .values()
                .try_fold(0_i128, |total, mark| total.checked_add(mark.dirty))
                .and_then(|dirty| dirty.checked_sub(amount.mantissa()));
            observation.bond_marks = marks;
        }
    }

    if let Some(priced) = priced_purchases {
        anyhow::ensure!(
            class.is_none() && priced > 0 && observation.derivative_order_block()? == priced,
            "unverified working order block"
        );
    }
    Ok(observation)
}

impl AccountObservation {
    /// Compare two complete reads of the same account inside an explicit observation budget.
    /// This is convergence evidence, not proof of atomicity or trading readiness.
    pub fn verify_convergence(
        &self,
        later: &Self,
        as_of: UnixNanos,
        max_age_ns: u64,
        max_rpc_ns: u64,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            max_age_ns > 0 && max_rpc_ns > 0,
            "explicit observation budget required"
        );

        for w in [
            self.positions_window,
            self.portfolio_window,
            later.positions_window,
            later.portfolio_window,
        ] {
            w.validate(as_of, max_age_ns, max_rpc_ns)?;
        }
        anyhow::ensure!(
            self.account == later.account
                && self.positions_window.received_at <= self.portfolio_window.started_at
                && self.portfolio_window.received_at <= later.positions_window.started_at
                && later.positions_window.received_at <= later.portfolio_window.started_at,
            "account observation scope or chronology mismatch"
        );
        anyhow::ensure!(
            self.holdings == later.holdings
                && self.money == later.money
                && self.blocked_money == later.blocked_money
                && self.currency_rows == later.currency_rows
                && self.portfolio_rub == later.portfolio_rub,
            "account inventory changed between observations"
        );
        Ok(())
    }

    fn delivery_positions(
        &self,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<HashMap<InstrumentId, Decimal>> {
        let mut units = HashMap::new();
        let mut assets = HashSet::new();
        let mut rows: HashMap<_, _> = self
            .currency_rows
            .iter()
            .map(|row| (row.uid.as_str(), row))
            .collect();

        for item in instruments
            .iter()
            .filter(|item| item.manifest.family == InstrumentFamily::Currency)
        {
            let asset = delivery_asset(item)?;
            anyhow::ensure!(assets.insert(asset), "ambiguous delivery wallet");
            let mapping = &item.manifest.mapping;
            let position = rows.remove(mapping.uid.as_str());
            let (quantity, _) = delivery_amounts(asset, &self.money, &self.blocked_money)?;
            anyhow::ensure!(
                position.is_none_or(|row| row.position_uid == item.manifest.position_uid)
                    && position.map_or(Decimal::ZERO, |row| row.quantity) == quantity,
                "delivery wallet and portfolio position disagree"
            );
            units.insert(mapping.instrument, quantity);
        }

        if !assets.is_empty() {
            let (rub_uid, _) = self
                .portfolio_rub
                .as_ref()
                .context("missing RUB portfolio wallet")?;
            anyhow::ensure!(
                rows.len() == 1
                    && rows.get(rub_uid.as_str()).is_some_and(|rub| instruments
                        .iter()
                        .all(|item| item.manifest.mapping.uid != rub.uid
                            && item.manifest.position_uid != rub.position_uid))
                    && self.money.iter().any(|row| row.currency == Currency::RUB())
                    && self
                        .money
                        .iter()
                        .chain(&self.blocked_money)
                        .all(|row| row.amount_nanos == 0
                            || row.currency == Currency::RUB()
                            || assets.contains(&row.currency)),
                "incomplete delivery wallet scope"
            );
        }
        Ok(units)
    }

    pub(crate) fn delivery_snapshot(
        &self,
        account: AccountId,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<(Vec<AccountBalance>, Vec<PositionStatusReport>)> {
        let reports = self.security_position_reports(account, instruments, None)?;
        let mut balances = vec![self.delivery_rub_balance()?];

        for item in instruments {
            if item.manifest.family != InstrumentFamily::Currency {
                continue;
            }
            let asset = delivery_asset(item)?;
            let (total, locked) = delivery_amounts(asset, &self.money, &self.blocked_money)?;
            balances.push(AccountBalance::new_checked(
                Money::from_decimal_exact(total, asset)?,
                Money::from_decimal_exact(locked, asset)?,
                Money::from_decimal_exact(total - locked, asset)?,
            )?);
        }
        anyhow::ensure!(balances.len() > 1, "missing delivery listing");
        Ok((balances, reports))
    }

    fn delivery_rub_balance(&self) -> anyhow::Result<AccountBalance> {
        let rub = Currency::RUB();
        let free = self
            .money
            .iter()
            .find(|row| row.currency == rub)
            .context("missing delivery settlement cash")?
            .amount_nanos;
        let locked = self
            .blocked_money
            .iter()
            .find(|row| row.currency == rub)
            .map_or(0, |row| row.amount_nanos);
        let total = free
            .checked_add(locked)
            .context("delivery settlement overflow")?;
        let amount = Decimal::try_from_i128_with_scale(total, 9)?;
        anyhow::ensure!(
            free >= 0
                && locked >= 0
                && self
                    .portfolio_rub
                    .as_ref()
                    .is_some_and(|(uid, reserved)| *reserved == locked
                        && self
                            .currency_rows
                            .iter()
                            .any(|row| row.uid == *uid && row.quantity == amount)),
            "delivery settlement cash disagrees with portfolio"
        );
        Ok(AccountBalance::new_checked(
            Money::from_decimal_exact(amount, rub)?,
            Money::from_decimal_exact(Decimal::try_from_i128_with_scale(locked, 9)?, rub)?,
            Money::from_decimal_exact(Decimal::try_from_i128_with_scale(free, 9)?, rub)?,
        )?)
    }

    pub(crate) fn security_position_reports(
        &self,
        account: AccountId,
        instruments: &[VerifiedInstrument],
        requested: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        anyhow::ensure!(
            account.get_issuers_id() == self.account,
            "position account mismatch"
        );
        let mut holdings = HashMap::new();

        for holding in &self.holdings {
            anyhow::ensure!(
                holdings.insert(holding.instrument, holding).is_none(),
                "duplicate holding"
            );
        }
        let mut reports = Vec::new();
        let mut deliveries = self.delivery_positions(instruments)?;

        for item in instruments {
            let mapping = &item.manifest.mapping;
            let units = if let Some(quantity) = deliveries.remove(&mapping.instrument) {
                quantity
            } else if let Some(holding) = holdings.remove(&mapping.instrument) {
                anyhow::ensure!(
                    holding.uid == mapping.uid
                        && holding.position_uid == item.manifest.position_uid
                        && holding.terms_id == item.terms_id,
                    "broker position identity mismatch"
                );
                Decimal::from(holding.quantity)
            } else {
                Decimal::ZERO
            };

            if requested.is_none_or(|id| id == mapping.instrument) {
                reports.push(crate::reports::position_report(
                    account,
                    mapping.instrument,
                    mapping.size_precision,
                    units,
                    self.portfolio_window.received_at,
                )?);
            }
        }
        anyhow::ensure!(
            holdings.is_empty() && !reports.is_empty(),
            "incomplete position scope"
        );
        Ok(reports)
    }

    /// Match nonzero native quantities exactly. No inferred historical basis is created.
    pub fn verify_positions(&self, local: &HashMap<InstrumentId, Decimal>) -> anyhow::Result<()> {
        let observed: HashMap<_, _> = self
            .holdings
            .iter()
            .filter(|h| h.quantity != 0)
            .map(|h| (h.instrument, Decimal::from(h.quantity)))
            .collect();
        let local: HashMap<_, _> = local
            .iter()
            .filter(|(_, q)| !q.is_zero())
            .map(|(id, q)| (*id, *q))
            .collect();
        anyhow::ensure!(
            observed == local,
            "native and broker position quantities disagree"
        );
        Ok(())
    }

    pub(crate) fn recovery_cash_components(&self) -> anyhow::Result<(ExactMoney, i128)> {
        let [free] = self.money.as_slice() else {
            anyhow::bail!("one explicit RUB recovery wallet required");
        };
        anyhow::ensure!(
            free.currency.code.as_str() == "RUB" && free.amount_nanos >= 0,
            "invalid free recovery wallet"
        );
        anyhow::ensure!(
            self.blocked_money.len() <= 1
                && self
                    .blocked_money
                    .iter()
                    .all(|row| row.currency == free.currency && row.amount_nanos >= 0),
            "invalid blocked recovery wallet"
        );
        let locked = self.blocked_money.first().map_or(0, |row| row.amount_nanos);
        // Some snapshots omit currency rows altogether. If supplied, the
        // portfolio is an independent check, never a source of spendable cash.
        match (self.currency_rows.as_slice(), &self.portfolio_rub) {
            ([], None) => {}
            ([row], Some((uid, reserved))) => {
                let total = free
                    .amount_nanos
                    .checked_add(locked)
                    .context("spot wallet total overflow")?;
                anyhow::ensure!(
                    row.uid == *uid
                        && *reserved == locked
                        && row.quantity == Decimal::try_from_i128_with_scale(total, 9)?,
                    "spot portfolio and Positions wallet differ"
                );
            }
            _ => anyhow::bail!("unexpected currency in RUB spot portfolio"),
        }
        Ok((*free, locked))
    }

    pub(crate) fn recovery_cash_balance(
        &self,
        history_total: i128,
    ) -> anyhow::Result<AccountBalance> {
        let (free, locked) = self.recovery_cash_components()?;
        anyhow::ensure!(
            free.amount_nanos.checked_add(locked) == Some(history_total),
            "historical cash disagrees with broker balance"
        );
        let money = |nanos| -> anyhow::Result<Money> {
            Ok(Money::from_decimal_exact(
                Decimal::try_from_i128_with_scale(nanos, 9)?,
                free.currency,
            )?)
        };
        Ok(AccountBalance::new_checked(
            money(history_total)?,
            money(locked)?,
            money(free.amount_nanos)?,
        )?)
    }
}

/// Independent withdrawal observation. These amounts are not assumed to be
/// interchangeable with tradable cash when any encumbrance exists.
#[derive(Clone, Debug)]
pub struct WithdrawalObservation {
    pub window: ObservationWindow,
    pub money: Vec<ExactMoney>,
    pub blocked: Vec<ExactMoney>,
    pub guarantee: Vec<ExactMoney>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Withdrawal {
    #[serde(default)]
    money: Vec<WireMoney>,
    #[serde(default)]
    blocked: Vec<WireMoney>,
    #[serde(default)]
    blocked_guarantee: Vec<WireMoney>,
}
impl WithdrawalObservation {
    pub(crate) fn decode(value: Value, window: ObservationWindow) -> anyhow::Result<Self> {
        let w: Withdrawal = serde_json::from_value(value)?;
        Ok(Self {
            window,
            money: cash(w.money, false)?,
            blocked: cash(w.blocked, true)?,
            guarantee: cash(w.blocked_guarantee, true)?,
        })
    }

    // A delivery preview uses the Positions wallet only after a quiet
    // portfolio and an independent withdrawal response confirm the same cash.
    pub(crate) fn verify_delivery_cash(
        &self,
        before: &AccountObservation,
        after: &AccountObservation,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Money> {
        before.verify_convergence(after, at, max_age_ns, max_age_ns)?;
        self.window.validate(at, max_age_ns, max_age_ns)?;
        anyhow::ensure!(
            before.portfolio_window.received_at <= self.window.started_at
                && self.window.received_at <= after.positions_window.started_at,
            "delivery withdrawal outside inventory observations"
        );
        anyhow::ensure!(
            self.money == after.money
                && self.money.iter().all(|row| row.amount_nanos >= 0)
                && self
                    .blocked
                    .iter()
                    .chain(&self.guarantee)
                    .chain(&after.blocked_money)
                    .all(|row| row.amount_nanos == 0)
                && after
                    .holdings
                    .iter()
                    .all(|row| row.quantity >= 0 && row.blocked == 0),
            "delivery preview requires matching unencumbered wallets"
        );
        Ok(after.delivery_rub_balance()?.free)
    }

    // WithdrawLimits reports totals including reservations. Match the exact
    // native balances that will be published, without crediting blocked funds.
    pub(crate) fn verify_delivery_reservations(
        &self,
        balances: &[AccountBalance],
        earliest: UnixNanos,
        latest: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<()> {
        self.window.validate(latest, max_age_ns, max_age_ns)?;
        let rub = Currency::RUB();
        let currencies: HashSet<_> = balances.iter().map(|b| b.currency).collect();
        anyhow::ensure!(
            earliest <= self.window.started_at
                && balances.len() >= 2
                && currencies.len() == balances.len()
                && currencies.contains(&rub)
                && self.money.iter().any(|row| row.currency == rub)
                && self.guarantee.iter().all(|row| row.amount_nanos == 0)
                && self
                    .money
                    .iter()
                    .chain(&self.blocked)
                    .all(|row| currencies.contains(&row.currency)),
            "unexpected delivery withdrawal scope or chronology"
        );
        let amount = |rows: &[ExactMoney], currency| {
            let nanos = rows
                .iter()
                .find(|row| row.currency == currency)
                .map_or(0, |row| row.amount_nanos);
            Decimal::try_from_i128_with_scale(nanos, 9)
        };

        for balance in balances {
            let total = amount(&self.money, balance.currency)?;
            let locked = amount(&self.blocked, balance.currency)?;
            anyhow::ensure!(
                total >= locked
                    && balance.total.as_decimal() == total
                    && balance.locked.as_decimal() == locked
                    && total.checked_sub(locked) == Some(balance.free.as_decimal()),
                "delivery Positions and WithdrawLimits mismatch"
            );
        }
        Ok(())
    }

    pub(crate) fn verify_futures_guarantee(
        &self,
        inventory: &AccountObservation,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<i128> {
        self.window.validate(at, max_age_ns, max_age_ns)?;
        anyhow::ensure!(
            inventory.portfolio_window.received_at <= self.window.started_at,
            "futures guarantee observation predates portfolio"
        );
        let rub = Currency::RUB();
        let blocked = |rows: &[ExactMoney]| -> anyhow::Result<i128> {
            anyhow::ensure!(
                rows.len() <= 1
                    && rows
                        .iter()
                        .all(|row| row.currency == rub && row.amount_nanos >= 0),
                "invalid futures guarantee wallet"
            );
            Ok(rows.first().map_or(0, |row| row.amount_nanos))
        };
        let amount = blocked(&inventory.blocked_money)?;
        let guarantee = blocked(&self.guarantee)?;
        let order_only = guarantee == 0 && amount > 0;
        let total = blocked(&self.money)?;
        let wallet_matches = if order_only {
            inventory
                .holdings
                .iter()
                .all(|holding| holding.quantity == 0)
                && inventory.money.len() == 1
                && blocked(&inventory.money)?.checked_add(amount) == Some(total)
        } else {
            self.money == inventory.money && guarantee == amount
        };
        anyhow::ensure!(
            wallet_matches
                && blocked(&self.blocked)? == amount
                && (amount == 0
                    || matches!(inventory.currency_rows.as_slice(), [row]
                    if row.quantity == Decimal::try_from_i128_with_scale(total, 9)?)),
            "futures Positions and WithdrawLimits guarantee mismatch"
        );
        Ok(guarantee)
    }
}

// Verify the independent available/blocked components without deriving a
// tradable balance from a withdrawal limit or admitting any new orders.
pub(crate) fn verify_recovery_wallet_components(
    before: &AccountObservation,
    left: &WithdrawalObservation,
    after: &AccountObservation,
    right: &WithdrawalObservation,
    as_of: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<()> {
    before.verify_convergence(after, as_of, max_age_ns, max_age_ns)?;
    left.window.validate(as_of, max_age_ns, max_age_ns)?;
    right.window.validate(as_of, max_age_ns, max_age_ns)?;
    anyhow::ensure!(
        before.portfolio_window.received_at <= left.window.started_at
            && left.window.received_at <= after.positions_window.started_at
            && after.portfolio_window.received_at <= right.window.started_at,
        "recovery wallet observations out of order"
    );
    let (free, expected) = after.recovery_cash_components()?;
    // In the sandbox Positions reports the free part of the wallet,
    // while WithdrawLimits reports its total alongside the same block.
    let currency = free.currency;
    let total = ExactMoney {
        currency,
        amount_nanos: free
            .amount_nanos
            .checked_add(expected)
            .context("broker recovery wallet total overflow")?,
    };
    anyhow::ensure!(
        left.money == [total] && right.money == [total],
        "Positions and WithdrawLimits recovery totals disagree"
    );
    let blocked = |rows: &[ExactMoney]| -> anyhow::Result<i128> {
        anyhow::ensure!(
            rows.len() <= 1
                && rows
                    .iter()
                    .all(|m| m.currency == currency && m.amount_nanos >= 0),
            "invalid recovery blocked wallet"
        );
        Ok(rows.first().map_or(0, |m| m.amount_nanos))
    };
    anyhow::ensure!(
        blocked(&left.blocked)? == expected && blocked(&right.blocked)? == expected,
        "Positions and WithdrawLimits blocked money disagree"
    );
    anyhow::ensure!(
        blocked(&left.guarantee)? == 0 && blocked(&right.guarantee)? == 0,
        "futures guarantee encumbrance unsupported in spot recovery"
    );
    Ok(())
}

/// Narrow bootstrap policy: one explicit RUB wallet, no security positions,
/// no blocks, matching independent withdrawal balances and repeated reads.
/// Caller separately verifies complete ordinary/stop inventory and scope.
pub(crate) fn empty_cash_balance(
    before: &AccountObservation,
    left: &WithdrawalObservation,
    after: &AccountObservation,
    right: &WithdrawalObservation,
    as_of: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<AccountBalance> {
    anyhow::ensure!(
        after
            .holdings
            .iter()
            .all(|h| h.quantity == 0 && h.blocked == 0 && h.unblocked == 0),
        "existing holdings require explicit position adoption"
    );
    unencumbered_cash_balance(before, left, after, right, as_of, max_age_ns)
}

/// Current unencumbered RUB account check. Does not infer historical basis.
pub(crate) fn unencumbered_cash_balance(
    before: &AccountObservation,
    left: &WithdrawalObservation,
    after: &AccountObservation,
    right: &WithdrawalObservation,
    as_of: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<AccountBalance> {
    before.verify_convergence(after, as_of, max_age_ns, max_age_ns)?;
    left.window.validate(as_of, max_age_ns, max_age_ns)?;
    right.window.validate(as_of, max_age_ns, max_age_ns)?;
    anyhow::ensure!(
        before.portfolio_window.received_at <= left.window.started_at
            && left.window.received_at <= after.positions_window.started_at
            && after.portfolio_window.received_at <= right.window.started_at,
        "withdrawal/account observations out of order"
    );
    anyhow::ensure!(
        after
            .holdings
            .iter()
            .all(|h| h.quantity >= 0 && h.blocked == 0 && h.unblocked == h.quantity),
        "short or encumbered holdings unsupported"
    );
    let (free, _) = after.recovery_cash_components()?;
    anyhow::ensure!(
        left.money == after.money && right.money == after.money,
        "Positions and WithdrawLimits money disagree"
    );
    let currency = free.currency;

    for blocks in [
        &after.blocked_money,
        &left.blocked,
        &left.guarantee,
        &right.blocked,
        &right.guarantee,
    ] {
        anyhow::ensure!(
            blocks
                .iter()
                .all(|m| m.currency == currency && m.amount_nanos == 0),
            "cash or guarantee encumbrance present"
        );
    }
    let amount = Decimal::try_from_i128_with_scale(free.amount_nanos, 9)?;
    let money = Money::from_decimal_exact(amount, currency)?;
    anyhow::ensure!(
        money.as_decimal() == amount,
        "cash amount not exactly representable"
    );
    Ok(AccountBalance::new_checked(
        money,
        Money::zero(currency),
        money,
    )?)
}

#[derive(Clone, Copy)]
enum HistoryScope<'a> {
    Delivery,
    Spot {
        tasks: Option<&'a [BrokerReportTask]>,
        legacy: Option<&'a history_recovery::ReconciledSpotHistory>,
    },
}

// The first lookup uses the operation timestamp. Before reporting a changed
// request key, independently query the retained placement timestamp. Both
// responses must agree, even if the second one restores the original key.
async fn recheck_legacy_request(
    saved: &history_recovery::HistoricalSpotOrder,
    first: &Value,
    query: Value,
    read: impl AsyncFnOnce(Value) -> anyhow::Result<Value>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        first["orderId"] == saved.venue_order_id.as_str()
            && query["orderId"] == saved.venue_order_id.as_str()
            && query["orderIdType"] == "ORDER_ID_TYPE_EXCHANGE",
        "legacy exchange order identity changed"
    );

    if first["orderRequestId"] != saved.request_id {
        confirm_placement_lookup(saved, first, query, read).await?;
    }
    Ok(())
}

async fn confirm_placement_lookup(
    saved: &history_recovery::HistoricalSpotOrder,
    first: &Value,
    mut query: Value,
    read: impl AsyncFnOnce(Value) -> anyhow::Result<Value>,
) -> anyhow::Result<()> {
    query["orderDate"] = json!(saved.placed_at.to_datetime_utc().to_string());
    let repeated = read(query).await?;
    anyhow::ensure!(
        repeated == *first,
        "legacy broker order changed between execution and placement lookups"
    );
    Ok(())
}

pub(crate) struct QuietHistory {
    coverage: Option<(BrokerReportCoverage, BondSettlements)>,
    confirmed_at: UnixNanos,
    pub full_access: bool,
    pub account: AccountId,
    pub history: history_recovery::ReconciledSpotHistory,
    pub instruments: Vec<VerifiedInstrument>,
    pub started_at: UnixNanos,
    pub inventory: AccountObservation,
}

struct RawInventory {
    positions: Value,
    portfolio: Value,
    windows: (ObservationWindow, ObservationWindow),
}

impl TBankClient {
    /// Return each open account's native ID and reported access in broker order.
    /// No account is selected and no execution policy is granted.
    ///
    /// # Errors
    /// Returns an error if the request fails or the account identities, access
    /// levels or observation times are invalid.
    pub async fn open_accounts(&self) -> anyhow::Result<Vec<(AccountId, AccountAccess)>> {
        let (raw, window) = self.read_accounts().await?;
        open_account_rows(raw, window, self.environment())
    }

    pub(crate) async fn account_access(&self, account: &str) -> anyhow::Result<AccountAccess> {
        segment(account)?;
        let (raw, window) = self.read_accounts().await?;
        access(account, raw, window)
    }

    async fn read_accounts(&self) -> anyhow::Result<(Value, ObservationWindow)> {
        let started_at = now();
        let raw = match self.environment() {
            crate::tbank::Environment::Sandbox => {
                self.post("SandboxService", "GetSandboxAccounts", json!({}))
                    .await?
            }
            crate::tbank::Environment::Production => {
                self.post(
                    "UsersService",
                    "GetAccounts",
                    json!({"status": "ACCOUNT_STATUS_OPEN"}),
                )
                .await?
            }
        };
        Ok((
            raw,
            ObservationWindow {
                started_at,
                received_at: now(),
            },
        ))
    }

    /// Reads the broker withdrawal limits, including blocked cash and guarantees.
    ///
    /// # Errors
    /// Returns an error if the account is invalid, money rows are malformed or the request fails.
    pub async fn account_withdrawal(&self, account: &str) -> anyhow::Result<WithdrawalObservation> {
        segment(account)?;
        let started_at = now();
        let (service, method) = match self.environment() {
            crate::tbank::Environment::Sandbox => ("SandboxService", "GetSandboxWithdrawLimits"),
            crate::tbank::Environment::Production => ("OperationsService", "GetWithdrawLimits"),
        };
        let raw = self
            .post(service, method, json!({"accountId":account}))
            .await?;
        WithdrawalObservation::decode(
            raw,
            ObservationWindow {
                started_at,
                received_at: now(),
            },
        )
    }

    pub(crate) async fn account_no_stops(&self, account: &str) -> anyhow::Result<()> {
        segment(account)?;
        let (service, method) = match self.environment() {
            crate::tbank::Environment::Sandbox => ("SandboxService", "GetSandboxStopOrders"),
            crate::tbank::Environment::Production => ("StopOrdersService", "GetStopOrders"),
        };
        let raw = self
            .post(
                service,
                method,
                json!({"accountId":account,"status":"STOP_ORDER_STATUS_ACTIVE"}),
            )
            .await?;
        anyhow::ensure!(
            raw["stopOrders"].as_array().is_some_and(Vec::is_empty),
            "active or malformed stop inventory"
        );
        Ok(())
    }

    /// Read security, derivative and deliverable positions for a complete account universe.
    /// The provider is reverified before comparing two independent inventory reads.
    /// Delivery requires matching wallet and portfolio evidence for a unique listing.
    ///
    /// # Errors
    /// Returns an error if identities, quantities, freshness or inventory coverage disagree.
    pub async fn position_status_reports(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        segment(account)?;
        anyhow::ensure!(max_age_ns > 0, "missing position observation budget");
        universe.check_position_scope()?;
        let verified = universe.verify_all(self).await?;
        let reports = self
            .position_snapshot(account, &verified, None, max_age_ns)
            .await?;
        universe.check_inventory_terms(&verified, now())?;
        Ok(reports)
    }

    /// Reconstruct native fills from account opening for a quiet delivery account.
    /// Include listings for closed positions. Each execution requires a matching
    /// broker order, including the original request identity and final commission.
    ///
    /// # Errors
    /// Returns an error if history is incomplete, orders are active, balances
    /// change, a broker read fails or the observation budget expires.
    pub async fn delivery_fill_reports(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<Vec<FillReport>> {
        let cut = self
            .delivery_history(account, universe, max_age_ns, max_pages)
            .await?;
        cut.history
            .delivery_fill_reports(cut.account, &cut.instruments)
    }

    /// Reconstruct every external netting cycle on a quiet delivery account.
    /// Closed cycles precede later openings of the same instrument. Positions
    /// contain fill economics only, excluding account-level cash postings.
    ///
    /// # Errors
    /// Returns an error if delivery history is incomplete or inconsistent,
    /// a position cannot be represented or the observation budget expires.
    pub async fn delivery_positions(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<Vec<Position>> {
        let cut = self
            .delivery_history(account, universe, max_age_ns, max_pages)
            .await?;
        let instruments = universe.delivery_instruments(&cut.instruments)?;
        cut.history
            .delivery_positions(cut.account, trader_id, &cut.instruments, &instruments)
    }

    pub(crate) async fn delivery_history(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<QuietHistory> {
        self.quiet_history(
            account,
            universe,
            max_age_ns,
            max_pages,
            HistoryScope::Delivery,
        )
        .await
    }

    async fn quiet_history(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
        max_pages: usize,
        scope: HistoryScope<'_>,
    ) -> anyhow::Result<QuietHistory> {
        let id = self.scoped_account(account)?;
        universe.check_position_scope()?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns) && (1..=100).contains(&max_pages),
            "invalid account history budget"
        );

        if let HistoryScope::Spot { tasks, .. } = scope {
            if let Some(tasks) = tasks {
                validate_tasks(self.environment(), account, tasks)?;
            }
            universe.check_spot_inventory()?;
        }
        tokio::time::timeout(std::time::Duration::from_nanos(max_age_ns), async {
            let reports = match scope {
                HistoryScope::Spot {
                    tasks: Some(tasks), ..
                } => Some(self.execution_reports(account, tasks).await?),
                _ => None,
            };
            let access = self.account_access(account).await?;
            let opened = access.opened_at.context("missing account opening time")?;
            let (verified, boards) = universe.verify_history_with_boards(self).await?;
            // Pin the same verified schedules for the opening, both reads of
            // operations, individual order stages and the original limit.
            let quotes = reports
                .as_ref()
                .map(|pages| pages.quotes().with_boards(&boards));

            if matches!(scope, HistoryScope::Delivery) {
                anyhow::ensure!(
                    verified
                        .iter()
                        .any(|item| item.manifest.family == InstrumentFamily::Currency),
                    "missing delivery listing"
                );
            }
            self.require_quiet_account(account).await?;
            let before = self.account_observation(account, &verified).await?;
            let left = if matches!(scope, HistoryScope::Spot { .. }) {
                Some(self.account_withdrawal(account).await?)
            } else {
                None
            };
            let replay = |at, rows: Vec<Value>| {
                if matches!(scope, HistoryScope::Delivery) {
                    return history_recovery::replay_delivery(
                        id,
                        self.environment(),
                        opened,
                        at,
                        rows,
                        &before,
                        &verified,
                    );
                }

                if let Some(quotes) = quotes {
                    if let HistoryScope::Spot {
                        legacy: Some(opening),
                        ..
                    } = scope
                    {
                        opening
                            .verify_legacy_spot_cut(account, opened, &rows, &verified, quotes)?;
                    }
                    return history_recovery::replay_reported_production(
                        opened, at, rows, &before, &verified, quotes,
                    );
                }
                let replay = match self.environment() {
                    Environment::Sandbox => history_recovery::replay,
                    Environment::Production => history_recovery::replay_production,
                };
                replay(account, opened, at, rows, &before, &verified)
            };
            let at = now();
            let rows =
                reconciliation::account_operations(self, account, opened, at, max_pages).await?;
            let mut history = replay(at, rows)?;
            let by_id: HashMap<_, _> = verified
                .iter()
                .map(|item| (item.manifest.mapping.instrument, item))
                .collect();

            let mut retained = HashMap::new();

            if let HistoryScope::Spot {
                legacy: Some(opening),
                ..
            } = scope
            {
                opening.validate_opening_orders()?;

                for execution in &opening.executions {
                    let order = opening
                        .orders
                        .get(&execution.operation_id)
                        .context("missing retained legacy order")?;
                    retained.insert(&execution.operation_id, (execution, order));
                }
            }

            for execution in &mut history.executions {
                let item = by_id
                    .get(&execution.instrument_id)
                    .context("missing account history instrument")?;
                let query = execution.order_query(account, self.environment())?;
                let production = self.environment() == Environment::Production;
                let raw = self.order_state(query.clone()).await?;
                let order = if let Some(quotes) = quotes {
                    history_recovery::verify_reported_order(execution, item, raw.clone(), quotes)?
                } else {
                    history_recovery::verify_order(execution, item, raw.clone(), production, false)?
                };

                if let Some((saved, original)) = retained.remove(&execution.operation_id) {
                    let confirmed = history_recovery::verify_reported_order(
                        saved,
                        item,
                        raw.clone(),
                        quotes.context("missing legacy broker reports")?,
                    )?;
                    anyhow::ensure!(
                        confirmed == order,
                        "legacy order stages disagree with reported operation"
                    );
                    recheck_legacy_request(original, &raw, query, async |body| {
                        self.order_state(body).await
                    })
                    .await?;
                }
                execution.confirm_opening_with_quotes(&order, item, &raw, quotes)?;
                history.orders.insert(execution.operation_id.clone(), order);
            }
            anyhow::ensure!(retained.is_empty(), "missing legacy broker order");
            let end = now();
            let rows =
                reconciliation::account_operations(self, account, opened, end, max_pages).await?;
            history.verify_replay(&replay(end, rows)?)?;
            let (after, withdrawal) = if matches!(scope, HistoryScope::Spot { .. }) {
                let after = self.account_observation(account, &verified).await?;
                (after, self.account_withdrawal(account).await?)
            } else {
                let withdrawal = self.account_withdrawal(account).await?;
                (
                    self.account_observation(account, &verified).await?,
                    withdrawal,
                )
            };
            self.require_quiet_account(account).await?;
            let last = self.account_access(account).await?;
            let as_of = now();
            access.window.validate(as_of, max_age_ns, max_age_ns)?;
            last.window.validate(as_of, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                access.opened_at == last.opened_at
                    && access.full_access == last.full_access
                    && access.window.received_at <= before.positions_window.started_at
                    && before.portfolio_window.received_at <= at
                    && end <= after.positions_window.started_at
                    && after.portfolio_window.received_at <= last.window.started_at,
                "account access or chronology changed"
            );
            universe.check_inventory_terms(&verified, as_of)?;
            for board in boards.values() {
                board.check_refresh_time(as_of)?;
            }

            if let Some(left) = left {
                unencumbered_cash_balance(&before, &left, &after, &withdrawal, as_of, max_age_ns)?;
            } else {
                withdrawal.verify_delivery_cash(&before, &after, as_of, max_age_ns)?;
            }
            let coverage = reports
                .map(|pages| pages.verify(&history, &verified))
                .transpose()?;
            Ok(QuietHistory {
                coverage,
                confirmed_at: last.window.received_at,
                full_access: access.full_access,
                account: id,
                history,
                instruments: verified,
                started_at: access.window.started_at,
                inventory: after,
            })
        })
        .await
        .context("account fill history timed out")?
    }

    /// Return RUB and delivery balances alongside the positions from the same
    /// verified inventory and independent withdrawal limits. Balances follow
    /// provider order after RUB. This is
    /// a custody observation and does not authorize spending or order entry.
    ///
    /// # Errors
    /// Returns an error if no delivery listing is configured, account inventory
    /// is incomplete, balances disagree or observations exceed the time budget.
    pub async fn delivery_snapshot(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
    ) -> anyhow::Result<(Vec<AccountBalance>, Vec<PositionStatusReport>)> {
        let id = self.scoped_account(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid delivery observation budget"
        );
        universe.check_position_scope()?;
        tokio::time::timeout(std::time::Duration::from_nanos(max_age_ns), async {
            let verified = universe.verify_all(self).await?;
            anyhow::ensure!(
                verified
                    .iter()
                    .any(|item| item.manifest.family == InstrumentFamily::Currency),
                "missing delivery listing"
            );
            let before = self.account_observation(account, &verified).await?;
            let withdrawal = self.account_withdrawal(account).await?;
            before.wait_for_average_refresh(max_age_ns).await;
            let after = self.account_observation(account, &verified).await?;
            before.verify_convergence(&after, now(), max_age_ns, max_age_ns)?;
            universe.check_inventory_terms(&verified, now())?;
            let mut snapshot = after.delivery_snapshot(id, &verified)?;
            after.attach_reported_averages(&before, &mut snapshot.1);
            withdrawal.verify_delivery_reservations(
                &snapshot.0,
                before.portfolio_window.received_at,
                after.positions_window.started_at,
                max_age_ns,
            )?;
            Ok(snapshot)
        })
        .await
        .context("delivery snapshot timed out")?
    }

    pub(crate) async fn position_snapshot(
        &self,
        account: &str,
        verified: &[VerifiedInstrument],
        requested: Option<InstrumentId>,
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let id = self.scoped_account(account)?;
        let before = self.account_observation(account, verified).await?;
        before.wait_for_average_refresh(max_age_ns).await;
        let after = self.account_observation(account, verified).await?;
        before.verify_convergence(&after, now(), max_age_ns, max_age_ns)?;
        let mut reports = after.security_position_reports(id, verified, requested)?;
        after.attach_reported_averages(&before, &mut reports);
        Ok(reports)
    }

    pub(crate) async fn account_observation(
        &self,
        account: &str,
        verified: &[VerifiedInstrument],
    ) -> anyhow::Result<AccountObservation> {
        self.read_observation(account, verified, None).await
    }

    pub(crate) async fn class_observation(
        &self,
        account: &str,
        verified: &[VerifiedInstrument],
        reservation: &WorkingReservations,
    ) -> anyhow::Result<AccountObservation> {
        anyhow::ensure!(
            self.environment() == crate::tbank::Environment::Sandbox && !verified.is_empty(),
            "class recovery requires sandbox instruments"
        );
        self.read_observation(account, verified, Some(reservation))
            .await
    }

    async fn read_observation(
        &self,
        account: &str,
        verified: &[VerifiedInstrument],
        class: Option<&WorkingReservations>,
    ) -> anyhow::Result<AccountObservation> {
        let raw = self.read_inventory(account).await?;
        decode_scoped(
            account,
            raw.positions,
            raw.portfolio,
            verified,
            raw.windows,
            class,
        )
    }

    async fn read_inventory(&self, account: &str) -> anyhow::Result<RawInventory> {
        segment(account)?;
        let (service, positions_method, portfolio_method) = match self.environment() {
            crate::tbank::Environment::Sandbox => (
                "SandboxService",
                "GetSandboxPositions",
                "GetSandboxPortfolio",
            ),
            crate::tbank::Environment::Production => {
                ("OperationsService", "GetPositions", "GetPortfolio")
            }
        };
        let started_at = now();
        let positions = self
            .post(service, positions_method, json!({"accountId":account}))
            .await?;
        let positions_window = ObservationWindow {
            started_at,
            received_at: now(),
        };
        let started_at = now();
        let portfolio = self
            .post(service, portfolio_method, json!({"accountId":account}))
            .await?;
        let portfolio_window = ObservationWindow {
            started_at,
            received_at: now(),
        };
        let windows = (positions_window, portfolio_window);
        Ok(RawInventory {
            positions,
            portfolio,
            windows,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    pub(super) fn window(a: u64, b: u64) -> ObservationWindow {
        ObservationWindow {
            started_at: a.into(),
            received_at: b.into(),
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn legacy_request_recheck_uses_retained_placement_and_requires_stable_evidence() {
        use nautilus_model::{enums::OrderType, identifiers::VenueOrderId};

        let saved = history_recovery::HistoricalSpotOrder {
            venue_order_id: VenueOrderId::from("external"),
            request_id: "original".into(),
            order_type: OrderType::Market,
            placed_at: 123_456_789_u64.into(),
        };
        let query = json!({
            "accountId":"private", "orderId":"external", "orderIdType":"ORDER_ID_TYPE_EXCHANGE",
            "priceType":"PRICE_TYPE_CURRENCY", "orderDate":"1970-01-02T00:00:00Z"
        });
        let mut first =
            json!({"orderId":"external","orderRequestId":"original","lotsExecuted":"2"});
        recheck_legacy_request(&saved, &first, query.clone(), async |_| {
            panic!("unexpected lookup")
        })
        .await
        .unwrap();
        first["orderRequestId"] = json!("changed");
        let mut called = false;
        recheck_legacy_request(&saved, &first, query.clone(), async |body| {
            called = true;
            let mut expected = query.clone();
            expected["orderDate"] = json!("1970-01-01T00:00:00.123456789Z");
            assert_eq!(body, expected);
            Ok(first.clone())
        })
        .await
        .unwrap();
        assert!(called);

        for (field, value) in [
            ("orderRequestId", "original"),
            ("orderRequestId", "third"),
            ("orderId", "another"),
            ("lotsExecuted", "3"),
        ] {
            let error = recheck_legacy_request(&saved, &first, query.clone(), async |_| {
                let mut second = first.clone();
                second[field] = json!(value);
                Ok(second)
            })
            .await
            .unwrap_err();
            assert_eq!(
                error.to_string(),
                "legacy broker order changed between execution and placement lookups"
            );
        }
        assert!(
            recheck_legacy_request(&saved, &first, query.clone(), async |_| anyhow::bail!(
                "unavailable"
            ))
            .await
            .is_err()
        );
        assert!(
            recheck_legacy_request(&saved, &first, Value::Null, async |_| panic!("wrong scope"))
                .await
                .is_err()
        );
    }

    #[rstest::rstest]
    fn withdrawal_preserves_reservations_in_independent_currency_rows() {
        let stamp = window(1, 3);
        let mut response = json!({
            "money": [{"currency":"rub","units":"100","nano":1}],
            "blocked": [{"currency":"rub","units":"2"}],
            "blockedGuarantee": [{"currency":"cny","units":"3","nano":7}]
        });
        let result = WithdrawalObservation::decode(response.clone(), stamp).unwrap();
        assert_eq!(result.money[0].amount_nanos, 100_000_000_001);
        assert_eq!(result.blocked[0].amount_nanos, 2_000_000_000);
        assert_eq!(result.guarantee[0].currency.code.as_str(), "CNY");
        assert_eq!(result.guarantee[0].amount_nanos, 3_000_000_007);
        assert_eq!(result.window.received_at, stamp.received_at);

        response["blockedGuarantee"] = json!([{"currency":"rub","units":"-1"}]);
        assert!(WithdrawalObservation::decode(response.clone(), stamp).is_err());
        response["blockedGuarantee"] = json!([
            {"currency":"rub","units":"1"}, {"currency":"rub","units":"2"}
        ]);
        assert!(WithdrawalObservation::decode(response, stamp).is_err());
    }

    #[rstest::rstest]
    fn open_accounts_preserve_broker_order_and_configured_access() {
        let stamp = window(1, 3);
        let full = json!({
            "id": "first",
            "status": "ACCOUNT_STATUS_OPEN",
            "accessLevel": "ACCOUNT_ACCESS_LEVEL_FULL_ACCESS",
            "openedDate": "1970-01-01T00:00:00.000000001Z"
        });
        let read = json!({
            "id": "second",
            "status": "ACCOUNT_STATUS_OPEN",
            "accessLevel": "ACCOUNT_ACCESS_LEVEL_READ_ONLY"
        });
        let closed = json!({
            "id": "old",
            "status": "ACCOUNT_STATUS_CLOSED",
            "accessLevel": "ACCOUNT_ACCESS_LEVEL_NO_ACCESS"
        });
        let response = json!({"accounts":[read,closed,full]});
        let rows = account_rows(response.clone(), stamp, None).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].account, "second");
        assert!(!rows[0].full_access);
        assert_eq!(rows[0].opened_at, None);
        assert_eq!(rows[1], access("first", response.clone(), stamp).unwrap());
        assert_eq!(rows[1].opened_at, Some(1.into()));
        assert!(rows[1].full_access);
        assert_eq!(rows[1].window, stamp);
        assert!(access("old", response.clone(), stamp).is_err());
        assert!(access("missing", response, stamp).is_err());
        assert!(
            account_rows(json!({"accounts":[]}), stamp, None)
                .unwrap()
                .is_empty()
        );
        assert!(account_rows(json!({}), stamp, None).is_err());
        assert!(account_rows(json!({"accounts":[read,full,read]}), stamp, None).is_err());
        let unsupported =
            json!({"id":"other","status":"ACCOUNT_STATUS_OPEN","accessLevel":"unknown"});
        let raw = json!({"accounts":[full,unsupported]});
        assert!(account_rows(raw.clone(), stamp, None).is_err());
        assert_eq!(access("first", raw, stamp).unwrap(), rows[1]);
    }

    #[rstest::rstest]
    fn open_accounts_scope_native_ids_and_reject_invalid_observations() {
        use crate::tbank::Environment::{Production, Sandbox};
        let response = |id: &str| {
            json!({"accounts": [{
                "id": id, "status": "ACCOUNT_STATUS_OPEN",
                "accessLevel": "ACCOUNT_ACCESS_LEVEL_FULL_ACCESS",
                "openedDate": "1970-01-01T00:00:00.000000003Z"
            }]})
        };
        let rows = |env| open_account_rows(response("test"), window(2, 3), env).unwrap();
        let sandbox = rows(Sandbox);
        let production = rows(Production);
        assert_eq!(sandbox[0].0, AccountId::from("TBANK_SANDBOX-test"));
        assert_eq!(production[0].0, AccountId::from("TBANK_PRODUCTION-test"));
        assert_eq!(sandbox[0].1, production[0].1);
        assert!(open_account_rows(response("test"), window(4, 3), Production).is_err());
        assert!(open_account_rows(response("test"), window(1, 2), Sandbox).is_err());
        assert!(open_account_rows(response("bad/id"), window(2, 3), Sandbox).is_err());
    }

    #[rstest::rstest]
    fn delivery_cash_requires_matching_unlocked_wallets_in_sequence() {
        let cash = json!({"currency":"rub","units":"100"});
        let read =
            |start| {
                decode(
            "a", json!({"accountId":"a","money":[cash]}),
            json!({"accountId":"a","positions":[{"instrumentUid":"rub","positionUid":"rub-pos",
                "instrumentType":"currency","ticker":"RUB000UTSTOM","quantity":{"units":"100"},
                "currentPrice":{"currency":"rub","units":"1"}}]}),
            &[], (window(start,start+1),window(start+1,start+2)),
        ).unwrap()
            };
        let before = read(1);
        let mut after = read(4);
        let withdrawal = |value| WithdrawalObservation::decode(value, window(3, 4)).unwrap();
        let good = withdrawal(json!({"money":[cash]}));
        let check =
            |row: &WithdrawalObservation| row.verify_delivery_cash(&before, &after, 7.into(), 6);
        assert_eq!(check(&good).unwrap().as_decimal(), Decimal::from(100));
        assert!(
            good.verify_delivery_cash(&before, &after, 8.into(), 6)
                .is_err()
        );
        assert!(
            check(&withdrawal(
                json!({"money":[{"currency":"rub","units":"99"}]})
            ))
            .is_err()
        );

        for field in ["blocked", "blockedGuarantee"] {
            assert!(check(&withdrawal(json!({"money":[cash],field:[cash]}))).is_err());
        }

        after.currency_rows[0].quantity += Decimal::ONE;
        assert!(
            good.verify_delivery_cash(&before, &after, 7.into(), 6)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case("rub-quantity")]
    #[case("rub-absent")]
    #[case("rub-duplicate")]
    #[case("rub-uid")]
    #[case("rub-position")]
    #[case("rub-hidden-block")]
    #[case("asset-ticker")]
    #[case("asset-uid")]
    #[case("asset-position")]
    #[case("asset-price")]
    #[case("asset-unscoped")]
    #[case("extra-wallet")]
    fn class_wallets_reject_conflicting_portfolio_evidence(#[case] fault: &str) {
        let (mut verified, _) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Currency;
        verified.manifest.ticker = "CNYRUB_TOM".into();
        let mut positions = json!({"accountId":"a","money":[
            {"currency":"rub","units":"100","nano":1},
            {"currency":"cny","units":"3"}
        ]});
        let mut portfolio = json!({"accountId":"a","positions":[
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
             "ticker":"RUB000UTSTOM","currentPrice":{"currency":"rub","units":"1"},
             "quantity":{"units":"100","nano":1}},
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":"currency",
             "ticker":"CNYRUB_TOM","currentPrice":{"currency":"rub","units":"12"},
             "quantity":{"units":"3"}}
        ]});
        let read = |positions: &Value, portfolio: &Value, instrument: &VerifiedInstrument| {
            decode_scoped(
                "a",
                positions.clone(),
                portfolio.clone(),
                std::slice::from_ref(instrument),
                (window(1, 2), window(2, 3)),
                Some(&WorkingReservations::default()),
            )
        };
        read(&positions, &portfolio, &verified).unwrap();
        let rows = portfolio["positions"].as_array_mut().unwrap();

        match fault {
            "rub-quantity" => rows[0]["quantity"]["nano"] = json!(2),
            "rub-absent" => {
                rows.remove(0);
            }
            "rub-duplicate" | "extra-wallet" => {
                let mut other = rows[0].clone();
                other["instrumentUid"] = json!("foreign");
                other["positionUid"] = json!("foreign-pos");
                if fault == "extra-wallet" {
                    other["ticker"] = json!("GLDRUB_TOM");
                }
                rows.push(other);
            }
            "rub-uid" => {
                rows.truncate(1);
                rows[0]["instrumentUid"] = json!("uid");
            }
            "rub-position" => {
                rows.truncate(1);
                rows[0]["positionUid"] = json!("pos");
            }
            "rub-hidden-block" => positions["blocked"] = json!([{"currency":"rub","units":"1"}]),
            "asset-ticker" => rows[1]["ticker"] = json!("GLDRUB_TOM"),
            "asset-uid" => rows[1]["instrumentUid"] = json!("foreign"),
            "asset-position" => rows[1]["positionUid"] = json!("foreign-pos"),
            "asset-price" => rows[1]["currentPrice"]["currency"] = json!("usd"),
            "asset-unscoped" => verified.manifest.family = InstrumentFamily::Bond,
            _ => unreachable!(),
        }
        assert!(read(&positions, &portfolio, &verified).is_err());
    }

    #[rstest::rstest]
    #[case("GLDRUB_TOM", "xau")]
    #[case("SLVRUB_TOM", "xag")]
    #[case("PLTRUB_TOM", "xpt")]
    #[case("PLDRUB_TOM", "xpd")]
    fn class_wallets_preserve_metal_identity_and_delivery_units(
        #[case] ticker: &str,
        #[case] code: &str,
    ) {
        let (mut verified, _) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Currency;
        verified.manifest.ticker = ticker.into();
        let observation = decode_scoped(
            "a",
            json!({"accountId":"a","money":[
                {"currency":"rub","units":"100"}, {"currency":code,"units":"3"}
            ]}),
            json!({"accountId":"a","positions":[
                {"instrumentUid":"uid","positionUid":"pos","instrumentType":"currency",
                 "ticker":ticker,"quantity":{"units":"3"}},
                {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                 "ticker":"RUB000UTSTOM","quantity":{"units":"100"}}
            ]}),
            &[verified],
            (window(1, 2), window(2, 3)),
            Some(&WorkingReservations::default()),
        )
        .unwrap();
        let metal = observation
            .currency_rows
            .iter()
            .find(|row| row.uid == "uid")
            .unwrap();
        assert_eq!(metal.quantity, Decimal::from(3));
        assert_eq!(metal.position_uid, "pos");
    }

    #[rstest::rstest]
    fn bootstrap_requires_explicit_agreeing_unencumbered_wallets() {
        let p = json!({"accountId":"a","money":[{"currency":"rub","units":"100"}]});
        let f = json!({"accountId":"a"});
        let before = decode("a", p.clone(), f.clone(), &[], (window(1, 2), window(2, 3))).unwrap();
        let after = decode("a", p, f, &[], (window(5, 6), window(6, 7))).unwrap();
        let w = json!({"money":[{"currency":"rub","units":"100"}]});
        let left = WithdrawalObservation::decode(w.clone(), window(3, 4)).unwrap();
        let right = WithdrawalObservation::decode(w, window(7, 8)).unwrap();
        let balance = empty_cash_balance(&before, &left, &after, &right, 8_u64.into(), 10).unwrap();
        assert_eq!(balance.total.as_decimal(), Decimal::from(100));
        assert_eq!(balance.free, balance.total);
        assert!(balance.locked.as_decimal().is_zero());
        let blocked = WithdrawalObservation::decode(
            json!({"money":[{"currency":"rub","units":"100"}],
            "blockedGuarantee":[{"currency":"rub","units":"1"}]}),
            window(7, 8),
        )
        .unwrap();
        assert!(empty_cash_balance(&before, &left, &after, &blocked, 8_u64.into(), 10).is_err());
        let absent = WithdrawalObservation::decode(json!({}), window(7, 8)).unwrap();
        assert!(empty_cash_balance(&before, &left, &after, &absent, 8_u64.into(), 10).is_err());
    }

    #[rstest::rstest]
    fn recovery_wallet_components_preserve_blocks_without_admission() {
        let p = json!({"accountId":"a","money":[{"currency":"rub","units":"100"}],
            "blocked":[{"currency":"rub","units":"25"}]});
        let f = json!({"accountId":"a"});
        let before = decode("a", p.clone(), f.clone(), &[], (window(1, 2), window(2, 3))).unwrap();
        let after = decode("a", p, f, &[], (window(5, 6), window(6, 7))).unwrap();
        let w = json!({"money":[{"currency":"rub","units":"125"}],
            "blocked":[{"currency":"rub","units":"25"}]});
        let left = WithdrawalObservation::decode(w.clone(), window(3, 4)).unwrap();
        let right = WithdrawalObservation::decode(w, window(7, 8)).unwrap();
        assert!(
            verify_recovery_wallet_components(&before, &left, &after, &right, 8_u64.into(), 10)
                .is_ok()
        );
        let balance = after.recovery_cash_balance(125_000_000_000).unwrap();
        assert_eq!(balance.free.as_decimal(), Decimal::from(100));
        assert_eq!(balance.locked.as_decimal(), Decimal::from(25));
        assert!(after.recovery_cash_balance(100_000_000_000).is_err());
        assert!(
            unencumbered_cash_balance(&before, &left, &after, &right, 8_u64.into(), 10).is_err()
        );
        let mismatch = WithdrawalObservation::decode(
            json!({"money":[{"currency":"rub","units":"125"}],
            "blocked":[{"currency":"rub","units":"24"}]}),
            window(7, 8),
        )
        .unwrap();
        assert!(
            verify_recovery_wallet_components(&before, &left, &after, &mismatch, 8_u64.into(), 10)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn concurrent_wallet_rejects_reallocated_cash_and_blocked_title() {
        use nautilus_core::UUID4;
        use nautilus_model::{enums::OrderSide, identifiers::ClientOrderId};

        use crate::{
            execution::verify_working_wallet,
            orders::{
                OrderInstruction, PreparedOrder,
                tests::{fixture, prepared},
            },
        };

        let mut wallet = decode(
            "account",
            json!({"accountId":"account","money":[{"currency":"rub","units":"100"}],
            "blocked":[{"currency":"rub","units":"25"}]}),
            json!({"accountId":"account"}),
            &[],
            (window(1, 2), window(2, 3)),
        )
        .unwrap();
        let native = wallet.recovery_cash_balance(125_000_000_000).unwrap();
        verify_working_wallet(&prepared(), &wallet, native).unwrap();
        wallet.money[0].amount_nanos -= 10_000_000;
        wallet.blocked_money[0].amount_nanos += 10_000_000;
        assert!(verify_working_wallet(&prepared(), &wallet, native).is_err());
        let current = wallet.recovery_cash_balance(125_000_000_000).unwrap();
        let (instrument, terms) = fixture();
        let sale = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("sale"),
            &instrument,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(10025, 2)),
            11_u64.into(),
            5,
        )
        .unwrap();
        assert!(verify_working_wallet(&sale, &wallet, current).is_err());
        wallet.holdings.push(Holding {
            instrument: sale.instrument(),
            uid: sale.uid().to_owned(),
            position_uid: "pos".into(),
            terms_id: "terms".into(),
            unblocked: 10,
            blocked: 10,
            quantity: 20,
        });
        assert!(verify_working_wallet(&sale, &wallet, current).is_err());
        wallet.holdings[0].blocked = 0;
        wallet.holdings[0].unblocked = 20;
        verify_working_wallet(&sale, &wallet, current).unwrap();
    }

    #[rstest::rstest]
    fn bond_position_mark_counts_current_interest_once() {
        let row: PortfolioRow = serde_json::from_value(json!({
            "instrumentUid":"uid", "positionUid":"pos", "instrumentType":"bond",
            "quantity":{"units":"3"}, "currentPrice":{"currency":"rub","units":"499","nano":200_000_000},
            "currentNkd":{"currency":"rub","units":"2","nano":720_000_000}
        })).unwrap();
        let dirty = 1_505_760_000_000;
        let clean = 1_497_600_000_000;
        let id = InstrumentId::from("BOND.MOEX");
        let mut rows = [(id, row, 3)];
        assert_eq!(bond_marks(&rows, clean).unwrap()[&id].dirty, dirty);
        assert_eq!(bond_marks(&rows, dirty).unwrap()[&id].dirty, dirty);
        assert_eq!(
            bond_marks(&rows, dirty).unwrap()[&id].accrued,
            dirty - clean
        );
        assert_eq!(bond_marks(&rows, clean + 1), None);
        rows[0].1.current_nkd = Some(json!({"currency":"usd","units":"3"}));
        assert_eq!(bond_marks(&rows, clean), None);
        rows[0].1.current_nkd = None;
        assert_eq!(bond_marks(&rows, clean), None);
    }

    #[rstest::rstest]
    fn delivery_exposure_reconciles_locked_units_and_securities_without_double_counting() {
        let (stock, _) = crate::orders::tests::fixture();
        let mut inventory = vec![stock];

        for (code, nominal, lot) in [("kzt", 100, 10000), ("xau", 1, 1)] {
            let (mut asset, _) = crate::orders::tests::fixture();
            let ticker = format!("{}RUB_TOM", code.to_uppercase());
            asset.manifest.family = InstrumentFamily::Currency;
            asset.manifest.mapping.instrument = format!("{ticker}-CETS.MOEX").parse().unwrap();
            asset.manifest.mapping.uid = code.into();
            asset.manifest.position_uid = format!("pos-{code}");
            asset.manifest.mapping.lot_size = lot;
            asset.manifest.ticker = ticker;
            asset.source = json!({"instrument":{"currency":"rub","nominal":{"currency":code,"units":nominal.to_string()}}});
            inventory.push(asset);
        }
        let positions = json!({"accountId":"a","money":[
            {"currency":"rub","units":"80","nano":1},{"currency":"kzt","units":"10000"},{"currency":"xau","units":"1"}],
            "blocked":[{"currency":"rub","units":"20"},{"currency":"kzt","units":"10000"}],
            "securities":[{"instrumentUid":"uid","positionUid":"pos","balance":"1"}]});
        let portfolio = json!({"accountId":"a","positions":[
            {"instrumentUid":"rub","positionUid":"pos-rub","instrumentType":"currency","ticker":"RUB000UTSTOM",
             "quantity":{"units":"100","nano":1},"blockedLots":{"units":"20"}},
            {"instrumentUid":"kzt","positionUid":"pos-kzt","instrumentType":"currency","ticker":"KZTRUB_TOM",
             "quantity":{"units":"20000"},"blockedLots":{"units":"1"},
             "currentPrice":{"currency":"rub","units":"0","nano":150_000_000}},
            {"instrumentUid":"xau","positionUid":"pos-xau","instrumentType":"currency","ticker":"XAURUB_TOM",
             "quantity":{"units":"1"},"currentPrice":{"currency":"rub","units":"9000","nano":2}},
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":"share","quantity":{"units":"1"}}],
            "totalAmountPortfolio":{"currency":"rub","units":"12130","nano":3},
            "totalAmountCurrencies":{"currency":"rub","units":"12100","nano":3},
            "totalAmountShares":{"currency":"rub","units":"30"},
            "totalAmountEtf":{"currency":"rub","units":"0"},
            "totalAmountBonds":{"currency":"rub","units":"0"}});
        let exposure = |data| {
            decode(
                "a",
                positions.clone(),
                data,
                &inventory,
                (window(1, 2), window(2, 3)),
            )
            .unwrap()
            .reported_cash_exposure_rub_nanos
        };
        assert_eq!(exposure(portfolio.clone()), Some(12_030_000_000_002));
        for (pointer, value) in [
            ("/positions/1/currentPrice", Value::Null),
            ("/positions/1/currentPrice/nano", json!(150_000_001)),
            ("/positions/2/currentPrice/units", json!("-9000")),
            ("/totalAmountCurrencies/nano", json!(4)),
            ("/totalAmountPortfolio/nano", json!(4)),
        ] {
            let mut changed = portfolio.clone();
            *changed.pointer_mut(pointer).unwrap() = value;
            assert_eq!(exposure(changed), None, "{pointer}");
        }
    }

    #[rstest::rstest]
    #[case(json!({"currency":"rub","units":"-7","nano":-20_000_000}), Some(-7_020_000_000))]
    #[case(json!({"currency":"rub","units":"0","nano":1}), Some(1))]
    #[case(json!({"currency":"usd","units":"7"}), None)]
    #[case(json!({"currency":"rub","units":"invalid"}), None)]
    #[case(Value::Null, None)]
    fn portfolio_daily_yield_is_optional_signed_rub(
        #[case] amount: Value,
        #[case] expected: Option<i128>,
    ) {
        let observation = decode(
            "a",
            json!({"accountId":"a"}),
            json!({"accountId":"a","dailyYield":amount}),
            &[],
            (window(1, 2), window(2, 3)),
        )
        .unwrap();
        assert_eq!(observation.reported_daily_yield_rub_nanos, expected);
    }

    #[rstest::rstest]
    fn exposure_reconciles_all_held_classes_and_locked_rubles() {
        let mut inventory = Vec::new();
        let mut positions = json!({"accountId":"a","money":[{"currency":"rub","units":"100"}],
            "blocked":[{"currency":"rub","units":"25"}],"securities":[]});
        let mut portfolio = json!({"accountId":"a","positions":[],
            "totalAmountPortfolio":{"currency":"rub","units":"185","nano":1},
            "totalAmountCurrencies":{"currency":"rub","units":"125"},
            "totalAmountShares":{"currency":"rub","units":"10"},
            "totalAmountBonds":{"currency":"rub","units":"20","nano":1},
            "totalAmountEtf":{"currency":"rub","units":"30"}
        });

        for family in [
            InstrumentFamily::Share,
            InstrumentFamily::Bond,
            InstrumentFamily::Fund,
        ] {
            let (mut verified, _) = crate::orders::tests::fixture();
            let name = family_name(family);
            verified.manifest.family = family;
            verified.manifest.mapping.uid = name.into();
            verified.manifest.position_uid = format!("pos-{name}");
            verified.manifest.mapping.instrument = format!("{name}.MOEX").parse().unwrap();
            positions["securities"].as_array_mut().unwrap().push(json!({
                "instrumentUid":name,"positionUid":format!("pos-{name}"),"balance":"1"
            }));
            portfolio["positions"].as_array_mut().unwrap().push(json!({
                "instrumentUid":name,"positionUid":format!("pos-{name}"),"instrumentType":name,
                "quantity":{"units":"1"}
            }));
            inventory.push(verified);
        }
        let exposure = |data| {
            decode(
                "a",
                positions.clone(),
                data,
                &inventory,
                (window(1, 2), window(2, 3)),
            )
            .unwrap()
            .reported_cash_exposure_rub_nanos
        };
        assert_eq!(exposure(portfolio.clone()), Some(60_000_000_001));

        for (field, value) in [
            ("totalAmountBonds", Value::Null),
            ("totalAmountEtf", json!({"currency":"usd","units":"30"})),
            (
                "totalAmountCurrencies",
                json!({"currency":"rub","units":"100"}),
            ),
            (
                "totalAmountPortfolio",
                json!({"currency":"rub","units":"185"}),
            ),
            ("totalAmountOptions", json!({"currency":"rub","units":"1"})),
        ] {
            let mut invalid = portfolio.clone();
            invalid[field] = value;
            assert_eq!(exposure(invalid), None);
        }
        portfolio["totalAmountShares"]["units"] = json!("0");
        portfolio["totalAmountPortfolio"]["units"] = json!("175");
        assert_eq!(exposure(portfolio), None);
    }

    #[rstest::rstest]
    #[case("other-currency")]
    #[case("wrong-quote")]
    #[case("omitted-reserve")]
    #[case("wrong-total")]
    #[case("extra-wallet")]
    fn spot_portfolio_cannot_contradict_recovery_wallet(#[case] fault: &str) {
        let locked = fault != "wrong-total";
        let positions = json!({"accountId":"a","money":[{"currency":"rub","units":"100"}],
            "blocked":[{"currency":"rub","units":if locked {25} else {0}}]});
        let mut portfolio = json!({"accountId":"a","positions":[{
            "instrumentUid":"rub-uid","positionUid":"rub-pos","instrumentType":"currency",
            "ticker":"RUB000UTSTOM","quantity":{"units":if locked {125} else {100}},
            "blockedLots":{"units":if locked {25} else {0}}
        }]});
        let read =
            |f| decode("a", positions.clone(), f, &[], (window(1, 2), window(2, 3))).unwrap();
        let original = read(portfolio.clone());
        original.recovery_cash_components().unwrap();

        match fault {
            "wrong-quote" => {
                portfolio["positions"][0]["currentPrice"] = json!({"currency":"usd","units":"1"});
            }
            "other-currency" => {
                portfolio["positions"][0]["ticker"] = json!("CNYRUB_TOM");
                portfolio["positions"][0]["blockedLots"] = Value::Null;
            }
            "omitted-reserve" => portfolio["positions"][0]["blockedLots"] = Value::Null,
            "wrong-total" => portfolio["positions"][0]["quantity"]["nano"] = json!(1),
            "extra-wallet" => portfolio["positions"].as_array_mut().unwrap().push(json!({
                "instrumentUid":"extra","positionUid":"other","instrumentType":"currency",
                "ticker":"CNYRUB_TOM","quantity":{"units":"1"}
            })),
            _ => unreachable!(),
        }
        let changed = decode("a", positions, portfolio, &[], (window(4, 5), window(5, 6))).unwrap();
        assert!(changed.recovery_cash_components().is_err());
        assert!(
            original
                .verify_convergence(&changed, 6.into(), 10, 2)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn sandbox_rub_portfolio_reservation_is_monetary() {
        let positions = json!({"accountId":"a","money":[{"currency":"rub","units":"100"}],
            "blocked":[{"currency":"rub","units":"25","nano":500_000_000}]});
        let mut portfolio = json!({"accountId":"a","positions":[{
            "instrumentUid":"rub-uid","positionUid":"rub-pos","instrumentType":"currency",
            "ticker":"RUB000UTSTOM","quantity":{"units":"125","nano":500_000_000},
            "blockedLots":{"units":"25","nano":500_000_000}
        }]});
        let windows = (window(1, 2), window(2, 3));
        assert!(decode("a", positions.clone(), portfolio.clone(), &[], windows).is_ok());
        portfolio["positions"][0]["blockedLots"]["nano"] = json!(0);
        assert!(decode("a", positions, portfolio, &[], windows).is_err());
    }

    #[rstest::rstest]
    fn futures_guarantee_is_a_block_within_reported_total_cash() {
        let (mut verified, _) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Future;
        let positions = json!({
            "accountId": "a",
            "money": [{"currency": "rub", "units": "299889", "nano": 200_000_000}],
            "blocked": [{"currency": "rub", "units": "39910", "nano": 160_000_000}],
            "futures": [{"instrumentUid": "uid", "positionUid": "pos", "balance": "1"}]
        });
        let portfolio = json!({"accountId": "a",
            "totalVarMargin": {"currency": "rub", "units": "73", "nano": 500_000_000},
            "totalVarMarginSettled": {"currency": "rub", "units": "-14", "nano": -300_000_000},
            "positions": [
            {"instrumentUid": "rub", "positionUid": "rub-pos", "instrumentType": "currency",
             "ticker": "RUB000UTSTOM", "quantity": {"units": "299889", "nano": 200_000_000},
             "blockedLots": {"units": "39910", "nano": 160_000_000}},
            {"instrumentUid": "uid", "positionUid": "pos", "instrumentType": "futures",
             "quantity": {"units": "1"},
             "varMargin": {"currency": "rub", "units": "73", "nano": 500_000_000},
             "varMarginSettled": {"currency": "rub", "units": "-14", "nano": -300_000_000}}
        ]});
        let inventory = decode(
            "a",
            positions.clone(),
            portfolio,
            &[verified],
            (window(1, 2), window(2, 3)),
        )
        .unwrap();
        assert_eq!(inventory.money[0].amount_nanos, 299_889_200_000_000);
        assert_eq!(inventory.holdings[0].quantity, 1);
        let margin = inventory.futures_margin.as_ref().unwrap();
        assert_eq!(margin.account_indicative, Some(73_500_000_000));
        assert_eq!(margin.position_indicative, Some(73_500_000_000));
        assert_eq!(margin.account_scheduled, Some(-14_300_000_000));
        assert_eq!(margin.position_scheduled, Some(-14_300_000_000));
        let mut withdraw = json!({"money": positions["money"], "blocked": positions["blocked"],
            "blockedGuarantee": positions["blocked"]});
        let independent = WithdrawalObservation::decode(withdraw.clone(), window(3, 4)).unwrap();
        assert_eq!(
            independent
                .verify_futures_guarantee(&inventory, 4_u64.into(), 10)
                .unwrap(),
            39_910_160_000_000
        );
        withdraw["blockedGuarantee"][0]["nano"] = json!(0);
        let wrong = WithdrawalObservation::decode(withdraw, window(3, 4)).unwrap();
        assert!(
            wrong
                .verify_futures_guarantee(&inventory, 4_u64.into(), 10)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn cash_preserves_reported_components_without_wallet_inference() {
        let p = json!({"accountId":"a","money":[{"currency":"rub","units":"100"}],
            "blocked":[{"currency":"rub","units":"10"}]});
        let f = json!({"accountId":"a","totalAmountPortfolio":{"currency":"rub","units":"200"},
            "positions":[{"instrumentUid":"fx","positionUid":"fx-pos","instrumentType":"currency",
            "quantity":{"units":"100"}}]});
        let before = decode("a", p.clone(), f.clone(), &[], (window(1, 2), window(2, 3))).unwrap();
        let after = decode("a", p.clone(), f.clone(), &[], (window(4, 5), window(5, 6))).unwrap();
        assert_eq!(before.money[0].amount_nanos, 100_000_000_000);
        assert_eq!(before.blocked_money[0].amount_nanos, 10_000_000_000);
        assert_eq!(before.currency_rows[0].quantity, Decimal::from(100));
        assert!(
            before
                .verify_convergence(&after, 6_u64.into(), 10, 2)
                .is_ok()
        );
        assert!(
            before
                .verify_convergence(&after, 6_u64.into(), 2, 2)
                .is_err()
        );
        let mut changed = p;
        changed["money"][0]["units"] = json!("90");
        let changed = decode("a", changed, f, &[], (window(4, 5), window(5, 6))).unwrap();
        assert!(
            before
                .verify_convergence(&changed, 6_u64.into(), 10, 2)
                .is_err()
        );
    }
    #[rstest::rstest]
    fn portfolio_blocked_units_are_not_multiplied_by_lot_size() {
        let ten: Quotation = serde_json::from_value(json!({"units":"10"})).unwrap();
        let one: Quotation = serde_json::from_value(json!({"units":"1"})).unwrap();
        assert!(verify_portfolio_blocked_units(false, Some(&ten), 10).is_ok());
        assert!(verify_portfolio_blocked_units(false, Some(&one), 10).is_err());
        assert!(verify_portfolio_blocked_units(false, None, 10).is_err());
        assert!(verify_portfolio_blocked_units(true, Some(&ten), 10).is_err());
        assert!(verify_portfolio_blocked_units(false, None, 0).is_ok());
    }
    #[rstest::rstest]
    #[case("money", 0)]
    #[case("money", 1)]
    #[case("money", 2)]
    #[case("blocked", 0)]
    #[case("blocked", 1)]
    fn mixed_delivery_recovery_checks_every_withdrawal_component(
        #[case] field: &str,
        #[case] index: usize,
    ) {
        let listing = |code: &str, ticker: &str, lot| {
            let (mut asset, _) = crate::orders::tests::fixture();
            asset.manifest.family = InstrumentFamily::Currency;
            asset.manifest.mapping.instrument = format!("{ticker}-CETS.MOEX").parse().unwrap();
            asset.manifest.mapping.lot_size = lot;
            asset.manifest.mapping.uid = code.into();
            asset.manifest.position_uid = format!("pos-{code}");
            asset.manifest.ticker = ticker.into();
            asset.source =
                json!({"instrument":{"currency":"rub","nominal":{"currency":code,"units":"1"}}});
            asset
        };
        let instruments = [
            listing("xau", "GLDRUB_TOM", 1),
            listing("cny", "CNYRUB_TOM", 1000),
            listing("xag", "SLVRUB_TOM", 100),
        ];
        let blocked = json!([{"currency":"cny","units":"1000"},{"currency":"rub","units":"6","nano":450_000_000}]);
        let inventory = decode(
            "a",
            json!({"accountId":"a","money":[
                {"currency":"xau","units":"2"},{"currency":"rub","units":"93","nano":550_000_001}
            ],"blocked":blocked}),
            json!({"accountId":"a","positions":[
                {"instrumentUid":"cny","positionUid":"pos-cny","instrumentType":"currency","ticker":"CNYRUB_TOM",
                 "quantity":{"units":"1000"},"blockedLots":{"units":"1"}},
                {"instrumentUid":"rub","positionUid":"pos-rub","instrumentType":"currency","ticker":"RUB000UTSTOM",
                 "quantity":{"units":"100","nano":1},"blockedLots":{"units":"6","nano":450_000_000}},
                {"instrumentUid":"xau","positionUid":"pos-xau","instrumentType":"currency","ticker":"GLDRUB_TOM",
                 "quantity":{"units":"2"}}
            ]}),
            &instruments, (window(5,6),window(6,7)),
        ).unwrap();
        let (balances, reports) = inventory
            .delivery_snapshot(AccountId::from("TBANK_SANDBOX-a"), &instruments)
            .unwrap();
        assert_eq!(reports[0].signed_decimal_qty, Decimal::TWO);
        assert_eq!(reports[1].signed_decimal_qty, Decimal::from(1000));
        assert_eq!(balances[2].free.as_decimal(), Decimal::ZERO);
        assert_eq!(balances[3].total.as_decimal(), Decimal::ZERO);
        let value = json!({"money":[
            {"currency":"rub","units":"100","nano":1},
            {"currency":"cny","units":"1000"},
            {"currency":"xau","units":"2"}
        ],"blocked":blocked});
        let check = |value, receipt| {
            WithdrawalObservation::decode(value, receipt)?.verify_delivery_reservations(
                &balances,
                3.into(),
                inventory.positions_window.started_at,
                5,
            )
        };
        check(value.clone(), window(3, 5)).unwrap();
        assert!(check(value.clone(), window(2, 4)).is_err());
        assert!(check(value.clone(), window(4, 6)).is_err());
        let mut changed = value.clone();
        let nanos = changed[field][index]["nano"].as_i64().unwrap_or_default();
        changed[field][index]["nano"] = json!(nanos + 1);
        assert!(check(changed, window(3, 5)).is_err());
        let mut missing = value.clone();
        missing[field].as_array_mut().unwrap().remove(index);
        assert!(check(missing, window(3, 5)).is_err());
        let mut extra = value.clone();
        extra[field]
            .as_array_mut()
            .unwrap()
            .push(json!({"currency":"usd","units":"1"}));
        assert!(check(extra, window(3, 5)).is_err());
        let mut guaranteed = value;
        guaranteed["blockedGuarantee"] = json!([{"currency":"rub","nano":1}]);
        assert!(check(guaranteed, window(3, 5)).is_err());
    }

    #[rstest::rstest]
    #[case("cny", "CNYRUB_TOM", 1000)]
    #[case("kzt", "KZTRUB_TOM", 10000)]
    #[case("xau", "GLDRUB_TOM", 1)]
    fn delivery_snapshot_proves_simultaneous_cash_and_asset_reservations(
        #[case] code: &str,
        #[case] ticker: &str,
        #[case] lot: u32,
    ) {
        let (mut asset, _) = crate::orders::tests::fixture();
        asset.manifest.family = InstrumentFamily::Currency;
        asset.manifest.mapping.instrument = format!("{ticker}-CETS.MOEX").parse().unwrap();
        asset.manifest.mapping.lot_size = lot;
        asset.manifest.ticker = ticker.into();
        let nominal = if code == "kzt" { "100" } else { "1" };
        asset.source =
            json!({"instrument":{"currency":"rub","nominal":{"currency":code,"units":nominal}}});
        let instruments = [asset];
        let positions = json!({"accountId":"a","money":[
            {"currency":code,"units":lot.to_string()}, {"currency":"rub","units":"80","nano":1}
        ],"blocked":[{"currency":"rub","units":"20","nano":2},{"currency":code,"units":lot.to_string()}]});
        let portfolio = json!({"accountId":"a","positions":[
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":"currency","ticker":ticker,
            "quantity":{"units":(2*lot).to_string()},"blockedLots":{"units":lot.to_string()}},
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency","ticker":"RUB000UTSTOM",
            "quantity":{"units":"100","nano":3},"blockedLots":{"units":"20","nano":2}}
        ]});
        let read = |positions, portfolio| {
            decode(
                "a",
                positions,
                portfolio,
                &instruments,
                (window(1, 2), window(2, 3)),
            )?
            .delivery_snapshot(AccountId::from("TBANK_SANDBOX-a"), &instruments)
        };
        let (balances, reports) = read(positions.clone(), portfolio.clone()).unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].signed_decimal_qty, Decimal::from(2 * lot));
        assert_eq!(balances.len(), 2);
        assert_eq!(balances[0].currency, Currency::RUB());
        assert_eq!(
            balances[0].free.as_decimal(),
            Decimal::new(80_000_000_001, 9)
        );
        assert_eq!(
            balances[0].locked.as_decimal(),
            Decimal::new(20_000_000_002, 9)
        );
        assert_eq!(
            balances[0].total.as_decimal(),
            Decimal::new(100_000_000_003, 9)
        );
        assert_eq!(balances[1].currency.code.as_str(), code.to_uppercase());
        assert_eq!(balances[1].free.as_decimal(), Decimal::from(lot));
        assert_eq!(balances[1].locked.as_decimal(), Decimal::from(lot));
        assert_eq!(
            balances[1].total.as_decimal(),
            reports[0].signed_decimal_qty
        );

        for field in ["quantity", "blockedLots"] {
            let mut changed = portfolio.clone();
            changed["positions"][1][field]["nano"] = json!(4);
            assert!(read(positions.clone(), changed).is_err());
        }
        let mut hidden = portfolio.clone();
        hidden["positions"][1]["blockedLots"] = json!({"units":"0"});
        assert!(read(positions.clone(), hidden).is_err());
        let mut unknown = positions.clone();
        unknown["blocked"]
            .as_array_mut()
            .unwrap()
            .push(json!({"currency":"usd","units":"1"}));
        assert!(read(unknown, portfolio.clone()).is_err());
        let mut flat = positions;
        flat["money"].as_array_mut().unwrap().remove(0);
        flat["blocked"].as_array_mut().unwrap().pop();
        let mut rub = portfolio;
        rub["positions"].as_array_mut().unwrap().remove(0);
        let (balances, reports) = read(flat, rub).unwrap();
        assert!(reports[0].quantity.is_zero());
        assert_eq!(balances[1].total.as_decimal(), Decimal::ZERO);
    }

    #[rstest::rstest]
    #[case("cny", "CNYRUB_TOM", 1, 1000)]
    #[case("kzt", "KZTRUB_TOM", 100, 10000)]
    #[case("xau", "GLDRUB_TOM", 1, 1)]
    #[case("xag", "SLVRUB_TOM", 1, 100)]
    #[case("xpt", "PLTRUB_TOM", 1, 1)]
    #[case("xpd", "PLDRUB_TOM", 1, 1)]
    fn mixed_position_reports_reconcile_delivery_units(
        #[case] code: &str,
        #[case] ticker: &str,
        #[case] nominal: u32,
        #[case] lot: u32,
        #[values(false, true)] locked: bool,
    ) {
        let (stock, _) = crate::orders::tests::fixture();
        let mut delivery = stock.clone();
        let manifest = &mut delivery.manifest;
        manifest.family = InstrumentFamily::Currency;
        manifest.mapping.instrument = format!("{ticker}-CETS.MOEX").parse().unwrap();
        manifest.mapping.uid = "delivery".into();
        manifest.mapping.lot_size = lot;
        manifest.position_uid = "delivered".into();
        manifest.ticker = ticker.into();
        delivery.source = json!({"instrument":{"currency":"rub","nominal":{"currency":code,"units":nominal.to_string()}}});
        let instruments = [stock, delivery];
        let account = AccountId::from("TBANK_PRODUCTION-a");
        let reserve = if locked { lot } else { 0 };
        let positions = json!({"accountId":"a","money":[
            {"currency":"rub","units":"100"}, {"currency":code,"units":(2*lot-reserve).to_string()}
        ],"blocked":[{"currency":code,"units":reserve.to_string()}],
        "securities":[{"instrumentUid":"uid","positionUid":"pos","balance":"20","blocked":"10"}]});
        let portfolio = json!({"accountId":"a","positions":[
            {"instrumentUid":"delivery","positionUid":"delivered","instrumentType":"currency",
             "ticker":ticker,"quantity":{"units":(2*lot).to_string()},"blockedLots":{"units":reserve.to_string()}},
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
             "ticker":"RUB000UTSTOM","quantity":{"units":"100"}},
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":"share",
             "quantity":{"units":"30"},"blockedLots":{"units":"10"}}
        ]});
        let read = |positions: Value, portfolio: Value, items: &[VerifiedInstrument]| {
            decode(
                "a",
                positions,
                portfolio,
                items,
                (window(1, 2), window(2, 3)),
            )?
            .security_position_reports(account, items, None)
        };
        let reports = read(positions.clone(), portfolio.clone(), &instruments).unwrap();
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].signed_decimal_qty, Decimal::from(30));
        assert_eq!(
            reports[1].instrument_id,
            instruments[1].manifest.mapping.instrument
        );
        assert_eq!(reports[1].signed_decimal_qty, Decimal::from(2 * lot));
        assert!(reports[1].avg_px_open.is_none());
        assert_eq!(reports[1].ts_last, UnixNanos::from(3_u64));

        for (field, value) in [
            ("ticker", json!("foreign")),
            ("positionUid", json!("other")),
            ("instrumentUid", json!("other")),
            ("blocked", json!(true)),
            ("quantity", json!({"units":(2*lot).to_string(),"nano":1})),
            ("blockedLots", json!({"units":reserve.to_string(),"nano":1})),
            ("currentPrice", json!({"currency":"usd","units":"1"})),
        ] {
            let mut bad = portfolio.clone();
            bad["positions"][0][field] = value;
            assert!(
                read(positions.clone(), bad, &instruments).is_err(),
                "{field}"
            );
        }
        let mut duplicate = instruments[1].clone();
        duplicate.manifest.mapping.instrument = InstrumentId::from("OTHER-CETS.MOEX");
        duplicate.manifest.mapping.uid = "other".into();
        duplicate.manifest.position_uid = "other-pos".into();
        let mut ambiguous = instruments.to_vec();
        ambiguous.push(duplicate);
        assert!(read(positions.clone(), portfolio.clone(), &ambiguous).is_err());
        let mut missing = portfolio.clone();
        missing["positions"].as_array_mut().unwrap().remove(0);
        assert!(read(positions.clone(), missing.clone(), &instruments).is_err());
        let mut flat = positions;
        flat["money"].as_array_mut().unwrap().pop();
        flat["blocked"] = json!([]);
        assert!(read(flat.clone(), portfolio, &instruments).is_err());
        let reports = read(flat.clone(), missing.clone(), &instruments).unwrap();
        assert!(reports[1].quantity.is_zero());
        let mut alias = missing.clone();
        alias["positions"][0]["positionUid"] = json!("delivered");
        assert!(read(flat.clone(), alias, &instruments).is_err());
        let mut alias = missing.clone();
        alias["positions"][0]["instrumentUid"] = json!("delivery");
        assert!(read(flat.clone(), alias, &instruments).is_err());
        flat["money"]
            .as_array_mut()
            .unwrap()
            .push(json!({"currency":"usd","units":"1"}));
        assert!(read(flat, missing, &instruments).is_err());
    }

    #[rstest::rstest]
    fn broker_position_reports_include_locks_and_explicit_flat_rows() {
        use nautilus_model::enums::PositionSide;

        let account = AccountId::from("TBANK_SANDBOX-a");
        let share = VerifiedInstrument {
            manifest: crate::provider::tests::manifest(),
            terms_id: "terms".into(),
            min_price_increment: Decimal::new(1, 2),
            observed_at: 1_u64.into(),
            api_trade_available: true,
            buy_available: true,
            sell_available: true,
            source: Value::Null,
        };
        let mut fund = share.clone();
        fund.manifest.mapping.instrument = InstrumentId::from("TPAY.MOEX");
        fund.manifest.mapping.uid = "fund".into();
        fund.manifest.position_uid = "fund-position".into();
        fund.manifest.family = InstrumentFamily::Fund;
        let fund_id = fund.manifest.mapping.instrument;
        let mut instruments = vec![share, fund];
        let positions = json!({"accountId":"a","securities":[{
            "instrumentUid":"uid","positionUid":"position","balance":"20","blocked":"10"
        }]});
        let portfolio = json!({"accountId":"a","positions":[{
            "instrumentUid":"uid","positionUid":"position","instrumentType":"share",
            "quantity":{"units":"30"},"blockedLots":{"units":"10"}
        }]});
        let snapshot = decode(
            "a",
            positions,
            portfolio,
            &instruments,
            (window(1, 2), window(2, 3)),
        )
        .unwrap();
        let reports = snapshot
            .security_position_reports(account, &instruments, None)
            .unwrap();
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].position_side, PositionSide::Long);
        assert_eq!(reports[0].signed_decimal_qty, Decimal::from(30));
        assert_eq!(reports[0].ts_last, UnixNanos::from(3_u64));
        assert!(reports[0].avg_px_open.is_none());
        assert_eq!(reports[1].position_side, PositionSide::Flat);
        assert_eq!(reports[1].instrument_id, fund_id);
        let selected = snapshot
            .security_position_reports(account, &instruments, Some(fund_id))
            .unwrap();
        assert_eq!(selected.len(), 1);
        assert!(selected[0].quantity.is_zero());
        assert!(
            snapshot
                .security_position_reports(AccountId::from("TBANK_SANDBOX-b"), &instruments, None)
                .is_err()
        );
        assert!(
            snapshot
                .security_position_reports(account, &instruments[1..], Some(fund_id))
                .is_err()
        );
        instruments[1].manifest.family = InstrumentFamily::Currency;
        assert!(
            snapshot
                .security_position_reports(account, &instruments, None)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn funded_inventory_requires_exact_native_positions() {
        let mut observation = decode(
            "a",
            json!({"accountId":"a","money":[{"currency":"rub","units":"100"}]}),
            json!({"accountId":"a"}),
            &[],
            (window(1, 2), window(2, 3)),
        )
        .unwrap();
        let instrument = InstrumentId::from("SBER.MOEX");
        observation.holdings.push(Holding {
            instrument,
            uid: "instrument".to_owned(),
            position_uid: "position".to_owned(),
            terms_id: "terms".to_owned(),
            unblocked: 10,
            blocked: 0,
            quantity: 10,
        });

        assert!(observation.verify_positions(&HashMap::new()).is_err());
        assert!(
            observation
                .verify_positions(&HashMap::from([(instrument, Decimal::from(9))]))
                .is_err()
        );
        assert!(
            observation
                .verify_positions(&HashMap::from([(instrument, Decimal::from(10))]))
                .is_ok()
        );
    }

    #[rstest::rstest]
    fn missing_scope_and_loading_never_admit_empty_inventory() {
        let p = json!({"accountId":"a","limitsLoadingInProgress":true});
        let f = json!({"accountId":"a"});
        assert!(decode("a", p, f.clone(), &[], (window(1, 2), window(2, 3))).is_err());
        assert!(
            decode(
                "a",
                json!({"accountId":"other"}),
                f,
                &[],
                (window(1, 2), window(2, 3))
            )
            .is_err()
        );
    }
}
