//! Append-only cash movements on a verified derivatives account.

use nautilus_model::enums::AccountType;

use super::*;

/// A confirmed signed RUB variation margin posting, in billionths of a ruble.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VariationMarginPosting {
    pub operation_id: String,
    /// Absent when the broker posted variation margin to the whole account.
    pub instrument_id: Option<InstrumentId>,
    pub at: UnixNanos,
    pub amount_nanos: i128,
}

/// A reported cash settlement of an expired long option, in native contracts and RUB nanos.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OptionExpirationPosting {
    pub operation_id: String,
    pub instrument_id: InstrumentId,
    pub at: UnixNanos,
    pub contracts: u64,
    pub amount_nanos: i128,
}

impl OptionExpirationPosting {
    /// Project expiry operations from the supplied T-Bank account event.
    /// A zero payout is distinct from an absent operation. This projection does
    /// not authenticate the event or establish delivery of an underlying asset.
    ///
    /// # Errors
    /// Returns an error if the reported account or any lifecycle entry is invalid.
    pub fn from_account_state(event: &AccountState) -> anyhow::Result<Vec<Self>> {
        Ok(VariationMarginPosting::clearing_postings(event)?.1)
    }
}

impl VariationMarginPosting {
    /// Read posted variation margin from a reconciled T-Bank account event.
    /// The caller supplies the reported event. This projection does not authenticate
    /// its source or infer postings from changes to the wallet.
    ///
    /// # Errors
    /// Returns an error if the account, lifecycle record or signed payment is invalid.
    pub fn from_account_state(event: &AccountState) -> anyhow::Result<Vec<Self>> {
        Ok(Self::clearing_postings(event)?.0)
    }

    fn clearing_postings(
        event: &AccountState,
    ) -> anyhow::Result<(Vec<Self>, Vec<OptionExpirationPosting>)> {
        let sandbox = match event.account_id.get_issuer().as_str() {
            "TBANK_SANDBOX" => true,
            "TBANK_PRODUCTION" => false,
            _ => anyhow::bail!("expected a T-Bank account"),
        };
        anyhow::ensure!(
            event.is_reported
                && event.account_type == AccountType::Margin
                && event.base_currency == Some(Currency::RUB())
                && matches!(event.balances.as_slice(), [wallet] if wallet.currency == Currency::RUB())
                && event.ts_event <= event.ts_init,
            "invalid reported margin account"
        );
        let rows = event
            .info
            .as_ref()
            .and_then(|info| info.get(crate::lifecycle::ACCOUNT_EVIDENCE))
            .context("missing lifecycle evidence")?
            .as_object()
            .context("invalid lifecycle evidence")?;
        let mut result = Vec::new();
        let mut expirations = Vec::new();

        for (key, row) in rows {
            let id = if sandbox {
                key.strip_prefix("operation:")
                    .context("invalid sandbox lifecycle operation")?
            } else {
                key.as_str()
            };
            anyhow::ensure!(
                !id.is_empty() && id.trim() == id,
                "invalid lifecycle operation ID"
            );

            if row["type"] == "OPERATION_TYPE_OPTION_EXPIRATION" {
                let instrument = InstrumentId::deserialize(&row["instrument_id"])?;
                // Decimal deserialization can round a tiny fractional contract to an integer.
                let quantity = match &row["closed_quantity"] {
                    Value::String(value) => Decimal::from_str_exact(value)?,
                    Value::Number(value) => Decimal::from_str_exact(&value.to_string())?,
                    _ => anyhow::bail!("missing option expiration quantity"),
                };
                let at = row["ts_event"]
                    .as_u64()
                    .context("missing option expiration time")?;
                let amount_nanos = row["amount_nanos"]
                    .as_str()
                    .context("missing option settlement")?
                    .parse::<i128>()?;
                anyhow::ensure!(
                    instrument.venue.as_str() == "MOEX"
                        && quantity > Decimal::ZERO
                        && quantity.fract().is_zero()
                        && (1..=event.ts_event.as_u64()).contains(&at)
                        && amount_nanos >= 0,
                    "invalid option expiration in clearing evidence"
                );
                expirations.push(OptionExpirationPosting {
                    operation_id: id.to_owned(),
                    instrument_id: instrument,
                    at: at.into(),
                    contracts: u64::try_from(quantity.normalize().mantissa())?,
                    amount_nanos,
                });
                continue;
            }
            let posting = Self::parse(id, row, UnixNanos::from(1_u64), event.ts_event)?;
            anyhow::ensure!(
                posting
                    .instrument_id
                    .is_none_or(|id| id.venue.as_str() == "MOEX"),
                "foreign clearing instrument"
            );
            result.push(posting);
        }
        result.sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
        expirations.sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
        Ok((result, expirations))
    }

    fn decode(
        id: &str,
        row: &Value,
        history: &ReconciledSpotHistory,
        from: UnixNanos,
        through: UnixNanos,
    ) -> anyhow::Result<Self> {
        let posting = Self::parse(id, row, from, through)?;
        let legacy = history.legacy_contract_opening();
        anyhow::ensure!(
            history.executions.iter().any(|execution| {
                posting
                    .instrument_id
                    .is_none_or(|id| id == execution.instrument_id)
                    && execution.permits_variation_margin(legacy)
                    && execution.trades.iter().any(|trade| trade.at <= posting.at)
            }),
            "invalid contract clearing posting"
        );
        Ok(posting)
    }

    fn parse(id: &str, row: &Value, from: UnixNanos, through: UnixNanos) -> anyhow::Result<Self> {
        let at = UnixNanos::from(row["ts_event"].as_u64().context("missing clearing time")?);
        let amount_nanos = row["amount_nanos"]
            .as_str()
            .context("missing clearing amount")?
            .parse::<i128>()?;
        let instrument_id =
            serde_json::from_value::<Option<InstrumentId>>(row["instrument_id"].clone())?;
        anyhow::ensure!(
            !id.trim().is_empty()
                && (from..=through).contains(&at)
                && row.get("closed_quantity").is_some_and(Value::is_null)
                && row.get("instrument_id").is_some()
                && match row["type"].as_str() {
                    Some("OPERATION_TYPE_ACCRUING_VARMARGIN") => amount_nanos > 0,
                    Some("OPERATION_TYPE_WRITING_OFF_VARMARGIN") => amount_nanos < 0,
                    _ => false,
                },
            "invalid contract clearing posting"
        );
        Ok(Self {
            operation_id: id.to_owned(),
            instrument_id,
            at,
            amount_nanos,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ContractCashUpdate {
    account: String,
    from: UnixNanos,
    as_of: UnixNanos,
    cash_nanos: i128,
    postings: BTreeMap<String, Value>,
    transfers: Vec<CashTransferPosting>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    dividends: Vec<DividendPosting>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    coupons: Vec<BondCouponPosting>,
}

impl ReconciledSpotHistory {
    // An account without trades needs positive evidence of external funding.
    // Recompute from zero even when reopening an already verified journal.
    pub(crate) fn verify_transfer_opening(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.executions.is_empty()
                && self.orders.is_empty()
                && self.positions.is_empty()
                && self
                    .contract_postings
                    .as_ref()
                    .is_some_and(BTreeMap::is_empty)
                && self.dividends.is_empty()
                && self.bond_coupons.is_empty()
                && self.bond_principal.is_empty()
                && self
                    .transfers
                    .as_ref()
                    .is_some_and(|rows| rows.iter().any(|row| row.amount_nanos > 0))
                && self.opened_at < self.as_of
                && self.cash_nanos >= 0,
            "expected a derivative opening with only verified transfers"
        );
        let opening = IncomeCut {
            at: self.opened_at,
            transfers: Some(&[]),
            dividends: &[],
            coupons: &[],
        };
        anyhow::ensure!(
            opening.verify_extension(self.income(), 0)? == self.cash_nanos,
            "derivative opening cash differs from net transfers"
        );
        Ok(())
    }

    pub(crate) fn variation_margin_postings(&self) -> anyhow::Result<Vec<VariationMarginPosting>> {
        if self.executions.is_empty() {
            self.verify_transfer_opening()?;
            return Ok(Vec::new());
        }
        let rows = self
            .contract_postings
            .as_ref()
            .context("missing contract opening")?;
        let transfers = self
            .transfers
            .as_ref()
            .context("missing contract funding")?;
        anyhow::ensure!(
            self.dividends
                .iter()
                .all(|row| !rows.contains_key(&row.operation_id))
                && self
                    .bond_coupons
                    .iter()
                    .all(|row| !rows.contains_key(&row.operation_id))
                && transfers
                    .iter()
                    .all(|transfer| !rows.contains_key(&transfer.operation_id))
                && self.orders.keys().all(|id| !rows.contains_key(id)),
            "invalid contract opening evidence"
        );
        rows.iter()
            .map(|(id, row)| {
                VariationMarginPosting::decode(id, row, self, self.opened_at, self.as_of)
            })
            .collect()
    }

    // Only the independently confirmed cash movements can advance the
    // opening. In particular a pair of offsetting trades is not a clearing.
    pub(crate) fn contract_cash_update(
        &self,
        next: &Self,
    ) -> anyhow::Result<Option<ContractCashUpdate>> {
        let prior = self
            .contract_postings
            .as_ref()
            .context("missing contract opening")?;
        let current = next
            .contract_postings
            .as_ref()
            .context("missing contract postings")?;
        let transfers = self
            .transfers
            .as_deref()
            .context("missing contract funding")?;
        let incoming = next
            .transfers
            .as_deref()
            .context("missing contract funding")?;
        anyhow::ensure!(
            self.account == next.account
                && self.opened_at == next.opened_at
                && self.as_of <= next.as_of
                && self.positions == next.positions
                && self.same_executions(next)
                && self.orders == next.orders
                && prior.iter().all(|(id, row)| current.get(id) == Some(row)),
            "retained derivative executions or clearing evidence changed"
        );
        self.income()
            .verify_extension(next.income(), self.cash_nanos)?;

        if prior.len() == current.len() && self.income().len() == next.income().len() {
            anyhow::ensure!(
                self.cash_nanos == next.cash_nanos,
                "unexplained contract cash change"
            );
            return Ok(None);
        }
        let update = ContractCashUpdate {
            account: self.account.clone(),
            from: self.as_of,
            as_of: next.as_of,
            cash_nanos: next.cash_nanos,
            postings: current
                .iter()
                .filter(|(id, _)| !prior.contains_key(*id))
                .map(|(id, row)| (id.clone(), row.clone()))
                .collect(),
            dividends: next
                .dividends
                .iter()
                .filter(|row| {
                    self.dividends
                        .binary_search_by(|prior| prior.operation_id.cmp(&row.operation_id))
                        .is_err()
                })
                .cloned()
                .collect(),
            coupons: next
                .bond_coupons
                .iter()
                .filter(|row| {
                    self.bond_coupons
                        .binary_search_by(|prior| prior.operation_id.cmp(&row.operation_id))
                        .is_err()
                })
                .cloned()
                .collect(),
            transfers: incoming
                .iter()
                .filter(|row| {
                    transfers
                        .binary_search_by(|prior| prior.operation_id.cmp(&row.operation_id))
                        .is_err()
                })
                .cloned()
                .collect(),
        };
        update.verify(self)?;
        Ok(Some(update))
    }
}

impl ContractCashUpdate {
    pub(crate) fn verify(&self, prior: &ReconciledSpotHistory) -> anyhow::Result<()> {
        if prior.executions.is_empty() {
            prior.verify_transfer_opening()?;
            anyhow::ensure!(
                self.postings.is_empty() && self.dividends.is_empty() && self.coupons.is_empty(),
                "unexpected non-transfer posting before first trade"
            );
        }
        let postings = prior
            .contract_postings
            .as_ref()
            .context("missing contract opening")?;
        let transfers = prior
            .transfers
            .as_ref()
            .context("missing contract funding")?;
        anyhow::ensure!(
            self.account == prior.account
                && self.from == prior.as_of
                && self.from < self.as_of
                && (!self.postings.is_empty()
                    || !self.transfers.is_empty()
                    || !self.dividends.is_empty()
                    || !self.coupons.is_empty()),
            "invalid contract cash update scope"
        );
        let mut seen: HashSet<_> = prior
            .orders
            .keys()
            .chain(postings.keys())
            .chain(prior.contract_fee_ids())
            .chain(prior.dividends.iter().map(|row| &row.operation_id))
            .chain(prior.bond_coupons.iter().map(|row| &row.operation_id))
            .chain(transfers.iter().map(|row| &row.operation_id))
            .collect();
        let mut cash = IncomeCut {
            at: self.from,
            transfers: Some(&[]),
            dividends: &[],
            coupons: &[],
        }
        .verify_extension(
            IncomeCut {
                at: self.as_of,
                transfers: Some(&self.transfers),
                dividends: &self.dividends,
                coupons: &self.coupons,
            },
            prior.cash_nanos,
        )?;

        for id in self
            .transfers
            .iter()
            .map(|row| &row.operation_id)
            .chain(self.dividends.iter().map(|row| &row.operation_id))
            .chain(self.coupons.iter().map(|row| &row.operation_id))
        {
            anyhow::ensure!(
                !id.trim().is_empty() && seen.insert(id),
                "duplicate contract cash operation"
            );
        }

        for (id, row) in &self.postings {
            anyhow::ensure!(seen.insert(id), "duplicate contract cash operation");
            let posting = VariationMarginPosting::decode(id, row, prior, self.from, self.as_of)?;
            cash = cash
                .checked_add(posting.amount_nanos)
                .context("clearing cash overflow")?;
        }
        anyhow::ensure!(
            cash == self.cash_nanos && cash >= 0,
            "contract cash does not reconcile"
        );
        Ok(())
    }

    // Called only after verification, including when reopening the journal.
    pub(crate) fn install(self, history: &mut ReconciledSpotHistory) {
        history
            .contract_postings
            .as_mut()
            .expect("verified contract ledger")
            .extend(self.postings);
        let transfers = history
            .transfers
            .as_mut()
            .expect("verified contract funding");
        transfers.extend(self.transfers);
        transfers.sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
        history.dividends.extend(self.dividends);
        history
            .dividends
            .sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
        history.bond_coupons.extend(self.coupons);
        history
            .bond_coupons
            .sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
        history.as_of = self.as_of;
        history.cash_nanos = self.cash_nanos;
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::types::AccountBalance;
    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::lifecycle::ACCOUNT_EVIDENCE;

    #[rstest]
    #[case("TBANK_SANDBOX-account", "operation:a", "0")]
    #[case("TBANK_PRODUCTION-account", "a", "10000000001")]
    fn expiration_posting_keeps_reported_zero_and_rejects_bad_evidence(
        #[case] account: &str,
        #[case] id: &str,
        #[case] amount: &str,
    ) {
        let rub = Currency::RUB();
        let cash = NativeMoney::from("100 RUB");
        let event = AccountState::new(
            AccountId::from(account),
            AccountType::Margin,
            vec![AccountBalance::new(cash, NativeMoney::zero(rub), cash)],
            vec![],
            true,
            UUID4::new(),
            20.into(),
            21.into(),
            Some(rub),
        );
        let state = |rows| {
            event.clone().with_info(Some(Params::new(
                [(ACCOUNT_EVIDENCE.to_owned(), rows)].into_iter().collect(),
            )))
        };
        let row = json!({
            "type":"OPERATION_TYPE_OPTION_EXPIRATION",
            "instrument_id":"SR280CM7-SPBOPT.MOEX",
            "closed_quantity":"2.00",
            "amount_nanos":amount,
            "ts_event":12,
        });
        let read = OptionExpirationPosting::from_account_state;
        let reported = state(json!({(id):row}));
        let rows = read(&reported).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].operation_id, "a");
        assert_eq!(rows[0].contracts, 2);
        assert_eq!(rows[0].amount_nanos.to_string(), amount);
        assert_eq!(rows[0].at.as_u64(), 12);
        assert!(
            VariationMarginPosting::from_account_state(&reported)
                .unwrap()
                .is_empty()
        );
        assert!(read(&state(json!({}))).unwrap().is_empty());

        for (field, value) in [
            ("amount_nanos", json!("-1")),
            ("amount_nanos", Value::Null),
            ("closed_quantity", json!("1.5")),
            ("closed_quantity", json!(1.5)),
            ("closed_quantity", json!("1.00000000000000000000000000001")),
            ("closed_quantity", json!("18446744073709551616")),
            ("closed_quantity", json!("0")),
            ("ts_event", json!(21)),
            ("instrument_id", json!("BAD.OTHER")),
            ("type", json!("UNKNOWN")),
        ] {
            let mut bad = row.clone();
            bad[field] = value;
            let invalid = state(json!({(id):bad}));
            assert!(read(&invalid).is_err());
            assert!(VariationMarginPosting::from_account_state(&invalid).is_err());
        }
    }
}
