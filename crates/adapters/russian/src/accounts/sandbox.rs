//! Explicit administration of named T-Bank sandbox accounts.

use super::*;
use crate::execution::money_nanos;

fn sandbox_name(environment: Environment, name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        environment == Environment::Sandbox,
        "sandbox endpoint required"
    );
    anyhow::ensure!(
        !name.is_empty() && name.trim() == name && !name.chars().any(char::is_control),
        "invalid sandbox account name"
    );
    Ok(())
}

fn find_account<'a>(raw: &'a Value, name: &str) -> anyhow::Result<Option<&'a str>> {
    let rows = raw["accounts"]
        .as_array()
        .context("missing sandbox accounts")?;
    let mut matched = None;

    for row in rows {
        if row["status"] == "ACCOUNT_STATUS_OPEN" && row["name"] == name {
            anyhow::ensure!(matched.is_none(), "sandbox account name conflict");
            let id = row["id"].as_str().context("missing sandbox account ID")?;
            segment(id)?;
            matched = Some(id);
        }
    }
    Ok(matched)
}

fn pay_in_body(account: &str, amount: Money) -> anyhow::Result<Value> {
    let nanos = money_nanos(amount)?;
    anyhow::ensure!(
        amount.currency == Currency::RUB() && nanos > 0,
        "positive RUB funding required"
    );
    let units = i64::try_from(nanos / 1_000_000_000)?;
    let nano = i32::try_from(nanos % 1_000_000_000)?;
    Ok(
        json!({"accountId":account,"amount":{"currency":"rub","units":units.to_string(),"nano":nano}}),
    )
}

fn balance(raw: &Value) -> anyhow::Result<ExactMoney> {
    anyhow::ensure!(
        raw["balance"]["units"].is_string() && raw["balance"]["nano"].is_i64(),
        "incomplete sandbox balance"
    );
    let value = serde_json::from_value::<WireMoney>(raw["balance"].clone())?.exact()?;
    anyhow::ensure!(
        value.currency == Currency::RUB(),
        "unexpected sandbox balance currency"
    );
    Ok(value)
}

fn check_flat(account: &str, raw: Value, expected_rub_nanos: i128) -> anyhow::Result<()> {
    for field in ["money", "blocked"] {
        let rows = raw[field]
            .as_array()
            .context("missing sandbox cash inventory")?;
        anyhow::ensure!(
            rows.iter()
                .all(|row| row["units"].is_string() && row["nano"].is_i64()),
            "incomplete sandbox cash inventory"
        );
    }
    let positions: Positions = serde_json::from_value(raw)?;
    let mut rub = 0;

    for amount in cash(positions.money, false)? {
        if amount.currency == Currency::RUB() {
            rub = amount.amount_nanos;
        } else {
            anyhow::ensure!(
                amount.amount_nanos == 0,
                "unexpected foreign sandbox balance"
            );
        }
    }
    anyhow::ensure!(
        expected_rub_nanos >= 0 && rub == expected_rub_nanos,
        "unexpected sandbox RUB balance"
    );
    anyhow::ensure!(
        positions.account_id == account
            && !positions.limits_loading_in_progress
            && positions.securities.is_empty()
            && positions.options.is_empty()
            && positions.futures.is_empty()
            && cash(positions.blocked, true)?
                .iter()
                .all(|m| m.amount_nanos == 0),
        "sandbox inventory is not empty or settled"
    );
    Ok(())
}

impl TBankClient {
    async fn named_sandbox(&self, account: &str, name: &str) -> anyhow::Result<()> {
        sandbox_name(self.environment(), name)?;
        segment(account)?;
        let (raw, window) = self.read_accounts().await?;
        anyhow::ensure!(
            find_account(&raw, name)? == Some(account),
            "sandbox account name mismatch"
        );
        anyhow::ensure!(
            access(account, raw, window)?.full_access,
            "full sandbox access required"
        );
        Ok(())
    }

    /// Resolve a unique open sandbox account by name without changing it.
    ///
    /// # Errors
    /// Returns an error if the endpoint is production, the name is ambiguous or the read fails.
    pub async fn sandbox_account_by_name(&self, name: &str) -> anyhow::Result<Option<String>> {
        sandbox_name(self.environment(), name)?;
        let (raw, window) = self.read_accounts().await?;
        let account = find_account(&raw, name)?.map(str::to_owned);
        open_account_rows(raw, window, self.environment())?;
        Ok(account)
    }

    /// Open a uniquely named sandbox account and return the broker ID.
    /// Use a single administrator. Reconcile ambiguous outcomes before another request.
    ///
    /// # Errors
    /// Returns an error if the endpoint is production, the name conflicts or opening is unverified.
    pub async fn open_sandbox_account(&self, name: &str) -> anyhow::Result<String> {
        sandbox_name(self.environment(), name)?;
        let (raw, window) = self.read_accounts().await?;
        anyhow::ensure!(
            find_account(&raw, name)?.is_none(),
            "sandbox account name conflict"
        );
        let existing = open_account_rows(raw, window, self.environment())?;
        let response = self
            .post("SandboxService", "OpenSandboxAccount", json!({"name":name}))
            .await?;
        let account = response["accountId"]
            .as_str()
            .context("missing new sandbox account")?;
        self.environment().account_id(account)?;
        anyhow::ensure!(
            existing.iter().all(|(_, row)| row.account != account),
            "existing sandbox account returned"
        );
        self.named_sandbox(account, name).await?;
        Ok(account.to_owned())
    }

    /// Deposit simulated RUB once and return the broker's exact resulting balance.
    /// A lost response requires reconciliation before any further deposit.
    ///
    /// # Errors
    /// Returns an error if the endpoint is production, funding or identity is invalid or the RPC fails.
    pub async fn sandbox_pay_in(
        &self,
        account: &str,
        name: &str,
        amount: Money,
    ) -> anyhow::Result<ExactMoney> {
        sandbox_name(self.environment(), name)?;
        let body = pay_in_body(account, amount)?;
        self.named_sandbox(account, name).await?;
        balance(&self.post("SandboxService", "SandboxPayIn", body).await?)
    }

    /// Close an empty sandbox account after the caller has stopped all writers.
    /// The broker does not provide an atomic check-and-close operation.
    ///
    /// # Errors
    /// Returns an error if the endpoint is production, account identity differs, orders or balances
    /// remain, inventory is unsettled or closure cannot be confirmed.
    pub async fn close_empty_sandbox_account(
        &self,
        account: &str,
        name: &str,
    ) -> anyhow::Result<()> {
        self.close_flat_sandbox(account, name, 0).await
    }

    /// Retire a flat sandbox account and discard exactly the specified simulated RUB.
    /// Stop all writers first. Inventory checks and broker closure are separate requests.
    ///
    /// # Errors
    /// Returns an error if the endpoint is production, the name or balance differs,
    /// the expected balance is nonpositive, orders, stops, holdings or blocked funds remain,
    /// or closure cannot be confirmed.
    pub async fn retire_funded_sandbox_account(
        &self,
        account: &str,
        name: &str,
        expected_rub_nanos: i128,
    ) -> anyhow::Result<()> {
        sandbox_name(self.environment(), name)?;
        anyhow::ensure!(
            expected_rub_nanos > 0,
            "expected positive simulated RUB balance"
        );
        self.close_flat_sandbox(account, name, expected_rub_nanos)
            .await
    }

    async fn close_flat_sandbox(
        &self,
        account: &str,
        name: &str,
        expected_rub_nanos: i128,
    ) -> anyhow::Result<()> {
        self.named_sandbox(account, name).await?;
        let orders = reconciliation::read_active_orders(self, account).await?;
        anyhow::ensure!(
            orders["orders"].as_array().is_some_and(Vec::is_empty),
            "active or malformed sandbox orders"
        );
        self.account_no_stops(account).await?;
        let body = json!({"accountId":account});
        check_flat(
            account,
            self.post("SandboxService", "GetSandboxPositions", body.clone())
                .await?,
            expected_rub_nanos,
        )?;
        let result = self
            .post("SandboxService", "CloseSandboxAccount", body)
            .await?;
        anyhow::ensure!(result == json!({}), "unexpected sandbox close response");
        anyhow::ensure!(
            self.open_accounts()
                .await?
                .iter()
                .all(|(_, a)| a.account != account),
            "sandbox account still open"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    fn sandbox_name_requires_unique_open_identity() {
        let row = json!({"status":"ACCOUNT_STATUS_OPEN","name":"demo","id":"a"});
        let mut raw =
            json!({"accounts":[row,{"status":"ACCOUNT_STATUS_CLOSED","name":"demo","id":"b"}]});
        assert_eq!(find_account(&raw, "demo").unwrap(), Some("a"));
        assert_eq!(find_account(&raw, "other").unwrap(), None);
        raw["accounts"][1]["status"] = json!("ACCOUNT_STATUS_OPEN");
        assert!(find_account(&raw, "demo").is_err());
        assert!(sandbox_name(Environment::Production, "demo").is_err());
        assert!(sandbox_name(Environment::Sandbox, "demo\n").is_err());
    }

    #[rstest::rstest]
    fn sandbox_funding_preserves_kopecks_and_reported_nanounits() {
        let amount = "120.07 RUB".parse::<Money>().unwrap();
        assert_eq!(
            pay_in_body("a", amount).unwrap(),
            json!({
                "accountId":"a","amount":{"currency":"rub","units":"120","nano":70_000_000}
            })
        );

        for value in ["0 RUB", "-1 RUB", "1 USD"] {
            assert!(pay_in_body("a", value.parse().unwrap()).is_err());
        }
        let mut raw = json!({"balance":{"currency":"rub","units":"124","nano":70_000_001}});
        assert_eq!(balance(&raw).unwrap().amount_nanos, 124_070_000_001);
        raw["balance"]["currency"] = json!("usd");
        assert!(balance(&raw).is_err());
        assert!(balance(&json!({"balance":{"currency":"rub"}})).is_err());
    }

    #[rstest::rstest]
    fn sandbox_close_requires_zero_settled_inventory() {
        let raw = json!({"accountId":"a","limitsLoadingInProgress":false,"securities":[],"futures":[],"options":[],
            "money":[{"currency":"rub","units":"0","nano":0}],"blocked":[]});
        check_flat("a", raw.clone(), 0).unwrap();
        assert!(check_flat("b", raw.clone(), 0).is_err());
        for (field, value) in [
            ("limitsLoadingInProgress", json!(true)),
            ("money", json!([{"currency":"rub","units":"0","nano":1}])),
            ("blocked", json!([{"currency":"rub","units":"1","nano":0}])),
            ("money", json!([{"currency":"rub"}])),
            (
                "securities",
                json!([{"instrumentUid":"uid","positionUid":"p"}]),
            ),
            (
                "futures",
                json!([{"instrumentUid":"uid","positionUid":"p"}]),
            ),
            (
                "options",
                json!([{"instrumentUid":"uid","positionUid":"p"}]),
            ),
        ] {
            let mut changed = raw.clone();
            changed[field] = value;
            assert!(check_flat("a", changed.clone(), 0).is_err(), "{field}");
            if field != "money" {
                changed["money"][0]["nano"] = json!(1);
                assert!(check_flat("a", changed, 1).is_err(), "{field}");
            }
        }
    }

    #[rstest::rstest]
    fn retirement_requires_exact_positive_rub_without_other_cash() {
        let mut raw = json!({"accountId":"a","limitsLoadingInProgress":false,"securities":[],"futures":[],"options":[],
            "money":[{"currency":"rub","units":"3","nano":7}],"blocked":[]});
        let expected = 3_000_000_007;
        check_flat("a", raw.clone(), expected).unwrap();
        for other in [0, expected - 1, expected + 1] {
            assert!(check_flat("a", raw.clone(), other).is_err());
        }
        raw["money"].as_array_mut().unwrap().push(Value::Null);
        for currency in ["usd", "rub"] {
            raw["money"][1] = json!({"currency":currency,"units":"1","nano":0});
            assert!(check_flat("a", raw.clone(), expected).is_err());
        }
    }
}
