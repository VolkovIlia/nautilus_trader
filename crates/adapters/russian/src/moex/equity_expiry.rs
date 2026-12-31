//! Cash exercise of European premium options on TQBR equities.

use anyhow::Context;
use jiff::{civil::Date, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::InstrumentClose,
    enums::{InstrumentCloseType, OptionKind},
    instruments::OptionContract,
    types::Price,
};
use rust_decimal::Decimal;

use super::{MoexIssClient, MoexOptionDescription, board::exact_number, daily::DailyBoard};

const REFERENCE: DailyBoard = DailyBoard {
    engine: "stock",
    market: "shares",
    board: "TQBR",
    columns: &[
        "BOARDID",
        "SECID",
        "TRADEDATE",
        "TRADE_SESSION_DATE",
        "TRADINGSESSION",
        "LEGALCLOSEPRICE",
    ],
};

impl MoexOptionDescription {
    fn equity_expiry_date(
        &self,
        contract: &OptionContract,
        as_of: UnixNanos,
    ) -> anyhow::Result<Date> {
        let (start, end) = self.coverage(as_of)?;
        let zone = TimeZone::get("Europe/Moscow")?;
        let expiry = contract
            .moex_equity_expiry()
            .context("missing MOEX equity expiry")?;
        let last = expiry.to_datetime_utc().to_zoned(zone.clone());
        let direction = match contract.option_kind {
            OptionKind::Call => "C",
            OptionKind::Put => "P",
        };
        anyhow::ensure!(
            contract.id == self.instrument_id
                && contract.underlying.as_str() == self.underlying_asset
                && contract.underlying_instrument_id.is_none_or(
                    |id| id.to_string() == format!("{}-TQBR.MOEX", self.underlying_asset)
                )
                && contract
                    .activation_ns
                    .to_datetime_utc()
                    .to_zoned(zone)
                    .date()
                    == start
                && last.date() == end
                && end.to_string() == self.last_trade_date
                && last.time() == self.expiration_time.parse::<jiff::civil::Time>()?
                && contract.ts_event <= contract.ts_init
                && contract.ts_init <= as_of
                && expiry <= as_of
                && contract.lot_size.as_decimal() == Decimal::ONE
                && contract.multiplier.as_decimal() == self.contract_lot
                && contract.strike_price.as_decimal() == self.strike
                && self.option_type == direction,
            "ROPD expiry conflicts with option definition"
        );
        Ok(end)
    }

    /// Build a per-share contract close from the TQBR official closing price.
    /// The position accounts for the contract multiplier exactly once.
    ///
    /// # Errors
    /// Returns an error if evidence is missing or inconsistent or the payoff is inexact.
    pub fn equity_expiration_close(
        &self,
        contract: &OptionContract,
        response: &[u8],
        received: UnixNanos,
        as_of: UnixNanos,
    ) -> anyhow::Result<InstrumentClose> {
        let date = self.equity_expiry_date(contract, as_of)?;
        anyhow::ensure!(received <= as_of, "unavailable TQBR close");
        let mut rows = REFERENCE.decode(
            response,
            received,
            &self.underlying_asset,
            date,
            date,
            |day, row| {
                anyhow::ensure!(
                    row[3] == day.to_string() && row[4].as_u64() == Some(3),
                    "unexpected TQBR session"
                );
                let price = exact_number(&row[5])?;
                anyhow::ensure!(price > Decimal::ZERO, "invalid official closing price");
                Ok(price)
            },
        )?;
        let spot = rows.pop().context("missing official closing price")?;
        let payoff = match contract.option_kind {
            OptionKind::Call => spot.checked_sub(self.strike),
            OptionKind::Put => self.strike.checked_sub(spot),
        }
        .context("option payoff overflow")?
        .max(Decimal::ZERO);
        let price = Price::from_decimal(payoff.normalize())?;
        anyhow::ensure!(price.as_decimal() == payoff, "inexact option payoff");
        Ok(InstrumentClose::new(
            contract.id,
            price,
            InstrumentCloseType::ContractExpired,
            contract
                .moex_equity_expiry()
                .context("missing equity expiry")?,
            received.max(self.ts_init).max(contract.ts_init),
        ))
    }
}

impl MoexIssClient {
    /// Fetch the TQBR legal closing price and calculate an expired equity option's payoff.
    ///
    /// # Errors
    /// Returns an error if ISS is unavailable or the issue or session cannot be verified.
    pub async fn equity_expiration_close(
        &self,
        card: &MoexOptionDescription,
        contract: &OptionContract,
    ) -> anyhow::Result<InstrumentClose> {
        let date = card.equity_expiry_date(contract, get_atomic_clock_realtime().get_time_ns())?;
        let response = REFERENCE
            .fetch(self, &card.underlying_asset, date, date)
            .await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        card.equity_expiration_close(contract, &response.body, received, received)
    }
}
