//! Extract exchange prints from one instrument's MOEX Full Orders Log (type A).
use std::collections::{HashMap, HashSet};

use anyhow::Context;
use jiff::{civil::Date, tz::TimeZone};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::TradeTick,
    enums::AggressorSide,
    identifiers::{InstrumentId, TradeId},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

const HEADER: &str = "NO,SECCODE,BUYSELL,TIME,ORDERNO,ACTION,PRICE,VOLUME,TRADENO,TRADEPRICE";

fn number(text: &str) -> anyhow::Result<u64> {
    anyhow::ensure!(text.bytes().all(|c| c.is_ascii_digit()), "expected digits");
    let value = text.parse::<u64>()?;
    anyhow::ensure!(value > 0, "expected positive integer");
    Ok(value)
}

fn price(text: &str, tick: Decimal) -> anyhow::Result<Decimal> {
    anyhow::ensure!(
        text.bytes().all(|c| c.is_ascii_digit() || c == b'.'),
        "invalid price"
    );
    let value = Decimal::from_str_exact(text)?;
    anyhow::ensure!(value % tick == Decimal::ZERO, "price off tick grid");
    Ok(value)
}

fn time_ns(text: &str, micros: bool) -> anyhow::Result<u64> {
    let digits = if micros { 6 } else { 3 };
    anyhow::ensure!(
        (digits + 5..=digits + 6).contains(&text.len()),
        "invalid MOEX time width"
    );
    anyhow::ensure!(
        text.bytes().all(|c| c.is_ascii_digit()),
        "invalid MOEX clock"
    );
    let value = text.parse::<u64>()?;
    let scale = if micros { 1_000_000 } else { 1_000 };
    let clock = value / scale;
    let (h, m, s) = (clock / 10000, clock / 100 % 100, clock % 100);
    anyhow::ensure!(h < 24 && m < 60 && s < 60, "invalid MOEX time");
    Ok(((3600 * h + 60 * m + s) * scale + value % scale) * (1_000_000_000 / scale))
}

#[derive(PartialEq)]
struct Print {
    time: u64,
    id: u64,
    price: Decimal,
    volume: u64,
}

mod depth;

pub use depth::{FullOrderLog, FullOrderLogSampling, full_order_log, full_order_log_l3};

struct Row {
    sequence: u64,
    time: u64,
    buy: bool,
    order: u64,
    action: Action,
    limit: Decimal,
    volume: u64,
}

enum Action {
    Add,
    Cancel,
    Execute,
}

const FORTS: &str = "#SYMBOL,SYSTEM,TYPE,MOMENT,ID,ACTION,PRICE,VOLUME,ID_DEAL,PRICE_DEAL";

struct Layout<'a> {
    ticker: &'a str,
    board: &'a str,
    dated: bool,
    day: String,
    evening: Option<String>,
    selected: HashMap<&'a str, (usize, Option<u8>)>,
    sequence: u64,
    last_moment: u64,
}

impl<'a> Layout<'a> {
    fn new(name: &'a str, header: &str, day: Date) -> anyhow::Result<Self> {
        let (ticker, board) = name
            .strip_suffix(".MOEX")
            .and_then(|id| id.rsplit_once('-'))
            .context("missing MOEX board")?;
        crate::common::segment(ticker)?;
        let valid = match board {
            "TQBR" | "TQOB" | "TQCB" | "CETS" => {
                header.strip_prefix("DATE,").unwrap_or(header) == HEADER
            }
            "SPBFUT" | "SPBOPT" => header == FORTS,
            _ => false,
        };
        anyhow::ensure!(valid, "unexpected header or board");
        Ok(Self {
            ticker,
            board,
            dated: header.starts_with("DATE,"),
            day: day.strftime("%Y%m%d").to_string(),
            evening: if header == FORTS {
                Some(day.yesterday()?.strftime("%Y%m%d").to_string())
            } else {
                None
            },
            selected: HashMap::from([(ticker, (0, None))]),
            sequence: 0,
            last_moment: 0,
        })
    }

    // Normalize only the leading identity columns. FORTS has no exchange sequence.
    fn fields<'b>(&mut self, line: &'b str) -> anyhow::Result<[&'b str; 9]> {
        let mut fields = line.split(',');

        if self.dated {
            anyhow::ensure!(
                fields.next() == Some(self.day.as_str()),
                "wrong trading date"
            );
        }
        let first = fields.next().context("missing identity")?;
        let second = fields.next().context("missing security")?;
        let code = if let Some(evening) = &self.evening {
            let valid = matches!(
                (self.board, second),
                ("SPBFUT", "F") | ("SPBOPT", "C" | "P")
            );
            anyhow::ensure!(valid, "wrong FORTS system");

            if let Some((_, previous)) = self.selected.get_mut(first) {
                let system = second.as_bytes()[0];
                let expected = *previous.get_or_insert(system);
                anyhow::ensure!(expected == system, "mixed contracts");
            }
            let moment = fields.clone().nth(1).context("missing moment")?;
            let value = number(moment)?;
            anyhow::ensure!(
                moment.len() == 17
                    && (moment.starts_with(&self.day)
                        || (moment.starts_with(evening) && value % 1_000_000_000 >= 180_000_000)),
                "wrong FORTS session"
            );
            time_ns(&moment[8..], false)?;
            anyhow::ensure!(value >= self.last_moment, "unordered FORTS events");
            self.last_moment = value;
            first
        } else {
            let no = number(first)?;
            anyhow::ensure!(no > self.sequence, "unordered market sequence");
            self.sequence = no;
            second
        };
        crate::common::segment(code)?;
        let [
            Some(side),
            Some(time),
            Some(order),
            Some(action),
            Some(limit),
            Some(volume),
            Some(trade),
            Some(execution),
            None,
        ] = std::array::from_fn(|_| fields.next())
        else {
            anyhow::bail!("wrong column count");
        };
        Ok([
            code, side, time, order, action, limit, volume, trade, execution,
        ])
    }
}

/// Select one symbol from a single day's market-wide MOEX Full Orders Log CSV.
///
/// Accepts UTF-8 and BOM-marked UTF-16LE with ASCII fields. Returns UTF-8 CSV
/// preserving the original sequence numbers for the single-symbol decoders.
/// For undated files the caller must verify the archive's trading date.
///
/// # Errors
///
/// Returns an error if encoding, header, date, record layout or market sequence
/// is invalid, or the selected symbol is absent.
pub fn select_full_order_log(
    archive: &[u8],
    instrument_id: InstrumentId,
    day: Date,
) -> anyhow::Result<Vec<u8>> {
    select_full_order_logs(archive, &[instrument_id], day)?
        .pop()
        .context("missing selected security")
}

/// Select several instruments from one verified market member in a single pass.
///
/// Output CSVs follow the requested order. Each retains the market header, source
/// timestamps and sequence numbers. All instruments must share the same board.
///
/// # Errors
///
/// Returns an error if the log is invalid, boards differ, IDs repeat, the
/// selection is empty or an instrument is missing. No partial selection is returned.
pub fn select_full_order_logs(
    archive: &[u8],
    instrument_ids: &[InstrumentId],
    day: Date,
) -> anyhow::Result<Vec<Vec<u8>>> {
    let names: Vec<_> = instrument_ids.iter().map(ToString::to_string).collect();
    let name = names.first().context("empty selection")?;
    let decoded;
    let bytes = if let Some(data) = archive.strip_prefix(&[0xff, 0xfe]) {
        let (pairs, remainder) = data.as_chunks::<2>();
        anyhow::ensure!(remainder.is_empty(), "truncated UTF-16LE order log");
        decoded = pairs
            .iter()
            .map(|pair| {
                anyhow::ensure!(
                    pair[1] == 0 && pair[0].is_ascii(),
                    "invalid UTF-16LE order field"
                );
                Ok(pair[0])
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        &decoded[..]
    } else {
        archive.strip_prefix(b"\xef\xbb\xbf").unwrap_or(archive)
    };
    let mut lines = std::str::from_utf8(bytes)?.lines();
    let header = lines.next().context("missing header")?;
    let mut layout = Layout::new(name, header, day)?;

    for (index, other) in names.iter().enumerate().skip(1) {
        let other = Layout::new(other, header, day)?;
        anyhow::ensure!(other.board == layout.board, "mixed boards");
        anyhow::ensure!(
            layout
                .selected
                .insert(other.ticker, (index, None))
                .is_none(),
            "duplicate security"
        );
    }
    let mut selected = vec![Vec::new(); names.len()];

    for line in lines {
        let code = layout.fields(line)?[0];

        if let Some(&(index, _)) = layout.selected.get(code) {
            let csv = &mut selected[index];
            if csv.is_empty() {
                csv.extend_from_slice(header.as_bytes());
                csv.push(b'\n');
            }
            csv.extend_from_slice(line.as_bytes());
            csv.push(b'\n');
        }
    }
    anyhow::ensure!(
        selected.iter().all(|csv| !csv.is_empty()),
        "missing selected security"
    );
    Ok(selected)
}

/// Decode one instrument's daily Full Orders Log CSV.
///
/// Supply the historical price increment and Moscow trading day. Preserve source units.
/// FORTS accepts the session date and the preceding calendar evening from 18:00
/// Moscow time. Cash files carry no board, so verify their market independently.
/// Exchange sequence numbers can have gaps after filtering by symbol. Both sides of
/// a print must agree, even when separated by an order event. No aggressor is inferred.
/// Receipt time is modeled. Paired records do not establish session completeness.
///
/// # Errors
///
/// Returns an error if rows are malformed, identities differ, executions are unmatched,
/// or trades are duplicated or unordered.
pub fn full_order_log_trades(
    archive: &[u8],
    instrument_id: InstrumentId,
    day: Date,
    price_increment: Price,
    assumed_delay_ns: u64,
) -> anyhow::Result<Vec<TradeTick>> {
    decode(
        archive,
        instrument_id,
        day,
        price_increment,
        assumed_delay_ns,
        |_| Ok(()),
    )
}

fn decode(
    archive: &[u8],
    instrument_id: InstrumentId,
    day: Date,
    price_increment: Price,
    assumed_delay_ns: u64,
    mut observe: impl FnMut(&Row) -> anyhow::Result<()>,
) -> anyhow::Result<Vec<TradeTick>> {
    let name = instrument_id.to_string();
    let tick = price_increment.as_decimal();
    anyhow::ensure!(tick > Decimal::ZERO, "invalid tick");
    anyhow::ensure!(
        day >= jiff::civil::date(2011, 1, 1),
        "missing side before 2011"
    );
    let micros = day >= jiff::civil::date(2016, 3, 1);
    let zone = TimeZone::get("Europe/Moscow")?;
    let midnight = day.at(0, 0, 0, 0).to_zoned(zone.clone())?;
    anyhow::ensure!(
        midnight.offset() == day.at(23, 59, 59, 0).to_zoned(zone)?.offset(),
        "ambiguous Moscow trading day"
    );
    let start = u64::try_from(midnight.timestamp().as_nanosecond())?;
    let mut lines = std::str::from_utf8(archive)?.lines();
    let header = lines.next().context("missing header")?;
    let mut layout = Layout::new(&name, header, day)?;
    let evening_start = if layout.evening.is_some() {
        let prior = day
            .yesterday()?
            .at(0, 0, 0, 0)
            .to_zoned(TimeZone::get("Europe/Moscow")?)?;
        anyhow::ensure!(
            prior.offset() == midnight.offset(),
            "ambiguous Moscow evening"
        );
        u64::try_from(prior.timestamp().as_nanosecond())?
    } else {
        start
    };
    let mut pending = None;
    let mut seen = HashSet::new();
    let mut previous = 0;
    let mut ticks = Vec::new();

    for line in lines {
        let [
            code,
            side,
            time,
            order,
            action,
            limit,
            volume,
            trade,
            execution,
        ] = layout.fields(line)?;
        anyhow::ensure!(code == layout.ticker, "wrong security");
        anyhow::ensure!(matches!(side, "B" | "S"), "unknown side");
        let order = number(order)?;
        let volume = number(volume)?;
        let (start, time) = if layout.evening.is_some() {
            let base = if time.starts_with(&layout.day) {
                start
            } else {
                evening_start
            };
            (base, time_ns(&time[8..], false)?)
        } else {
            (start, time_ns(time, micros)?)
        };
        let limit = price(limit, tick)?;

        let event = start.checked_add(time).context("event overflow")?;
        let row = Row {
            sequence: layout.sequence,
            time: event,
            buy: side == "B",
            order,
            action: match action {
                "0" => Action::Cancel,
                "1" => Action::Add,
                "2" => Action::Execute,
                _ => anyhow::bail!("unknown action"),
            },
            limit,
            volume,
        };

        observe(&row)?;

        if !matches!(row.action, Action::Execute) {
            anyhow::ensure!(
                trade.is_empty() && execution.is_empty(),
                "unexpected execution fields"
            );
            continue;
        }
        let value = price(execution, tick)?;
        anyhow::ensure!(
            value > Decimal::ZERO
                && (limit.is_zero()
                    || if side == "B" {
                        value <= limit
                    } else {
                        value >= limit
                    }),
            "invalid execution price"
        );
        let print = Print {
            time: event,
            id: number(trade)?,
            price: value,
            volume,
        };
        let Some((first, other_side, other_order)) = pending.take() else {
            pending = Some((print, side, order));
            continue;
        };
        anyhow::ensure!(
            first == print && side != other_side && order != other_order,
            "mismatched execution pair"
        );
        anyhow::ensure!(seen.insert(print.id), "duplicate trade");
        anyhow::ensure!(event >= previous, "unordered trades");
        previous = event;
        let init = event
            .checked_add(assumed_delay_ns)
            .context("delay overflow")?;
        ticks.push(TradeTick::new_checked(
            instrument_id,
            Price::from_decimal_dp(value, price_increment.precision)?,
            Quantity::from_decimal_dp(Decimal::from(volume), 0)?,
            AggressorSide::NoAggressor,
            TradeId::new_checked(print.id.to_string())?,
            UnixNanos::from(event),
            UnixNanos::from(init),
        )?);
    }
    anyhow::ensure!(
        (layout.sequence > 0 || layout.last_moment > 0) && pending.is_none(),
        "empty log or unpaired execution"
    );
    Ok(ticks)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    const BUY: &str = "1,SBER,B,70007839855,15,2,0,10,37,11.25";
    const SELL: &str = "8,SBER,S,70007839855,19,2,11.20,10,37,11.25";

    fn decode(rows: &str) -> anyhow::Result<Vec<TradeTick>> {
        full_order_log_trades(
            format!("{HEADER}\r\n{rows}\r\n").as_bytes(),
            InstrumentId::from("SBER-TQBR.MOEX"),
            jiff::civil::date(2026, 3, 2),
            Price::from("0.05"),
            111,
        )
    }

    #[rstest]
    fn pairs_across_intervening_orders_without_assigning_aggressor() {
        let ticks = decode(&format!(
            "{BUY}\n3,SBER,S,70007839855,19,1,11.20,50,,\n{SELL}"
        ))
        .unwrap();
        assert_eq!(ticks.len(), 1);
        let tick = ticks[0];
        assert_eq!(tick.ts_event.as_u64(), 1_772_424_007_839_855_000);
        assert_eq!(tick.ts_init.as_u64(), tick.ts_event.as_u64() + 111);
        assert_eq!(tick.aggressor_side, AggressorSide::NoAggressor);
        assert_eq!(tick.trade_id.to_string(), "37");
        assert_eq!(tick.price.to_string(), "11.25");
        assert_eq!(tick.size.to_string(), "10");
    }

    #[rstest]
    fn rejects_inconsistent_and_duplicate_executions() {
        assert!(decode(BUY).is_err());
        for invalid in [
            SELL.replace(",S,", ",B,"),
            SELL.replace("11.25", "11.26"),
            SELL.replace("11.20", "11.30"),
            SELL.replace(",10,", ",20,"),
            SELL.replace(",37,", ",38,"),
            SELL.replace(",19,", ",15,"),
            SELL.replace("SBER", "GAZP"),
            SELL.replace("839855", "839854"),
            SELL.replace("8,SBER", "1,SBER"),
            format!("{SELL},"),
        ] {
            assert!(decode(&format!("{BUY}\n{invalid}")).is_err(), "{invalid}");
        }
        let pair = format!("{BUY}\n{SELL}");
        let repeat = pair
            .replace("1,SBER", "10,SBER")
            .replace("8,SBER", "18,SBER");
        assert!(decode(&format!("{pair}\n{repeat}")).is_err());
        let earlier = repeat.replace(",37,", ",38,").replace("839855", "839854");
        assert!(decode(&format!("{pair}\n{earlier}")).is_err());
        assert_eq!(
            decode(&format!("{pair}\n{}", repeat.replace(",37,", ",38,")))
                .unwrap()
                .len(),
            2
        );
    }

    #[rstest]
    fn selects_multiple_contracts_with_independent_systems_in_request_order() {
        let day = jiff::civil::date(2024, 10, 1);
        let put = InstrumentId::from("NG2.8BV4-SPBOPT.MOEX");
        let call = InstrumentId::from("NG2.8BJ4-SPBOPT.MOEX");
        let a = "NG2.8BV4,P,B,20240930190500000,15,1,0.10,1,,";
        let b = "NG2.8BJ4,C,S,20240930190500001,16,1,0.11,1,,";
        let log = format!("{FORTS}\n{a}\n{b}\n");
        let data = select_full_order_logs(log.as_bytes(), &[call, put], day).unwrap();
        assert_eq!(data[0], format!("{FORTS}\n{b}\n").as_bytes());
        assert_eq!(data[1], format!("{FORTS}\n{a}\n").as_bytes());

        for ids in [
            vec![],
            vec![put, put],
            vec![put, InstrumentId::from("OTHER-SPBOPT.MOEX")],
        ] {
            assert!(select_full_order_logs(log.as_bytes(), &ids, day).is_err());
        }
        let mixed = format!("{log}{}\n", b.replace(",C,", ",P,"));
        assert!(select_full_order_logs(mixed.as_bytes(), &[put, call], day).is_err());
        let cash = format!("{HEADER}\n{BUY}");
        let boards = [
            InstrumentId::from("SBER-TQBR.MOEX"),
            InstrumentId::from("CNYRUB_TOM-CETS.MOEX"),
        ];
        assert!(
            select_full_order_logs(cash.as_bytes(), &boards, day)
                .unwrap_err()
                .to_string()
                .contains("mixed boards")
        );
    }

    #[rstest]
    fn selects_market_rows_without_renumbering_or_mixing_securities() {
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let day = jiff::civil::date(2026, 3, 2);
        let rows =
            format!("{HEADER}\r\n{BUY}\r\n5,SBERP,S,70007839855,19,1,11.20,50,,\r\n{SELL}\r\n");
        let expected = format!("{HEADER}\n{BUY}\n{SELL}\n");
        let mut wide = vec![255, 254];
        wide.extend(rows.encode_utf16().flat_map(u16::to_le_bytes));
        for data in [rows.as_bytes(), wide.as_slice()] {
            assert_eq!(
                select_full_order_log(data, id, day).unwrap(),
                expected.as_bytes()
            );
        }
        wide.pop();
        assert!(select_full_order_log(&wide, id, day).is_err());
        for malformed in [
            rows.replace("SBER,", "OTHER,"),
            rows.replace("5,SBERP", "8,SBERP"),
            rows.replace("5,SBERP", "5,SBERP,"),
            format!("DATE,{HEADER}\n20260301,{BUY}"),
        ] {
            assert!(select_full_order_log(malformed.as_bytes(), id, day).is_err());
        }
    }

    #[rstest]
    fn forts_uses_event_date_and_checks_contract_and_ordering() {
        let id = InstrumentId::from("SiZ4-SPBFUT.MOEX");
        let day = jiff::civil::date(2024, 10, 1);
        let rows = format!(
            "{FORTS}\nSiZ4,F,B,20240930190500001,1,2,10,1,77,10\nSiZ4,F,S,20240930190500001,2,2,10,1,77,10\nSiZ4,F,B,20241001100000000,3,1,9,1,,"
        );
        let ticks = full_order_log_trades(rows.as_bytes(), id, day, Price::from("1"), 0).unwrap();
        assert_eq!(ticks[0].ts_event.as_u64(), 1_727_712_300_001_000_000);

        for bad in [
            rows.replace("190500001", "196000001"),
            rows.replace("20240930", "20240929"),
            rows.replace("190500001", "170500001"),
            rows.replace("20241001100000000", "20240930190000000"),
            rows.replace(",F,", ",P,"),
            rows.replace("190500001", "19050001"),
        ] {
            assert!(select_full_order_log(bad.as_bytes(), id, day).is_err());
        }
        let mixed = rows.replace(",F,", ",C,").replacen(",C,", ",P,", 1);
        assert!(
            select_full_order_log(
                mixed.as_bytes(),
                InstrumentId::from("SiZ4-SPBOPT.MOEX"),
                day
            )
            .is_err()
        );
    }
}
