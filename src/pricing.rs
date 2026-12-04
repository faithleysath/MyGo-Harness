use std::{
    cell::RefCell,
    collections::{HashSet, VecDeque},
    rc::Rc,
};

use chrono::{DateTime, Datelike, NaiveDate, Timelike, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Error, Result};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriceBook {
    timezone: String,
    versions: Vec<Version>,
    #[serde(flatten)]
    calendar: Calendar,
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum EffectiveFrom {
    UnixMillis(i64),
    Timestamp(String),
}

impl PriceBook {
    fn parse(pricing: &Value) -> Result<Self> {
        let book =
            Self::deserialize(pricing).map_err(|e| Error::bad(format!("invalid pricing: {e}")))?;
        if book.timezone != "UTC" {
            return Err(Error::bad("pricing timezone must be UTC"));
        }
        Ok(book)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Version {
    effective_from: EffectiveFrom,
    default_tiers: Vec<Tier>,
    #[serde(default)]
    periods: Vec<Period>,
    #[serde(flatten)]
    calendar: Calendar,
}

#[derive(Deserialize)]
struct Calendar {
    holiday_dates: Option<Vec<String>>,
    covered_years: Option<Vec<i32>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Period {
    weekdays: Vec<u8>,
    start_minute: u16,
    end_minute: u16,
    #[serde(default)]
    exclude_holidays: bool,
    tiers: Vec<Tier>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Tier {
    up_to_input_tokens: Option<i64>,
    rates: Rates,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Rates {
    input: Option<String>,
    cache_read: Option<String>,
    cache_write: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_write_1h: Option<String>,
    output: Option<String>,
}

fn effective_from(value: &EffectiveFrom) -> Option<DateTime<Utc>> {
    match value {
        EffectiveFrom::UnixMillis(ms) => DateTime::from_timestamp_millis(*ms),
        EffectiveFrom::Timestamp(text) => DateTime::parse_from_rfc3339(text)
            .ok()
            .map(|at| at.to_utc()),
    }
}

impl Calendar {
    fn validate(&self) -> Result<()> {
        let years = self.covered_years.as_deref().unwrap_or_default();
        if years.iter().collect::<HashSet<_>>().len() != years.len() {
            return Err(Error::bad("duplicate pricing covered_years"));
        }
        let mut seen = HashSet::new();
        for text in self.holiday_dates.iter().flatten() {
            let date = text
                .parse::<NaiveDate>()
                .map_err(|_| Error::bad("invalid pricing holiday date"))?;
            if date.to_string() != *text || !years.contains(&date.year()) || !seen.insert(date) {
                return Err(Error::bad(
                    "pricing holiday_dates must be unique YYYY-MM-DD dates in covered_years",
                ));
            }
        }
        Ok(())
    }

    fn is_holiday(&self, date: NaiveDate) -> Option<bool> {
        if !self.covered_years.as_ref()?.contains(&date.year()) {
            return None;
        }
        let today = date.to_string();
        Some(self.holiday_dates.iter().flatten().any(|day| day == &today))
    }
}

fn parse_decimal(text: &str) -> Option<(&str, &str)> {
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    let (whole, fraction) = text.split_once('.').unwrap_or((text, "0"));
    (digits(whole) && digits(fraction)).then_some((whole, fraction))
}

fn is_positive_decimal(text: &str) -> bool {
    parse_decimal(text)
        .is_some_and(|(whole, fraction)| whole.bytes().chain(fraction.bytes()).any(|b| b != b'0'))
}

fn add_scaled_cost(
    rate: &str,
    quantity: i64,
    sum_int: &mut u128,
    sum_frac: &mut Vec<u8>,
) -> Option<()> {
    let (whole, fraction) = parse_decimal(rate)?;
    let qty = u128::try_from(quantity).ok()?;
    // USD per million tokens to nano-USD per token is a factor of 1000.
    let take = fraction.len().min(3);
    let pad = 3 - take;
    let mut int_val = 0u128;
    for b in whole
        .bytes()
        .chain(fraction.as_bytes()[..take].iter().copied())
        .chain(std::iter::repeat_n(b'0', pad))
    {
        int_val = int_val.checked_mul(10)?.checked_add(u128::from(b - b'0'))?;
    }
    *sum_int = sum_int.checked_add(int_val.checked_mul(qty)?)?;

    let rem_len = fraction[take..].trim_end_matches('0').len();
    if rem_len > 0 {
        if sum_frac.len() < rem_len {
            sum_frac.resize(rem_len, 0);
        }
        let rem = &fraction.as_bytes()[take..take + rem_len];
        let mut carry = 0u128;
        for (slot, &digit) in sum_frac[..rem_len].iter_mut().zip(rem).rev() {
            let prod = u128::from(digit - b'0') * qty + u128::from(*slot) + carry;
            *slot = (prod % 10) as u8;
            carry = prod / 10;
        }
        *sum_int = sum_int.checked_add(carry)?;
    }
    Some(())
}

fn validate_tiers(tiers: &[Tier]) -> Result<()> {
    if tiers
        .last()
        .is_none_or(|tier| tier.up_to_input_tokens.is_some())
    {
        return Err(Error::bad("pricing tiers must end with an unlimited tier"));
    }
    let mut previous = -1;
    for (i, tier) in tiers.iter().enumerate() {
        match tier.up_to_input_tokens {
            Some(limit) if limit > previous => previous = limit,
            None if i + 1 == tiers.len() => (),
            _ => {
                return Err(Error::bad(
                    "pricing tier limits must be nonnegative and strictly increasing",
                ));
            }
        }
        for rate in [
            &tier.rates.input,
            &tier.rates.cache_read,
            &tier.rates.cache_write,
            &tier.rates.cache_write_1h,
            &tier.rates.output,
        ]
        .into_iter()
        .flatten()
        {
            if parse_decimal(rate).is_none() {
                return Err(Error::bad(
                    "pricing rates must be nonnegative decimal strings",
                ));
            }
        }
    }
    Ok(())
}

pub fn validate(pricing: &Value) -> Result<()> {
    if pricing.is_null() {
        return Ok(());
    }
    let book = PriceBook::parse(pricing)?;
    book.calendar.validate()?;
    if book.versions.is_empty() {
        return Err(Error::bad("pricing requires at least one version"));
    }
    let mut starts = HashSet::new();
    for version in book.versions {
        let start = effective_from(&version.effective_from).ok_or_else(|| {
            Error::bad("pricing effective_from must be an RFC3339 instant or Unix milliseconds")
        })?;
        if !starts.insert(start) {
            return Err(Error::bad("duplicate pricing effective_from"));
        }
        version.calendar.validate()?;
        validate_tiers(&version.default_tiers)?;
        let mut weekdays: [Vec<(u16, u16)>; 7] = Default::default();
        for period in version.periods {
            if period.weekdays.is_empty()
                || period.start_minute >= period.end_minute
                || period.end_minute > 1440
            {
                return Err(Error::bad(
                    "pricing periods need weekdays and a nonempty minute range within 0..1440",
                ));
            }
            validate_tiers(&period.tiers)?;
            for day in period.weekdays {
                if !(1..=7).contains(&day) {
                    return Err(Error::bad(
                        "pricing weekdays must be ISO weekday numbers 1 through 7",
                    ));
                }
                weekdays[usize::from(day - 1)].push((period.start_minute, period.end_minute));
            }
        }
        for intervals in &mut weekdays {
            intervals.sort_unstable();
            if intervals.windows(2).any(|w| w[0].1 > w[1].0) {
                return Err(Error::bad(
                    "overlapping pricing periods on the same weekday",
                ));
            }
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct PeriodRule<'a> {
    weekdays: &'a [u8],
    start_minute: u16,
    end_minute: u16,
    exclude_holidays: bool,
}

#[derive(Serialize)]
pub struct PricingSnapshot<'a> {
    timezone: &'a str,
    effective_from: &'a EffectiveFrom,
    period_index: Option<usize>,
    period: Option<PeriodRule<'a>>,
    tiers: &'a [Tier],
    matched_tier_index: Option<usize>,
}

pub(crate) struct CompiledBook {
    book: PriceBook,
    starts: Vec<(DateTime<Utc>, usize)>,
}

pub(crate) fn compiled_book(
    row: &rusqlite::Row<'_>,
    col: usize,
) -> rusqlite::Result<Option<Rc<CompiledBook>>> {
    use rusqlite::types::ValueRef;
    thread_local! {
        static BOOKS: RefCell<VecDeque<(Box<[u8]>, Rc<CompiledBook>)>> = const { RefCell::new(VecDeque::new()) };
    }
    let raw = match row.get_ref(col)? {
        ValueRef::Null => return Ok(None),
        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => bytes,
        _ => &[][..],
    };
    let cacheable = !raw.is_empty() && raw.len() <= 128 * 1024;
    if cacheable
        && let Some(book) = BOOKS.with_borrow(|cache| {
            cache
                .iter()
                .find(|(key, _)| key.as_ref() == raw)
                .map(|(_, book)| Rc::clone(book))
        })
    {
        return Ok(Some(book));
    }
    let Ok(book) = PriceBook::parse(&row.get(col)?) else {
        return Ok(None);
    };
    let mut starts: Vec<_> = book
        .versions
        .iter()
        .enumerate()
        .filter_map(|(i, v)| Some((effective_from(&v.effective_from)?, i)))
        .collect();
    starts.sort_unstable(); // For equal starts, the last original version wins.
    let compiled = Rc::new(CompiledBook { book, starts });
    if cacheable {
        BOOKS.with_borrow_mut(|cache| {
            if cache.len() == 8 {
                cache.pop_front();
            }
            cache.push_back((raw.into(), Rc::clone(&compiled)));
        });
    }
    Ok(Some(compiled))
}

pub(crate) fn snapshot(compiled: &CompiledBook, at_ms: i64) -> Option<Value> {
    let at = DateTime::from_timestamp_millis(at_ms)?;
    let end = compiled.starts.partition_point(|(start, _)| *start <= at);
    let (_, index) = compiled.starts[..end].last()?;
    let book = &compiled.book;
    let version = &book.versions[*index];
    let weekday = at.weekday().number_from_monday() as u8;
    let minute = (at.hour() * 60 + at.minute()) as u16;
    let mut period_index = None;
    let mut period_rule = None;
    let mut tiers = &version.default_tiers;
    for (i, period) in version.periods.iter().enumerate() {
        if !period.weekdays.contains(&weekday)
            || !(period.start_minute..period.end_minute).contains(&minute)
        {
            continue;
        }
        if period.exclude_holidays {
            let calendar = if version.calendar.covered_years.is_some()
                || version.calendar.holiday_dates.is_some()
            {
                &version.calendar
            } else {
                &book.calendar
            };
            if calendar.is_holiday(at.date_naive())? {
                continue;
            }
        }
        period_index = Some(i);
        period_rule = Some(PeriodRule {
            weekdays: &period.weekdays,
            start_minute: period.start_minute,
            end_minute: period.end_minute,
            exclude_holidays: period.exclude_holidays,
        });
        tiers = &period.tiers;
        break;
    }
    Some(json!(PricingSnapshot {
        timezone: &book.timezone,
        effective_from: &version.effective_from,
        period_index,
        period: period_rule,
        tiers,
        matched_tier_index: None,
    }))
}

#[derive(Default)]
pub struct Settlement {
    pub snapshot: Option<Value>,
    pub input_uncached_tokens: Option<i64>,
    pub cache_read_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub cache_write_1h_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub cost_nano_usd: Option<i64>,
}

pub fn cache_saved_nano_usd(snapshot: Option<&Value>, cache_read_tokens: Option<i64>) -> Option<i64> {
    let cached = cache_read_tokens?;
    let snap = snapshot?;
    let idx = snap.get("matched_tier_index")?.as_u64()? as usize;
    let tier_val = snap.get("tiers")?.as_array()?.get(idx)?;
    let tier = Tier::deserialize(tier_val).ok()?;
    if cached <= 0 {
        return Some(0);
    }
    let input_rate = tier.rates.input.as_deref()?;
    let cache_rate = tier.rates.cache_read.as_deref()?;
    let mut base_int = 0u128;
    let mut base_frac = Vec::new();
    add_scaled_cost(input_rate, cached, &mut base_int, &mut base_frac)?;
    if base_frac.first().is_some_and(|&d| d >= 5) {
        base_int = base_int.checked_add(1)?;
    }
    let mut read_int = 0u128;
    let mut read_frac = Vec::new();
    add_scaled_cost(cache_rate, cached, &mut read_int, &mut read_frac)?;
    if read_frac.first().is_some_and(|&d| d >= 5) {
        read_int = read_int.checked_add(1)?;
    }
    i64::try_from(base_int.saturating_sub(read_int)).ok()
}

fn count(value: &Value) -> Option<i64> {
    value.as_i64().filter(|n| *n >= 0)
}

impl Settlement {
    fn cost(&self, rates: &Rates, cache_write_5m: Option<i64>, cache_write_1h: Option<i64>) -> Option<i64> {
        let mut sum_int = 0u128;
        let mut sum_frac = Vec::new();
        for (rate, quantity) in [
            (&rates.input, self.input_uncached_tokens?),
            (&rates.cache_read, self.cache_read_tokens?),
            (&rates.cache_write, cache_write_5m?),
            (&rates.cache_write_1h, cache_write_1h?),
            (&rates.output, self.output_tokens?),
        ] {
            if quantity > 0 {
                add_scaled_cost(rate.as_deref()?, quantity, &mut sum_int, &mut sum_frac)?;
            }
        }
        if sum_frac.first().is_some_and(|&digit| digit >= 5) {
            sum_int = sum_int.checked_add(1)?;
        }
        i64::try_from(sum_int).ok()
    }
}

fn match_tier(snapshot: &mut Value, input: i64) -> Option<Rates> {
    for (i, value) in snapshot["tiers"].as_array()?.iter().enumerate() {
        let tier = Tier::deserialize(value).ok()?;
        if tier.up_to_input_tokens.is_none_or(|limit| input <= limit) {
            snapshot["matched_tier_index"] = json!(i);
            return Some(tier.rates);
        }
    }
    None
}

pub fn settle(
    protocol: crate::model::Protocol,
    cache_ttl: Option<&str>,
    snapshot: Option<Value>,
    usage: Option<&Value>,
) -> Settlement {
    use crate::model::Protocol;
    let mut result = Settlement {
        snapshot,
        ..Default::default()
    };
    let Some(usage) = usage else { return result };
    // Messages reports three disjoint input counters. The tier is based on their sum.
    if protocol == Protocol::AnthropicMessages {
        let optional_count = |key: &str| usage.get(key).map_or(Some(0), count);
        result.input_uncached_tokens = count(&usage["input_tokens"]);
        result.cache_read_tokens = optional_count("cache_read_input_tokens");
        let flat_write = usage.get("cache_creation_input_tokens").map(count);
        let (write_5m, write_1h, total_write) = match usage.get("cache_creation") {
            Some(Value::Object(cc)) => {
                let w5 = cc
                    .get("ephemeral_5m_input_tokens")
                    .map_or(Some(0), count);
                let w1h = cc
                    .get("ephemeral_1h_input_tokens")
                    .map_or(Some(0), count);
                let sum = w5.and_then(|a| a.checked_add(w1h?));
                match (flat_write, sum) {
                    (Some(Some(flat)), Some(s)) if flat == s => (w5, w1h, Some(flat)),
                    (None, Some(s)) => (w5, w1h, Some(s)),
                    _ => (None, None, flat_write.flatten()),
                }
            }
            Some(Value::Null) | None => {
                let total = flat_write.unwrap_or(Some(0));
                if cache_ttl == Some("1h") {
                    (Some(0), total, total)
                } else {
                    (total, Some(0), total)
                }
            }
            Some(_) => (None, None, flat_write.flatten()),
        };
        result.cache_write_tokens = total_write;
        result.cache_write_1h_tokens = write_1h;
        result.output_tokens = count(&usage["output_tokens"]);
        result.reasoning_tokens = count(&usage["thinking_tokens"])
            .or_else(|| count(&usage["output_tokens_details"]["reasoning_tokens"]));
        let total = result
            .input_uncached_tokens
            .and_then(|n| n.checked_add(result.cache_read_tokens?))
            .and_then(|n| n.checked_add(result.cache_write_tokens?));
        let rates = result
            .snapshot
            .as_mut()
            .and_then(|saved| match_tier(saved, total?));
        result.cost_nano_usd = rates
            .as_ref()
            .and_then(|rates| result.cost(rates, write_5m, write_1h));
        return result;
    }
    let (input, details, output) = match protocol {
        Protocol::OpenaiChat => (
            "prompt_tokens",
            "prompt_tokens_details",
            "completion_tokens",
        ),
        _ => ("input_tokens", "input_tokens_details", "output_tokens"),
    };
    result.output_tokens = count(&usage[output]);
    result.reasoning_tokens = match protocol {
        Protocol::OpenaiChat => count(&usage["completion_tokens_details"]["reasoning_tokens"])
            .or_else(|| count(&usage["reasoning_tokens"])),
        _ => count(&usage["output_tokens_details"]["reasoning_tokens"])
            .or_else(|| count(&usage["reasoning_tokens"])),
    };
    let input = count(&usage[input]);
    let rates = result
        .snapshot
        .as_mut()
        .and_then(|saved| match_tier(saved, input?));
    let separate_write_charge = rates
        .as_ref()
        .and_then(|r| r.cache_write.as_deref())
        .is_some_and(is_positive_decimal);
    let details = &usage[details];
    result.cache_read_tokens = match details.get("cached_tokens") {
        None if protocol == Protocol::OpenaiChat => count(&usage["prompt_cache_hit_tokens"]),
        value => value.and_then(count),
    };
    if input == Some(0) && details.is_null() {
        result.cache_read_tokens = Some(0);
    }
    // DeepSeek-style Responses reports cache hits, with writes billed as ordinary input.
    // A tier that charges separately for writes needs an explicit write count, even for zero.
    let standard_input = input.is_some() && result.cache_read_tokens.is_some();
    result.cache_write_tokens = match details.get("cache_write_tokens") {
        None | Some(Value::Null) => (standard_input && !separate_write_charge).then_some(0),
        Some(written) => count(written),
    };
    let Some(input) = input else { return result };
    if let (Some(read), Some(written)) = (result.cache_read_tokens, result.cache_write_tokens) {
        result.input_uncached_tokens = input
            .checked_sub(read)
            .and_then(|remaining| remaining.checked_sub(written))
            .filter(|n| *n >= 0);
    }
    result.cost_nano_usd = rates
        .as_ref()
        .and_then(|rates| result.cost(rates, result.cache_write_tokens, Some(0)));
    result
}
