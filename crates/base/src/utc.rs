use std::{
    fmt,
    time::{SystemTime, UNIX_EPOCH},
};

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

pub fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// Howard Hinnant's civil_from_days: converts Unix epoch days (1970-01-01 = 0) to (year, month 1..=12, day 1..=31).
pub fn civil_from_days(days: i64) -> (i32, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year as i32, m as u8, d as u8)
}

/// Howard Hinnant's days_from_civil: converts valid Gregorian (year, month 1..=12, day 1..=31) to Unix epoch days.
pub fn days_from_civil(year: i32, month: u8, day: u8) -> Option<i64> {
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    let y = i64::from(year) - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UtcDate {
    pub year: i32,
    pub month: u8,
    pub day: u8,
    days: i64,
}

impl UtcDate {
    pub fn from_unix_ms(ms: i64) -> Self {
        let days = ms.div_euclid(86_400_000);
        let (year, month, day) = civil_from_days(days);
        Self {
            year,
            month,
            day,
            days,
        }
    }

    /// Strict `YYYY-MM-DD` parser (exact 4-digit year, 2-digit month, 2-digit day).
    pub fn parse_ymd(s: &str) -> Option<Self> {
        let b = s.as_bytes();
        if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
            return None;
        }
        let year = parse_digits_u32(&b[0..4])? as i32;
        let month = parse_digits_u32(&b[5..7])? as u8;
        let day = parse_digits_u32(&b[8..10])? as u8;
        let days = days_from_civil(year, month, day)?;
        Some(Self {
            year,
            month,
            day,
            days,
        })
    }

    /// ISO weekday: Monday = 1 .. Sunday = 7.
    /// 1970-01-01 (day 0) was Thursday (4).
    pub fn iso_weekday(self) -> u8 {
        ((self.days + 3).rem_euclid(7) + 1) as u8
    }
}

impl fmt::Display for UtcDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04}-{:02}-{:02}", self.year, self.month, self.day)
    }
}

pub fn minute_of_day(ms: i64) -> u16 {
    (ms.rem_euclid(86_400_000) / 60_000) as u16
}

pub fn format_rfc3339_ms(ms: i64) -> String {
    let days = ms.div_euclid(86_400_000);
    let rem = ms.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    let hour = rem / 3_600_000;
    let minute = (rem % 3_600_000) / 60_000;
    let second = (rem % 60_000) / 1000;
    let millis = rem % 1000;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

fn parse_digits_u32(bytes: &[u8]) -> Option<u32> {
    if bytes.is_empty() {
        return None;
    }
    let mut val = 0u32;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val.checked_mul(10)?.checked_add(u32::from(b - b'0'))?;
    }
    Some(val)
}

/// Parses an RFC 3339 timestamp (`YYYY-MM-DD[T|t| ]HH:MM:SS[.frac](Z|z|±HH:MM)`) to Unix milliseconds.
pub fn parse_rfc3339_ms(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't' | b' ')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year = parse_digits_u32(&b[0..4])? as i32;
    let month = parse_digits_u32(&b[5..7])? as u8;
    let day = parse_digits_u32(&b[8..10])? as u8;
    let hour = parse_digits_u32(&b[11..13])? as i64;
    let min = parse_digits_u32(&b[14..16])? as i64;
    let sec = parse_digits_u32(&b[17..19])? as i64;
    if hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day)?;

    let mut pos = 19;
    let mut millis = 0i64;
    if b.get(pos) == Some(&b'.') {
        pos += 1;
        let frac_start = pos;
        while pos < b.len() && b[pos].is_ascii_digit() {
            pos += 1;
        }
        let frac = &b[frac_start..pos];
        if frac.is_empty() {
            return None;
        }
        for i in 0..3 {
            let d = frac.get(i).copied().unwrap_or(b'0') - b'0';
            millis = millis * 10 + i64::from(d);
        }
    }

    let tz = &b[pos..];
    let offset_secs = match tz {
        [b'Z' | b'z'] => 0i64,
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
            let oh = parse_digits_u32(&[*h1, *h2])? as i64;
            let om = parse_digits_u32(&[*m1, *m2])? as i64;
            if oh > 23 || om > 59 {
                return None;
            }
            let total = oh * 3600 + om * 60;
            if *sign == b'+' { total } else { -total }
        }
        _ => return None,
    };

    let secs = days
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + min * 60 + sec)?
        .checked_sub(offset_secs)?;
    secs.checked_mul(1000)?.checked_add(millis)
}

/// Parses an RFC 2822 / HTTP-date (`[Day,] DD Mon YYYY HH:MM:SS (GMT|UT|UTC|±HHMM)`) to Unix milliseconds.
pub fn parse_http_date_ms(s: &str) -> Option<i64> {
    let rest = match s.trim().split_once(',') {
        Some((_, after)) => after.trim(),
        None => s.trim(),
    };
    let mut parts = rest.split_ascii_whitespace();
    let day = parse_digits_u32(parts.next()?.as_bytes())? as u8;
    let month = match parts.next()?.to_ascii_lowercase().as_str() {
        "jan" => 1,
        "feb" => 2,
        "mar" => 3,
        "apr" => 4,
        "may" => 5,
        "jun" => 6,
        "jul" => 7,
        "aug" => 8,
        "sep" => 9,
        "oct" => 10,
        "nov" => 11,
        "dec" => 12,
        _ => return None,
    };
    let year_raw = parse_digits_u32(parts.next()?.as_bytes())? as i32;
    let year = if year_raw < 100 {
        if year_raw >= 50 {
            1900 + year_raw
        } else {
            2000 + year_raw
        }
    } else {
        year_raw
    };
    let time_parts: Vec<&str> = parts.next()?.split(':').collect();
    if time_parts.len() < 2 || time_parts.len() > 3 {
        return None;
    }
    let hour = parse_digits_u32(time_parts[0].as_bytes())? as i64;
    let min = parse_digits_u32(time_parts[1].as_bytes())? as i64;
    let sec = if time_parts.len() == 3 {
        parse_digits_u32(time_parts[2].as_bytes())? as i64
    } else {
        0
    };
    if hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let tz_str = parts.next().unwrap_or("GMT");
    if parts.next().is_some() {
        return None;
    }
    let offset_secs = match tz_str.to_ascii_uppercase().as_str() {
        "GMT" | "UT" | "UTC" | "Z" => 0i64,
        "EDT" => -4 * 3600,
        "EST" | "CDT" => -5 * 3600,
        "CST" | "MDT" => -6 * 3600,
        "MST" | "PDT" => -7 * 3600,
        "PST" => -8 * 3600,
        raw if raw.len() == 5 && matches!(raw.as_bytes()[0], b'+' | b'-') => {
            let b = raw.as_bytes();
            let oh = parse_digits_u32(&b[1..3])? as i64;
            let om = parse_digits_u32(&b[3..5])? as i64;
            if oh > 23 || om > 59 {
                return None;
            }
            let total = oh * 3600 + om * 60;
            if b[0] == b'+' { total } else { -total }
        }
        _ => return None,
    };
    let days = days_from_civil(year, month, day)?;
    let secs = days
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + min * 60 + sec)?
        .checked_sub(offset_secs)?;
    secs.checked_mul(1000)
}
