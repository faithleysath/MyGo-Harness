use serde_json::Value;
use std::time::Duration;

pub const MAX_ERROR_SUMMARY_BYTES: usize = 8 * 1024;
#[derive(Debug)]
pub enum StreamError {
    Transient {
        message: String,
        retry_after: Option<Duration>,
    },
    Fatal(String),
}
pub(crate) fn fatal(msg: impl Into<String>) -> StreamError {
    StreamError::Fatal(msg.into())
}

pub fn transient(msg: impl Into<String>) -> StreamError {
    StreamError::Transient {
        message: msg.into(),
        retry_after: None,
    }
}
fn transient_after(msg: impl Into<String>, retry_after: Option<Duration>) -> StreamError {
    StreamError::Transient {
        message: msg.into(),
        retry_after,
    }
}
pub(crate) fn is_transient_upstream_error(error: &Value) -> bool {
    let kind = error["type"].as_str();
    let code_str = error["code"].as_str();
    let code_num = error["code"].as_u64();
    matches!(
        kind,
        Some(
            "overloaded_error"
                | "rate_limit_error"
                | "api_error"
                | "timeout_error"
                | "server_error"
                | "service_unavailable"
        )
    ) || matches!(
        code_str,
        Some(
            "server_error"
                | "rate_limit_exceeded"
                | "overloaded_error"
                | "timeout"
                | "internal_error"
                | "service_unavailable"
                | "insufficient_capacity"
        )
    ) || code_num.is_some_and(|c| matches!(c, 408 | 429 | 500..=599))
}
fn redact_detail(detail: &str, key: Option<&str>) -> String {
    let limit = MAX_ERROR_SUMMARY_BYTES;
    let end = detail.floor_char_boundary(
        limit
            .saturating_add(key.map_or(0, str::len))
            .min(detail.len()),
    );
    let detail = &detail[..end];
    let redacted = match key.filter(|k| !k.is_empty()) {
        Some(key) => detail.replace(key, "[redacted]"),
        None => detail.to_owned(),
    };
    mygo_base::truncate_utf8(&redacted, limit)
}

pub fn upstream_error(
    kind: &str,
    detail: &str,
    key: Option<&str>,
    is_transient: bool,
) -> StreamError {
    upstream_error_with_retry(kind, detail, key, is_transient, None)
}

pub fn upstream_error_with_retry(
    kind: &str,
    detail: &str,
    key: Option<&str>,
    is_transient: bool,
    retry_after: Option<Duration>,
) -> StreamError {
    let detail = redact_detail(detail, key);
    let message = if detail.is_empty() {
        kind.to_owned()
    } else {
        format!("{kind}: {detail}")
    };
    if is_transient {
        transient_after(message, retry_after)
    } else {
        fatal(message)
    }
}

pub fn error_detail(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() {
        return None;
    }
    let text = String::from_utf8_lossy(bytes);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(val) = serde_json::from_str::<Value>(trimmed)
        && let Some(msg) = val
            .get("error")
            .and_then(|e| {
                e.get("message")
                    .and_then(Value::as_str)
                    .or_else(|| e.as_str())
            })
            .or_else(|| val.get("message").and_then(Value::as_str))
            .or_else(|| val.get("detail").and_then(Value::as_str))
        && !msg.trim().is_empty()
    {
        return Some(msg.trim().to_owned());
    }
    Some(trimmed.to_owned())
}

pub const MAX_RETRIES: u32 = 3;
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);

fn parse_go_duration(raw: &str) -> Option<Duration> {
    let mut s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let mut total_secs = 0.0f64;
    let mut matched = false;
    while !s.is_empty() {
        let num_end = s
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(s.len());
        if num_end == 0 || num_end == s.len() {
            return None;
        }
        let val: f64 = s[..num_end].parse().ok()?;
        if !val.is_finite() || val < 0.0 {
            return None;
        }
        s = &s[num_end..];
        let unit_end = s
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(s.len());
        let unit = &s[..unit_end];
        let mult = match unit {
            "ns" => 1e-9,
            "us" | "µs" | "μs" => 1e-6,
            "ms" => 1e-3,
            "s" => 1.0,
            "m" => 60.0,
            "h" => 3600.0,
            _ => return None,
        };
        total_secs += val * mult;
        matched = true;
        s = &s[unit_end..];
    }
    if !matched || !total_secs.is_finite() || total_secs < 0.0 {
        return None;
    }
    Some(Duration::from_secs_f64(total_secs.min(86_400.0)))
}

pub fn parse_retry_after<'a>(
    header: impl Fn(&str) -> Option<&'a str>,
    now_ms: i64,
) -> Option<Duration> {
    if let Some(raw) = header("retry-after-ms")
        && let Ok(ms) = raw.trim().parse::<f64>()
        && ms.is_finite()
        && ms >= 0.0
    {
        return Some(Duration::from_millis(ms.round() as u64).min(MAX_RETRY_AFTER));
    }
    if let Some(raw) = header("retry-after") {
        let raw = raw.trim();
        if let Ok(num) = raw.parse::<f64>()
            && num.is_finite()
            && num >= 0.0
        {
            if num >= 1_000_000_000_000.0 {
                let delta_ms = (num.round() as i64).saturating_sub(now_ms).max(0) as u64;
                return Some(Duration::from_millis(delta_ms).min(MAX_RETRY_AFTER));
            }
            if num >= 1_000_000_000.0 {
                let target_ms = (num * 1000.0).round() as i64;
                let delta_ms = target_ms.saturating_sub(now_ms).max(0) as u64;
                return Some(Duration::from_millis(delta_ms).min(MAX_RETRY_AFTER));
            }
            return Some(Duration::from_secs_f64(
                num.min(MAX_RETRY_AFTER.as_secs_f64()),
            ));
        }
        if let Some(target_ms) = mygo_base::utc::parse_http_date_ms(raw) {
            let delta = target_ms - now_ms;
            if delta > 0 {
                return Some(Duration::from_millis(delta as u64).min(MAX_RETRY_AFTER));
            }
            return Some(Duration::ZERO);
        }
        if let Some(d) = parse_go_duration(raw) {
            return Some(d.min(MAX_RETRY_AFTER));
        }
    }
    for name in ["x-ratelimit-reset-requests", "x-ratelimit-reset-tokens"] {
        if let Some(raw) = header(name)
            && let Some(d) = parse_go_duration(raw)
        {
            return Some(d.min(MAX_RETRY_AFTER));
        }
    }
    None
}

pub fn should_retry_http<'a>(
    status: u16,
    header: impl Fn(&str) -> Option<&'a str>,
) -> (bool, Option<&'static str>) {
    if let Some(raw) = header("x-should-retry").map(str::trim) {
        if raw.eq_ignore_ascii_case("false") {
            return (false, None);
        }
        if raw.eq_ignore_ascii_case("true") {
            return (true, None);
        }
    }
    if status == 429 {
        let mut saw_limit = false;
        let mut all_zero = true;
        for name in [
            "x-ratelimit-limit-requests",
            "x-ratelimit-limit-tokens",
            "anthropic-ratelimit-requests-limit",
            "anthropic-ratelimit-tokens-limit",
            "anthropic-ratelimit-input-tokens-limit",
            "anthropic-ratelimit-output-tokens-limit",
        ] {
            if let Some(limit) = header(name).and_then(|s| s.trim().parse::<i64>().ok()) {
                saw_limit = true;
                if limit > 0 {
                    all_zero = false;
                }
            }
        }
        if saw_limit && all_zero {
            return (
                false,
                Some("model quota exhausted (HTTP 429, zero rate limit)"),
            );
        }
    }
    let transient = matches!(status, 408 | 429 | 500..=599);
    (transient, None)
}

pub fn backoff_ms(attempt: u32, retry_after: Option<Duration>, random: u32) -> i64 {
    let base_ms = 1000u64 << (attempt.clamp(1, MAX_RETRIES) - 1); // 1s, 2s, 4s
    let rand_val = u64::from(random);
    match retry_after {
        Some(ra) => {
            let ra_ms = (ra.as_millis() as u64).min(60_000);
            let jitter = rand_val % 250;
            ra_ms.max(base_ms).saturating_add(jitter).min(60_000) as i64
        }
        None => {
            let jitter = rand_val % (base_ms / 2).max(1);
            base_ms.saturating_add(jitter) as i64
        }
    }
}
