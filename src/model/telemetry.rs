use super::Protocol;
use crate::calls::Report;

use serde_json::{Map, Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

#[derive(Default)]
struct PhaseTiming {
    first_ms: Option<i64>,
    last_ms: Option<i64>,
    chars: u64,
}

impl PhaseTiming {
    pub(super) fn observe(&mut self, now_ms: i64, chars: u64) {
        self.first_ms.get_or_insert(now_ms);
        self.last_ms = Some(now_ms);
        self.chars = self.chars.saturating_add(chars);
    }

    fn duration_ms(&self) -> Option<i64> {
        Some((self.last_ms? - self.first_ms?).max(0))
    }
}

#[derive(Default)]
pub(super) struct StreamTiming {
    send_start: Option<std::time::Instant>,
    ttft_ms: Option<i64>,
    reasoning: PhaseTiming,
    answer: PhaseTiming,
    tool: PhaseTiming,
    last_chunk_ms: Option<i64>,
    max_chunk_gap_ms: i64,
    gap_sum_ms: i64,
    gap_count: u64,
}

impl StreamTiming {
    pub(super) fn new(send_start: std::time::Instant) -> Self {
        Self {
            send_start: Some(send_start),
            ..Self::default()
        }
    }

    pub(super) fn observe(&mut self, field: &'static str, delta: &str) {
        let Some(start) = self.send_start else { return };
        let now_ms = i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX);
        self.ttft_ms.get_or_insert(now_ms);
        if let Some(prev) = self.last_chunk_ms {
            let gap = (now_ms - prev).max(0);
            self.max_chunk_gap_ms = self.max_chunk_gap_ms.max(gap);
            self.gap_sum_ms = self.gap_sum_ms.saturating_add(gap);
            self.gap_count = self.gap_count.saturating_add(1);
        }
        self.last_chunk_ms = Some(now_ms);
        let chars = delta.chars().count() as u64;
        let phase = match field {
            "reasoning" => &mut self.reasoning,
            "arguments" => &mut self.tool,
            _ => &mut self.answer,
        };
        phase.observe(now_ms, chars);
    }
}

pub(super) fn http_version_str(v: reqwest::Version) -> &'static str {
    if v == reqwest::Version::HTTP_10 {
        "HTTP/1.0"
    } else if v == reqwest::Version::HTTP_11 {
        "HTTP/1.1"
    } else if v == reqwest::Version::HTTP_2 {
        "HTTP/2"
    } else if v == reqwest::Version::HTTP_3 {
        "HTTP/3"
    } else {
        "unknown"
    }
}

fn header_str(headers: &reqwest::header::HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| crate::calls::truncate_utf8(s, 128))
}

pub(super) fn header_i64(headers: &reqwest::header::HeaderMap, name: &str) -> Option<i64> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok())
}

pub(super) fn extract_upstream_headers(headers: &reqwest::header::HeaderMap) -> Option<Value> {
    let mut up = Map::new();
    if let Some(id) =
        header_str(headers, "x-request-id").or_else(|| header_str(headers, "request-id"))
    {
        up.insert("request_id".into(), Value::String(id));
    }
    if let Some(ms) = header_i64(headers, "openai-processing-ms").filter(|v| *v >= 0) {
        up.insert("processing_ms".into(), json!(ms));
    }
    if let Some(ray) = header_str(headers, "cf-ray") {
        up.insert("cf_ray".into(), Value::String(ray));
    }
    let mut rl = Map::new();
    for (out_key, h1, h2) in [
        (
            "limit_requests",
            "x-ratelimit-limit-requests",
            "anthropic-ratelimit-requests-limit",
        ),
        (
            "remaining_requests",
            "x-ratelimit-remaining-requests",
            "anthropic-ratelimit-requests-remaining",
        ),
        (
            "limit_tokens",
            "x-ratelimit-limit-tokens",
            "anthropic-ratelimit-tokens-limit",
        ),
        (
            "remaining_tokens",
            "x-ratelimit-remaining-tokens",
            "anthropic-ratelimit-tokens-remaining",
        ),
        (
            "remaining_input_tokens",
            "",
            "anthropic-ratelimit-input-tokens-remaining",
        ),
        (
            "remaining_output_tokens",
            "",
            "anthropic-ratelimit-output-tokens-remaining",
        ),
    ] {
        let val = (!h1.is_empty())
            .then(|| header_i64(headers, h1))
            .flatten()
            .or_else(|| header_i64(headers, h2));
        if let Some(n) = val {
            rl.insert(out_key.into(), json!(n));
        }
    }
    for (out_key, h1, h2) in [
        (
            "reset_requests",
            "x-ratelimit-reset-requests",
            "anthropic-ratelimit-requests-reset",
        ),
        (
            "reset_tokens",
            "x-ratelimit-reset-tokens",
            "anthropic-ratelimit-tokens-reset",
        ),
        ("retry_after", "retry-after", "retry-after-ms"),
    ] {
        let val = header_str(headers, h1).or_else(|| header_str(headers, h2));
        if let Some(s) = val {
            rl.insert(out_key.into(), Value::String(s));
        }
    }
    if !rl.is_empty() {
        up.insert("ratelimit".into(), Value::Object(rl));
    }
    (!up.is_empty()).then_some(Value::Object(up))
}

pub(super) struct CallTelemetry {
    pub(super) protocol: Protocol,
    pub(super) build_ms: i64,
    pub(super) body_stats: Arc<crate::model::wire::RequestBodyStats>,
    pub(super) response_bytes: Arc<AtomicU64>,
    pub(super) ttfb_ms: Option<i64>,
    pub(super) http_version: Option<&'static str>,
    pub(super) remote_addr: Option<String>,
    pub(super) upstream: Option<Value>,
    pub(super) first_sse_ms: Option<i64>,
    pub(super) sse_events: u64,
}

impl CallTelemetry {
    pub(super) fn write_to(&self, report: &mut Report, timing: Option<&StreamTiming>) {
        let req_bytes = self.body_stats.request_bytes.load(Ordering::Relaxed);
        if req_bytes > 0 {
            report.request_bytes = i64::try_from(req_bytes).ok();
        }
        let resp_bytes = self.response_bytes.load(Ordering::Relaxed);
        if resp_bytes > 0 || self.ttfb_ms.is_some() {
            report.response_bytes = i64::try_from(resp_bytes).ok();
        }
        report.ttfb_ms = self.ttfb_ms;
        if let Some(t) = timing {
            report.ttft_ms = t.ttft_ms;
        }
        report.stream_ended_at = Some(crate::utc::now_ms());

        let mut m = Map::new();
        m.insert("protocol".into(), json!(self.protocol.as_str()));
        m.insert("build_ms".into(), json!(self.build_ms.max(0)));
        let media_bytes = self.body_stats.request_media_bytes.load(Ordering::Relaxed);
        if media_bytes > 0 {
            m.insert("request_media_bytes".into(), json!(media_bytes));
        }
        let upload_ms = if self.body_stats.streamed.load(Ordering::Relaxed) {
            let done = self.body_stats.body_done_ms.load(Ordering::Relaxed);
            if done != crate::model::wire::RequestBodyStats::UNSET_MS {
                let raw = i64::try_from(done)
                    .unwrap_or(i64::MAX)
                    .saturating_sub(self.build_ms)
                    .max(0);
                Some(self.ttfb_ms.map_or(raw, |ttfb| raw.min(ttfb)))
            } else {
                None
            }
        } else if self.ttfb_ms.is_some() {
            Some(0)
        } else {
            None
        };
        if let Some(u) = upload_ms {
            m.insert("upload_ms".into(), json!(u));
            if let Some(ttfb) = self.ttfb_ms {
                m.insert("server_wait_ms".into(), json!((ttfb - u).max(0)));
            }
        }
        if let Some(v) = self.http_version {
            m.insert("http_version".into(), json!(v));
        }
        if let Some(ref addr) = self.remote_addr {
            m.insert("remote_addr".into(), json!(addr));
        }
        if let Some(ref up) = self.upstream {
            m.insert("upstream".into(), up.clone());
        }
        if self.sse_events > 0 {
            m.insert("sse_events".into(), json!(self.sse_events));
        }
        if let (Some(first_sse), Some(ttfb)) = (self.first_sse_ms, self.ttfb_ms) {
            m.insert("first_sse_ms".into(), json!((first_sse - ttfb).max(0)));
        }
        if let Some(t) = timing {
            if let (Some(ttft), Some(first_sse)) = (t.ttft_ms, self.first_sse_ms) {
                m.insert("prefill_wait_ms".into(), json!((ttft - first_sse).max(0)));
            }
            if let Some(ms) = t.reasoning.duration_ms() {
                m.insert("reasoning_ms".into(), json!(ms));
            }
            if let Some(fa) = t.answer.first_ms {
                m.insert("first_answer_ms".into(), json!(fa));
                if let Some(ms) = t.answer.duration_ms() {
                    m.insert("answer_ms".into(), json!(ms));
                }
            }
            if let Some(ms) = t.tool.duration_ms() {
                m.insert("tool_gen_ms".into(), json!(ms));
            }
            for (k, chars) in [
                ("reasoning_chars", t.reasoning.chars),
                ("answer_chars", t.answer.chars),
                ("tool_args_chars", t.tool.chars),
            ] {
                if chars > 0 {
                    m.insert(k.into(), json!(chars));
                }
            }
            if t.gap_count > 0 {
                m.insert("max_chunk_gap_ms".into(), json!(t.max_chunk_gap_ms));
                m.insert(
                    "avg_chunk_gap_ms".into(),
                    json!(t.gap_sum_ms / (t.gap_count as i64)),
                );
            }
        }
        report.metrics = Some(Value::Object(m));
    }
}
