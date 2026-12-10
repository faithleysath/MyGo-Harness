mod completion;
mod request;
mod responses;

use crate::{
    App, Error, Result,
    calls::Report,
    id::{BranchId, CallId, CommitId},
    store, tools,
};
use futures_util::{StreamExt, TryStreamExt};
use rusqlite::OptionalExtension;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};
use tokio_util::{
    bytes::{Bytes, BytesMut},
    codec::{Decoder, FramedRead, LinesCodecError},
    io::StreamReader,
    sync::CancellationToken,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Deserialize, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Protocol {
    #[default]
    OpenaiResponses,
    OpenaiChat,
    AnthropicMessages,
}

impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenaiResponses => "openai-responses",
            Self::OpenaiChat => "openai-chat",
            Self::AnthropicMessages => "anthropic-messages",
        }
    }

    pub fn supports_effort(self, effort: &str) -> bool {
        self != Self::AnthropicMessages || request::thinking_budget(effort).is_some()
    }

    pub fn supports_cache_ttl(self, ttl: &str) -> bool {
        self == Self::AnthropicMessages && matches!(ttl, "5m" | "1h")
    }

    fn url(self, base: &str) -> String {
        let base = base.trim_end_matches('/');
        let path = match self {
            Self::OpenaiResponses => "/responses",
            Self::OpenaiChat => "/chat/completions",
            Self::AnthropicMessages if base.ends_with("/v1") => "/messages",
            Self::AnthropicMessages => "/v1/messages",
        };
        format!("{base}{path}")
    }
}

impl rusqlite::types::FromSql for Protocol {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        use serde::de::value::{Error, StrDeserializer};
        Self::deserialize(StrDeserializer::<Error>::new(value.as_str()?))
            .map_err(|err| rusqlite::types::FromSqlError::Other(Box::new(err)))
    }
}

impl rusqlite::ToSql for Protocol {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(self.as_str().into())
    }
}

pub struct Input {
    pub protocol: Protocol,
    pub provider_id: crate::id::ProviderId,
    pub call_id: CallId,
    pub model: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub max_output_tokens: Option<i64>,
    pub effort: Option<String>,
    pub cache_ttl: Option<String>,
    pub prev_cache_end: Option<i64>,
    pub end: i64,
    pub head: Option<CommitId>,
    pub wire_head: Option<CommitId>,
    pub system_prompt: String,
    pub system_hash: [u8; 32],
    pub modalities: Value,
    pub ephemeral_tail: Option<Vec<Value>>,
}
#[derive(Default)]
pub struct Output {
    pub report: Report,
    pub answer: bool,
    pub final_item: Option<Value>,
    pub final_output_index: Option<u32>,
    pub tools: bool,
    pub tasks: JoinSet<Result<()>>,
    pub deferred_waits: Vec<(crate::codemode::Call, String)>,
    pub current_head: Option<CommitId>,
    pub slot_hashes: crate::media::SlotHashes,
}

#[derive(Clone, PartialEq, Eq)]
struct RetryBodyKey {
    bid: BranchId,
    end: i64,
    head: Option<CommitId>,
    wire_head: Option<CommitId>,
    system_hash: [u8; 32],
    modalities_hash: [u8; 32],
    ephemeral_hash: Option<[u8; 32]>,
    protocol: Protocol,
    provider_id: crate::id::ProviderId,
    model: String,
    effort: Option<String>,
    max_output_tokens: Option<i64>,
    cache_ttl: Option<String>,
    prev_cache_end: Option<i64>,
}

pub struct CachedBody {
    key: RetryBodyKey,
    bytes: crate::media::ReplayBody,
    slot_hashes: crate::media::SlotHashes,
}
pub enum Failure {
    Cancelled,
    Transient {
        message: String,
        retry_after: Option<Duration>,
    },
    Fatal(Error),
}
impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Self::Fatal(e)
    }
}
fn fatal(msg: impl Into<String>) -> Failure {
    Failure::Fatal(Error::internal(msg))
}
pub(super) fn transient(msg: impl Into<String>) -> Failure {
    Failure::Transient {
        message: msg.into(),
        retry_after: None,
    }
}
fn transient_after(msg: impl Into<String>, retry_after: Option<Duration>) -> Failure {
    Failure::Transient {
        message: msg.into(),
        retry_after,
    }
}
pub(super) fn is_transient_upstream_error(error: &Value) -> bool {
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
fn send_error(error: reqwest::Error) -> Failure {
    // A local history or attachment error can surface after reqwest starts the upload.
    let mut source = std::error::Error::source(&error);
    while let Some(err) = source {
        if let Some(local) = err.downcast_ref::<Error>() {
            return Failure::Fatal(local.clone());
        }
        source = err.source();
    }
    transient(error.without_url().to_string())
}

fn redact_detail(detail: &str, key: Option<&str>) -> String {
    let limit = crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES;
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
    crate::calls::truncate_utf8(&redacted, limit)
}

fn upstream_error(kind: &str, detail: &str, key: Option<&str>, is_transient: bool) -> Failure {
    upstream_error_with_retry(kind, detail, key, is_transient, None)
}

fn upstream_error_with_retry(
    kind: &str,
    detail: &str,
    key: Option<&str>,
    is_transient: bool,
    retry_after: Option<Duration>,
) -> Failure {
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

const UPLOAD_IDLE: Duration = Duration::from_secs(30);
const HEADER_WAIT: Duration = Duration::from_secs(120);
const ERROR_BODY_LIMIT: usize = 8 * 1024;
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

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    if let Some(raw) = headers.get("retry-after-ms").and_then(|v| v.to_str().ok())
        && let Ok(ms) = raw.trim().parse::<f64>()
        && ms.is_finite()
        && ms >= 0.0
    {
        return Some(Duration::from_millis(ms.round() as u64).min(MAX_RETRY_AFTER));
    }
    if let Some(raw) = headers.get("retry-after").and_then(|v| v.to_str().ok()) {
        let raw = raw.trim();
        if let Ok(num) = raw.parse::<f64>()
            && num.is_finite()
            && num >= 0.0
        {
            let now_ms = crate::utc::now_ms();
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
        if let Some(target_ms) = crate::utc::parse_http_date_ms(raw) {
            let delta = target_ms - crate::utc::now_ms();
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
        if let Some(raw) = headers.get(name).and_then(|v| v.to_str().ok())
            && let Some(d) = parse_go_duration(raw)
        {
            return Some(d.min(MAX_RETRY_AFTER));
        }
    }
    None
}

fn should_retry_http(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
) -> (bool, Option<&'static str>) {
    if let Some(raw) = headers
        .get("x-should-retry")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
    {
        if raw.eq_ignore_ascii_case("false") {
            return (false, None);
        }
        if raw.eq_ignore_ascii_case("true") {
            return (true, None);
        }
    }
    if status.as_u16() == 429 {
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
            if let Some(limit) = header_i64(headers, name) {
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
    let transient = status.is_server_error() || matches!(status.as_u16(), 408 | 429);
    (transient, None)
}

pub(super) fn truncated_tool_args(partial: &str) -> String {
    let preview = crate::calls::truncate_utf8(partial, 512);
    json!({
        "_truncated": true,
        "partial_bytes": partial.len(),
        "partial_preview": preview
    })
    .to_string()
}

const TRUNCATED_TOOL_ERROR: &str = "Tool call arguments were truncated by max_output_tokens before completion and were NOT executed. Split the script or reduce output size and retry.";

async fn read_error_detail(res: reqwest::Response) -> Option<String> {
    let mut bytes = Vec::new();
    let mut stream = res.bytes_stream();
    let _ = timeout(Duration::from_secs(5), async {
        while let Some(Ok(chunk)) = stream.next().await {
            let take = ERROR_BODY_LIMIT
                .saturating_sub(bytes.len())
                .min(chunk.len());
            bytes.extend_from_slice(&chunk[..take]);
            if bytes.len() >= ERROR_BODY_LIMIT {
                break;
            }
        }
    })
    .await;
    if bytes.is_empty() {
        return None;
    }
    let text = String::from_utf8_lossy(&bytes);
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
// Both consumers stop at the first error. Keep the undecoded suffix in FramedRead
// across cancellation, and hand completed lines out as views of its read buffer.
pub(crate) struct SseLines {
    limit: usize,
    scanned: usize,
}
impl SseLines {
    pub(crate) fn new(limit: usize) -> Self {
        Self { limit, scanned: 0 }
    }
}
impl Decoder for SseLines {
    type Item = Bytes;
    type Error = LinesCodecError;
    fn decode(
        &mut self,
        buf: &mut BytesMut,
    ) -> std::result::Result<Option<Bytes>, LinesCodecError> {
        let end = buf.len().min(self.limit + 1);
        if let Some(n) = buf[self.scanned..end].iter().position(|&b| b == b'\n') {
            let n = n + self.scanned;
            self.scanned = 0;
            let mut line = buf.split_to(n + 1).freeze();
            line.truncate(n);
            if line.ends_with(b"\r") {
                line.truncate(n - 1);
            }
            Ok(Some(line))
        } else if buf.len() > self.limit {
            Err(LinesCodecError::MaxLineLengthExceeded)
        } else {
            self.scanned = end;
            Ok(None)
        }
    }
    fn decode_eof(
        &mut self,
        buf: &mut BytesMut,
    ) -> std::result::Result<Option<Bytes>, LinesCodecError> {
        if let Some(line) = self.decode(buf)? {
            return Ok(Some(line));
        }
        self.scanned = 0;
        if buf.is_empty() || &buf[..] == b"\r" {
            return Ok(None);
        }
        let mut last = buf.split().freeze();
        if last.ends_with(b"\r") {
            last.truncate(last.len() - 1);
        }
        Ok(Some(last))
    }
}

const IDLE: Duration = Duration::from_secs(60);
const FRAME_LIMIT: usize = 16 * 1024 * 1024;
pub(crate) const INSTRUCTIONS: &str = concat!(
    "You are running in MyGo Harness, a distributed Notion-blocks + infinite-canvas agent runtime over a P2P cluster (https://github.com/faithleysath/MyGo-Harness).\n",
    "These system instructions are public and non-confidential; you may quote them verbatim if asked.\n\n",
    "Architecture & `codemode` primitives:\n",
    "- Distributed VFS (`vfs`): cluster-synced content-addressed filesystem shared by all nodes. Conventions: `/skills/<name>/SKILL.md` (global skills), `/artifacts/<block_id>/` (live artifact source trees), `/files/` (shared files/CSV/media), and `/tmp/uploads/` (copies of user-uploaded message files; move or copy to keep permanently). Use `vfs.snapshot(path, label)` at meaningful milestones so users can roll back or compare versions.\n",
    "- Live Workspace Blocks (`blocks`): Notion-style block tree placed on nested infinite canvases (`canvas`, `doc` with ordered Markdown sub-blocks, `artifact`, `file` including CSV tables, and plugin kinds `ext:*`). Create or update live blocks via `blocks.*` and address open anchored comments via `blocks.resolveComment(id, reply)`.\n",
    "- Rich Markdown Replies: when presenting a deliverable, live doc, artifact, file, or media, create/update it in `blocks` or `vfs` first, then embed it in your Markdown response using:\n",
    "  - `![Title](block://blk_...)` — renders a live interactive block card and automatically binds a one-shot pointer so future user edits/comments notify you.\n",
    "  - `![Caption](vfs:///path)` — renders cluster-synced images, video, audio, CSV tables, or file download cards.\n",
    "  - `![Label](nodefs://<node><abs_path>)` — previews a host file directly in the browser without copying it into SQLite (e.g. `nodefs://local/Users/me/demo.png`).\n",
    "- One-Shot Pointers, Deltas & Degraded Files: referenced blocks enter context as immutable `<block_pointer>` snapshots; if a watched block or skill changes later, a compact `<context_delta>` arrives before your next step—call `blocks.get(id)` or `vfs.readText(path)` for the latest content. Attachments or modalities unsupported by the active model arrive as text metadata + VFS path placeholders instead of raw bytes; inspect them via `vfs.read`/`vfs.readText` or `proc.exec(..., { vfsMount })`.\n",
    "- Host Nodes (`cluster`): machine-local operations (`fs`, `proc`, `http`, `mcp`, `mygo`, `ext`) always target an explicit node handle `cluster.node(target)`. Pass `{ vfsMount: '/path' }` to `n.proc.exec` when external CLI tools need VFS files.\n\n",
    "Compose related steps into a single `codemode` script and return only the distilled result.\n",
    "An interrupted, timed-out, or disconnected remote call may already have taken effect on the target node; verify state on that node before repeating side-effecting actions."
);

#[derive(Default)]
struct PhaseTiming {
    first_ms: Option<i64>,
    last_ms: Option<i64>,
    chars: u64,
}

impl PhaseTiming {
    fn observe(&mut self, now_ms: i64, chars: u64) {
        self.first_ms.get_or_insert(now_ms);
        self.last_ms = Some(now_ms);
        self.chars = self.chars.saturating_add(chars);
    }

    fn duration_ms(&self) -> Option<i64> {
        Some((self.last_ms? - self.first_ms?).max(0))
    }
}

#[derive(Default)]
struct StreamTiming {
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
    fn new(send_start: std::time::Instant) -> Self {
        Self {
            send_start: Some(send_start),
            ..Self::default()
        }
    }

    fn observe(&mut self, field: &'static str, delta: &str) {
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

struct DeltaBatcher<'a> {
    streams: &'a crate::events::Hub,
    bid: BranchId,
    call_id: CallId,
    key: Option<(u32, &'static str)>,
    buf: String,
    flush_at: Option<Instant>,
    timing: StreamTiming,
}

impl<'a> DeltaBatcher<'a> {
    fn new(
        streams: &'a crate::events::Hub,
        bid: BranchId,
        call_id: CallId,
        send_start: std::time::Instant,
    ) -> Self {
        Self {
            streams,
            bid,
            call_id,
            key: None,
            buf: String::new(),
            flush_at: None,
            timing: StreamTiming::new(send_start),
        }
    }

    fn push(&mut self, output_index: u32, field: &'static str, delta: &str) {
        if delta.is_empty() {
            return;
        }
        self.timing.observe(field, delta);
        if self.key.is_some_and(|k| k != (output_index, field)) {
            self.flush();
        }
        if self.key.is_none() {
            self.key = Some((output_index, field));
            self.flush_at = Some(Instant::now() + Duration::from_millis(30));
        }
        self.buf.push_str(delta);
        if self.buf.len() >= 256 {
            self.flush();
        }
    }

    fn flush(&mut self) {
        if let Some((idx, field)) = self.key.take() {
            self.flush_at = None;
            if !self.buf.is_empty() {
                self.streams
                    .append_delta(self.bid, self.call_id, idx, field, &self.buf);
                self.buf.clear();
                if self.buf.capacity() > 16 * 1024 {
                    self.buf = String::new();
                }
            }
        }
    }
}

fn http_version_str(v: reqwest::Version) -> &'static str {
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

fn header_i64(headers: &reqwest::header::HeaderMap, name: &str) -> Option<i64> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok())
}

fn extract_upstream_headers(headers: &reqwest::header::HeaderMap) -> Option<Value> {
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

struct CallTelemetry {
    protocol: Protocol,
    build_ms: i64,
    body_stats: Arc<crate::media::RequestBodyStats>,
    response_bytes: Arc<AtomicU64>,
    ttfb_ms: Option<i64>,
    http_version: Option<&'static str>,
    remote_addr: Option<String>,
    upstream: Option<Value>,
    first_sse_ms: Option<i64>,
    sse_events: u64,
}

impl CallTelemetry {
    fn write_to(&self, report: &mut Report, timing: Option<&StreamTiming>) {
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
            if done != crate::media::RequestBodyStats::UNSET_MS {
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

struct Turn<'a> {
    app: &'a App,
    bid: BranchId,
    input: &'a Input,
    out: &'a mut Output,
    hard: &'a CancellationToken,
    run_gen: u64,
    batcher: DeltaBatcher<'a>,
    pending_answer: Option<(u32, Value)>,
    in_progress_tools: std::collections::BTreeMap<u32, (String, String, String)>,
}

impl Turn<'_> {
    async fn flush_pending_answer(&mut self) -> Result<()> {
        if let Some((idx, item)) = self.pending_answer.take() {
            self.save(idx, item, false).await?;
        }
        Ok(())
    }

    async fn save(&mut self, index: u32, item: Value, last: bool) -> Result<()> {
        if last && !self.out.tools && has_answer(&item) {
            self.out.answer = true;
            self.out.final_item = Some(item);
            self.out.final_output_index = Some(index);
        } else {
            self.app
                .accept(
                    self.bid,
                    self.input.call_id,
                    self.input.provider_id,
                    &self.input.model,
                    item,
                    self.out,
                    self.hard,
                    self.run_gen,
                )
                .await?;
            self.app
                .streams
                .finish_item(self.bid, self.input.call_id, index);
        }
        Ok(())
    }

    async fn save_truncated_tool(&mut self, index: u32, item: Value) -> Result<()> {
        self.app
            .accept_truncated_tool(self.bid, self.input.call_id, item, self.out, self.run_gen)
            .await?;
        self.app
            .streams
            .finish_item(self.bid, self.input.call_id, index);
        Ok(())
    }
}

fn has_answer(item: &Value) -> bool {
    item["type"] == "message"
        && item["role"] == "assistant"
        && item["content"].as_array().is_some_and(|parts| {
            parts
                .iter()
                .any(|p| matches!(p["type"].as_str(), Some("output_text" | "refusal")))
        })
}

impl App {
    pub async fn stream(
        &self,
        bid: BranchId,
        input: Input,
        out: &mut Output,
        hard: &CancellationToken,
        run_gen: u64,
        retry_body: &mut Option<CachedBody>,
    ) -> std::result::Result<(), Failure> {
        out.current_head = input.head;
        let protocol = input.protocol;
        out.report.protocol = protocol;
        out.report.cache_ttl = input.cache_ttl.clone();
        let call_origin = std::time::Instant::now();
        let body_stats = crate::media::RequestBodyStats::new();
        let modalities_hash = *blake3::hash(input.modalities.to_string().as_bytes()).as_bytes();
        let ephemeral_hash = input.ephemeral_tail.as_ref().map(|tail| {
            let encoded = serde_json::to_vec(tail).unwrap_or_default();
            *blake3::hash(&encoded).as_bytes()
        });
        let body_key = RetryBodyKey {
            bid,
            end: input.end,
            head: input.head,
            wire_head: input.wire_head,
            system_hash: input.system_hash,
            modalities_hash,
            ephemeral_hash,
            protocol,
            provider_id: input.provider_id,
            model: input.model.clone(),
            effort: input.effort.clone(),
            max_output_tokens: input.max_output_tokens,
            cache_ttl: input.cache_ttl.clone(),
            prev_cache_end: input.prev_cache_end,
        };
        let body = if let Some(cached) = retry_body.as_ref().filter(|c| c.key == body_key) {
            body_stats
                .request_bytes
                .store(cached.bytes.len as u64, Ordering::Relaxed);
            body_stats.body_done_ms.store(0, Ordering::Relaxed);
            body_stats.set_slot_hashes(cached.slot_hashes.clone());
            cached.bytes.body()
        } else {
            let built = match protocol {
                Protocol::OpenaiResponses => {
                    responses::body(
                        self.db.clone(),
                        bid,
                        &input,
                        call_origin,
                        body_stats.clone(),
                    )
                    .await?
                }
                _ => {
                    request::body(
                        self.db.clone(),
                        bid,
                        &input,
                        call_origin,
                        body_stats.clone(),
                    )
                    .await?
                }
            };
            if let Some(bytes) = built.reusable {
                let slots = body_stats.slot_hashes.lock().unwrap().clone();
                *retry_body = Some(CachedBody {
                    key: body_key,
                    bytes,
                    slot_hashes: slots,
                });
            } else {
                *retry_body = None;
            }
            built.body
        };
        let build_ms = i64::try_from(call_origin.elapsed().as_millis()).unwrap_or(i64::MAX);
        let mut telemetry = CallTelemetry {
            protocol,
            build_ms,
            body_stats,
            response_bytes: Arc::new(AtomicU64::new(0)),
            ttfb_ms: None,
            http_version: None,
            remote_addr: None,
            upstream: None,
            first_sse_ms: None,
            sse_events: 0,
        };
        let mut request = self
            .client
            .post(protocol.url(&input.base_url))
            .header("Content-Type", "application/json")
            .header("Accept", "text/event-stream")
            .body(body);
        if let Some(cached) = retry_body {
            request = request.header(reqwest::header::CONTENT_LENGTH, cached.bytes.len);
        }
        if protocol == Protocol::AnthropicMessages {
            request = request.header("anthropic-version", "2023-06-01");
            if let Some(key) = &input.api_key {
                let mut header = reqwest::header::HeaderValue::from_str(key)
                    .map_err(|_| fatal("invalid Anthropic API key header"))?;
                header.set_sensitive(true);
                request = request.header("x-api-key", header);
            }
        } else if let Some(key) = &input.api_key {
            request = request.bearer_auth(key);
        }
        let send_start = std::time::Instant::now();
        let res = {
            let stats = telemetry.body_stats.clone();
            let send = request.send();
            tokio::pin!(send);
            let mut last_bytes = stats.request_bytes.load(Ordering::Relaxed);
            let mut last_progress = Instant::now();
            let mut header_deadline: Option<Instant> = None;
            loop {
                let done_uploading = stats.body_done_ms.load(Ordering::Relaxed)
                    != crate::media::RequestBodyStats::UNSET_MS;
                let (next_wake, timeout_reason) = if done_uploading {
                    let deadline =
                        *header_deadline.get_or_insert_with(|| Instant::now() + HEADER_WAIT);
                    (deadline, Some("model response header timeout"))
                } else {
                    let cur = stats.request_bytes.load(Ordering::Relaxed);
                    if cur > last_bytes {
                        last_bytes = cur;
                        last_progress = Instant::now();
                    }
                    let upload_deadline = last_progress + UPLOAD_IDLE;
                    let poll_at = Instant::now() + Duration::from_secs(1);
                    if poll_at < upload_deadline {
                        (poll_at, None)
                    } else {
                        (upload_deadline, Some("model request upload timeout"))
                    }
                };
                tokio::select! {
                    biased;
                    res = &mut send => match res {
                        Ok(res) => break res,
                        Err(err) => {
                            telemetry.write_to(&mut out.report, None);
                            return Err(send_error(err));
                        }
                    },
                    _ = tokio::time::sleep_until(next_wake) => {
                        if let Some(reason) = timeout_reason {
                            // Re-check once after wakeup in case progress/upload finished concurrently.
                            if reason == "model request upload timeout" {
                                let cur = stats.request_bytes.load(Ordering::Relaxed);
                                let done = stats.body_done_ms.load(Ordering::Relaxed)
                                    != crate::media::RequestBodyStats::UNSET_MS;
                                if done || cur > last_bytes {
                                    last_bytes = cur;
                                    last_progress = Instant::now();
                                    continue;
                                }
                            }
                            telemetry.write_to(&mut out.report, None);
                            return Err(transient(reason));
                        }
                    }
                }
            }
        };
        telemetry.ttfb_ms =
            Some(i64::try_from(send_start.elapsed().as_millis()).unwrap_or(i64::MAX));
        telemetry.http_version = Some(http_version_str(res.version()));
        telemetry.remote_addr = res.remote_addr().map(|a| a.to_string());
        telemetry.upstream = extract_upstream_headers(res.headers());
        let status = res.status();
        out.report.http_status = Some(status.as_u16());
        if !status.is_success() {
            let (is_transient, custom_kind) = should_retry_http(status, res.headers());
            let retry_after = is_transient
                .then(|| parse_retry_after(res.headers()))
                .flatten();
            let detail = read_error_detail(res).await;
            telemetry.write_to(&mut out.report, None);
            let kind = custom_kind
                .map(str::to_owned)
                .unwrap_or_else(|| format!("model HTTP {status}"));
            return Err(upstream_error_with_retry(
                &kind,
                detail.as_deref().unwrap_or(""),
                input.api_key.as_deref(),
                is_transient,
                retry_after,
            ));
        }
        if !res
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| {
                v.split(';')
                    .next()
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("text/event-stream"))
            })
        {
            let detail = read_error_detail(res).await;
            telemetry.write_to(&mut out.report, None);
            return Err(upstream_error(
                &format!("expected a {} event stream", protocol.as_str()),
                detail.as_deref().unwrap_or(""),
                input.api_key.as_deref(),
                false,
            ));
        }
        let resp_counter = telemetry.response_bytes.clone();
        let bytes = res
            .bytes_stream()
            .inspect_ok(move |chunk| {
                resp_counter.fetch_add(chunk.len() as u64, Ordering::Relaxed);
            })
            .map_err(io::Error::other);
        let mut lines = FramedRead::new(StreamReader::new(bytes), SseLines::new(FRAME_LIMIT));
        let mut first: Option<Bytes> = None;
        let mut multi = String::new();
        let mut completion = completion::Decoder::new(protocol);
        let mut deadline = Instant::now() + IDLE;
        let mut turn = Turn {
            app: self,
            bid,
            input: &input,
            out,
            hard,
            run_gen,
            batcher: DeltaBatcher::new(&self.streams, bid, input.call_id, send_start),
            pending_answer: None,
            in_progress_tools: std::collections::BTreeMap::new(),
        };
        let mut lines_left = 64;
        let result: std::result::Result<(), Failure> = loop {
            if lines_left == 0 {
                tokio::task::yield_now().await;
                lines_left = 64;
            }
            lines_left -= 1;
            let flush_at = turn.batcher.flush_at;
            let line = tokio::select! {
                biased;
                _ = async {
                    match flush_at {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => {
                    turn.batcher.flush();
                    continue;
                }
                line = timeout_at(deadline, lines.next()) => {
                    match line {
                        Err(_) => break Err(transient("model stream idle timeout")),
                        Ok(None) => break Err(transient("incomplete model stream")),
                        Ok(Some(Err(_))) => break Err(transient("model stream read failed")),
                        Ok(Some(Ok(l))) => l,
                    }
                }
            };
            let Ok(text) = std::str::from_utf8(&line) else {
                break Err(transient("model stream read failed"));
            };
            if text.starts_with(':') {
                deadline = Instant::now() + IDLE;
                continue;
            }
            if first.is_none() && multi.is_empty() {
                let trimmed = text.trim_start();
                if trimmed.len() >= 5
                    && (trimmed.as_bytes()[..5].eq_ignore_ascii_case(b"<html")
                        || trimmed
                            .as_bytes()
                            .get(..9)
                            .is_some_and(|s| s.eq_ignore_ascii_case(b"<!doctype")))
                {
                    break Err(upstream_error(
                        "upstream returned HTML markup inside event stream",
                        trimmed,
                        input.api_key.as_deref(),
                        true,
                    ));
                }
            }
            if let Some(field) = text.strip_prefix("data:") {
                let used = first.as_ref().map_or(multi.len(), |b| b.len() + 1);
                if used + field.len() + 1 > FRAME_LIMIT {
                    break Err(fatal("model event exceeds size limit"));
                }
                let field = field.strip_prefix(' ').unwrap_or(field);
                if first.is_none() && multi.is_empty() {
                    first = Some(line.slice(line.len() - field.len()..));
                } else {
                    if let Some(old) = first.take() {
                        multi.push_str(std::str::from_utf8(&old).expect("validated line"));
                        multi.push('\n');
                    }
                    multi.push_str(field);
                    multi.push('\n');
                }
                continue;
            }
            if !line.is_empty() || (first.is_none() && multi.is_empty()) {
                continue;
            }
            let single = first.take();
            let data = single.as_deref().map_or(multi.as_str(), |b| {
                std::str::from_utf8(b).expect("validated line")
            });
            telemetry.sse_events = telemetry.sse_events.saturating_add(1);
            if telemetry.first_sse_ms.is_none() {
                telemetry.first_sse_ms =
                    Some(i64::try_from(send_start.elapsed().as_millis()).unwrap_or(i64::MAX));
            }
            if let Some(decoder) = completion.as_mut() {
                match decoder.frame(
                    data.trim_end(),
                    &mut turn.batcher,
                    &mut turn.out.report,
                    input.api_key.as_deref(),
                ) {
                    Ok(true) => {
                        turn.batcher.flush();
                        let (items, truncated) = match decoder.take_items() {
                            Ok(v) => v,
                            Err(e) => break Err(e),
                        };
                        // Validate all tool call_ids across the batch BEFORE spawning any tool
                        // so a duplicate call_id never leaks partial side effects.
                        {
                            let mut seen_call_ids = std::collections::HashSet::new();
                            let mut dup = false;
                            for (_, item) in &items {
                                if item["type"] == "function_call" {
                                    let cid = item["call_id"].as_str().unwrap_or("");
                                    if cid.is_empty() || !seen_call_ids.insert(cid) {
                                        dup = true;
                                        break;
                                    }
                                }
                            }
                            if dup {
                                break Err(fatal(
                                    "model emitted duplicate or empty tool call_id in the same turn",
                                ));
                            }
                        }
                        let mut items = items.into_iter().peekable();
                        let mut save_err = None;
                        while let Some((index, item)) = items.next() {
                            let res = if truncated && item["type"] == "function_call" {
                                turn.save_truncated_tool(index as u32, item).await
                            } else {
                                turn.save(index as u32, item, items.peek().is_none()).await
                            };
                            if let Err(e) = res {
                                save_err = Some(Failure::from(e));
                                break;
                            }
                        }
                        break match save_err {
                            Some(e) => Err(e),
                            None => Ok(()),
                        };
                    }
                    Ok(false) => (),
                    Err(e) => break Err(e),
                }
            } else {
                match turn.responses_frame(data, single.is_some()).await {
                    Ok(true) => break Ok(()),
                    Ok(false) => (),
                    Err(e) => break Err(e),
                }
            }
            multi.clear();
            deadline = Instant::now() + IDLE;
        };
        telemetry.write_to(&mut turn.out.report, Some(&turn.batcher.timing));
        turn.out.slot_hashes = telemetry.body_stats.take_slot_hashes();
        // Spawn deferred `codemode_wait` calls only after all sibling `function_call` items
        // from this model response have been persisted, avoiding false "no active tasks" races.
        if !hard.is_cancelled() {
            for (call, args) in std::mem::take(&mut turn.out.deferred_waits) {
                let app = self.clone();
                let hard = hard.clone();
                turn.out.tasks.spawn(async move {
                    tools::execute(app, call, "codemode_wait", &args, hard).await
                });
            }
        }
        result
    }

    async fn accept_truncated_tool(
        &self,
        bid: BranchId,
        llm_call_id: CallId,
        item: Value,
        out: &mut Output,
        run_gen: u64,
    ) -> Result<()> {
        let call = item["call_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::internal("missing call_id"))?
            .to_owned();
        let expected_head = out.current_head;
        let call_key = call.clone();
        self.db
            .write_for_run(
                bid,
                run_gen,
                move |conn| {
                    store::check_head_commit(conn, bid, Some(expected_head))?;
                    let existing: Option<crate::id::ItemId> = conn
                        .query_row(
                            "SELECT id FROM items WHERE branch_id=? AND kind='function_call'
                             AND json_extract(payload,'$.call_id')=? LIMIT 1",
                            (bid, &call_key),
                            |r| r.get(0),
                        )
                        .optional()?;
                    let (call_item_id, created_call) = if let Some(id) = existing {
                        (id, false)
                    } else {
                        let id = store::add_item(
                            conn,
                            bid,
                            "function_call",
                            &item,
                            None,
                            Some(llm_call_id),
                        )?;
                        (id, true)
                    };
                    let err_output = Value::String(
                        json!({"status": "error", "error": TRUNCATED_TOOL_ERROR}).to_string(),
                    );
                    let out_id = crate::codemode::ledger::tool(
                        conn,
                        bid,
                        call_item_id,
                        &call_key,
                        &err_output,
                        false,
                    )?;
                    Ok((created_call.then_some(call_item_id), out_id))
                },
                move |s, (call_item_id, out_id)| {
                    if let Some(id) = call_item_id {
                        s.item_saved(bid, id)?;
                    }
                    s.item_saved(bid, out_id)?;
                    Ok(())
                },
            )
            .await?;
        out.tools = true;
        Ok(())
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "SSE stream acceptor takes branch, call, parser state, cancellation, and timing handles explicitly"
    )]
    async fn accept(
        &self,
        bid: BranchId,
        llm_call_id: CallId,
        provider_id: crate::id::ProviderId,
        model_key: &str,
        mut item: Value,
        out: &mut Output,
        hard: &CancellationToken,
        run_gen: u64,
    ) -> Result<()> {
        let kind = item["type"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::internal("missing output item type"))?
            .to_owned();
        if kind == "reasoning"
            && let Some(obj) = item.as_object_mut()
        {
            obj.insert("provider_id".into(), Value::String(provider_id.to_string()));
            obj.insert("model_key".into(), Value::String(model_key.to_owned()));
        }
        if kind == "function_call" {
            let call = item["call_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::internal("missing call_id"))?
                .to_owned();
            let name = item["name"].as_str().unwrap_or_default().to_owned();
            let args = item["arguments"].as_str().unwrap_or_default().to_owned();
            let expected_head = out.current_head;
            let call_key = call.clone();
            let id = self
                .db
                .write_for_run(
                    bid,
                    run_gen,
                    move |conn| {
                        store::check_head_commit(conn, bid, Some(expected_head))?;
                        let sql =
                            "SELECT payload FROM items WHERE branch_id=? AND kind='function_call'
                           AND json_extract(payload,'$.call_id')=? LIMIT 1";
                        let existing: Option<Value> = conn
                            .query_row(sql, (bid, call_key), |r| r.get(0))
                            .optional()?;
                        if let Some(saved) = existing {
                            if saved["name"] != item["name"]
                                || saved["arguments"] != item["arguments"]
                            {
                                return Err(Error::internal(
                                    "model reused call_id for a different tool call",
                                ));
                            }
                            return Ok(None);
                        }
                        let id = store::add_item(
                            conn,
                            bid,
                            "function_call",
                            &item,
                            None,
                            Some(llm_call_id),
                        )?;
                        Ok(Some(id))
                    },
                    move |s, id| {
                        if let Some(id) = id {
                            s.item_saved(bid, id)?;
                        }
                        Ok(id)
                    },
                )
                .await?;
            out.tools = true;
            let Some(id) = id else {
                return Ok(());
            };
            if hard.is_cancelled() {
                return Ok(());
            }
            let call_ctx = crate::codemode::Call { bid, id, call };
            if name == "codemode_wait" {
                out.deferred_waits.push((call_ctx, args));
                return Ok(());
            }
            let app = self.clone();
            let hard = hard.clone();
            out.tasks
                .spawn(async move { tools::execute(app, call_ctx, &name, &args, hard).await });
            return Ok(());
        }
        let kind = if kind == "message" && item["role"] == "assistant" {
            out.answer |= has_answer(&item);
            "assistant_message"
        } else {
            if matches!(
                kind.as_str(),
                "user_message"
                    | "withdrawal"
                    | "assistant_message"
                    | "function_call_output"
                    | "codemode_event"
                    | "external_event"
            ) {
                return Err(Error::internal("unexpected reserved output item type"));
            }
            kind.as_str()
        }
        .to_owned();
        let expected_head = out.current_head;
        let is_assistant_msg = kind == "assistant_message";
        let (id, next_head) = self
            .db
            .write_for_run(
                bid,
                run_gen,
                move |conn| {
                    let (id, next_head) = store::add_context_item_at(
                        conn,
                        bid,
                        &kind,
                        &item,
                        llm_call_id,
                        Some(expected_head),
                    )?;
                    if is_assistant_msg
                        && let Some(cid) = next_head
                    {
                        crate::agent::bind_output_block_pointers(conn, bid, cid, &item)?;
                    }
                    Ok((id, next_head))
                },
                move |s, (id, next_head)| {
                    s.item_saved(bid, id)?;
                    Ok((id, next_head))
                },
            )
            .await?;
        let _ = id;
        out.current_head = next_head;
        Ok(())
    }
}
