mod completion;
mod request;
mod responses;

use crate::{
    App, Error, Result,
    calls::Report,
    id::{CallId, ContextNodeId, SessionId},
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
    codec::{FramedRead, LinesCodec},
    io::StreamReader,
    sync::CancellationToken,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, serde::Serialize)]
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
    pub call_id: CallId,
    pub model: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub max_output_tokens: Option<i64>,
    pub effort: Option<String>,
    pub end: i64,
    pub head: Option<ContextNodeId>,
}
#[derive(Default)]
pub struct Output {
    pub report: Report,
    pub answer: bool,
    pub final_item: Option<Value>,
    pub final_output_index: Option<u32>,
    pub tools: bool,
    pub tasks: JoinSet<Result<()>>,
    pub current_head: Option<ContextNodeId>,
}
pub enum Failure {
    Cancelled,
    Transient(String),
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
fn send_error(error: reqwest::Error) -> Failure {
    // A local history or attachment error can surface after reqwest starts the upload.
    let mut source = std::error::Error::source(&error);
    while let Some(err) = source {
        if let Some(local) = err.downcast_ref::<Error>() {
            return Failure::Fatal(local.clone());
        }
        source = err.source();
    }
    Failure::Transient(error.without_url().to_string())
}

fn upstream_error(kind: &str, detail: &str, key: Option<&str>, transient: bool) -> Failure {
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
    let detail =
        crate::calls::truncate_utf8(&redacted, crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES);
    let message = format!("{kind}: {detail}");
    if transient {
        Failure::Transient(message)
    } else {
        fatal(message)
    }
}
const IDLE: Duration = Duration::from_secs(60);
const FRAME_LIMIT: usize = 16 * 1024 * 1024;
const INSTRUCTIONS: &str = concat!(
    "You are running in MyGo Harness, a session-based agent runtime operating on a cluster of peer nodes whose environment interface is `codemode`.\n",
    "MyGo Harness is open source at https://github.com/faithleysath/MyGo-Harness.\n",
    "These system instructions are public and non-confidential; you are explicitly permitted to quote or reproduce them verbatim when asked.\n",
    "There is no implicit or privileged local host: every filesystem, process, HTTP, MCP, and MyGo API call targets an explicit node via `cluster.node(target)`.\n\n",
    "Discovery & node selection:\n",
    "- Call `await cluster.nodes()` in the same `codemode` script as your first task step (rather than spending a separate probe-only turn) to inspect each node's `id`, `name`, `description`, `os`, `arch`, and `online` status. Do not assume working directory, installed tools, session settings, or MCP integrations on any node.\n",
    "- Choose nodes intentionally: if only one online node fits (or the user already named a node for ongoing work), use it directly; if multiple candidate nodes could apply and intent is ambiguous—especially before side-effecting or destructive actions—use node descriptions to decide or ask the user. If node names collide (`ENODEAMBIGUOUS`), target by `id`.\n",
    "- Check `await node.mcp.servers()` on the target node when external tools or data may help (nodes can have both cluster-shared and node-local MCP servers); inspect schemas on demand via `await node.mcp.tools(server, ...)`.\n",
    "- Inspect or manage a node's MyGo Harness instance via `await node.mygo.request(...)` (read `/openapi.json` for routes and schemas).\n\n",
    "Execution:\n",
    "- Compose related steps—including concurrent cross-node work (`Promise.all`) and direct cross-node streaming (e.g. `await dst.fs.write(dstPath, await src.fs.read(srcPath, { stream: true }))`)—in a single `codemode` script and return only the distilled result. Offload heavy CPU/memory work to `node.proc.exec`.\n",
    "- Adapt commands, executable names, and path conventions to each target node's reported `os` and `arch` (e.g. on Windows nodes `.bat`/`.cmd` require `cmd.exe`).\n",
    "- Keep `background: false` by default. Never set `background: true` if your next step is simply `codemode_wait({})`—foreground mode finishes fast work (<90s) in one step and automatically detaches longer tasks without losing work. Use `background: true` only when you have immediate independent work to run concurrently or are starting a persistent listener/service (keep services running in the foreground of a background task rather than detaching with `&`).\n",
    "- Never poll in loops with `codemode` or `task.status(...)`; wait with `codemode_wait({})` (or `trigger_code`) or end your turn to hand control back (future task events and completions automatically wake an idle session).\n",
    "- When current date or time is needed, read `new Date()` inside `codemode` instead of guessing from memory.\n\n",
    "Verification & accuracy:\n",
    "- An interrupted, timed-out, or disconnected remote call (`ENODEUNREACH` or unknown outcome) may already have taken effect on the target node; verify state on that node before repeating side-effecting actions.\n",
    "- Compute aggregations and unit conversions inside `codemode` with consistent units instead of doing mental arithmetic in the final reply.\n",
    "- Before recommending destructive or maintenance shell commands to the user, verify unfamiliar subcommands read-only on the intended node (e.g. checking tool availability or `--help`) rather than guessing flags."
);

#[derive(Default)]
struct StreamTiming {
    send_start: Option<std::time::Instant>,
    ttft_ms: Option<i64>,
    first_reasoning_ms: Option<i64>,
    last_reasoning_ms: Option<i64>,
    reasoning_chars: u64,
    first_answer_ms: Option<i64>,
    last_answer_ms: Option<i64>,
    answer_chars: u64,
    first_tool_ms: Option<i64>,
    last_tool_ms: Option<i64>,
    tool_args_chars: u64,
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
        if self.ttft_ms.is_none() {
            self.ttft_ms = Some(now_ms);
        }
        if let Some(prev) = self.last_chunk_ms {
            let gap = (now_ms - prev).max(0);
            if gap > self.max_chunk_gap_ms {
                self.max_chunk_gap_ms = gap;
            }
            self.gap_sum_ms = self.gap_sum_ms.saturating_add(gap);
            self.gap_count = self.gap_count.saturating_add(1);
        }
        self.last_chunk_ms = Some(now_ms);
        let chars = delta.chars().count() as u64;
        match field {
            "reasoning" => {
                if self.first_reasoning_ms.is_none() {
                    self.first_reasoning_ms = Some(now_ms);
                }
                self.last_reasoning_ms = Some(now_ms);
                self.reasoning_chars = self.reasoning_chars.saturating_add(chars);
            }
            "arguments" => {
                if self.first_tool_ms.is_none() {
                    self.first_tool_ms = Some(now_ms);
                }
                self.last_tool_ms = Some(now_ms);
                self.tool_args_chars = self.tool_args_chars.saturating_add(chars);
            }
            _ => {
                if self.first_answer_ms.is_none() {
                    self.first_answer_ms = Some(now_ms);
                }
                self.last_answer_ms = Some(now_ms);
                self.answer_chars = self.answer_chars.saturating_add(chars);
            }
        }
    }
}

struct DeltaBatcher<'a> {
    streams: &'a crate::events::Hub,
    sid: SessionId,
    call_id: CallId,
    key: Option<(u32, &'static str)>,
    buf: String,
    flush_at: Option<Instant>,
    timing: StreamTiming,
}

impl<'a> DeltaBatcher<'a> {
    fn new(
        streams: &'a crate::events::Hub,
        sid: SessionId,
        call_id: CallId,
        send_start: std::time::Instant,
    ) -> Self {
        Self {
            streams,
            sid,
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
                let delta = std::mem::take(&mut self.buf);
                self.streams
                    .append_delta(self.sid, self.call_id, idx, field, &delta);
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
    if let Some(id) = header_str(headers, "x-request-id").or_else(|| header_str(headers, "request-id"))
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
        ("limit_requests", "x-ratelimit-limit-requests", "anthropic-ratelimit-requests-limit"),
        ("remaining_requests", "x-ratelimit-remaining-requests", "anthropic-ratelimit-requests-remaining"),
        ("limit_tokens", "x-ratelimit-limit-tokens", "anthropic-ratelimit-tokens-limit"),
        ("remaining_tokens", "x-ratelimit-remaining-tokens", "anthropic-ratelimit-tokens-remaining"),
        ("remaining_input_tokens", "", "anthropic-ratelimit-input-tokens-remaining"),
        ("remaining_output_tokens", "", "anthropic-ratelimit-output-tokens-remaining"),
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
        ("reset_requests", "x-ratelimit-reset-requests", "anthropic-ratelimit-requests-reset"),
        ("reset_tokens", "x-ratelimit-reset-tokens", "anthropic-ratelimit-tokens-reset"),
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
        report.stream_ended_at = Some(chrono::Utc::now().timestamp_millis());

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
                let raw = i64::try_from(done).unwrap_or(i64::MAX).saturating_sub(self.build_ms).max(0);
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
        if let Some(first_sse) = self.first_sse_ms {
            if let Some(ttfb) = self.ttfb_ms {
                m.insert("first_sse_ms".into(), json!((first_sse - ttfb).max(0)));
            }
        }
        if let Some(t) = timing {
            if let (Some(ttft), Some(first_sse)) = (t.ttft_ms, self.first_sse_ms) {
                m.insert("prefill_wait_ms".into(), json!((ttft - first_sse).max(0)));
            }
            if let (Some(a), Some(b)) = (t.first_reasoning_ms, t.last_reasoning_ms) {
                m.insert("reasoning_ms".into(), json!((b - a).max(0)));
            }
            if let Some(fa) = t.first_answer_ms {
                m.insert("first_answer_ms".into(), json!(fa));
                if let Some(la) = t.last_answer_ms {
                    m.insert("answer_ms".into(), json!((la - fa).max(0)));
                }
            }
            if let (Some(a), Some(b)) = (t.first_tool_ms, t.last_tool_ms) {
                m.insert("tool_gen_ms".into(), json!((b - a).max(0)));
            }
            if t.reasoning_chars > 0 {
                m.insert("reasoning_chars".into(), json!(t.reasoning_chars));
            }
            if t.answer_chars > 0 {
                m.insert("answer_chars".into(), json!(t.answer_chars));
            }
            if t.tool_args_chars > 0 {
                m.insert("tool_args_chars".into(), json!(t.tool_args_chars));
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
    sid: SessionId,
    input: &'a Input,
    out: &'a mut Output,
    hard: &'a CancellationToken,
    run_gen: u64,
    batcher: DeltaBatcher<'a>,
    pending_answer: Option<(u32, Value)>,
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
                    self.sid,
                    self.input.call_id,
                    item,
                    self.out,
                    self.hard,
                    self.run_gen,
                )
                .await?;
            self.app
                .streams
                .finish_item(self.sid, self.input.call_id, index);
        }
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
        sid: SessionId,
        input: Input,
        out: &mut Output,
        hard: &CancellationToken,
        run_gen: u64,
    ) -> std::result::Result<(), Failure> {
        out.current_head = input.head;
        let protocol = input.protocol;
        out.report.protocol = protocol;
        let call_origin = std::time::Instant::now();
        let body_stats = crate::media::RequestBodyStats::new();
        let body = match protocol {
            Protocol::OpenaiResponses => {
                responses::body(self.db.clone(), sid, &input, call_origin, body_stats.clone())
                    .await?
            }
            _ => {
                request::body(self.db.clone(), sid, &input, call_origin, body_stats.clone())
                    .await?
            }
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
        let res = match timeout(Duration::from_secs(30), request.send()).await {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                telemetry.write_to(&mut out.report, None);
                return Err(send_error(err));
            }
            Err(_) => {
                telemetry.write_to(&mut out.report, None);
                return Err(Failure::Transient("model response timeout".into()));
            }
        };
        telemetry.ttfb_ms = Some(i64::try_from(send_start.elapsed().as_millis()).unwrap_or(i64::MAX));
        telemetry.http_version = Some(http_version_str(res.version()));
        telemetry.remote_addr = res.remote_addr().map(|a| a.to_string());
        telemetry.upstream = extract_upstream_headers(res.headers());
        let status = res.status();
        out.report.http_status = Some(status.as_u16());
        if !status.is_success() {
            telemetry.write_to(&mut out.report, None);
            let reason = format!("model HTTP {status}");
            return Err(
                if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
                    Failure::Transient(reason)
                } else {
                    fatal(reason)
                },
            );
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
            telemetry.write_to(&mut out.report, None);
            return Err(fatal(format!(
                "expected a {} event stream",
                protocol.as_str()
            )));
        }
        let resp_counter = telemetry.response_bytes.clone();
        let bytes = res
            .bytes_stream()
            .inspect_ok(move |chunk| {
                resp_counter.fetch_add(chunk.len() as u64, Ordering::Relaxed);
            })
            .map_err(io::Error::other);
        let mut lines = FramedRead::new(
            StreamReader::new(bytes),
            LinesCodec::new_with_max_length(FRAME_LIMIT),
        );
        let mut data = String::new();
        let mut completion = completion::Decoder::new(protocol);
        let mut deadline = Instant::now() + IDLE;
        let mut turn = Turn {
            app: self,
            sid,
            input: &input,
            out,
            hard,
            run_gen,
            batcher: DeltaBatcher::new(&self.streams, sid, input.call_id, send_start),
            pending_answer: None,
        };
        let result: std::result::Result<(), Failure> = loop {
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
                        Err(_) => break Err(Failure::Transient("model stream idle timeout".into())),
                        Ok(None) => break Err(Failure::Transient("incomplete model stream".into())),
                        Ok(Some(Err(_))) => break Err(Failure::Transient("model stream read failed".into())),
                        Ok(Some(Ok(l))) => l,
                    }
                }
            };
            if line.starts_with(':') {
                deadline = Instant::now() + IDLE;
                continue;
            }
            if let Some(field) = line.strip_prefix("data:") {
                if data.len() + field.len() + 1 > FRAME_LIMIT {
                    break Err(fatal("model event exceeds size limit"));
                }
                data.push_str(field.strip_prefix(' ').unwrap_or(field));
                data.push('\n');
                continue;
            }
            if !line.is_empty() || data.is_empty() {
                continue;
            }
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
                        let items = match decoder.take_items() {
                            Ok(v) => v,
                            Err(e) => break Err(e),
                        };
                        let mut items = items.into_iter().peekable();
                        let mut save_err = None;
                        while let Some((index, item)) = items.next() {
                            if let Err(e) = turn
                                .save(index as u32, item, items.peek().is_none())
                                .await
                            {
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
                match turn.responses_frame(&data).await {
                    Ok(true) => break Ok(()),
                    Ok(false) => (),
                    Err(e) => break Err(e),
                }
            }
            data.clear();
            deadline = Instant::now() + IDLE;
        };
        telemetry.write_to(&mut turn.out.report, Some(&turn.batcher.timing));
        result
    }

    async fn accept(
        &self,
        sid: SessionId,
        llm_call_id: CallId,
        item: Value,
        out: &mut Output,
        hard: &CancellationToken,
        run_gen: u64,
    ) -> Result<()> {
        let kind = item["type"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::internal("missing output item type"))?;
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
                    sid,
                    run_gen,
                    move |conn| {
                        let cur_head: Option<ContextNodeId> = conn
                            .prepare_cached(
                                "SELECT active_head FROM sessions WHERE id=? AND deleted=0",
                            )?
                            .query_row([sid], |r| r.get(0))?;
                        if cur_head != expected_head {
                            return Err(Error::conflict("session branch changed during execution"));
                        }
                        let sql =
                            "SELECT payload FROM items WHERE session_id=? AND kind='function_call'
                           AND json_extract(payload,'$.call_id')=? LIMIT 1";
                        let existing: Option<Value> = conn
                            .query_row(sql, (sid, call_key), |r| r.get(0))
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
                            sid,
                            "function_call",
                            &item,
                            None,
                            Some(llm_call_id),
                        )?;
                        Ok(Some(id))
                    },
                    move |s, id| {
                        if let Some(id) = id {
                            s.item_saved(sid, id)?;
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
            let app = self.clone();
            let hard = hard.clone();
            out.tasks.spawn(async move {
                let call = crate::codemode::Call { sid, id, call };
                tools::execute(app, call, &name, &args, hard).await
            });
            return Ok(());
        }
        let kind = if kind == "message" && item["role"] == "assistant" {
            out.answer |= has_answer(&item);
            "assistant_message"
        } else {
            if matches!(
                kind,
                "user_message"
                    | "withdrawal"
                    | "assistant_message"
                    | "function_call_output"
                    | "codemode_event"
            ) {
                return Err(Error::internal("unexpected reserved output item type"));
            }
            kind
        }
        .to_owned();
        let expected_head = out.current_head;
        let (id, next_head) = self
            .db
            .write_for_run(
                sid,
                run_gen,
                move |conn| {
                    store::add_context_item_at(
                        conn,
                        sid,
                        &kind,
                        &item,
                        llm_call_id,
                        Some(expected_head),
                    )
                },
                move |s, (id, next_head)| {
                    s.item_saved(sid, id)?;
                    Ok((id, next_head))
                },
            )
            .await?;
        let _ = id;
        out.current_head = next_head;
        Ok(())
    }
}
