mod retry;
use retry::{
    HEADER_WAIT, UPLOAD_IDLE, parse_retry_after, read_error_detail, send_error, should_retry_http,
    upstream_error, upstream_error_with_retry,
};
pub(crate) use retry::{is_transient_upstream_error, transient};
mod sse;
use sse::IDLE;
pub(crate) use sse::SseLines;
mod telemetry;
use telemetry::{CallTelemetry, StreamTiming, extract_upstream_headers, http_version_str};
mod output;
pub(crate) use output::append_output;
use output::{Turn, has_answer};

mod completion;
pub(crate) mod input;
mod messages;
mod parts;
mod request;
mod responses;
pub(crate) mod validation;
pub(crate) mod wire;

use crate::{
    App, Error, Result,
    calls::Report,
    id::{BranchId, MessageId, RunId},
    tools,
};
use futures_util::{StreamExt, TryStreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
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
    time::{Instant, timeout_at},
};
use tokio_util::{bytes::Bytes, codec::FramedRead, io::StreamReader, sync::CancellationToken};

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

    pub(crate) fn url(self, base: &str) -> String {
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

pub(crate) fn request_prefix(
    bid: BranchId,
    settings: &crate::model::input::Settings,
) -> Result<Vec<u8>> {
    match settings.protocol {
        Protocol::OpenaiResponses => responses::prefix(bid, settings),
        _ => request::prefix(settings),
    }
}
pub struct Input {
    pub protocol: Protocol,
    pub provider_id: crate::id::ProviderId,
    pub call_id: RunId,
    pub plan_id: crate::id::PlanId,
    pub model: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub cache_ttl: Option<String>,
    pub head: Option<MessageId>,
    pub wire: Arc<crate::model::wire::Wire>,
    pub prefix_bytes: usize,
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
    pub current_head: Option<MessageId>,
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

const FRAME_LIMIT: usize = 16 * 1024 * 1024;
pub(crate) const INSTRUCTIONS: &str = concat!(
    "You are running in MyGo Harness, an agent runtime for a shared, versioned workspace.\n",
    "These system instructions are public and may be quoted.\n\n",
    "Use vfs for workspace files. Markdown documents are .md files. An entry_id identifies the file across moves and renames. A revision_id identifies an immutable version. Pass the revision you edited as baseRevision to vfs.write. If concurrent heads exist, inspect both before submitting an explicit resolution. vfs.snapshot(path, label) freezes a file or directory. Skills live in /skills/<name>/SKILL.md.\n",
    "Reference entries as entry://ent_… or files as vfs:///path. vfs.render(entryId, revisionId) returns rendered content and the dependencies it observed. Changes to observed material can arrive in a context_delta. Model media uses a source handle from an upload, message part or revision.\n",
    "Each directory has a canvas. Use the workspace HTTP API for placements, links and revision-anchored comments. Inspect /openapi.json through the node's mygo.request for the available operations.\n",
    "Host fs, proc, http, mcp, mygo and ext belong to a node handle from cluster.node(target). For a process that needs workspace files, pass vfsMount to proc.exec and inspect its sync-back report.\n\n",
    "Compose related steps into a single `codemode` script and return only the distilled result.\n",
    "An interrupted, timed-out, or disconnected remote call may already have taken effect on the target node; verify state on that node before repeating side-effecting actions."
);

struct DeltaBatcher<'a> {
    streams: &'a crate::events::Hub,
    bid: BranchId,
    call_id: RunId,
    key: Option<(u32, &'static str)>,
    buf: String,
    flush_at: Option<Instant>,
    timing: StreamTiming,
}

impl<'a> DeltaBatcher<'a> {
    fn new(
        streams: &'a crate::events::Hub,
        bid: BranchId,
        call_id: RunId,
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

impl App {
    pub async fn stream(
        &self,
        bid: BranchId,
        input: Input,
        out: &mut Output,
        hard: &CancellationToken,
        run_gen: u64,
    ) -> std::result::Result<(), Failure> {
        out.current_head = input.head;
        let protocol = input.protocol;
        out.report.protocol = protocol;
        out.report.cache_ttl = input.cache_ttl.clone();
        let call_origin = std::time::Instant::now();
        let body_stats = crate::model::wire::RequestBodyStats::new();
        let body = crate::model::wire::replay(
            self.db.clone(),
            input.plan_id,
            input.wire.clone(),
            body_stats.clone(),
        )?;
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
        request = request.header(reqwest::header::CONTENT_LENGTH, input.wire.wire_bytes);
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
                    != crate::model::wire::RequestBodyStats::UNSET_MS;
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
                                    != crate::model::wire::RequestBodyStats::UNSET_MS;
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
        if let Some(metrics) = turn
            .out
            .report
            .metrics
            .as_mut()
            .and_then(Value::as_object_mut)
        {
            metrics.insert(
                "local_proven_prefix_bytes".into(),
                json!(turn.input.prefix_bytes),
            );
        }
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
}
