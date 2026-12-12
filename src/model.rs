mod retry;
use mygo_model::{
    CompletionDecoder, DeltaSink, FRAME_LIMIT, ItemStart, Report, StreamError, has_answer,
    retry::{
        parse_retry_after, should_retry_http, transient, upstream_error, upstream_error_with_retry,
    },
};
use retry::{HEADER_WAIT, UPLOAD_IDLE, read_error_detail, send_error};
mod telemetry;
use telemetry::{CallTelemetry, StreamTiming, extract_upstream_headers, http_version_str};
mod output;
use output::Turn;
pub(crate) use output::append_output;

mod replay;
mod responses;
pub(crate) mod validation;

use crate::{
    App, Error, Result,
    id::{BranchId, MessageId, RunId},
    tools,
};
use futures_util::{StreamExt, TryStreamExt};
use mygo_events::SseLines;
use mygo_types::Protocol;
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

const IDLE: Duration = Duration::from_secs(60);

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
    pub wire: Arc<mygo_model::wire::Wire>,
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
impl From<mygo_model::Error> for Error {
    fn from(err: mygo_model::Error) -> Self {
        match err {
            mygo_model::Error::BadInput(message) => Self::bad(message),
            mygo_model::Error::Conflict(message) => Self::conflict(message),
            mygo_model::Error::Internal(message) => Self::internal(message),
        }
    }
}
impl From<StreamError> for Failure {
    fn from(err: StreamError) -> Self {
        match err {
            StreamError::Fatal(message) => fatal(message),
            StreamError::Transient {
                message,
                retry_after,
            } => Self::Transient {
                message,
                retry_after,
            },
        }
    }
}

const TRUNCATED_TOOL_ERROR: &str = "Tool call arguments were truncated by max_output_tokens before completion and were NOT executed. Split the script or reduce output size and retry.";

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
}
impl DeltaSink for DeltaBatcher<'_> {
    fn item_started(&mut self, item: ItemStart) {
        self.streams.item_started(
            self.bid,
            self.call_id,
            item.index,
            item.kind,
            item.name,
            item.call_id,
        );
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
        let body_stats = replay::RequestBodyStats::new();
        let body = replay::replay(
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
                    != replay::RequestBodyStats::UNSET_MS;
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
                                    != replay::RequestBodyStats::UNSET_MS;
                                if done || cur > last_bytes {
                                    last_bytes = cur;
                                    last_progress = Instant::now();
                                    continue;
                                }
                            }
                            telemetry.write_to(&mut out.report, None);
                            return Err(transient(reason).into());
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
            let header = |name: &str| res.headers().get(name).and_then(|v| v.to_str().ok());
            let (is_transient, custom_kind) = should_retry_http(status.as_u16(), header);
            let retry_after = is_transient
                .then(|| parse_retry_after(header, crate::utc::now_ms()))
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
            )
            .into());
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
            )
            .into());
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
        let mut completion = CompletionDecoder::new(protocol);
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
            responses: mygo_model::responses::Decoder::default(),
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
                        Err(_) => break Err(transient("model stream idle timeout").into()),
                        Ok(None) => break Err(transient("incomplete model stream").into()),
                        Ok(Some(Err(_))) => break Err(transient("model stream read failed").into()),
                        Ok(Some(Ok(l))) => l,
                    }
                }
            };
            let Ok(text) = std::str::from_utf8(&line) else {
                break Err(transient("model stream read failed").into());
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
                    )
                    .into());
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
                            Err(e) => break Err(e.into()),
                        };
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
                    Err(e) => break Err(e.into()),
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
