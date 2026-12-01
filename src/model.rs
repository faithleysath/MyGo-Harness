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
use serde_json::Value;
use std::{io, time::Duration};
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

struct DeltaBatcher<'a> {
    streams: &'a crate::events::Hub,
    sid: SessionId,
    call_id: CallId,
    key: Option<(u32, &'static str)>,
    buf: String,
    flush_at: Option<Instant>,
}

impl<'a> DeltaBatcher<'a> {
    fn new(streams: &'a crate::events::Hub, sid: SessionId, call_id: CallId) -> Self {
        Self {
            streams,
            sid,
            call_id,
            key: None,
            buf: String::new(),
            flush_at: None,
        }
    }

    fn push(&mut self, output_index: u32, field: &'static str, delta: &str) {
        if delta.is_empty() {
            return;
        }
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
        let body = match protocol {
            Protocol::OpenaiResponses => responses::body(self.db.clone(), sid, &input).await?,
            _ => request::body(self.db.clone(), sid, &input).await?,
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
        let res = timeout(Duration::from_secs(30), request.send())
            .await
            .map_err(|_| Failure::Transient("model response timeout".into()))?
            .map_err(send_error)?;
        let status = res.status();
        out.report.http_status = Some(status.as_u16());
        if !status.is_success() {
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
            return Err(fatal(format!(
                "expected a {} event stream",
                protocol.as_str()
            )));
        }
        let bytes = res.bytes_stream().map_err(io::Error::other);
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
            batcher: DeltaBatcher::new(&self.streams, sid, input.call_id),
            pending_answer: None,
        };
        loop {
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
                    line.map_err(|_| Failure::Transient("model stream idle timeout".into()))?
                        .ok_or_else(|| Failure::Transient("incomplete model stream".into()))?
                        .map_err(|_| Failure::Transient("model stream read failed".into()))?
                }
            };
            if line.starts_with(':') {
                deadline = Instant::now() + IDLE;
                continue;
            }
            if let Some(field) = line.strip_prefix("data:") {
                if data.len() + field.len() + 1 > FRAME_LIMIT {
                    return Err(fatal("model event exceeds size limit"));
                }
                data.push_str(field.strip_prefix(' ').unwrap_or(field));
                data.push('\n');
                continue;
            }
            if !line.is_empty() || data.is_empty() {
                continue;
            }
            if let Some(decoder) = completion.as_mut() {
                if decoder.frame(
                    data.trim_end(),
                    &mut turn.batcher,
                    &mut turn.out.report,
                    input.api_key.as_deref(),
                )? {
                    turn.batcher.flush();
                    let mut items = decoder.take_items()?.into_iter().peekable();
                    while let Some((index, item)) = items.next() {
                        turn.save(index as u32, item, items.peek().is_none())
                            .await?;
                    }
                    return Ok(());
                }
            } else if turn.responses_frame(&data).await? {
                return Ok(());
            }
            data.clear();
            deadline = Instant::now() + IDLE;
        }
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
