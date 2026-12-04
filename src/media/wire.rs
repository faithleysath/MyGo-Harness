use axum::body::Bytes;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use futures_util::{StreamExt, pin_mut};
use rusqlite::{Connection, OptionalExtension, Row};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use super::{
    AttachmentBlob, at_part,
    messages::{Messages, event_label},
    parts::parts,
};
use crate::{
    Error, Result,
    id::{CallId, ContextNodeId, ProviderId, SessionId},
    model::Protocol,
    store::Db,
};

pub(crate) fn reasoning_replayable(
    target: Protocol,
    provider_id: ProviderId,
    model_key: &str,
    payload: &Value,
) -> bool {
    let source_proto = payload.get("protocol").and_then(Value::as_str);
    let proto_ok = match target {
        Protocol::OpenaiResponses => !matches!(source_proto, Some("openai-chat" | "anthropic-messages")),
        Protocol::OpenaiChat => source_proto == Some("openai-chat"),
        Protocol::AnthropicMessages => source_proto == Some("anthropic-messages"),
    };
    if !proto_ok {
        return false;
    }
    // Cryptographic thinking signatures (Anthropic) and encrypted reasoning (Responses)
    // are scoped to the issuing provider and model; skip them after a same-protocol switch.
    if matches!(target, Protocol::AnthropicMessages | Protocol::OpenaiResponses) {
        if let Some(pid) = payload.get("provider_id").and_then(Value::as_str)
            && pid != provider_id.as_str()
        {
            return false;
        }
        if let Some(mk) = payload.get("model_key").and_then(Value::as_str)
            && mk != model_key
        {
            return false;
        }
    }
    true
}

// Offsets refer to the JSON before inserting base64. Only real content fields
// create an offset, so arbitrary user or model text can never act as a marker.
pub(super) struct Page {
    pub(super) json: Vec<u8>,
    pub(super) blobs: Vec<(usize, AttachmentBlob)>,
}

struct Fragment;
impl serde_json::ser::Formatter for Fragment {
    fn begin_string<W: ?Sized + Write>(&mut self, _: &mut W) -> io::Result<()> {
        Ok(())
    }
    fn end_string<W: ?Sized + Write>(&mut self, _: &mut W) -> io::Result<()> {
        Ok(())
    }
}

impl Page {
    pub(super) fn value(&mut self, value: &(impl Serialize + ?Sized)) -> Result<()> {
        serde_json::to_writer(&mut self.json, value).map_err(|e| Error::internal(e.to_string()))
    }

    // Write a string fragment directly into an open JSON string, escaping it exactly once.
    pub(super) fn fragment(&mut self, value: &str) -> Result<()> {
        value
            .serialize(&mut serde_json::Serializer::with_formatter(
                &mut self.json,
                Fragment,
            ))
            .map_err(|e| Error::internal(e.to_string()))
    }

    fn responses_message(
        &mut self,
        conn: &Connection,
        kind: &str,
        mut payload: Value,
    ) -> Result<()> {
        if kind == "codemode_event" {
            let source = event_label(&payload)?;
            let mut content = payload["content"].take();
            content
                .as_array_mut()
                .ok_or_else(|| Error::internal("missing event content"))?
                .insert(0, json!({"type":"text","text":source}));
            payload = json!({"role":"user","content":content});
        }
        let tool = kind == "function_call_output";
        let field = if tool { "output" } else { "content" };
        if tool && payload[field].is_string() || !tool && payload["role"] != "user" {
            return self.value(&payload);
        }
        let parts = payload[field]
            .as_array()
            .ok_or_else(|| Error::bad("expected content parts"))?;
        self.json.push(b'{');
        for (i, (key, value)) in payload.as_object().unwrap().iter().enumerate() {
            if i != 0 {
                self.json.push(b',');
            }
            self.value(key)?;
            self.json.push(b':');
            if key != field {
                self.value(value)?;
                continue;
            }
            self.json.push(b'[');
            for (index, part) in parts.iter().enumerate() {
                if index != 0 {
                    self.json.push(b',');
                }
                if tool
                    && !matches!(
                        part["type"].as_str(),
                        Some("text" | "image" | "audio" | "video")
                    )
                {
                    self.value(part)?;
                } else {
                    self.part(conn, Protocol::OpenaiResponses, part)
                        .map_err(|e| at_part(index, e))?;
                }
            }
            self.json.push(b']');
        }
        self.json.push(b'}');
        Ok(())
    }

    fn responses(
        &mut self,
        conn: &Connection,
        kind: &str,
        row: &Row<'_>,
        provider_id: ProviderId,
        model_key: &str,
    ) -> Result<()> {
        if matches!(
            kind,
            "user_message" | "function_call_output" | "codemode_event"
        ) {
            self.json.push(b','); // the Responses prefix already contains the developer message
            return self.responses_message(conn, kind, row.get(2)?);
        }
        let mut payload: Value = row.get(2)?;
        let source_proto = payload.get("protocol").and_then(Value::as_str);
        if kind == "reasoning" {
            if !reasoning_replayable(Protocol::OpenaiResponses, provider_id, model_key, &payload) {
                return Ok(());
            }
            // Stateless (`store: false`) Responses replay requires `encrypted_content` and must not
            // resend unstored server-generated item IDs (`rs_...`) or local identity tags.
            let has_encrypted = payload
                .get("encrypted_content")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
            if !has_encrypted {
                return Ok(());
            }
            if let Some(obj) = payload.as_object_mut() {
                obj.remove("id");
                obj.remove("status");
                obj.remove("provider_id");
                obj.remove("model_key");
                obj.remove("protocol");
            }
            self.json.push(b',');
            return self.value(&payload);
        }
        if kind == "assistant_message" {
            if matches!(source_proto, Some("openai-chat" | "anthropic-messages"))
                || payload.get("type").and_then(Value::as_str) != Some("message")
            {
                self.json
                    .extend_from_slice(br#",{"role":"assistant","content":""#);
                self.join_text(parts(&payload["content"])?, br#"\n"#)?;
                self.json.extend_from_slice(br#""}"#);
                return Ok(());
            }
            if let Some(obj) = payload.as_object_mut() {
                obj.remove("id");
                obj.remove("status");
            }
            self.json.push(b',');
            return self.value(&payload);
        }
        // Strip unstored upstream IDs/status (e.g., `fc_...` on `function_call`) for `store: false`.
        if let Some(obj) = payload.as_object_mut() {
            obj.remove("id");
            obj.remove("status");
        }
        self.json.push(b',');
        self.value(&payload)
    }
}

// Both Messages APIs require all sibling calls in one assistant message, followed by all
// results. publish_tools emits [calls..., results...], and Pass::Calls also keeps legacy
// interleaved rows sharing a non-null llm_call_id grouped in one turn without retaining payloads.
enum Pass {
    Items,
    Calls {
        id: Option<CallId>,
        first_result: Option<i64>,
        outstanding: i64,
    },
    Results {
        last: i64,
        first_media: Option<i64>,
    },
    Media {
        last: i64,
    },
}

struct History {
    sid: SessionId,
    end: i64,
    head: Option<ContextNodeId>,
    after: i64,
    pass: Pass,
    protocol: Protocol,
    provider_id: ProviderId,
    model_key: String,
    cache_ttl: Option<String>,
    prev_cache_end: Option<i64>,
    messages: Messages,
}

impl History {
    fn limit(&self) -> i64 {
        match self.pass {
            Pass::Results { last, .. } | Pass::Media { last } => last,
            _ => self.end,
        }
    }

    fn finish_pass(&mut self) -> Result<bool> {
        match self.pass {
            Pass::Items => return Ok(true),
            Pass::Calls {
                first_result: Some(first),
                outstanding: 0,
                ..
            } => {
                self.pass = Pass::Results {
                    last: self.after,
                    first_media: None,
                };
                self.after = first - 1;
            }
            Pass::Calls { .. } => {
                return Err(Error::bad(
                    "incomplete tool call or missing result in model history",
                ));
            }
            Pass::Results {
                last,
                first_media: Some(first),
            } => {
                self.pass = Pass::Media { last };
                self.after = first - 1;
            }
            Pass::Results { .. } | Pass::Media { .. } => self.pass = Pass::Items,
        }
        Ok(false)
    }

    // A false return means the next row belongs to a different turn. Seek back
    // for this turn's deferred results; the next turn is read again afterwards.
    fn row(&mut self, page: &mut Page, conn: &Connection, row: &Row<'_>) -> Result<bool> {
        let pos: i64 = row.get(0)?;
        if pos != self.after + 1 {
            return Err(Error::conflict("missing row in saved history"));
        }
        let kind = row
            .get_ref(1)?
            .as_str()
            .map_err(|e| Error::internal(e.to_string()))?;
        if matches!(self.protocol, Protocol::OpenaiResponses) {
            page.responses(conn, kind, row, self.provider_id, &self.model_key)?;
        } else {
            let call: Option<CallId> = row.get(3)?;
            let anthropic = matches!(self.protocol, Protocol::AnthropicMessages);
            let cache_ttl = self.cache_ttl.as_deref();
            let is_cache_pos =
                |p: i64| anthropic && (p == self.end || self.prev_cache_end == Some(p));
            match &mut self.pass {
                Pass::Items => {
                    if kind == "function_call" {
                        self.pass = Pass::Calls {
                            id: call,
                            first_result: None,
                            outstanding: 1,
                        };
                    } else if kind == "function_call_output" {
                        return Err(Error::bad(
                            "tool result has no preceding tool call in model history",
                        ));
                    }
                    let mark_cache = kind != "function_call" && is_cache_pos(pos);
                    self.messages.item(
                        page,
                        conn,
                        kind,
                        &row.get(2)?,
                        call,
                        mark_cache,
                        cache_ttl,
                        self.provider_id,
                        &self.model_key,
                    )?;
                }
                Pass::Calls {
                    id,
                    first_result,
                    outstanding,
                } => {
                    // Forks clear llm_call_id. Once results start, only calls sharing a non-null
                    // llm_call_id belong to the same interleaved turn; any other function_call
                    // starts a new sequential turn.
                    if kind == "function_call_output" {
                        first_result.get_or_insert(pos);
                        *outstanding -= 1;
                    } else if kind == "function_call"
                        && (first_result.is_none() || (id.is_some() && *id == call))
                    {
                        *outstanding += 1;
                        self.messages.item(
                            page,
                            conn,
                            kind,
                            &row.get(2)?,
                            call,
                            false,
                            cache_ttl,
                            self.provider_id,
                            &self.model_key,
                        )?;
                    } else {
                        self.finish_pass()?;
                        return Ok(false);
                    }
                }
                Pass::Results {
                    last, first_media, ..
                } => {
                    let mark_cache = pos == *last && is_cache_pos(*last);
                    if kind == "function_call_output"
                        && self.messages.result(
                            page,
                            conn,
                            &row.get(2)?,
                            false,
                            mark_cache,
                            cache_ttl,
                        )?
                    {
                        first_media.get_or_insert(pos);
                    }
                }
                Pass::Media { .. } => {
                    if kind == "function_call_output" {
                        self.messages
                            .result(page, conn, &row.get(2)?, true, false, cache_ttl)?;
                    }
                }
            }
        }
        self.after = pos;
        Ok(true)
    }

    fn read(mut self, conn: &Connection, prefix: Vec<u8>) -> Result<(Page, Option<Self>)> {
        let cur: Option<ContextNodeId> = conn
            .prepare_cached(
                "SELECT node_id FROM active_context WHERE session_id=?1 AND position=?2",
            )?
            .query_row((self.sid, self.end), |r| r.get(0))
            .optional()?;
        if cur != self.head {
            return Err(Error::conflict(
                "session branch changed while streaming model input",
            ));
        }
        let mut page = Page {
            json: prefix,
            blobs: Vec::new(),
        };
        let mut remaining = 256;
        let mut stmt = conn.prepare_cached(
            "SELECT c.position,i.kind,i.payload,i.llm_call_id FROM active_context c JOIN items i ON i.id=c.item_id
             WHERE c.session_id=? AND c.position>? AND c.position<=? ORDER BY c.position LIMIT ?",
        )?;
        loop {
            if self.after == self.limit() {
                if self.finish_pass()? {
                    self.messages.close(&mut page);
                    page.json.extend_from_slice(b"]}");
                    return Ok((page, None));
                }
                continue;
            }
            if remaining == 0 || page.json.len() >= 64 * 1024 || !page.blobs.is_empty() {
                return Ok((page, Some(self)));
            }
            let mut rows = stmt.query((self.sid, self.after, self.limit(), remaining))?;
            let mut row = rows
                .next()?
                .ok_or_else(|| Error::internal("missing row in saved history"))?;
            loop {
                remaining -= 1;
                if !self.row(&mut page, conn, row)?
                    || page.json.len() >= 64 * 1024
                    || !page.blobs.is_empty()
                {
                    break;
                }
                let Some(next) = rows.next()? else { break };
                row = next;
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct RequestBodyStats {
    pub request_bytes: AtomicU64,
    pub request_media_bytes: AtomicU64,
    pub body_done_ms: AtomicU64,
    pub streamed: std::sync::atomic::AtomicBool,
}

impl RequestBodyStats {
    pub const UNSET_MS: u64 = u64::MAX;

    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            request_bytes: AtomicU64::new(0),
            request_media_bytes: AtomicU64::new(0),
            body_done_ms: AtomicU64::new(Self::UNSET_MS),
            streamed: std::sync::atomic::AtomicBool::new(false),
        })
    }
}

pub(crate) async fn messages_input(
    db: Db,
    sid: SessionId,
    end: i64,
    head: Option<ContextNodeId>,
    mut prefix: Vec<u8>,
    protocol: Protocol,
    provider_id: ProviderId,
    model_key: String,
    cache_ttl: Option<String>,
    prev_cache_end: Option<i64>,
    origin: Instant,
    stats: Arc<RequestBodyStats>,
) -> Result<reqwest::Body> {
    if end == 0 {
        prefix.extend_from_slice(b"]}");
        stats
            .request_bytes
            .store(prefix.len() as u64, Ordering::Relaxed);
        stats
            .body_done_ms
            .store(origin.elapsed().as_millis() as u64, Ordering::Relaxed);
        return Ok(prefix.into());
    }
    let history = History {
        sid,
        end,
        head,
        after: 0,
        pass: Pass::Items,
        protocol,
        provider_id,
        model_key,
        cache_ttl,
        prev_cache_end: prev_cache_end.filter(|&p| p > 0 && p < end),
        messages: Messages::new(protocol),
    };
    let (mut page, mut next) = db.call(move |s| history.read(&s.conn, prefix)).await?;
    if next.is_none() && page.blobs.is_empty() {
        stats
            .request_bytes
            .store(page.json.len() as u64, Ordering::Relaxed);
        stats
            .body_done_ms
            .store(origin.elapsed().as_millis() as u64, Ordering::Relaxed);
        return Ok(page.json.into());
    }
    stats.streamed.store(true, Ordering::Relaxed);
    let stream = async_stream::try_stream! {
        loop {
            let mut json = Bytes::from(page.json);
            let mut start = 0;
            for (at, blob) in page.blobs {
                let slice = json.split_to(at - start);
                if !slice.is_empty() {
                    stats
                        .request_bytes
                        .fetch_add(slice.len() as u64, Ordering::Relaxed);
                    yield slice;
                }
                start = at;
                let chunks = blob.chunks(db.clone());
                pin_mut!(chunks);
                while let Some(bytes) = chunks.next().await {
                    let encoded = Bytes::from(BASE64_STANDARD.encode(bytes?));
                    let len = encoded.len() as u64;
                    stats.request_bytes.fetch_add(len, Ordering::Relaxed);
                    stats.request_media_bytes.fetch_add(len, Ordering::Relaxed);
                    yield encoded;
                }
            }
            if !json.is_empty() {
                stats
                    .request_bytes
                    .fetch_add(json.len() as u64, Ordering::Relaxed);
                yield json;
            }
            let Some(history) = next else { break };
            (page, next) = db.call(move |s| history.read(&s.conn, Vec::new())).await?;
        }
        stats
            .body_done_ms
            .store(origin.elapsed().as_millis() as u64, Ordering::Relaxed);
    };
    Ok(reqwest::Body::wrap_stream(stream.map(|r: Result<Bytes>| r)))
}
