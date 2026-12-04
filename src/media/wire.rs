use axum::body::Bytes;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use futures_util::{StreamExt, pin_mut};
use rusqlite::{Connection, OptionalExtension, Row};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{self, Write},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use super::{
    AttachmentBlob, at_part,
    messages::{Messages, event_label, mark_cache_suffix},
    parts::parts,
};
use crate::{
    Error, Result,
    id::{CallId, ContextNodeId, ProviderId, SessionId},
    model::Protocol,
    store::Db,
};

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

const MAX_MEMO_SESSIONS: usize = 64;
const MAX_MEMO_TOTAL_BYTES: usize = 16 * 1024 * 1024;
const MAX_MEMO_SESSION_BYTES: usize = 2 * 1024 * 1024;
const MAX_SLOT_SESSIONS: usize = 256;

#[inline]
fn fnv1a_extend(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

#[inline]
fn fnv1a_bytes(bytes: &[u8]) -> u64 {
    fnv1a_extend(FNV_OFFSET, bytes)
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct MemoKey {
    sid: SessionId,
    protocol: Protocol,
    provider_id: ProviderId,
    model_key: String,
}

struct MemoEntry {
    head: ContextNodeId,
    end: i64,
    bytes: Vec<u8>,
    can_mark_end: bool,
    messages: Messages,
    pos_hashes: Vec<u64>,
}

#[derive(Default)]
struct WireMemoCache {
    clock: u64,
    total_bytes: usize,
    entries: HashMap<MemoKey, (u64, Arc<MemoEntry>)>,
}

impl WireMemoCache {
    fn get(&mut self, key: &MemoKey) -> Option<Arc<MemoEntry>> {
        let entry = self.entries.get_mut(key)?;
        self.clock = self.clock.wrapping_add(1);
        entry.0 = self.clock;
        Some(Arc::clone(&entry.1))
    }

    fn put(&mut self, key: MemoKey, entry: Arc<MemoEntry>) {
        if entry.bytes.len() > MAX_MEMO_SESSION_BYTES {
            return;
        }
        self.clock = self.clock.wrapping_add(1);
        if let Some((_, old)) = self.entries.insert(key, (self.clock, Arc::clone(&entry))) {
            self.total_bytes = self.total_bytes.saturating_sub(old.bytes.len());
        }
        self.total_bytes = self.total_bytes.saturating_add(entry.bytes.len());
        while self.entries.len() > MAX_MEMO_SESSIONS || self.total_bytes > MAX_MEMO_TOTAL_BYTES {
            let Some(victim) = self
                .entries
                .iter()
                .min_by_key(|(_, (ts, _))| *ts)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some((_, removed)) = self.entries.remove(&victim) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.bytes.len());
            }
        }
    }
}

fn wire_memo() -> &'static Mutex<WireMemoCache> {
    static CACHE: OnceLock<Mutex<WireMemoCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(WireMemoCache::default()))
}

#[derive(Default)]
struct LastSlotsCache {
    clock: u64,
    entries: HashMap<SessionId, (u64, i64, Vec<u64>)>,
}

fn last_slots_cache() -> &'static Mutex<LastSlotsCache> {
    static CACHE: OnceLock<Mutex<LastSlotsCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(LastSlotsCache::default()))
}

/// Compares the current succeeded call's slot hashes (`[prefix_hash, pos_1_hash, ...]`) against
/// the session's previous succeeded call, updates the baseline, and returns compact cache-diff
/// attribution metadata for `llm_calls.metrics`.
pub(crate) fn record_cache_diff(
    sid: SessionId,
    started_at: i64,
    finished_at: i64,
    slots: &[u64],
) -> Option<Value> {
    if slots.is_empty() {
        return None;
    }
    let mut cache = last_slots_cache().lock().unwrap();
    cache.clock = cache.clock.wrapping_add(1);
    let clock = cache.clock;
    let prev = cache.entries.insert(sid, (clock, finished_at, slots.to_vec()));
    while cache.entries.len() > MAX_SLOT_SESSIONS {
        let Some(victim) = cache
            .entries
            .iter()
            .min_by_key(|(_, (ts, _, _))| *ts)
            .map(|(k, _)| *k)
        else {
            break;
        };
        cache.entries.remove(&victim);
    }
    let (_, prev_finished_at, prev_slots) = prev?;
    let idle_ms = (started_at - prev_finished_at).max(0);
    let common = prev_slots.len().min(slots.len());
    for i in 0..common {
        if prev_slots[i] != slots[i] {
            let reason = if i == 0 {
                "config_changed"
            } else {
                "item_changed"
            };
            return Some(json!({
                "reason": reason,
                "first_diff_pos": i as i64,
                "idle_ms": idle_ms,
            }));
        }
    }
    if slots.len() < prev_slots.len() {
        Some(json!({
            "reason": "context_shortened",
            "first_diff_pos": slots.len() as i64,
            "idle_ms": idle_ms,
        }))
    } else {
        Some(json!({
            "reason": "prefix_unchanged",
            "idle_ms": idle_ms,
        }))
    }
}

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
    pub(super) defer_cache_marks: bool,
    pub(super) cache_marks: Vec<usize>,
    pub(super) last_mark_suffix_len: usize,
}

impl Page {
    fn new(json: Vec<u8>, defer_cache_marks: bool) -> Self {
        Self {
            json,
            blobs: Vec::new(),
            defer_cache_marks,
            cache_marks: Vec::new(),
            last_mark_suffix_len: 0,
        }
    }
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
    pos_hashes: Vec<u64>,
}

enum CollectOutcome {
    Complete {
        base: Option<Arc<MemoEntry>>,
        delta_json: Vec<u8>,
        delta_marks: Vec<usize>,
        messages: Messages,
        pos_hashes: Vec<u64>,
    },
    Stream {
        base: Option<Arc<MemoEntry>>,
        delta_page: Page,
        next: Box<History>,
    },
}

fn splice_cache_marks(
    out: &mut Vec<u8>,
    raw: &[u8],
    marks: &[usize],
    suffix: &[u8],
    blobs: &mut [(usize, AttachmentBlob)],
    front_len: usize,
) {
    if marks.is_empty() {
        out.extend_from_slice(raw);
        if front_len > 0 {
            for (at, _) in blobs.iter_mut() {
                *at += front_len;
            }
        }
        return;
    }
    let added = suffix.len() - 1;
    for (at, _) in blobs.iter_mut() {
        let orig = *at;
        let prior = marks.iter().filter(|&&m| m < orig).count();
        *at = front_len + orig + prior * added;
    }
    let mut cursor = 0usize;
    for &idx in marks {
        if idx >= cursor && idx < raw.len() {
            out.extend_from_slice(&raw[cursor..idx]);
            out.extend_from_slice(suffix);
            cursor = idx + 1;
        }
    }
    if cursor < raw.len() {
        out.extend_from_slice(&raw[cursor..]);
    }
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
        let start_len = page.json.len();
        let start_blobs = page.blobs.len();
        page.last_mark_suffix_len = 0;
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
        if let Some(slot) = usize::try_from(pos - 1)
            .ok()
            .and_then(|idx| self.pos_hashes.get_mut(idx))
        {
            if page.last_mark_suffix_len > 0 {
                let hash_end = page.json.len().saturating_sub(page.last_mark_suffix_len);
                if hash_end > start_len {
                    *slot = fnv1a_extend(*slot, &page.json[start_len..hash_end]);
                }
                *slot = fnv1a_extend(*slot, b"}");
            } else if page.json.len() > start_len {
                *slot = fnv1a_extend(*slot, &page.json[start_len..]);
            }
            for (_, blob) in &page.blobs[start_blobs..] {
                *slot = fnv1a_extend(*slot, &blob.rowid.to_le_bytes());
                *slot = fnv1a_extend(*slot, &blob.len.to_le_bytes());
            }
        }
        self.after = pos;
        Ok(true)
    }

    fn verify_head(&self, conn: &Connection) -> Result<()> {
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
        Ok(())
    }

    fn read_collect(
        mut self,
        conn: &Connection,
        candidate: Option<Arc<MemoEntry>>,
    ) -> Result<CollectOutcome> {
        self.verify_head(conn)?;
        let base = if let Some(memo) = candidate {
            let at_memo: Option<ContextNodeId> = conn
                .prepare_cached(
                    "SELECT node_id FROM active_context WHERE session_id=?1 AND position=?2",
                )?
                .query_row((self.sid, memo.end), |r| r.get(0))
                .optional()?;
            if at_memo == Some(memo.head) {
                self.after = memo.end;
                self.messages = memo.messages.clone();
                let copy_len = memo.pos_hashes.len().min(self.pos_hashes.len());
                self.pos_hashes[..copy_len].copy_from_slice(&memo.pos_hashes[..copy_len]);
                Some(memo)
            } else {
                None
            }
        } else {
            None
        };
        let base_len = base.as_ref().map_or(0, |m| m.bytes.len());
        let mut page = Page::new(Vec::new(), true);
        let mut stmt = conn.prepare_cached(
            "SELECT c.position,i.kind,i.payload,i.llm_call_id FROM active_context c JOIN items i ON i.id=c.item_id
             WHERE c.session_id=? AND c.position>? AND c.position<=? ORDER BY c.position LIMIT ?",
        )?;
        loop {
            if !page.blobs.is_empty() || base_len + page.json.len() >= MAX_MEMO_SESSION_BYTES {
                return Ok(CollectOutcome::Stream {
                    base,
                    delta_page: page,
                    next: Box::new(self),
                });
            }
            if self.after == self.limit() {
                if self.finish_pass()? {
                    return Ok(CollectOutcome::Complete {
                        base,
                        delta_json: page.json,
                        delta_marks: page.cache_marks,
                        messages: self.messages,
                        pos_hashes: self.pos_hashes,
                    });
                }
                continue;
            }
            let mut rows = stmt.query((self.sid, self.after, self.limit(), 256i64))?;
            let mut row = rows
                .next()?
                .ok_or_else(|| Error::internal("missing row in saved history"))?;
            loop {
                if !self.row(&mut page, conn, row)?
                    || !page.blobs.is_empty()
                    || base_len + page.json.len() >= MAX_MEMO_SESSION_BYTES
                {
                    break;
                }
                let Some(next) = rows.next()? else { break };
                row = next;
            }
        }
    }

    fn read_stream_page(
        mut self,
        conn: &Connection,
    ) -> Result<(Page, Option<Self>, Option<Vec<u64>>)> {
        self.verify_head(conn)?;
        let mut page = Page::new(Vec::new(), false);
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
                    return Ok((page, None, Some(self.pos_hashes)));
                }
                continue;
            }
            if remaining == 0 || page.json.len() >= 64 * 1024 || !page.blobs.is_empty() {
                return Ok((page, Some(self), None));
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
    pub slot_hashes: Mutex<Vec<u64>>,
}

impl RequestBodyStats {
    pub const UNSET_MS: u64 = u64::MAX;

    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            request_bytes: AtomicU64::new(0),
            request_media_bytes: AtomicU64::new(0),
            body_done_ms: AtomicU64::new(Self::UNSET_MS),
            streamed: std::sync::atomic::AtomicBool::new(false),
            slot_hashes: Mutex::new(Vec::new()),
        })
    }

    pub fn set_slot_hashes(&self, slots: Vec<u64>) {
        *self.slot_hashes.lock().unwrap() = slots;
    }

    pub fn take_slot_hashes(&self) -> Vec<u64> {
        std::mem::take(&mut *self.slot_hashes.lock().unwrap())
    }
}

pub(crate) struct WireRequest {
    pub sid: SessionId,
    pub end: i64,
    pub head: Option<ContextNodeId>,
    pub prefix: Vec<u8>,
    pub protocol: Protocol,
    pub provider_id: ProviderId,
    pub model_key: String,
    pub cache_ttl: Option<String>,
    pub prev_cache_end: Option<i64>,
    pub origin: Instant,
    pub stats: Arc<RequestBodyStats>,
}

pub(crate) struct BuiltBody {
    pub body: reqwest::Body,
    pub reusable: Option<Bytes>,
}

pub(crate) async fn messages_input(db: Db, mut req: WireRequest) -> Result<BuiltBody> {
    let prefix_hash = fnv1a_bytes(&req.prefix);
    if req.end == 0 {
        req.prefix.extend_from_slice(b"]}");
        let bytes = Bytes::from(req.prefix);
        req.stats
            .request_bytes
            .store(bytes.len() as u64, Ordering::Relaxed);
        req.stats
            .body_done_ms
            .store(req.origin.elapsed().as_millis() as u64, Ordering::Relaxed);
        req.stats.set_slot_hashes(vec![prefix_hash]);
        return Ok(BuiltBody {
            body: bytes.clone().into(),
            reusable: Some(bytes),
        });
    }
    let prev_cache_end = req.prev_cache_end.filter(|&p| p > 0 && p < req.end);
    let memo_key = MemoKey {
        sid: req.sid,
        protocol: req.protocol,
        provider_id: req.provider_id,
        model_key: req.model_key.clone(),
    };
    let candidate = {
        let mut cache = wire_memo().lock().unwrap();
        cache.get(&memo_key).filter(|m| {
            m.end <= req.end
                && (!matches!(req.protocol, Protocol::AnthropicMessages)
                    || prev_cache_end.is_none_or(|p| p >= m.end))
        })
    };
    let end_usize = usize::try_from(req.end).unwrap_or(0);
    let history = History {
        sid: req.sid,
        end: req.end,
        head: req.head,
        after: 0,
        pass: Pass::Items,
        protocol: req.protocol,
        provider_id: req.provider_id,
        model_key: req.model_key,
        cache_ttl: req.cache_ttl.clone(),
        prev_cache_end,
        messages: Messages::new(req.protocol),
        pos_hashes: vec![FNV_OFFSET; end_usize],
    };
    let outcome = db
        .call(move |s| history.read_collect(&s.conn, candidate))
        .await?;
    let anthropic = matches!(req.protocol, Protocol::AnthropicMessages);
    let suffix = mark_cache_suffix(req.cache_ttl.as_deref());
    let stats = req.stats;
    let origin = req.origin;
    match outcome {
        CollectOutcome::Complete {
            base,
            delta_json,
            delta_marks,
            mut messages,
            pos_hashes,
        } => {
            let exact_memo_end = base.as_ref().is_some_and(|m| m.end == req.end);
            let can_mark_end = if exact_memo_end {
                base.as_ref().is_some_and(|m| m.can_mark_end)
            } else {
                anthropic
                    && !delta_json.is_empty()
                    && delta_marks.last() == Some(&(delta_json.len() - 1))
            };

            let base_len = base.as_ref().map_or(0, |m| m.bytes.len());
            if let Some(head) = req.head
                && !exact_memo_end
                && base_len + delta_json.len() <= MAX_MEMO_SESSION_BYTES
            {
                let mut memo_bytes = Vec::with_capacity(base_len + delta_json.len());
                if let Some(m) = &base {
                    memo_bytes.extend_from_slice(&m.bytes);
                }
                memo_bytes.extend_from_slice(&delta_json);
                let entry = Arc::new(MemoEntry {
                    head,
                    end: req.end,
                    bytes: memo_bytes,
                    can_mark_end,
                    messages: messages.clone(),
                    pos_hashes: pos_hashes.clone(),
                });
                wire_memo().lock().unwrap().put(memo_key, entry);
            }

            let mut wire = req.prefix;
            wire.reserve(base_len + delta_json.len() + delta_marks.len() * suffix.len() + 64);
            if let Some(m) = &base {
                wire.extend_from_slice(&m.bytes);
                if anthropic
                    && m.can_mark_end
                    && (prev_cache_end == Some(m.end) || m.end == req.end)
                {
                    wire.pop();
                    wire.extend_from_slice(suffix);
                }
            }
            let mut empty_blobs = Vec::new();
            splice_cache_marks(&mut wire, &delta_json, &delta_marks, suffix, &mut empty_blobs, 0);
            let mut tail = Page::new(wire, false);
            messages.close(&mut tail);
            tail.json.extend_from_slice(b"]}");

            let bytes = Bytes::from(tail.json);
            stats
                .request_bytes
                .store(bytes.len() as u64, Ordering::Relaxed);
            stats
                .body_done_ms
                .store(origin.elapsed().as_millis() as u64, Ordering::Relaxed);
            let mut slots = Vec::with_capacity(1 + pos_hashes.len());
            slots.push(prefix_hash);
            slots.extend_from_slice(&pos_hashes);
            stats.set_slot_hashes(slots);
            Ok(BuiltBody {
                body: bytes.clone().into(),
                reusable: Some(bytes),
            })
        }
        CollectOutcome::Stream {
            base,
            delta_page,
            next,
        } => {
            let mut out = req.prefix;
            if let Some(m) = &base {
                out.extend_from_slice(&m.bytes);
                if anthropic && m.can_mark_end && prev_cache_end == Some(m.end) {
                    out.pop();
                    out.extend_from_slice(suffix);
                }
            }
            let front_len = out.len();
            let mut blobs = delta_page.blobs;
            splice_cache_marks(
                &mut out,
                &delta_page.json,
                &delta_page.cache_marks,
                suffix,
                &mut blobs,
                front_len,
            );
            let mut page = Page {
                json: out,
                blobs,
                defer_cache_marks: false,
                cache_marks: Vec::new(),
                last_mark_suffix_len: 0,
            };
            let mut next = Some(*next);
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
                    let (next_page, rest, final_hashes) =
                        db.call(move |s| history.read_stream_page(&s.conn)).await?;
                    page = next_page;
                    next = rest;
                    if let Some(pos_hashes) = final_hashes {
                        let mut slots = Vec::with_capacity(1 + pos_hashes.len());
                        slots.push(prefix_hash);
                        slots.extend_from_slice(&pos_hashes);
                        stats.set_slot_hashes(slots);
                    }
                }
                stats
                    .body_done_ms
                    .store(origin.elapsed().as_millis() as u64, Ordering::Relaxed);
            };
            Ok(BuiltBody {
                body: reqwest::Body::wrap_stream(stream.map(|r: Result<Bytes>| r)),
                reusable: None,
            })
        }
    }
}
