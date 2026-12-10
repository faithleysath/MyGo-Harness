use axum::body::Bytes;
use futures_util::StreamExt;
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
    messages::{
        Messages, checkpoint_text, event_label, external_event_label, mark_cache_suffix,
        wire_call_id,
    },
    parts::parts,
};
use crate::{
    Error, Result,
    id::{AttachmentId, BranchId, CallId, CommitId, ProviderId},
    model::Protocol,
    store::Db,
};

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

const MAX_MEMO_BRANCHES: usize = 64;
const MAX_MEMO_TOTAL_BYTES: usize = 16 * 1024 * 1024;
const MAX_MEMO_BRANCH_BYTES: usize = 2 * 1024 * 1024;
const MAX_SLOT_BRANCHES: usize = 256;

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
    bid: BranchId,
    protocol: Protocol,
    provider_id: ProviderId,
    model_key: String,
    system_hash: [u8; 32],
    modalities_hash: [u8; 32],
}

// Completed pages are immutable. Only the short last page is filled on extension.
const SLOT_PAGE: usize = 256;
const TEXT_PAGE: usize = 8 * 1024;
// Permits follow the allocation, including after eviction while a slow upload or retry holds it.
type Permit = tokio::sync::SemaphorePermit<'static>;
static MEMO_BYTES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(MAX_MEMO_TOTAL_BYTES);

fn reserve(bytes: usize) -> Option<Permit> {
    if bytes > MAX_MEMO_TOTAL_BYTES {
        return None;
    }
    loop {
        if let Ok(permit) = MEMO_BYTES.try_acquire_many(bytes as u32) {
            return Some(permit);
        }
        if !wire_memo().lock().unwrap().evict_one() {
            return None;
        }
    }
}

#[derive(Default)]
struct SharedPage<T> {
    values: Box<[T]>,
    permit: Option<Permit>,
}
impl<T> SharedPage<T> {
    fn new(values: Box<[T]>, eligible: bool) -> Self {
        let bytes = std::mem::size_of_val(&*values) + size_of::<Self>() + 2 * size_of::<usize>();
        let permit = eligible.then(|| reserve(bytes)).flatten();
        Self { values, permit }
    }
    fn cached(&self) -> bool {
        self.values.is_empty() || self.permit.is_some()
    }
}
impl<T> std::ops::Deref for SharedPage<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.values
    }
}
impl AsRef<[u8]> for SharedPage<u8> {
    fn as_ref(&self) -> &[u8] {
        &self.values
    }
}

fn freeze(bytes: Vec<u8>) -> (Bytes, bool) {
    if bytes.is_empty() {
        return (Bytes::new(), true);
    }
    let page = SharedPage::new(bytes.into_boxed_slice(), true);
    let cached = page.cached();
    (Bytes::from_owner(page), cached)
}

type HashTable = SharedPage<Arc<SharedPage<u64>>>;
type HashPages = Arc<HashTable>;
fn extend_hashes(base: &HashPages, mut suffix: &[u64]) -> HashPages {
    if suffix.is_empty() {
        return base.clone();
    }
    let mut pages = base.to_vec();
    let eligible = base.cached() && suffix.len() <= MAX_MEMO_TOTAL_BYTES / size_of::<u64>();
    if let Some(last) = pages.last_mut()
        && last.len() < SLOT_PAGE
    {
        let take = suffix.len().min(SLOT_PAGE - last.len());
        let data = last.iter().chain(&suffix[..take]).copied().collect();
        *last = Arc::new(SharedPage::new(data, eligible));
        suffix = &suffix[take..];
    }
    pages.extend(
        suffix
            .chunks(SLOT_PAGE)
            .map(|chunk| Arc::new(SharedPage::new(chunk.into(), eligible))),
    );
    let eligible = eligible && pages.iter().all(|p| p.cached());
    Arc::new(SharedPage::new(pages.into_boxed_slice(), eligible))
}

#[derive(Clone, Default)]
pub(crate) struct SlotHashes {
    prefix: Option<u64>,
    pages: HashPages,
    // The head at memo.end was verified in read_collect. A weak identity also covers
    // a partially filled hash page that was copied to append its new suffix.
    verified_base: std::sync::Weak<HashTable>,
}

impl SlotHashes {
    fn first_diff(&self, next: &Self) -> Option<(usize, &'static str)> {
        if self.prefix != next.prefix {
            return Some((0, "config_changed"));
        }
        if Arc::ptr_eq(&self.pages, &next.pages)
            || next.verified_base.as_ptr() == Arc::as_ptr(&self.pages)
        {
            return None;
        }
        let mut pos = 1;
        for (a, b) in self.pages.iter().zip(next.pages.iter()) {
            if !Arc::ptr_eq(a, b) {
                if let Some(i) = a.iter().zip(b.iter()).position(|(a, b)| a != b) {
                    return Some((pos + i, "item_changed"));
                }
                if b.len() < a.len() {
                    return Some((pos + b.len(), "context_shortened"));
                }
            }
            pos += b.len();
        }
        (next.pages.len() < self.pages.len()).then_some((pos, "context_shortened"))
    }
}

struct MemoEntry {
    head: CommitId,
    end: i64,
    chunks: Vec<Bytes>,
    len: usize,
    can_mark_end: bool,
    partial: bool,
    permit: Option<Permit>,
    messages: Messages,
    pos_hashes: HashPages,
}

impl MemoEntry {
    fn chunks_after(base: Option<&Self>, delta: Bytes) -> Vec<Bytes> {
        let mut chunks = base.map_or_else(Vec::new, |m| m.chunks.clone());
        if !delta.is_empty() {
            if let Some(tail) = chunks.last_mut()
                && tail.len() + delta.len() <= TEXT_PAGE
            {
                let mut joined = Vec::with_capacity(tail.len() + delta.len());
                joined.extend_from_slice(tail);
                joined.extend_from_slice(&delta);
                let (joined, cached) = freeze(joined);
                if cached {
                    *tail = joined;
                } else {
                    chunks.push(delta);
                }
            } else {
                chunks.push(delta);
            }
        }
        chunks
    }

    fn cache(mut self, key: MemoKey) {
        if !self.pos_hashes.cached() || self.chunks.len() > 2 * MAX_MEMO_BRANCH_BYTES / TEXT_PAGE {
            return;
        }
        let bytes = size_of::<Self>()
            + self.chunks.capacity() * size_of::<Bytes>()
            + size_of::<(MemoKey, u64, Arc<Self>)>()
            + key.model_key.capacity()
            + 2 * size_of::<usize>();
        let Some(permit) = reserve(bytes) else {
            return;
        };
        self.permit = Some(permit);
        let mut cache = wire_memo().lock().unwrap();
        cache.clock = cache.clock.wrapping_add(1);
        let clock = cache.clock;
        cache.entries.insert(key, (clock, Arc::new(self)));
        if cache.entries.len() > MAX_MEMO_BRANCHES {
            cache.evict_one();
        }
    }

    fn append_to(&self, wire: &mut Vec<Bytes>, mark: bool, suffix: &'static [u8]) {
        wire.extend(self.chunks.iter().cloned());
        if mark && self.can_mark_end {
            let last = wire.last_mut().unwrap();
            *last = last.slice(..last.len() - 1);
            wire.push(Bytes::from_static(suffix));
        }
    }
}

#[derive(Default)]
struct WireMemoCache {
    clock: u64,
    entries: HashMap<MemoKey, (u64, Arc<MemoEntry>)>,
    last: HashMap<BranchId, (u64, i64, SlotHashes, Permit)>,
}

impl WireMemoCache {
    fn get(&mut self, key: &MemoKey) -> Option<Arc<MemoEntry>> {
        let entry = self.entries.get_mut(key)?;
        self.clock = self.clock.wrapping_add(1);
        entry.0 = self.clock;
        Some(Arc::clone(&entry.1))
    }

    fn evict_one(&mut self) -> bool {
        let memo = self.entries.iter().min_by_key(|(_, (ts, _))| ts);
        let last = self.last.iter().min_by_key(|(_, (ts, ..))| ts);
        if let Some((bid, (ts, ..))) = last
            && (self.last.len() > MAX_SLOT_BRANCHES
                || (self.entries.len() <= MAX_MEMO_BRANCHES
                    && memo.is_none_or(|(_, (m, _))| ts < m)))
        {
            let bid = *bid;
            self.last.remove(&bid);
        } else if let Some((key, _)) = memo {
            let key = key.clone();
            self.entries.remove(&key);
        } else {
            return false;
        }
        true
    }
}

fn wire_memo() -> &'static Mutex<WireMemoCache> {
    static CACHE: OnceLock<Mutex<WireMemoCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(WireMemoCache::default()))
}

pub(crate) fn record_cache_diff(
    bid: BranchId,
    started_at: i64,
    finished_at: i64,
    slots: &SlotHashes,
) -> Option<Value> {
    slots.prefix?;
    let permit = slots
        .pages
        .cached()
        .then(|| reserve(size_of::<(BranchId, u64, i64, SlotHashes, Permit)>()))
        .flatten();
    let prev = {
        let mut cache = wire_memo().lock().unwrap();
        cache.clock = cache.clock.wrapping_add(1);
        let clock = cache.clock;
        let prev = cache.last.remove(&bid);
        if let Some(permit) = permit {
            cache
                .last
                .insert(bid, (clock, finished_at, slots.clone(), permit));
            if cache.last.len() > MAX_SLOT_BRANCHES {
                cache.evict_one();
            }
        }
        prev
    };
    let (_, previous_end, previous, _) = prev?;
    let idle_ms = (started_at - previous_end).max(0);
    Some(match previous.first_diff(slots) {
        Some((pos, reason)) => json!({"reason": reason, "first_diff_pos": pos, "idle_ms": idle_ms}),
        None => json!({"reason": "prefix_unchanged", "idle_ms": idle_ms}),
    })
}

pub(crate) fn reasoning_replayable(
    target: Protocol,
    provider_id: ProviderId,
    model_key: &str,
    payload: &Value,
) -> bool {
    let source_proto = payload.get("protocol").and_then(Value::as_str);
    let proto_ok = match target {
        Protocol::OpenaiResponses => {
            !matches!(source_proto, Some("openai-chat" | "anthropic-messages"))
        }
        Protocol::OpenaiChat => source_proto == Some("openai-chat"),
        Protocol::AnthropicMessages => source_proto == Some("anthropic-messages"),
    };
    if !proto_ok {
        return false;
    }
    // Cryptographic thinking signatures (Anthropic) and encrypted reasoning (Responses)
    // are scoped to the issuing provider and model; skip them after a same-protocol switch.
    if matches!(
        target,
        Protocol::AnthropicMessages | Protocol::OpenaiResponses
    ) {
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
#[derive(Default)]
struct AttachmentLookups {
    changes: u64,
    entries: HashMap<AttachmentId, AttachmentBlob>,
}

pub(super) struct Page {
    attachments: AttachmentLookups,
    pub(super) json: Vec<u8>,
    pub(super) blobs: Vec<(usize, AttachmentBlob)>,
    pub(super) degraded_missing_blob: bool,
    pub(super) defer_cache_marks: bool,
    pub(super) cache_marks: Vec<usize>,
    pub(super) last_mark_suffix_len: usize,
}

impl Page {
    fn new(json: Vec<u8>, defer_cache_marks: bool) -> Self {
        Self {
            json,
            attachments: AttachmentLookups::default(),
            blobs: Vec::new(),
            degraded_missing_blob: false,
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
    pub(super) fn attachment(
        &mut self,
        conn: &Connection,
        id: AttachmentId,
    ) -> Result<AttachmentBlob> {
        let cache = &mut self.attachments;
        let changes = conn.total_changes();
        if cache.changes != changes {
            cache.entries.clear();
            cache.changes = changes;
        }
        if let Some(blob) = cache.entries.get(&id) {
            return Ok(blob.clone());
        }
        let blob = AttachmentBlob::lookup(conn, id)?;
        if cache.entries.len() < 64 {
            cache.entries.insert(id, blob.clone());
        }
        Ok(blob)
    }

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
        modalities: &Value,
        kind: &str,
        mut payload: Value,
    ) -> Result<()> {
        if kind == "context_snapshot" {
            let parts = payload["content"]
                .as_array()
                .ok_or_else(|| Error::bad("missing context_snapshot content"))?;
            self.json.extend_from_slice(br#"{"content":["#);
            for (i, part) in parts.iter().enumerate() {
                if i > 0 {
                    self.json.push(b',');
                }
                self.part(conn, Protocol::OpenaiResponses, modalities, part)
                    .map_err(|e| at_part(i, e))?;
            }
            self.json.extend_from_slice(br#"],"role":"user"}"#);
            return Ok(());
        }
        if kind == "checkpoint" {
            let text = checkpoint_text(&payload)?;
            self.json
                .extend_from_slice(br#"{"content":[{"type":"input_text","text":"#);
            self.value(&text)?;
            self.json.extend_from_slice(br#"}],"role":"user"}"#);
            return Ok(());
        }
        if kind == "codemode_event" || kind == "external_event" {
            let label = if kind == "codemode_event" {
                event_label(&payload)?
            } else {
                external_event_label(&payload)?
            };
            let parts = payload["content"]
                .as_array()
                .ok_or_else(|| Error::internal("missing event content"))?;
            // Value's object order is content, role. Preserve the injected text block's validation.
            self.json
                .extend_from_slice(br#"{"content":[{"type":"input_text","text":"#);
            self.value(&label)?;
            self.json.push(b'}');
            for (i, part) in parts.iter().enumerate() {
                self.json.push(b',');
                self.part(conn, Protocol::OpenaiResponses, modalities, part)
                    .map_err(|e| at_part(i + 1, e))?;
            }
            self.json.extend_from_slice(br#"],"role":"user"}"#);
            return Ok(());
        }
        let tool = kind == "function_call_output";
        if tool && let Some(raw_cid) = payload.get("call_id").and_then(Value::as_str) {
            let norm = wire_call_id(Protocol::OpenaiResponses, raw_cid);
            if matches!(norm, std::borrow::Cow::Owned(_)) {
                payload["call_id"] = Value::String(norm.into_owned());
            }
        }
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
                        Some("text" | "image" | "audio" | "video" | "file")
                    )
                {
                    self.value(part)?;
                } else {
                    self.part(conn, Protocol::OpenaiResponses, modalities, part)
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
        modalities: &Value,
        kind: &str,
        row: &Row<'_>,
        provider_id: ProviderId,
        model_key: &str,
    ) -> Result<()> {
        if matches!(
            kind,
            "user_message"
                | "function_call_output"
                | "codemode_event"
                | "external_event"
                | "context_snapshot"
                | "checkpoint"
        ) {
            self.json.push(b','); // the Responses prefix already contains the developer message
            return self.responses_message(conn, modalities, kind, row.get(2)?);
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
            if kind == "function_call"
                && let Some(raw_cid) = obj.get("call_id").and_then(Value::as_str)
            {
                let norm = wire_call_id(Protocol::OpenaiResponses, raw_cid);
                if matches!(norm, std::borrow::Cow::Owned(_)) {
                    obj.insert("call_id".into(), Value::String(norm.into_owned()));
                }
            }
        }
        self.json.push(b',');
        self.value(&payload)
    }
}

// Both Messages APIs require all sibling calls in one assistant message, followed by all
// results. publish_tools strictly emits [calls..., results...].
enum Pass {
    Items,
    Calls {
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

// Scratch for one SQLite cursor. Dropping it at a page boundary leaves Pass::Calls
// ready to replay the group, including any interleaved siblings or media.
#[derive(Default)]
enum Lookahead {
    #[default]
    Empty,
    Call(String),
    Output(Value),
}

impl Lookahead {
    fn output(self, row: &Row<'_>, available: usize) -> Self {
        let Self::Call(id) = self else {
            return Self::Empty;
        };
        let Some(raw) = row.get_ref(2).ok().and_then(|r| r.as_bytes().ok()) else {
            return Self::Empty;
        };
        // JSON escaping costs at most six bytes per input byte. Leave room for
        // message delimiters and the per-block text wrapper before advancing.
        if raw.len() <= 64 * 1024
            && raw.len() * 6 + 256 < available
            && let Ok(payload) = row.get::<_, Value>(2)
            && payload["call_id"].as_str() == Some(&id)
            && let Ok(blocks) = parts(&payload["output"])
            && raw.len() * 6 + blocks.len() * 64 + 256 < available
            && blocks.iter().all(|p| super::parts::text(p).is_some())
        {
            return Self::Output(payload);
        }
        Self::Empty
    }
}

struct History {
    bid: BranchId,
    end: i64,
    head: Option<CommitId>,
    after: i64,
    pass: Pass,
    protocol: Protocol,
    provider_id: ProviderId,
    model_key: String,
    modalities: Value,
    cache_ttl: Option<String>,
    prev_cache_end: Option<i64>,
    ephemeral_tail: Option<Vec<Value>>,
    messages: Messages,
    pos_hashes: Vec<u64>,
    base_hashes: HashPages,
    attachments: AttachmentLookups,
}

fn extract_ephemeral_text(v: &Value) -> Option<String> {
    if let Some(s) = v.as_str() {
        let trimmed = s.trim();
        return (!trimmed.is_empty()).then(|| trimmed.to_owned());
    }
    if let Some(obj) = v.as_object() {
        if let Some(s) = obj.get("text").and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
        if let Some(c) = obj.get("content") {
            if let Some(s) = c.as_str() {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_owned());
                }
            } else if let Some(arr) = c.as_array() {
                let joined: Vec<&str> = arr
                    .iter()
                    .filter_map(|p| p.get("text").and_then(Value::as_str))
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .collect();
                if !joined.is_empty() {
                    return Some(joined.join("\n"));
                }
            }
        }
    }
    None
}

fn append_ephemeral_tail(
    protocol: Protocol,
    messages: &mut Messages,
    page: &mut Page,
    tail: Option<&[Value]>,
) -> Result<()> {
    let Some(items) = tail else {
        return Ok(());
    };
    for item in items {
        let Some(text) = extract_ephemeral_text(item) else {
            continue;
        };
        if matches!(protocol, Protocol::OpenaiResponses) {
            page.json
                .extend_from_slice(br#",{"role":"user","content":[{"type":"input_text","text":"#);
            page.value(&text)?;
            page.json.extend_from_slice(br#"}]}"#);
        } else {
            messages.append_ephemeral_text(page, &text)?;
        }
    }
    Ok(())
}

enum CollectOutcome {
    Complete {
        base: Option<Arc<MemoEntry>>,
        delta_json: Vec<u8>,
        delta_marks: Vec<usize>,
        messages: Messages,
        pos_hashes: HashPages,
    },
    Stream {
        base: Option<Arc<MemoEntry>>,
        delta_page: Page,
        next: Box<History>,
        checkpoint: Option<MemoEntry>,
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
    fn row(
        &mut self,
        page: &mut Page,
        conn: &Connection,
        row: &Row<'_>,
        peek: &mut Lookahead,
        batch_end: i64,
        byte_limit: usize,
    ) -> Result<bool> {
        let pos: i64 = row.get(0)?;
        if pos != self.after + 1 {
            return Err(Error::conflict("missing row in saved history"));
        }
        let kind = row
            .get_ref(1)?
            .as_str()
            .map_err(|e| Error::internal(e.to_string()))?;
        if let Lookahead::Output(payload) = peek
            && matches!(self.pass, Pass::Calls { outstanding: 0, .. })
            && kind != "function_call_output"
        {
            let start = page.json.len();
            page.last_mark_suffix_len = 0;
            let mark = self.protocol == Protocol::AnthropicMessages
                && self.prev_cache_end == Some(self.after);
            self.messages.result(
                page,
                conn,
                &self.modalities,
                payload,
                false,
                mark,
                self.cache_ttl.as_deref(),
            )?;
            self.hash_row(page, self.after, start, page.blobs.len());
            self.pass = Pass::Items;
            *peek = Lookahead::Empty;
            // Start the next pair on a fresh collected page when its witness would be outside this one.
            if page.defer_cache_marks
                && kind == "function_call"
                && pos >= batch_end - 1
                && pos < self.end
            {
                return Ok(false);
            }
        }
        let start_len = page.json.len();
        let start_blobs = page.blobs.len();
        page.last_mark_suffix_len = 0;
        if matches!(self.protocol, Protocol::OpenaiResponses) {
            page.responses(
                conn,
                &self.modalities,
                kind,
                row,
                self.provider_id,
                &self.model_key,
            )?;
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
                            first_result: None,
                            outstanding: 1,
                        };
                    } else if kind == "function_call_output" {
                        return Err(Error::bad(
                            "tool result has no preceding tool call in model history",
                        ));
                    }
                    let mark_cache = kind != "function_call" && is_cache_pos(pos);
                    let mut payload = row.get::<_, Value>(2)?;
                    self.messages.item(
                        page,
                        conn,
                        &self.modalities,
                        kind,
                        &payload,
                        call,
                        mark_cache,
                        cache_ttl,
                        self.provider_id,
                        &self.model_key,
                    )?;
                    if kind == "function_call"
                        && pos < batch_end - 1
                        && let Some(Value::String(id)) = payload.get_mut("call_id").map(Value::take)
                        && id.len() <= 64 * 1024
                    {
                        *peek = Lookahead::Call(id);
                    }
                }
                Pass::Calls {
                    first_result,
                    outstanding,
                } => {
                    let previous = std::mem::take(peek);
                    if kind == "function_call_output" {
                        *peek = previous.output(row, byte_limit.saturating_sub(start_len));
                        first_result.get_or_insert(pos);
                        *outstanding -= 1;
                    } else if kind == "function_call" && first_result.is_none() {
                        *outstanding += 1;
                        self.messages.item(
                            page,
                            conn,
                            &self.modalities,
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
                            &self.modalities,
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
                        self.messages.result(
                            page,
                            conn,
                            &self.modalities,
                            &row.get(2)?,
                            true,
                            false,
                            cache_ttl,
                        )?;
                    }
                }
            }
        }
        self.hash_row(page, pos, start_len, start_blobs);
        self.after = pos;
        Ok(true)
    }

    fn hash_row(&mut self, page: &Page, pos: i64, start_len: usize, start_blobs: usize) {
        if let Some(slot) = usize::try_from(pos - 1 - (self.end - self.pos_hashes.len() as i64))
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
    }

    fn verify_head(&self, conn: &Connection) -> Result<()> {
        let cur: Option<CommitId> = conn
            .prepare_cached(
                "SELECT commit_id FROM branch_context WHERE branch_id=?1 AND position=?2",
            )?
            .query_row((self.bid, self.end), |r| r.get(0))
            .optional()?;
        if cur != self.head {
            return Err(Error::conflict(
                "branch changed while streaming model input",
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
            let at_memo: Option<CommitId> = conn
                .prepare_cached(
                    "SELECT commit_id FROM branch_context WHERE branch_id=?1 AND position=?2",
                )?
                .query_row((self.bid, memo.end), |r| r.get(0))
                .optional()?;
            if at_memo == Some(memo.head) {
                self.after = memo.end;
                self.messages = memo.messages.clone();
                self.base_hashes = memo.pos_hashes.clone();
                Some(memo)
            } else {
                None
            }
        } else {
            None
        };
        self.pos_hashes = vec![FNV_OFFSET; (self.end - self.after) as usize];
        let base_len = base.as_ref().map_or(0, |m| m.len);
        let base_end = self.after;
        let mut safe = None;
        let mut page = Page::new(Vec::new(), true);
        let mut stmt = conn.prepare_cached(
            "SELECT c.position,
                    CASE c.kind WHEN 'message_item' THEN i.kind ELSE c.kind END,
                    CASE c.kind WHEN 'message_item' THEN i.payload ELSE n.payload END,
                    i.llm_call_id
             FROM branch_context c
             LEFT JOIN items i ON i.id=c.item_id
             LEFT JOIN commits n ON n.id=c.commit_id
             WHERE c.branch_id=? AND c.position>? AND c.position<=? ORDER BY c.position LIMIT (?+0)",
        )?;
        loop {
            if !page.blobs.is_empty()
                || page.degraded_missing_blob
                || base_len + page.json.len() >= MAX_MEMO_BRANCH_BYTES
            {
                // Publish only a complete, media-free Items boundary, never the middle of a tool turn.
                let checkpoint = if let Some((end, bytes, messages)) = safe {
                    let head = conn
                        .prepare_cached(
                            "SELECT commit_id FROM branch_context WHERE branch_id=? AND position=?",
                        )?
                        .query_row((self.bid, end), |r| r.get(0))?;
                    let (delta, cached) = freeze(page.json[..bytes].to_vec());
                    cached.then(|| MemoEntry {
                        head,
                        end,
                        len: base_len + bytes,
                        chunks: MemoEntry::chunks_after(base.as_deref(), delta),
                        messages,
                        pos_hashes: extend_hashes(
                            &self.base_hashes,
                            &self.pos_hashes[..(end - base_end) as usize],
                        ),
                        partial: true,
                        can_mark_end: false,
                        permit: None,
                    })
                } else {
                    None
                };
                self.attachments = std::mem::take(&mut page.attachments);
                return Ok(CollectOutcome::Stream {
                    checkpoint,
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
                        pos_hashes: extend_hashes(&self.base_hashes, &self.pos_hashes),
                    });
                }
                continue;
            }
            let batch_end = self.after.saturating_add(256);
            let mut peek = Lookahead::Empty;
            let mut rows = stmt.query((self.bid, self.after, self.limit(), 256i64))?;
            let mut row = rows
                .next()?
                .ok_or_else(|| Error::internal("missing row in saved history"))?;
            loop {
                if !self.row(
                    &mut page,
                    conn,
                    row,
                    &mut peek,
                    batch_end,
                    MAX_MEMO_BRANCH_BYTES - base_len,
                )? || !page.blobs.is_empty()
                    || page.degraded_missing_blob
                    || base_len + page.json.len() >= MAX_MEMO_BRANCH_BYTES
                {
                    break;
                }
                if matches!(self.pass, Pass::Items) && self.after > base_end {
                    safe = Some((self.after, page.json.len(), self.messages.clone()));
                }
                let Some(next) = rows.next()? else { break };
                row = next;
            }
        }
    }

    fn read_stream_page(
        mut self,
        conn: &Connection,
    ) -> Result<(Page, Option<Self>, Option<HashPages>)> {
        self.verify_head(conn)?;
        let mut page = Page::new(Vec::new(), false);
        page.attachments = std::mem::take(&mut self.attachments);
        let mut remaining = 256;
        let mut stmt = conn.prepare_cached(
            "SELECT c.position,
                    CASE c.kind WHEN 'message_item' THEN i.kind ELSE c.kind END,
                    CASE c.kind WHEN 'message_item' THEN i.payload ELSE n.payload END,
                    i.llm_call_id
             FROM branch_context c
             LEFT JOIN items i ON i.id=c.item_id
             LEFT JOIN commits n ON n.id=c.commit_id
             WHERE c.branch_id=? AND c.position>? AND c.position<=? ORDER BY c.position LIMIT (?+0)",
        )?;
        loop {
            if self.after == self.limit() {
                if self.finish_pass()? {
                    append_ephemeral_tail(
                        self.protocol,
                        &mut self.messages,
                        &mut page,
                        self.ephemeral_tail.as_deref(),
                    )?;
                    self.messages.close(&mut page);
                    page.json.extend_from_slice(b"]}");
                    return Ok((
                        page,
                        None,
                        Some(extend_hashes(&self.base_hashes, &self.pos_hashes)),
                    ));
                }
                continue;
            }
            if remaining == 0 || page.json.len() >= 64 * 1024 || !page.blobs.is_empty() {
                self.attachments = std::mem::take(&mut page.attachments);
                return Ok((page, Some(self), None));
            }
            let batch_end = self.after.saturating_add(remaining);
            let mut peek = Lookahead::Empty;
            let mut rows = stmt.query((self.bid, self.after, self.limit(), remaining))?;
            let mut row = rows
                .next()?
                .ok_or_else(|| Error::internal("missing row in saved history"))?;
            loop {
                remaining -= 1;
                if !self.row(&mut page, conn, row, &mut peek, batch_end, 64 * 1024)?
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
    pub slot_hashes: Mutex<SlotHashes>,
}

impl RequestBodyStats {
    pub const UNSET_MS: u64 = u64::MAX;

    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            request_bytes: AtomicU64::new(0),
            request_media_bytes: AtomicU64::new(0),
            body_done_ms: AtomicU64::new(Self::UNSET_MS),
            streamed: std::sync::atomic::AtomicBool::new(false),
            slot_hashes: Mutex::default(),
        })
    }

    pub fn set_slot_hashes(&self, slots: SlotHashes) {
        *self.slot_hashes.lock().unwrap() = slots;
    }

    pub fn take_slot_hashes(&self) -> SlotHashes {
        std::mem::take(&mut *self.slot_hashes.lock().unwrap())
    }
}

pub(crate) struct WireRequest {
    pub bid: BranchId,
    pub end: i64,
    pub head: Option<CommitId>,
    pub system_hash: [u8; 32],
    pub modalities: Value,
    pub ephemeral_tail: Option<Vec<Value>>,
    pub prefix: Vec<u8>,
    pub protocol: Protocol,
    pub provider_id: ProviderId,
    pub model_key: String,
    pub cache_ttl: Option<String>,
    pub prev_cache_end: Option<i64>,
    pub origin: Instant,
    pub stats: Arc<RequestBodyStats>,
}

#[derive(Clone)]
pub(crate) struct ReplayBody {
    chunks: Arc<[Bytes]>,
    pub len: usize,
}

impl ReplayBody {
    pub fn body(&self) -> reqwest::Body {
        if let [only] = &*self.chunks {
            return only.clone().into();
        }
        let chunks = self.chunks.clone();
        reqwest::Body::wrap_stream(futures_util::stream::iter(
            (0..chunks.len()).map(move |i| Ok::<_, io::Error>(chunks[i].clone())),
        ))
    }
}

pub(crate) struct BuiltBody {
    pub body: reqwest::Body,
    pub reusable: Option<ReplayBody>,
}

pub(crate) async fn messages_input(db: Db, mut req: WireRequest) -> Result<BuiltBody> {
    let prefix_hash = fnv1a_bytes(&req.prefix);
    if req.end == 0 {
        if let Some(ref eph) = req.ephemeral_tail {
            let mut messages = Messages::new(req.protocol);
            let mut tail = Page::new(Vec::new(), false);
            append_ephemeral_tail(req.protocol, &mut messages, &mut tail, Some(eph))?;
            messages.close(&mut tail);
            req.prefix.extend_from_slice(&tail.json);
        }
        req.prefix.extend_from_slice(b"]}");
        let bytes = Bytes::from(req.prefix);
        req.stats
            .request_bytes
            .store(bytes.len() as u64, Ordering::Relaxed);
        req.stats
            .body_done_ms
            .store(req.origin.elapsed().as_millis() as u64, Ordering::Relaxed);
        req.stats.set_slot_hashes(SlotHashes {
            prefix: Some(prefix_hash),
            ..SlotHashes::default()
        });
        return Ok(BuiltBody {
            body: bytes.clone().into(),
            reusable: Some(ReplayBody {
                len: bytes.len(),
                chunks: Arc::from([bytes]),
            }),
        });
    }
    let prev_cache_end = req.prev_cache_end.filter(|&p| p > 0 && p < req.end);
    let modalities_hash = *blake3::hash(req.modalities.to_string().as_bytes()).as_bytes();
    let memo_key = MemoKey {
        bid: req.bid,
        protocol: req.protocol,
        provider_id: req.provider_id,
        model_key: req.model_key.clone(),
        system_hash: req.system_hash,
        modalities_hash,
    };
    let candidate = {
        let mut cache = wire_memo().lock().unwrap();
        cache.get(&memo_key).filter(|m| {
            m.end <= req.end
                && (!m.partial || (req.end > m.end && prev_cache_end != Some(m.end)))
                && (!matches!(req.protocol, Protocol::AnthropicMessages)
                    || prev_cache_end.is_none_or(|p| p >= m.end))
        })
    };
    let ephemeral_tail = req.ephemeral_tail.clone();
    let history = History {
        bid: req.bid,
        end: req.end,
        head: req.head,
        after: 0,
        pass: Pass::Items,
        protocol: req.protocol,
        provider_id: req.provider_id,
        model_key: req.model_key,
        modalities: req.modalities,
        cache_ttl: req.cache_ttl.clone(),
        prev_cache_end,
        ephemeral_tail: req.ephemeral_tail,
        messages: Messages::new(req.protocol),
        pos_hashes: Vec::new(),
        base_hashes: Arc::default(),
        attachments: AttachmentLookups::default(),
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

            let (delta, cacheable) = freeze(delta_json);
            if let Some(head) = req.head
                && !exact_memo_end
                && cacheable
            {
                let chunks = MemoEntry::chunks_after(base.as_deref(), delta.clone());
                let len = base.as_ref().map_or(0, |m| m.len) + delta.len();
                let entry = MemoEntry {
                    head,
                    end: req.end,
                    chunks,
                    len,
                    can_mark_end,
                    partial: false,
                    permit: None,
                    messages: messages.clone(),
                    pos_hashes: pos_hashes.clone(),
                };
                entry.cache(memo_key);
            }

            let mut wire = vec![Bytes::from(req.prefix)];
            if let Some(m) = &base {
                m.append_to(
                    &mut wire,
                    anthropic && (prev_cache_end == Some(m.end) || m.end == req.end),
                    suffix,
                );
            }
            let mut start = 0;
            for mark in delta_marks {
                if mark > start {
                    wire.push(delta.slice(start..mark));
                }
                wire.push(Bytes::from_static(suffix));
                start = mark + 1;
            }
            if start < delta.len() {
                wire.push(delta.slice(start..));
            }
            let mut tail = Page::new(Vec::new(), false);
            append_ephemeral_tail(
                req.protocol,
                &mut messages,
                &mut tail,
                ephemeral_tail.as_deref(),
            )?;
            messages.close(&mut tail);
            tail.json.extend_from_slice(b"]}");
            wire.push(tail.json.into());
            let replay = ReplayBody {
                len: wire.iter().map(Bytes::len).sum(),
                chunks: wire.into(),
            };
            stats
                .request_bytes
                .store(replay.len as u64, Ordering::Relaxed);
            stats
                .body_done_ms
                .store(origin.elapsed().as_millis() as u64, Ordering::Relaxed);
            stats.set_slot_hashes(SlotHashes {
                prefix: Some(prefix_hash),
                pages: pos_hashes,
                verified_base: base
                    .as_ref()
                    .map_or_else(Default::default, |m| Arc::downgrade(&m.pos_hashes)),
            });
            Ok(BuiltBody {
                body: replay.body(),
                reusable: Some(replay),
            })
        }
        CollectOutcome::Stream {
            base,
            delta_page,
            next,
            checkpoint,
        } => {
            if let Some(entry) = checkpoint {
                entry.cache(memo_key);
            }
            let mut front = vec![Bytes::from(req.prefix)];
            if let Some(m) = &base {
                m.append_to(
                    &mut front,
                    anthropic && prev_cache_end == Some(m.end),
                    suffix,
                );
            }
            let mut blobs = delta_page.blobs;
            let out = if delta_page.cache_marks.is_empty() {
                delta_page.json
            } else {
                let mut out = Vec::new();
                splice_cache_marks(
                    &mut out,
                    &delta_page.json,
                    &delta_page.cache_marks,
                    suffix,
                    &mut blobs,
                    0,
                );
                out
            };
            let page = Page {
                json: out,
                attachments: AttachmentLookups::default(),
                blobs,
                defer_cache_marks: false,
                cache_marks: Vec::new(),
                last_mark_suffix_len: 0,
                degraded_missing_blob: delta_page.degraded_missing_blob,
            };
            let verified_base = Arc::downgrade(&next.base_hashes);
            let next = Some(*next);
            stats.streamed.store(true, Ordering::Relaxed);
            type BlobStream =
                std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<Bytes>> + Send>>;
            struct WireStreamState {
                front: std::vec::IntoIter<Bytes>,
                json: Bytes,
                start: usize,
                blobs: std::vec::IntoIter<(usize, AttachmentBlob)>,
                active_blob: Option<BlobStream>,
                next: Option<History>,
                db: Db,
                stats: Arc<RequestBodyStats>,
                prefix_hash: u64,
                verified_base: std::sync::Weak<HashTable>,
                origin: Instant,
                done: bool,
            }
            let init = WireStreamState {
                front: front.into_iter(),
                json: Bytes::from(page.json),
                start: 0,
                blobs: page.blobs.into_iter(),
                active_blob: None,
                next,
                db,
                stats,
                prefix_hash,
                verified_base,
                origin,
                done: false,
            };
            let stream = futures_util::stream::unfold(init, |mut st| async move {
                loop {
                    if st.done {
                        return None;
                    }
                    if let Some(chunk) = st.front.next() {
                        if !chunk.is_empty() {
                            st.stats
                                .request_bytes
                                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                            return Some((Ok(chunk), st));
                        }
                        continue;
                    }
                    if let Some(blob_stream) = st.active_blob.as_mut() {
                        match blob_stream.next().await {
                            Some(Ok(encoded)) => {
                                let len = encoded.len() as u64;
                                st.stats.request_bytes.fetch_add(len, Ordering::Relaxed);
                                st.stats
                                    .request_media_bytes
                                    .fetch_add(len, Ordering::Relaxed);
                                return Some((Ok(encoded), st));
                            }
                            Some(Err(err)) => {
                                st.done = true;
                                return Some((Err(err), st));
                            }
                            None => {
                                st.active_blob = None;
                                continue;
                            }
                        }
                    }
                    if let Some((at, blob)) = st.blobs.next() {
                        let slice = st.json.split_to(at - st.start);
                        st.start = at;
                        st.active_blob = Some(Box::pin(blob.encoded_chunks(st.db.clone())));
                        if !slice.is_empty() {
                            st.stats
                                .request_bytes
                                .fetch_add(slice.len() as u64, Ordering::Relaxed);
                            return Some((Ok(slice), st));
                        }
                        continue;
                    }
                    if !st.json.is_empty() {
                        let tail = std::mem::take(&mut st.json);
                        st.stats
                            .request_bytes
                            .fetch_add(tail.len() as u64, Ordering::Relaxed);
                        return Some((Ok(tail), st));
                    }
                    let Some(history) = st.next.take() else {
                        st.stats
                            .body_done_ms
                            .store(st.origin.elapsed().as_millis() as u64, Ordering::Relaxed);
                        return None;
                    };
                    match st.db.call(move |s| history.read_stream_page(&s.conn)).await {
                        Ok((next_page, rest, final_hashes)) => {
                            st.json = Bytes::from(next_page.json);
                            st.start = 0;
                            st.blobs = next_page.blobs.into_iter();
                            st.next = rest;
                            if let Some(pos_hashes) = final_hashes {
                                st.stats.set_slot_hashes(SlotHashes {
                                    prefix: Some(st.prefix_hash),
                                    pages: pos_hashes,
                                    verified_base: st.verified_base.clone(),
                                });
                            }
                        }
                        Err(err) => {
                            st.done = true;
                            return Some((Err(err), st));
                        }
                    }
                }
            });
            Ok(BuiltBody {
                body: reqwest::Body::wrap_stream(stream),
                reusable: None,
            })
        }
    }
}
