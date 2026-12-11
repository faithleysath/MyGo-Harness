use super::{
    messages::{Messages, checkpoint_text, event_label, external_event_label, wire_call_id},
    parts::parts,
};
use crate::media::at_part;
use crate::principal::BlobOwnerKind;
use crate::{
    Error, Result,
    blobs::{self, ResolvedBlobRef},
    id::{PlanId, ProviderId},
    model::Protocol,
    model::input::{Settings, SourceRow},
    store::Db,
};
use axum::body::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

#[derive(Default)]
pub(crate) struct MediaInputs(BTreeMap<String, MediaInput>);

pub(crate) struct MediaInput {
    pub reference: ResolvedBlobRef,
    pub available: bool,
    pub vfs_path: Option<String>,
}

impl MediaInputs {
    fn key(part: &Value) -> String {
        part.get("source").unwrap_or(part).to_string()
    }
    pub fn resolve(&self, part: &Value) -> Result<&MediaInput> {
        self.0
            .get(&Self::key(part))
            .ok_or_else(|| Error::conflict("media source was not pinned"))
    }
    pub fn capture_part(&mut self, conn: &Connection, part: &Value) -> Result<()> {
        let key = Self::key(part);
        if self.0.contains_key(&key) {
            return Ok(());
        }
        if self.0.len() >= crate::model::input::MAX_MEDIA {
            return Err(Error::bad("too many media sources in model input"));
        }
        let reference = crate::media::resolve_replay_part(conn, part)?;
        let available = blobs::blob_present(conn, &reference.hash, Some(reference.byte_len))?;
        let vfs_path = part
            .get("vfs_path")
            .and_then(Value::as_str)
            .filter(|p| crate::vfs::stat(conn, p).ok().flatten().is_some())
            .map(str::to_owned);
        self.0.insert(
            key,
            MediaInput {
                reference,
                available,
                vfs_path,
            },
        );
        Ok(())
    }
    pub fn root(&self, media: &MediaRef) -> Result<&ResolvedBlobRef> {
        self.0
            .values()
            .map(|m| &m.reference)
            .find(|r| MediaRef::from(*r) == *media)
            .ok_or_else(|| Error::conflict("media source changed while freezing plan"))
    }
    pub fn fingerprint(&self) -> String {
        let mut hasher = blake3::Hasher::new();
        for (key, item) in &self.0 {
            let dep = serde_json::to_vec(&(key, &item.reference, item.available, &item.vfs_path))
                .expect("media metadata is serializable");
            hasher.update(&dep);
        }
        hasher.finalize().to_hex().to_string()
    }
}

pub(super) struct Page {
    pub(super) json: Vec<u8>,
    pub(super) blobs: Vec<(usize, ResolvedBlobRef)>,
    pub(super) degraded_missing_blob: bool,
    pub(super) defer_cache_marks: bool,
    pub(super) cache_marks: Vec<usize>,
    pub(super) last_mark_suffix_len: usize,
}
impl Page {
    fn new() -> Self {
        Self {
            json: Vec::new(),
            blobs: Vec::new(),
            degraded_missing_blob: false,
            defer_cache_marks: false,
            cache_marks: Vec::new(),
            last_mark_suffix_len: 0,
        }
    }
}
pub(crate) fn reasoning_replayable(
    target: Protocol,
    provider_id: ProviderId,
    model_key: &str,
    payload: &Value,
) -> bool {
    if payload.get("protocol").and_then(Value::as_str) != Some(target.as_str()) {
        return false;
    }
    target == Protocol::OpenaiChat
        || (payload.get("provider_id").and_then(Value::as_str) == Some(provider_id.as_str())
            && payload.get("model_key").and_then(Value::as_str) == Some(model_key))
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
        conn: &MediaInputs,
        modalities: &Value,
        kind: &str,
        payload: Value,
    ) -> Result<()> {
        let (label, content) = match kind {
            "checkpoint" => {
                return self.value(&json!({"role":"user","content":checkpoint_text(&payload)?}));
            }
            "tool_result" => {
                let id = payload["call_id"]
                    .as_str()
                    .ok_or_else(|| Error::bad("missing tool result call_id"))?;
                self.json
                    .extend_from_slice(br#"{"type":"function_call_output","call_id":"#);
                self.value(wire_call_id(Protocol::OpenaiResponses, id).as_ref())?;
                self.json.extend_from_slice(br#","output":"#);
                if payload["output"].is_string() {
                    self.value(&payload["output"])?;
                } else {
                    self.responses_parts(conn, modalities, &payload["output"], None)?;
                }
                self.json.push(b'}');
                return Ok(());
            }
            "codemode_event" => (Some(event_label(&payload)?), &payload["content"]),
            "external_event" => (Some(external_event_label(&payload)?), &payload["content"]),
            _ => (None, &payload["content"]),
        };
        self.json.extend_from_slice(br#"{"role":"user","content":"#);
        if label.is_none() && content.is_string() {
            self.value(content)?;
        } else {
            self.responses_parts(conn, modalities, content, label.as_deref())?;
        }
        self.json.push(b'}');
        Ok(())
    }
    fn responses_parts(
        &mut self,
        conn: &MediaInputs,
        modalities: &Value,
        content: &Value,
        label: Option<&str>,
    ) -> Result<()> {
        self.json.push(b'[');
        if let Some(label) = label {
            self.protocol_text_block(Protocol::OpenaiResponses, label)?;
        }
        for (i, part) in parts(content)?.iter().enumerate() {
            if i > 0 || label.is_some() {
                self.json.push(b',');
            }
            if let Some(s) = super::parts::text(part) {
                self.protocol_text_block(Protocol::OpenaiResponses, s)?;
            } else {
                self.part(conn, Protocol::OpenaiResponses, modalities, part)
                    .map_err(|e| at_part(i, e))?;
            }
        }
        self.json.push(b']');
        Ok(())
    }
    fn responses(
        &mut self,
        conn: &MediaInputs,
        modalities: &Value,
        kind: &str,
        mut payload: Value,
        provider_id: ProviderId,
        model_key: &str,
    ) -> Result<()> {
        if matches!(
            kind,
            "user"
                | "tool_result"
                | "codemode_event"
                | "external_event"
                | "context_delta"
                | "checkpoint"
        ) {
            self.json.push(b','); // the Responses prefix already contains the developer message
            return self.responses_message(conn, modalities, kind, payload);
        }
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
                obj.retain(|key, _| {
                    matches!(key.as_str(), "type" | "summary" | "encrypted_content")
                });
            }
            self.json.push(b',');
            return self.value(&payload);
        }
        if kind == "assistant" {
            self.json
                .extend_from_slice(br#",{"role":"assistant","content":"#);
            if matches!(source_proto, Some("openai-chat" | "anthropic-messages"))
                || payload.get("type").and_then(Value::as_str) != Some("message")
                || payload["content"].is_string()
            {
                self.json.push(b'"');
                self.join_text(parts(&payload["content"])?, br#"\n"#)?;
                self.json.push(b'"');
            } else {
                self.json.push(b'[');
                for (i, p) in parts(&payload["content"])?.iter().enumerate() {
                    if i > 0 {
                        self.json.push(b',');
                    }
                    let part = if let Some(s) = p["refusal"].as_str() {
                        json!({"type":"refusal","refusal":s})
                    } else {
                        json!({"type":"output_text","text":super::parts::text(p).ok_or_else(||Error::bad("invalid assistant content"))?})
                    };
                    self.value(&part)?;
                }
                self.json.push(b']');
            }
            self.json.push(b'}');
            return Ok(());
        }
        if kind != "tool_call" {
            return Err(Error::bad("unsupported Responses history item"));
        }
        let id = payload["call_id"]
            .as_str()
            .ok_or_else(|| Error::bad("missing tool call_id"))?;
        self.json.push(b',');
        self.value(&json!({"type":"function_call","call_id":wire_call_id(Protocol::OpenaiResponses,id),"name":payload["name"],"arguments":payload["arguments"]}))
    }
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

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct MediaRef {
    pub blob_hash: String,
    pub byte_len: i64,
    pub mime_type: String,
    pub filename: String,
}
impl From<&ResolvedBlobRef> for MediaRef {
    fn from(value: &ResolvedBlobRef) -> Self {
        Self {
            blob_hash: blobs::hex_encode(&value.hash),
            byte_len: value.byte_len,
            mime_type: value.mime_type.clone(),
            filename: value.filename.clone(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Insertion {
    pub offset: usize,
    pub media: usize,
}
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Segment {
    pub source: String,
    pub kind: String,
    pub origin: Option<String>,
    pub role: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub cache_breakpoint: bool,
    pub media_sources: Vec<usize>,
    pub insertions: Vec<Insertion>,
    pub wire: String,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Wire {
    pub segments: Vec<Segment>,
    pub media: Vec<MediaRef>,
    pub wire_bytes: usize,
}
impl Wire {
    pub(crate) fn validate(&self) -> Result<()> {
        let invalid = || Error::conflict("invalid frozen protocol segments");
        if self.segments.len() > crate::model::input::MAX_ROWS * 2 + 1024
            || self.media.len() > crate::model::input::MAX_MEDIA
        {
            return Err(invalid());
        }
        for m in &self.media {
            if m.blob_hash.len() != 64
                || blobs::hex_decode_32(&m.blob_hash).is_err()
                || m.byte_len < 0
                || m.byte_len as usize > blobs::MAX_BLOB_BYTES
                || m.filename.len() > 1024
                || m.mime_type.len() > 255
            {
                return Err(invalid());
            }
        }
        let mut total = 0usize;
        let mut literals = 0usize;
        let mut insertions = 0usize;
        for s in &self.segments {
            literals = literals.checked_add(s.wire.len()).ok_or_else(invalid)?;
            if literals > crate::model::input::MAX_INPUT_BYTES + 4096
                || s.media_sources.len() > crate::model::input::MAX_MEDIA
                || s.media_sources.iter().any(|&n| n >= self.media.len())
            {
                return Err(invalid());
            }
            total = total.checked_add(s.wire.len()).ok_or_else(invalid)?;
            insertions = insertions
                .checked_add(s.insertions.len())
                .ok_or_else(invalid)?;
            if insertions > 16_384 {
                return Err(invalid());
            }
            let mut previous = None;
            for x in &s.insertions {
                if x.offset > s.wire.len()
                    || !s.wire.is_char_boundary(x.offset)
                    || previous.is_some_and(|p| x.offset <= p)
                {
                    return Err(invalid());
                }
                let reference = self.media.get(x.media).ok_or_else(invalid)?;
                total = total
                    .checked_add(encoded_len(reference.byte_len))
                    .ok_or_else(invalid)?;
                previous = Some(x.offset);
            }
        }
        if total != self.wire_bytes || total > 512 * 1024 * 1024 {
            return Err(invalid());
        }
        Ok(())
    }
    fn media_index(&mut self, r: &ResolvedBlobRef) -> Result<usize> {
        let reference = MediaRef::from(r);
        if let Some(i) = self.media.iter().position(|m| *m == reference) {
            return Ok(i);
        }
        if self.media.len() >= crate::model::input::MAX_MEDIA {
            return Err(Error::bad("too many media references in model input"));
        }
        self.media.push(reference);
        Ok(self.media.len() - 1)
    }
    pub(crate) fn est_tokens(&self) -> usize {
        self.segments
            .iter()
            .map(|s| s.wire.len())
            .sum::<usize>()
            .div_ceil(4)
    }
    pub(crate) fn common_prefix(&self, other: &Self) -> Result<usize> {
        self.validate()?;
        other.validate()?;
        // A byte is only proven when its literal value or immutable media source matches.
        let mut n = 0;
        for (a, b) in self.segments.iter().zip(&other.segments) {
            let mut at = 0;
            let mut old = b.insertions.iter();
            for v in &a.insertions {
                let w = old.next();
                let to = v.offset.min(w.map_or(b.wire.len(), |w| w.offset));
                let same = a.wire.as_bytes()[at..to]
                    .iter()
                    .zip(&b.wire.as_bytes()[at..to])
                    .take_while(|(x, y)| x == y)
                    .count();
                n += same;
                if at + same != to
                    || w.is_none_or(|w| {
                        w.offset != v.offset || self.media[v.media] != other.media[w.media]
                    })
                {
                    return Ok(n);
                }
                n += encoded_len(self.media[v.media].byte_len);
                at = to;
            }
            let remaining = old.next();
            let b_end = remaining.map_or(b.wire.len(), |v| v.offset);
            let same = a.wire.as_bytes()[at..]
                .iter()
                .zip(&b.wire.as_bytes()[at..b_end])
                .take_while(|(x, y)| x == y)
                .count();
            n += same;
            if remaining.is_some() || at + same != a.wire.len() || at + same != b.wire.len() {
                break;
            }
        }
        Ok(n)
    }
    fn add(
        &mut self,
        row: &SourceRow,
        inputs: &MediaInputs,
        page: Page,
        mut reason: Option<&str>,
        mark: bool,
    ) -> Result<()> {
        let mut media_sources = Vec::new();
        for part in row.media_parts() {
            let item = inputs.resolve(part)?;
            let index = self.media_index(&item.reference)?;
            if !media_sources.contains(&index) {
                media_sources.push(index)
            }
            if !item.available {
                reason = Some("media bytes unavailable locally");
            }
        }
        let mut insertions = Vec::with_capacity(page.blobs.len());
        for (offset, r) in &page.blobs {
            let media = self.media_index(r)?;
            self.wire_bytes = self.wire_bytes.saturating_add(encoded_len(r.byte_len));
            insertions.push(Insertion {
                offset: *offset,
                media,
            });
        }
        if reason.is_none()
            && !media_sources.is_empty()
            && media_sources
                .iter()
                .any(|i| !insertions.iter().any(|v| v.media == *i))
        {
            reason = Some("media represented as text for this protocol or modality");
        }
        let status = if page.json.is_empty() {
            if row.kind == "dynamic" && reason.is_some() {
                "estimated"
            } else {
                "omitted"
            }
        } else if reason.is_some() {
            "degraded"
        } else {
            "included"
        };
        let wire = String::from_utf8(page.json)
            .map_err(|_| Error::internal("invalid protocol JSON encoding"))?;
        self.wire_bytes = self.wire_bytes.saturating_add(wire.len());
        let role = match row.kind.as_str() {
            "system" => "system",
            "tool_call" | "reasoning" | "assistant" => "assistant",
            "tool_result" => "tool",
            "framing" => "protocol",
            _ => "user",
        };
        self.segments.push(Segment {
            source: row.id.clone(),
            kind: row.kind.clone(),
            origin: row.origin.clone(),
            role: role.into(),
            status: status.into(),
            reason: reason.map(str::to_owned),
            cache_breakpoint: mark,
            media_sources,
            insertions,
            wire,
        });
        Ok(())
    }
}
fn encoded_len(n: i64) -> usize {
    (n.max(0) as usize).div_ceil(3) * 4
}

#[derive(Clone)]
struct Prefix {
    key: [u8; 32],
    wire: Wire,
    messages: Messages,
    bytes: usize,
}
static PREFIX_CACHE: std::sync::Mutex<std::collections::VecDeque<Arc<Prefix>>> =
    std::sync::Mutex::new(std::collections::VecDeque::new());
fn cache_prefix(key: [u8; 32], wire: &Wire, messages: &Messages) {
    let bytes = wire
        .segments
        .iter()
        .map(|s| {
            s.wire.len()
                + s.source.len()
                + s.media_sources.len() * 8
                + s.insertions.len() * 16
                + 384
        })
        .sum::<usize>()
        + wire
            .media
            .iter()
            .map(|r| r.filename.len() + r.mime_type.len() + 192)
            .sum::<usize>();
    if bytes > 1024 * 1024 {
        return;
    }
    let entry = Arc::new(Prefix {
        key,
        wire: wire.clone(),
        messages: messages.clone(),
        bytes,
    });
    let mut cache = PREFIX_CACHE.lock().unwrap();
    cache.retain(|v| v.key != key);
    let mut total = cache.iter().map(|v| v.bytes).sum::<usize>();
    while cache.len() >= 32 || total + bytes > 4 * 1024 * 1024 {
        if let Some(old) = cache.pop_front() {
            total -= old.bytes;
        } else {
            break;
        }
    }
    cache.push_back(entry);
}

#[allow(
    clippy::too_many_arguments,
    reason = "the encoder takes one pinned branch prefix, captured media and evaluated extension tail"
)]
pub(crate) fn compile(
    settings: &Settings,
    bid: crate::id::BranchId,
    rows: &[SourceRow],
    media: &MediaInputs,
    tail: Option<&[Value]>,
    estimated: bool,
    head: Option<crate::id::MessageId>,
    history_len: usize,
) -> Result<Wire> {
    let protocol = settings.protocol;
    let last = rows.iter().rposition(|r| r.send);
    let key = *blake3::hash(
        &serde_json::to_vec(&(
            bid,
            head,
            history_len,
            settings,
            media.fingerprint(),
            last.filter(|p| *p < history_len),
        ))
        .map_err(|e| Error::internal(e.to_string()))?,
    )
    .as_bytes();
    let cached = PREFIX_CACHE
        .lock()
        .unwrap()
        .iter()
        .find(|p| p.key == key)
        .cloned();
    let mut open = std::collections::HashSet::new();
    for row in rows.iter().filter(|r| r.send) {
        let name = row.payload["call_id"].as_str().unwrap_or("");
        match row.kind.as_str() {
            "tool_call" if name.is_empty() || open.len() >= 1024 || !open.insert(name) => {
                return Err(Error::conflict(
                    "invalid or duplicate tool call in model input",
                ));
            }
            "tool_result" if !open.remove(name) => {
                return Err(Error::conflict("tool result without its matching call"));
            }
            "tool_call" | "tool_result" | "assistant" | "reasoning" => (),
            _ if !open.is_empty() => {
                return Err(Error::conflict("incomplete tool group in model input"));
            }
            _ => (),
        }
    }
    if !open.is_empty() {
        return Err(Error::conflict("unanswered tool call in model input"));
    }
    let (mut wire, mut messages, start) = if let Some(hit) = cached {
        (hit.wire.clone(), hit.messages.clone(), history_len)
    } else {
        let mut wire = Wire::default();
        let mut page = Page::new();
        page.json = crate::model::request_prefix(bid, settings)?;
        wire.add(
            &SourceRow::label("system", "model_configuration"),
            media,
            page,
            None,
            protocol == Protocol::AnthropicMessages,
        )?;
        (wire, Messages::new(protocol), 0)
    };
    if protocol == Protocol::OpenaiResponses
        && let Some(first) = wire.segments.first_mut()
    {
        first.role = "developer".to_owned();
    }
    let mut encoded_text = wire.segments.iter().map(|s| s.wire.len()).sum::<usize>();
    let mut deferred = Vec::new();
    for (i, row) in rows.iter().enumerate().skip(start) {
        let mut page = Page::new();
        let mut reason = None;
        let mark = protocol == Protocol::AnthropicMessages
            && (Some(i) == last || Some((i + 1) as i64) == settings.prev_cache_end);
        let kind = if row.kind == "external_event" && row.payload.get("task_id").is_some() {
            "codemode_event"
        } else {
            row.kind.as_str()
        };
        if !row.send {
            reason = Some("source excluded from model input");
        } else if protocol == Protocol::OpenaiResponses {
            page.responses(
                media,
                &settings.modalities,
                kind,
                row.payload.clone(),
                settings.provider_id,
                &settings.model,
            )?;
        } else if kind == "tool_result" {
            if messages.result(
                &mut page,
                media,
                &settings.modalities,
                &row.payload,
                false,
                mark,
                settings.cache_ttl.as_deref(),
            )? {
                deferred.push(i);
            }
        } else {
            messages.item(
                &mut page,
                media,
                &settings.modalities,
                kind,
                &row.payload,
                row.run_id,
                mark,
                settings.cache_ttl.as_deref(),
                settings.provider_id,
                &settings.model,
            )?;
        }
        if reason.is_none() && kind == "reasoning" && page.json.is_empty() {
            reason = Some("reasoning cannot be replayed for this protocol, provider and model");
        }
        encoded_text += page.json.len();
        let actual_mark = page.last_mark_suffix_len > 0;
        wire.add(row, media, page, reason, actual_mark)?;
        if protocol == Protocol::AnthropicMessages
            && kind == "tool_result"
            && let Some(segment) = wire.segments.last_mut()
        {
            segment.role = "user".into();
        }
        if rows.get(i + 1).is_none_or(|r| r.kind != "tool_result") {
            for j in deferred.drain(..) {
                let src = &rows[j];
                let mut page = Page::new();
                messages.result(
                    &mut page,
                    media,
                    &settings.modalities,
                    &src.payload,
                    true,
                    false,
                    settings.cache_ttl.as_deref(),
                )?;
                encoded_text += page.json.len();
                wire.add(src, media, page, None, false)?;
                if let Some(segment) = wire.segments.last_mut() {
                    segment.role = "user".into();
                }
            }
        }
        if i + 1 == history_len && deferred.is_empty() {
            cache_prefix(key, &wire, &messages);
        }
        if encoded_text > crate::model::input::MAX_INPUT_BYTES {
            return Err(Error::bad(
                "compiled model text exceeds the plan byte budget",
            ));
        }
    }
    if estimated {
        wire.add(
            &SourceRow::label("dynamic", "transform_context"),
            media,
            Page::new(),
            Some("extension output evaluated when freezing"),
            false,
        )?;
    }
    for (i, v) in tail.unwrap_or_default().iter().enumerate() {
        let mut page = Page::new();
        if let Some(text) = extract_ephemeral_text(v) {
            if protocol == Protocol::OpenaiResponses {
                page.json.push(b',');
                page.value(&json!({"role":"user","content":[{"type":"input_text","text":text}]}))?;
            } else {
                messages.append_ephemeral_text(&mut page, &text)?;
            }
        }
        encoded_text += page.json.len();
        if encoded_text > crate::model::input::MAX_INPUT_BYTES {
            return Err(Error::bad("extension output exceeds the plan byte budget"));
        }
        wire.add(
            &SourceRow::label("dynamic", &format!("transform_context:{i}")),
            media,
            page,
            None,
            false,
        )?;
    }
    let mut page = Page::new();
    messages.close(&mut page);
    page.json.extend_from_slice(b"]}");
    wire.add(
        &SourceRow::label("framing", "request_end"),
        media,
        page,
        None,
        false,
    )?;
    Ok(wire)
}

pub(crate) struct RequestBodyStats {
    pub request_bytes: AtomicU64,
    pub request_media_bytes: AtomicU64,
    pub body_done_ms: AtomicU64,
    pub streamed: AtomicBool,
}
impl RequestBodyStats {
    pub const UNSET_MS: u64 = u64::MAX;
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            request_bytes: AtomicU64::new(0),
            request_media_bytes: AtomicU64::new(0),
            body_done_ms: AtomicU64::new(Self::UNSET_MS),
            streamed: AtomicBool::new(true),
        })
    }
}
struct Literal {
    wire: Arc<Wire>,
    idx: usize,
}
impl AsRef<[u8]> for Literal {
    fn as_ref(&self) -> &[u8] {
        self.wire.segments[self.idx].wire.as_bytes()
    }
}

pub(crate) fn replay(
    db: Db,
    pid: PlanId,
    wire: Arc<Wire>,
    stats: Arc<RequestBodyStats>,
) -> Result<reqwest::Body> {
    wire.validate()?;
    use futures_util::stream;
    let origin = Instant::now();
    enum Frame {
        Text(Bytes),
        Media(usize),
    }
    let mut frames = Vec::new();
    for (idx, s) in wire.segments.iter().enumerate() {
        let bytes = Bytes::from_owner(Literal {
            wire: wire.clone(),
            idx,
        });
        let mut at = 0;
        for insert in &s.insertions {
            if insert.offset > at {
                frames.push(Frame::Text(bytes.slice(at..insert.offset)));
            }
            frames.push(Frame::Media(insert.media));
            at = insert.offset;
        }
        if at < bytes.len() {
            frames.push(Frame::Text(bytes.slice(at..)));
        }
    }
    let done = stats.clone();
    let frame_stream = stream::iter(frames)
        .then(move |f| {
            let db = db.clone();
            let wire = wire.clone();
            let stats = stats.clone();
            async move {
                match f {
                    Frame::Text(text) => Ok::<_, Error>(futures_util::future::Either::Left(
                        stream::once(async move {
                            stats
                                .request_bytes
                                .fetch_add(text.len() as u64, Ordering::Relaxed);
                            Ok::<_, Error>(text)
                        }),
                    )),
                    Frame::Media(idx) => {
                        let blob = db
                            .call(move |s| {
                                let r = blobs::lookup_ref(
                                    &s.conn,
                                    BlobOwnerKind::Plan,
                                    pid.as_str(),
                                    &format!("media:{idx}"),
                                )?
                                .ok_or_else(|| Error::conflict("frozen plan media root missing"))?;
                                if MediaRef::from(&r) != wire.media[idx] {
                                    return Err(Error::conflict("frozen plan media root changed"));
                                }
                                crate::media::MediaBlob::from_resolved(&s.conn, r)
                            })
                            .await?;
                        Ok(futures_util::future::Either::Right(
                            blob.encoded_chunks(db).inspect_ok(move |b| {
                                stats
                                    .request_bytes
                                    .fetch_add(b.len() as u64, Ordering::Relaxed);
                                stats
                                    .request_media_bytes
                                    .fetch_add(b.len() as u64, Ordering::Relaxed);
                            }),
                        ))
                    }
                }
            }
        })
        .try_flatten();
    Ok(reqwest::Body::wrap_stream(frame_stream.chain(
        stream::once(async move {
            done.body_done_ms
                .store(origin.elapsed().as_millis() as u64, Ordering::Relaxed);
            Ok(Bytes::new())
        }),
    )))
}
