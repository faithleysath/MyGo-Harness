mod messages;
mod parts;
mod validation;
mod wire;
pub(crate) use wire::{
    BuiltBody, ReplayBody, RequestBodyStats, SlotHashes, WireRequest, messages_input,
    reasoning_replayable, record_cache_diff,
};

use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use futures_util::{Stream, StreamExt};
use rusqlite::{Connection, OptionalExtension, blob::ZeroBlob};
use serde_json::Value;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::Semaphore;

use crate::{Query, Json, 
    App, Error, Result,
    id::{AttachmentId, ModelId, SessionId},
    store::{Db, DbTx},
};

pub(crate) const MAX_ATTACHMENT_BYTES: usize = 50 * 1024 * 1024;

pub fn routes() -> Router<App> {
    Router::new()
        .route("/attachments", get(list_attachments).post(upload))
        .route("/attachments/{id}", get(download).delete(delete_attachment))
}

#[derive(serde::Serialize)]
struct Attachment {
    id: AttachmentId,
    mime_type: String,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TextKind {
    Text,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MediaKind {
    Image,
    Audio,
    Video,
}

impl MediaKind {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::Audio => "audio",
            Self::Video => "video",
        }
    }
}

/// 消息内容块。媒体引用通过附件上传接口取得的 ID。
#[derive(serde::Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ContentBlock<'a> {
    Text {
        #[serde(rename = "type")]
        kind: TextKind,
        text: &'a str,
    },
    Media {
        #[serde(rename = "type")]
        kind: MediaKind,
        attachment_id: AttachmentId,
    },
}

// Count slow clients before reading their bodies. Byte permits travel with the buffers
// until the database worker has consumed them, including when the HTTP task is dropped.
static UPLOAD_SLOTS: Semaphore = Semaphore::const_new(8);
static UPLOAD_BYTES: Semaphore = Semaphore::const_new(2 * MAX_ATTACHMENT_BYTES);
const UPLOAD_BLOCK: usize = 64 * 1024;

pub(crate) fn upload_pool_stats() -> (usize, usize, usize, usize) {
    let inflight = 8usize.saturating_sub(UPLOAD_SLOTS.available_permits());
    let limit_bytes = 2 * MAX_ATTACHMENT_BYTES;
    let bytes_used = limit_bytes.saturating_sub(UPLOAD_BYTES.available_permits());
    (inflight, 8, bytes_used, limit_bytes)
}

async fn upload(State(app): State<App>, headers: HeaderMap, body: Body) -> Result<Response> {
    let mut types = headers.get_all(header::CONTENT_TYPE).iter();
    let mime = attachment_mime(types.next().and_then(|v| v.to_str().ok()).unwrap_or(""))?;
    if types.next().is_some() {
        return Err(Error::bad("expected one Content-Type"));
    }
    let too_large = || {
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            "Failed to buffer the request body: length limit exceeded",
        )
            .into_response()
    };
    let busy = |_| {
        Error(
            StatusCode::TOO_MANY_REQUESTS,
            "upload capacity exhausted".into(),
        )
    };
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| Error::bad("invalid Content-Length"))
        })
        .transpose()?;
    if declared.is_some_and(|n| n > MAX_ATTACHMENT_BYTES as u64) {
        return Ok(too_large());
    }
    let declared = declared.map(|n| n as usize);
    let slot = UPLOAD_SLOTS.try_acquire().map_err(busy)?;
    let mut budget = UPLOAD_BYTES
        .try_acquire_many(declared.unwrap_or(0) as u32)
        .map_err(busy)?;
    let mut blocks: Vec<Vec<u8>> = Vec::new();
    let mut bytes = 0;
    let mut hash = blake3::Hasher::new();
    let mut stream = body.into_data_stream();
    loop {
        let frame = tokio::select! {
            biased;
            _ = app.stopping.cancelled() => return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "daemon stopping".into())),
            next = stream.next() => next,
        };
        let Some(frame) = frame else { break };
        let frame = frame.map_err(|_| Error::bad("incomplete attachment body"))?;
        if frame.len() > MAX_ATTACHMENT_BYTES - bytes {
            return Ok(too_large());
        }
        if declared.is_some_and(|n| bytes + frame.len() > n) {
            return Err(Error::bad("attachment length differs from Content-Length"));
        }
        hash.update(&frame);
        let mut slice = frame.as_ref();
        while !slice.is_empty() {
            if blocks.last().is_none_or(|b| b.len() == b.capacity()) {
                let capacity = UPLOAD_BLOCK.min(declared.unwrap_or(MAX_ATTACHMENT_BYTES) - bytes);
                if declared.is_none() {
                    budget.merge(
                        UPLOAD_BYTES
                            .try_acquire_many(capacity as u32)
                            .map_err(busy)?,
                    );
                }
                blocks.push(Vec::with_capacity(capacity));
            }
            let block = blocks.last_mut().unwrap();
            let n = slice.len().min(block.capacity() - block.len());
            block.extend_from_slice(&slice[..n]);
            slice = &slice[n..];
            bytes += n;
        }
    }
    if bytes == 0 || declared.is_some_and(|n| n != bytes) {
        return Err(Error::bad("expected a complete, nonempty attachment"));
    }
    let hash = hash.finalize();
    let saved = app
        .db
        .write(
            move |tx| {
                let _permits = (slot, budget);
                let id =
                    insert_local_attachment(tx, &mime, hash.as_bytes(), bytes as i64, |blob| {
                        let mut offset = 0;
                        for block in blocks {
                            blob.write_at(&block, offset)?;
                            offset += block.len();
                        }
                        Ok(())
                    })?;
                Ok(Attachment {
                    id,
                    mime_type: mime.to_string(),
                })
            },
            |_, saved| Ok(saved),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(saved)).into_response())
}

pub(crate) fn attachment_blob_present(
    conn: &Connection,
    hash: &[u8; 32],
    len: i64,
) -> Result<bool> {
    // Until bytes arrive, the first alias establishes the expected length for this hash.
    let known = conn
        .prepare_cached(
            "SELECT byte_len, 1 FROM attachment_blobs WHERE content_hash=?1
         UNION ALL SELECT byte_len, 0 FROM attachments WHERE content_hash=?1 LIMIT 1",
        )?
        .query_row([hash], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?)))
        .optional()?;
    match known {
        Some((other, _)) if other != len => Err(Error::conflict(
            "attachment hash has conflicting byte lengths",
        )),
        Some((_, present)) => Ok(present),
        None => Ok(false),
    }
}

pub(crate) fn store_attachment_blob(
    conn: &Connection,
    hash: &[u8; 32],
    len: i64,
    write: impl FnOnce(&mut rusqlite::blob::Blob<'_>) -> Result<()>,
) -> Result<usize> {
    if attachment_blob_present(conn, hash, len)? {
        // A popular blob can have many aliases. The missing index is usually empty.
        if !has_missing_attachments(conn)? {
            return Ok(0);
        }
    } else {
        let rowid = conn
            .prepare_cached(
                "INSERT INTO attachment_blobs(content_hash,byte_len,data) VALUES(?1,?2,?3)",
            )?
            .insert((hash, len, ZeroBlob(len as u64)))?;
        let mut blob =
            conn.blob_open(rusqlite::MAIN_DB, "attachment_blobs", "data", rowid, false)?;
        write(&mut blob)?;
        blob.close()?;
    }
    Ok(conn
        .prepare_cached(
            "UPDATE attachments SET local_present=1 WHERE content_hash=?1 AND local_present=0",
        )?
        .execute([hash])?)
}

fn insert_local_attachment(
    tx: &mut DbTx<'_>,
    mime: &mime::Mime,
    hash: &[u8; 32],
    len: i64,
    write: impl FnOnce(&mut rusqlite::blob::Blob<'_>) -> Result<()>,
) -> Result<AttachmentId> {
    let id = AttachmentId::new()?;
    let filled = store_attachment_blob(tx, hash, len, write)?;
    tx.staged.attachment_presence_changed |= filled > 0;
    tx.prepare_cached(
        "INSERT INTO attachments(id,mime_type,content_hash,byte_len,created_at,local_present)
         VALUES(?1,?2,?3,?4,?5,1)",
    )?
    .execute((
        id,
        mime.as_ref(),
        hash,
        len,
        crate::utc::now_ms(),
    ))?;
    Ok(id)
}

pub(crate) const ATTACHMENT_GC_GRACE_MS: i64 = 24 * 60 * 60 * 1000;
const ATTACHMENT_GC_BATCH: usize = 64;
const ATTACHMENT_GC_MAX_BATCHES_PER_SWEEP: usize = 16;
const ATTACHMENT_GC_INITIAL_DELAY: std::time::Duration = std::time::Duration::from_secs(60);
const ATTACHMENT_GC_INTERVAL: std::time::Duration = std::time::Duration::from_secs(3600);

pub fn gc_orphan_attachments(tx: &mut DbTx<'_>, cutoff_ms: i64, limit: usize) -> Result<usize> {
    if limit == 0 {
        return Ok(0);
    }
    let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
    let deleted = tx
        .prepare_cached(
            "DELETE FROM attachments
             WHERE id IN (
                 SELECT a.id FROM attachments a
                 WHERE a.created_at <= ?1
                   AND NOT EXISTS (SELECT 1 FROM item_attachments ia WHERE ia.attachment_id = a.id)
                 ORDER BY a.created_at, a.id
                 LIMIT (?2+0)
             )",
        )?
        .execute(rusqlite::params![cutoff_ms, limit_i64])?;
    if deleted > 0 {
        tx.staged.attachment_presence_changed = true;
        tx.clear_validation_cache();
    }
    Ok(deleted)
}

pub async fn reap_orphan_attachments(db: Db, stopping: tokio_util::sync::CancellationToken) {
    tokio::select! {
        biased;
        _ = stopping.cancelled() => return,
        _ = tokio::time::sleep(ATTACHMENT_GC_INITIAL_DELAY) => {}
    }
    loop {
        if stopping.is_cancelled() {
            return;
        }
        let cutoff_ms = crate::utc::now_ms() - ATTACHMENT_GC_GRACE_MS;
        for _ in 0..ATTACHMENT_GC_MAX_BATCHES_PER_SWEEP {
            if stopping.is_cancelled() {
                return;
            }
            let res = db
                .write(
                    move |tx| gc_orphan_attachments(tx, cutoff_ms, ATTACHMENT_GC_BATCH),
                    |_, deleted| Ok(deleted),
                )
                .await;
            match res {
                Ok(deleted) if deleted >= ATTACHMENT_GC_BATCH => {
                    tokio::task::yield_now().await;
                }
                Ok(_) => break,
                Err(err) => {
                    tracing::warn!(error = %err, "orphan attachment GC sweep failed");
                    break;
                }
            }
        }
        tokio::select! {
            biased;
            _ = stopping.cancelled() => return,
            _ = tokio::time::sleep(ATTACHMENT_GC_INTERVAL) => {}
        }
    }
}

pub fn attachment_mime(value: &str) -> Result<mime::Mime> {
    value
        .parse::<mime::Mime>()
        .ok()
        .filter(|m| {
            !m.essence_str().contains('*')
                && matches!(m.type_().as_str(), "image" | "audio" | "video")
        })
        .ok_or_else(|| Error::bad("expected a concrete image, audio or video Content-Type"))
}

pub fn save_attachment(
    tx: &mut DbTx<'_>,
    mime: &mime::Mime,
    data: &[u8],
    hash: &blake3::Hash,
) -> Result<AttachmentId> {
    if data.is_empty() || data.len() > MAX_ATTACHMENT_BYTES {
        return Err(Error::bad("expected 1 byte to 50 MiB of attachment data"));
    }
    insert_local_attachment(tx, mime, hash.as_bytes(), data.len() as i64, |blob| {
        Ok(blob.write_at(data, 0)?)
    })
}

const MEDIA_FRAME: usize = 192 * 1024; // Interior blocks must be divisible by three.
const MEDIA_READ: usize = MEDIA_FRAME * 8;
const ENCODED_PREFIX: usize = 1536 * 1024; // Raw bytes eligible for caching per attachment.
const ENCODED_BUDGET: usize = 4 * 1024 * 1024;

#[derive(Clone)]
struct AttachmentBlob {
    id: AttachmentId,
    mime: Arc<str>,
    hash: [u8; 32],
    rowid: i64,
    len: usize,
}

#[derive(Default)]
struct EncodedBlocks {
    entries: VecDeque<(([u8; 32], usize, usize), Bytes)>,
}

impl EncodedBlocks {
    fn get(&mut self, key: &([u8; 32], usize, usize)) -> Option<Bytes> {
        let pos = self.entries.iter().position(|(k, _)| k == key)?;
        let hit = self.entries.remove(pos)?;
        let bytes = hit.1.clone();
        self.entries.push_back(hit);
        Some(bytes)
    }

    fn put(&mut self, key: ([u8; 32], usize, usize), encoded: String) -> Bytes {
        static BYTES: Semaphore = Semaphore::const_new(ENCODED_BUDGET);
        struct Encoded {
            data: String,
            _permit: tokio::sync::SemaphorePermit<'static>,
        }
        impl AsRef<[u8]> for Encoded {
            fn as_ref(&self) -> &[u8] {
                self.data.as_bytes()
            }
        }
        if let Some(hit) = self.get(&key) {
            return hit;
        }
        if self.entries.len() == 64 {
            self.entries.pop_front();
        }
        loop {
            if let Ok(permit) = BYTES.try_acquire_many(encoded.capacity() as u32) {
                let bytes = Bytes::from_owner(Encoded {
                    data: encoded,
                    _permit: permit,
                });
                self.entries.push_back((key, bytes.clone()));
                return bytes;
            }
            // An evicted frame may still be in Hyper's send queue.
            if self.entries.pop_front().is_none() {
                return Bytes::from(encoded);
            }
        }
    }
}

impl AttachmentBlob {
    fn lookup(conn: &Connection, id: AttachmentId) -> Result<Self> {
        let (mime, rowid, hash, len): (String, Option<i64>, [u8; 32], u32) = conn
            .prepare_cached(
                "SELECT a.mime_type,b.rowid,a.content_hash,a.byte_len FROM attachments a
                 LEFT JOIN attachment_blobs b ON b.content_hash=a.content_hash AND a.local_present=1
                   AND b.byte_len=a.byte_len AND length(b.data)=a.byte_len WHERE a.id=?1",
            )?
            .query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        let rowid = rowid.ok_or_else(|| {
            Error::conflict(format!("attachment {id} bytes are unavailable locally"))
        })?;
        Ok(Self {
            id,
            mime: mime.into(),
            hash,
            rowid,
            len: len as usize,
        })
    }

    fn validate(&self, conn: &Connection) -> Result<()> {
        let current = conn.prepare_cached(
            "SELECT 1 FROM attachments a JOIN attachment_blobs b ON b.content_hash=a.content_hash
             WHERE a.id=?1 AND b.rowid=?2 AND a.content_hash=?3 AND a.mime_type=?4 AND a.byte_len=?5
               AND a.local_present=1 AND b.byte_len=?5 AND length(b.data)=?5",
        )?.exists((self.id, self.rowid, &self.hash, self.mime.as_ref(), self.len as i64))?;
        if !current {
            return Err(Error::conflict(format!(
                "attachment {} bytes are unavailable locally",
                self.id
            )));
        }
        Ok(())
    }

    fn read(&self, conn: &Connection, offset: usize, n: usize) -> Result<Bytes> {
        self.validate(conn)?;
        let blob = conn.blob_open(
            rusqlite::MAIN_DB,
            "attachment_blobs",
            "data",
            self.rowid,
            true,
        )?;
        let mut bytes = vec![0; n];
        blob.read_at_exact(&mut bytes, offset)?;
        Ok(bytes.into())
    }

    fn encoded_chunks(self, db: Db) -> impl Stream<Item = Result<Bytes>> {
        static CACHE: std::sync::LazyLock<Mutex<EncodedBlocks>> =
            std::sync::LazyLock::new(Mutex::default);
        futures_util::stream::unfold(
            (Some(self), db, 0usize, Bytes::new()),
            |(mut blob_opt, db, mut offset, mut buf)| async move {
                loop {
                    if !buf.is_empty() {
                        let out = buf.split_to((MEDIA_FRAME / 3 * 4).min(buf.len()));
                        return Some((Ok(out), (blob_opt, db, offset, buf)));
                    }
                    let blob = blob_opt.as_ref()?;
                    if offset >= blob.len {
                        return None;
                    }
                    let read_blob = blob.clone();
                    let cur_offset = offset;
                    let key = (blob.hash, blob.len, cur_offset);
                    let cacheable = cur_offset + MEDIA_READ.min(blob.len - cur_offset) <= ENCODED_PREFIX;
                    offset += MEDIA_READ;
                    let res = db
                        .call(move |s| {
                            let hit = cacheable.then(|| CACHE.lock().unwrap().get(&key)).flatten();
                            if let Some(bytes) = hit {
                                read_blob.validate(&s.conn)?;
                                return Ok((bytes, true));
                            }
                            Ok((
                                read_blob.read(
                                    &s.conn,
                                    cur_offset,
                                    MEDIA_READ.min(read_blob.len - cur_offset),
                                )?,
                                false,
                            ))
                        })
                        .await;
                    match res {
                        Ok((bytes, encoded)) => {
                            buf = if encoded {
                                bytes
                            } else {
                                let text = BASE64_STANDARD.encode(bytes);
                                if cacheable {
                                    CACHE.lock().unwrap().put(key, text)
                                } else {
                                    Bytes::from(text)
                                }
                            };
                        }
                        Err(e) => {
                            blob_opt = None;
                            return Some((Err(e), (blob_opt, db, offset, buf)));
                        }
                    }
                }
            },
        )
    }

    fn chunks(self, db: Db) -> impl Stream<Item = Result<Bytes>> {
        // Each fresh blob handle walks the overflow chain to its offset. Release
        // SQLite after each batch, before yielding its individual network frames.
        futures_util::stream::unfold(
            (Some(self), db, 0usize, Bytes::new()),
            |(mut blob_opt, db, mut offset, mut buf)| async move {
                loop {
                    if !buf.is_empty() {
                        let out = buf.split_to(MEDIA_FRAME.min(buf.len()));
                        return Some((Ok(out), (blob_opt, db, offset, buf)));
                    }
                    let blob = blob_opt.as_ref()?;
                    if offset >= blob.len {
                        return None;
                    }
                    let read_blob = blob.clone();
                    let cur_offset = offset;
                    offset += MEDIA_READ;
                    match db
                        .call(move |s| {
                            read_blob.read(
                                &s.conn,
                                cur_offset,
                                MEDIA_READ.min(read_blob.len - cur_offset),
                            )
                        })
                        .await
                    {
                        Ok(bytes) => buf = bytes,
                        Err(e) => {
                            blob_opt = None;
                            return Some((Err(e), (blob_opt, db, offset, buf)));
                        }
                    }
                }
            },
        )
    }
}

async fn download(State(app): State<App>, Path(id): Path<AttachmentId>) -> Result<Response> {
    app.cluster.ensure_attachment_data(id).await?;
    let blob = app
        .db
        .call(move |s| AttachmentBlob::lookup(&s.conn, id))
        .await?;
    Ok((
        [
            (header::CONTENT_TYPE, blob.mime.to_string()),
            (header::CONTENT_LENGTH, blob.len.to_string()),
            (header::CONTENT_DISPOSITION, "attachment".to_owned()),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_owned()),
        ],
        Body::from_stream(blob.chunks(app.db)),
    )
        .into_response())
}

impl<'a> ContentBlock<'a> {
    fn parse(part: &'a Value) -> Result<Self> {
        let fields = part
            .as_object()
            .ok_or_else(|| Error::bad("expected a content block"))?;
        let kind = match part["type"].as_str() {
            Some("text") => {
                if fields.len() != 2 {
                    return Err(Error::bad("text block accepts only type and text"));
                }
                let text = part["text"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| Error::bad("text block requires nonempty text"))?;
                return Ok(Self::Text {
                    kind: TextKind::Text,
                    text,
                });
            }
            Some("image") => MediaKind::Image,
            Some("audio") => MediaKind::Audio,
            Some("video") => MediaKind::Video,
            _ => {
                return Err(Error::bad(
                    "expected block type text, image, audio or video",
                ));
            }
        };
        if fields.len() != 2 {
            return Err(Error::bad(
                "media block accepts only type and attachment_id",
            ));
        }
        let attachment_id = part["attachment_id"]
            .as_str()
            .and_then(|s| s.parse::<AttachmentId>().ok())
            .ok_or_else(|| Error::bad("media block requires a valid attachment_id"))?;
        Ok(Self::Media {
            kind,
            attachment_id,
        })
    }

    fn modality(&self, conn: &Connection, protocol: crate::model::Protocol) -> Result<&str> {
        match self {
            Self::Text { .. } => Ok("text"),
            Self::Media {
                kind,
                attachment_id: id,
            } => {
                let kind = kind.as_str();
                let mime: String = conn
                    .prepare_cached("SELECT mime_type FROM attachments WHERE id=?")?
                    .query_row([id], |row| row.get(0))
                    .optional()?
                    .ok_or_else(|| Error::bad(format!("attachment {id} does not exist")))?;
                check_mime(kind, *id, &mime)?;
                parts::check_protocol_mime(protocol, &mime)?;
                Ok(kind)
            }
        }
    }
}

fn check_mime(kind: &str, id: AttachmentId, mime: &str) -> Result<()> {
    if mime
        .split_once('/')
        .is_some_and(|(family, _)| family == kind)
    {
        Ok(())
    } else {
        Err(Error::bad(format!(
            "{kind} block references attachment {id} with MIME {mime}"
        )))
    }
}

pub(crate) fn require(modalities: &Value, kind: &str) -> Result<()> {
    if modalities
        .as_array()
        .is_some_and(|allowed| allowed.iter().any(|v| v == kind))
    {
        Ok(())
    } else {
        Err(Error::bad(format!("model does not support {kind} input")))
    }
}

fn at_part(index: usize, error: Error) -> Error {
    Error(error.0, format!("content[{index}]: {error}"))
}

pub fn validate_message(
    conn: &Connection,
    content: &Value,
    protocol: crate::model::Protocol,
    modalities: &Value,
) -> Result<()> {
    let parts = content
        .as_array()
        .filter(|parts| !parts.is_empty())
        .ok_or_else(|| Error::bad("content must be a nonempty array"))?;
    for (index, part) in parts.iter().enumerate() {
        ContentBlock::parse(part)
            .and_then(|block| require(modalities, block.modality(conn, protocol)?))
            .map_err(|e| at_part(index, e))?;
    }
    Ok(())
}

// Only inspect actual content slots. A tool name, argument, citation or JSON-looking
// result string can mention media without carrying any media to the next request.
pub fn check_parts(
    conn: &Connection,
    content: &Value,
    protocol: crate::model::Protocol,
    modalities: &Value,
) -> Result<()> {
    if content.is_string() {
        return require(modalities, "text");
    }
    let parts = content
        .as_array()
        .ok_or_else(|| Error::bad("expected text or content parts"))?;
    for (index, part) in parts.iter().enumerate() {
        let checked = match part["type"].as_str() {
            Some("input_text" | "output_text" | "refusal" | "reasoning_text" | "summary_text") => {
                require(modalities, "text")
            }
            _ => ContentBlock::parse(part)
                .and_then(|block| require(modalities, block.modality(conn, protocol)?)),
        };
        checked.map_err(|e| at_part(index, e))?;
    }
    Ok(())
}

pub fn check_event(
    conn: &Connection,
    content: &Value,
    protocol: crate::model::Protocol,
    modalities: &Value,
) -> Result<()> {
    require(modalities, "text")?; // The host adds a text block identifying the source.
    check_parts(conn, content, protocol, modalities)
}

// In-memory prefix cache for ordered active_context validation, owned by the single-writer Store.
// Only ordered context is reusable: queued inputs and unattached tool results are checked on every
// call. Entries are invalidated on active_context rewrites, session deletion, attachment GC, and
// savepoint rollbacks.
#[derive(Default)]
pub struct ValidationCache {
    // Last contiguous, item-verified materialization on this connection. Prunes are checked live.
    pub(crate) materialized_tip: Option<(SessionId, crate::id::ContextNodeId)>,
    entries: std::collections::HashMap<SessionId, (ModelId, crate::model::Protocol, String, i64)>,
}

impl ValidationCache {
    pub fn get_prefix(
        &self,
        sid: SessionId,
        model: ModelId,
        protocol: crate::model::Protocol,
        modalities: &str,
        end: i64,
    ) -> i64 {
        match self.entries.get(&sid) {
            Some((m, p, mods, pos))
                if *m == model && *p == protocol && mods == modalities && *pos <= end =>
            {
                *pos
            }
            _ => 0,
        }
    }

    pub fn record(
        &mut self,
        sid: SessionId,
        model: ModelId,
        protocol: crate::model::Protocol,
        modalities: String,
        end: i64,
    ) {
        if !self.entries.contains_key(&sid) && self.entries.len() >= 256
            && let Some(evict) = self.entries.keys().next().copied()
        {
            self.entries.remove(&evict);
        }
        self.entries.insert(sid, (model, protocol, modalities, end));
    }

    pub fn truncate_to(&mut self, sid: SessionId, prefix: i64) {
        if let Some((_, _, _, end)) = self.entries.get_mut(&sid) {
            *end = (*end).min(prefix);
        }
    }

    pub fn invalidate(&mut self, sid: SessionId) {
        self.entries.remove(&sid);
        if self.materialized_tip.is_some_and(|(id, _)| id == sid) {
            self.materialized_tip = None;
        }
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.materialized_tip = None;
    }
}

pub fn check_call_input(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    model: ModelId,
    protocol: crate::model::Protocol,
    modalities: &Value,
    end: i64,
    head: Option<crate::id::ContextNodeId>,
) -> Result<()> {
    let modalities_key = modalities.to_string();
    let prefix = tx
        .validation_cache
        .get_prefix(sid, model, protocol, &modalities_key, end);
    check_session_after(tx, sid, protocol, modalities, prefix, head)?;
    tx.validation_cache
        .record(sid, model, protocol, modalities_key, end);
    Ok(())
}

pub fn check_session(
    conn: &Connection,
    sid: SessionId,
    protocol: crate::model::Protocol,
    modalities: &Value,
) -> Result<()> {
    let active_head: Option<crate::id::ContextNodeId> = conn
        .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
        .query_row([sid], |r| r.get(0))
        .optional()?
        .flatten();
    check_session_after(conn, sid, protocol, modalities, 0, active_head)
}

fn check_session_after(
    conn: &Connection,
    sid: SessionId,
    protocol: crate::model::Protocol,
    modalities: &Value,
    position: i64,
    active_head: Option<crate::id::ContextNodeId>,
) -> Result<()> {
    // Match context order first, then the tool results publish_tools will append for the
    // active branch, and finally the unwithdrawn queue take_pending will append by id.
    let queries = [
        "SELECT i.id,i.kind,i.payload FROM active_context c JOIN items i ON i.id=c.item_id
         WHERE c.session_id=?1 AND c.position>?2 AND i.kind IN ('user_message','codemode_event','external_event','assistant_message','reasoning','function_call_output')
         ORDER BY c.position",
        if active_head.is_some() {
            // Retries can share an input head. The call that produced the head is eligible too.
            "WITH eligible(id) AS MATERIALIZED (
                 SELECT id FROM llm_calls WHERE input_head=?2
                 UNION
                 SELECT lc.id FROM active_context ac INDEXED BY active_context_by_node
                 CROSS JOIN items ai ON ai.id=ac.item_id
                 CROSS JOIN llm_calls lc ON lc.id=ai.llm_call_id
                 WHERE ac.session_id=?1 AND ac.node_id=?2
             )
             SELECT r.id,r.kind,r.payload FROM eligible e
             CROSS JOIN items c INDEXED BY items_by_llm_call ON c.llm_call_id=e.id
             CROSS JOIN items r INDEXED BY items_by_target ON r.target_id=c.id
             WHERE c.session_id=?1 AND c.kind='function_call'
               AND r.session_id=c.session_id AND r.kind='function_call_output'
               AND NOT EXISTS (SELECT 1 FROM context_nodes n WHERE n.session_id=?1 AND n.item_id=c.id)
             ORDER BY c.id"
        } else {
            "SELECT r.id,r.kind,r.payload FROM items c JOIN items r ON r.session_id=c.session_id AND r.target_id=c.id AND r.kind='function_call_output'
             WHERE c.session_id=?1 AND c.kind='function_call'
               AND NOT EXISTS (SELECT 1 FROM context_nodes n WHERE n.session_id=?1 AND n.item_id=c.id)
               AND EXISTS (SELECT 1 FROM llm_calls lc WHERE lc.id=c.llm_call_id AND lc.input_head IS ?2)
             ORDER BY c.id"
        },
        "SELECT i.id,i.kind,i.payload FROM pending_inputs p JOIN items i ON i.id=p.item_id
         WHERE p.session_id=?1 ORDER BY p.item_id",
    ];
    let validator = validation::Validator::new(conn, protocol, modalities);
    for (index, query) in queries.into_iter().enumerate() {
        let mut stmt = conn.prepare_cached(query)?;
        let mut rows = match index {
            0 => stmt.query((sid, position))?,
            1 => stmt.query(rusqlite::params![sid, active_head])?,
            _ => stmt.query([sid])?,
        };
        while let Some(row) = rows.next()? {
            let id: crate::id::ItemId = row.get(0)?;
            let kind: &str = row.get_ref(1)?.as_str().map_err(|e| Error::internal(e.to_string()))?;
            if let Ok(raw) = row.get_ref(2)?.as_bytes() && validator.accepts(kind, raw) {
                continue;
            }
            let payload: Value = row.get(2)?;
            let checked = match kind {
                "user_message" => validate_message(conn, &payload["content"], protocol, modalities),
                "codemode_event" | "external_event" => {
                    check_event(conn, &payload["content"], protocol, modalities)
                }
                "assistant_message" => check_parts(conn, &payload["content"], protocol, modalities),
                "function_call_output" => {
                    check_parts(conn, &payload["output"], protocol, modalities)
                }
                "reasoning" => ["summary", "content"]
                    .iter()
                    .filter_map(|key| payload.get(*key))
                    .filter(|v| !v.is_null())
                    .try_for_each(|parts| check_parts(conn, parts, protocol, modalities)),
                _ => Ok(()),
            };
            if let Err(err) = checked {
                let status = if err.0 == StatusCode::BAD_REQUEST {
                    StatusCode::CONFLICT
                } else {
                    err.0
                };
                return Err(Error(status, format!("item {id}: {err}")));
            }
        }
    }
    // Also validate active content_block graph nodes (which may embed multimodal attachments).
    {
        let mut stmt = conn.prepare_cached(
            "SELECT n.id, n.payload FROM active_context c
             JOIN context_nodes n ON n.id=c.node_id AND n.session_id=c.session_id
             WHERE c.session_id=?1 AND c.position>?2 AND c.kind='content_block'
             ORDER BY c.position",
        )?;
        let mut rows = stmt.query((sid, position))?;
        while let Some(row) = rows.next()? {
            let nid: crate::id::ContextNodeId = row.get(0)?;
            let payload: Value = row.get(1)?;
            if let Err(err) = validate_message(conn, &payload["content"], protocol, modalities) {
                let status = if err.0 == StatusCode::BAD_REQUEST {
                    StatusCode::CONFLICT
                } else {
                    err.0
                };
                return Err(Error(status, format!("content_block {nid}: {err}")));
            }
        }
    }
    Ok(())
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ListAttachmentsQuery {
    after: Option<AttachmentId>,
    #[serde(default = "crate::api::default_limit")]
    limit: i64,
    unreferenced: Option<bool>,
}

#[derive(serde::Serialize)]
struct ListedAttachment {
    id: AttachmentId,
    mime_type: String,
    byte_len: i64,
    content_hash: String,
    created_at: i64,
    referenced: bool,
    local_present: bool,
}

async fn list_attachments(
    State(app): State<App>,
    Query(query): Query<ListAttachmentsQuery>,
) -> Result<Json<Vec<ListedAttachment>>> {
    crate::api::check_limit(query.limit)?;
    const SCAN_BATCH: i64 = 64;
    let limit = query.limit as usize;
    let referenced_filter = query.unreferenced.map(|unreferenced| !unreferenced);
    let mut after = query.after;
    let mut page = Vec::with_capacity(limit);
    loop {
        let remaining = limit - page.len();
        // Yield the store thread between batches even when the filter matches very few rows.
        let (matches, next) = app
            .db
            .call(move |s| {
                let mut stmt = s.conn.prepare_cached(
                    "SELECT id,mime_type,byte_len,lower(hex(content_hash)),created_at,local_present
                 FROM attachments WHERE id>?1 ORDER BY id LIMIT ?2",
                )?;
                let mut rows =
                    stmt.query((after.as_ref().map_or("", AttachmentId::as_str), SCAN_BATCH))?;
                let mut matches = Vec::new();
                for _ in 0..SCAN_BATCH {
                    let Some(row) = rows.next()? else {
                        return Ok((matches, None));
                    };
                    let id = row.get(0)?;
                    after = Some(id);
                    let referenced = attachment_reference_reason(&s.conn, id)?.is_some();
                    if referenced_filter.is_some_and(|want| want != referenced) {
                        continue;
                    }
                    matches.push(ListedAttachment {
                        id,
                        mime_type: row.get(1)?,
                        byte_len: row.get(2)?,
                        content_hash: row.get(3)?,
                        created_at: row.get(4)?,
                        referenced,
                        local_present: row.get(5)?,
                    });
                    if matches.len() == remaining {
                        return Ok((matches, None));
                    }
                }
                Ok((matches, after))
            })
            .await?;
        page.extend(matches);
        if next.is_none() {
            break;
        }
        after = next;
    }
    Ok(Json(page))
}

fn attachment_reference_reason(
    conn: &Connection,
    id: AttachmentId,
) -> Result<Option<&'static str>> {
    let mut stmt = conn.prepare_cached(
        "SELECT a.session_id, c.id,
                EXISTS(SELECT 1 FROM pending_inputs p WHERE p.session_id=a.session_id AND p.item_id=a.item_id),
                c.id IS NULL AND NOT EXISTS(SELECT 1 FROM items w WHERE w.session_id=a.session_id
                                                     AND w.kind='withdrawal' AND w.target_id=a.item_id)
         FROM item_attachments a JOIN sessions s ON s.id=a.session_id AND s.deleted=0
         LEFT JOIN context_nodes c ON c.session_id=a.session_id AND (c.item_id=a.item_id OR c.id=a.item_id)
         WHERE a.attachment_id=?1",
    )?;
    let mut rows = stmt.query([id])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, bool>(2)? {
            return Ok(Some(
                "attachment is still referenced by pending session input",
            ));
        }
        if let Some(node) = row.get(1)? {
            if !crate::cluster::ledger::is_node_pruned(conn, row.get(0)?, node)? {
                return Ok(Some(
                    "attachment is still referenced by active session history",
                ));
            }
        } else if row.get::<_, bool>(3)? {
            return Ok(Some(
                "attachment is still referenced by an active session item",
            ));
        }
    }
    Ok(None)
}

async fn delete_attachment(
    State(app): State<App>,
    Path(id): Path<AttachmentId>,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                let exists: bool = tx
                    .prepare_cached("SELECT EXISTS(SELECT 1 FROM attachments WHERE id=?1)")?
                    .query_row([id], |r| r.get(0))?;
                if !exists {
                    return Err(Error(StatusCode::NOT_FOUND, "attachment not found".into()));
                }
                if let Some(reason) = attachment_reference_reason(tx, id)? {
                    return Err(Error::conflict(reason));
                }
                tx.prepare_cached("DELETE FROM item_attachments WHERE attachment_id=?1")?
                    .execute([id])?;
                tx.prepare_cached("DELETE FROM attachments WHERE id=?1")?
                    .execute([id])?;
                tx.staged.attachment_presence_changed = true;
                tx.clear_validation_cache();
                Ok(())
            },
            |_, ()| Ok(()),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) fn has_missing_attachments(conn: &Connection) -> rusqlite::Result<bool> {
    conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM attachments WHERE local_present = 0)")?
        .query_row([], |r| r.get(0))
}

pub fn missing_session_context_attachments(
    conn: &Connection,
    sid: SessionId,
) -> Result<Vec<AttachmentId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT DISTINCT a.id
         FROM item_attachments ia
         JOIN attachments a INDEXED BY attachments_missing ON a.id = ia.attachment_id AND a.local_present = 0
         WHERE ia.session_id = ?1
           AND (
             EXISTS (SELECT 1 FROM active_context c WHERE c.session_id = ?1 AND (c.item_id = ia.item_id OR c.node_id = ia.item_id))
             OR EXISTS (SELECT 1 FROM pending_inputs p WHERE p.session_id = ?1 AND p.item_id = ia.item_id)
           )
         ORDER BY a.id",
    )?;
    let missing = stmt
        .query_map([sid], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<AttachmentId>>>()?;
    Ok(missing)
}

pub fn collect_content_attachment_meta(
    conn: &Connection,
    content: &Value,
) -> Result<Vec<crate::cluster::ledger::AttachmentRef>> {
    let Some(parts) = content.as_array() else {
        return Ok(Vec::new());
    };
    let mut ids = std::collections::BTreeSet::new();
    for part in parts {
        if let Some(raw) = part.get("attachment_id").and_then(Value::as_str)
            && let Ok(att_id) = raw.parse::<AttachmentId>()
        {
            ids.insert(att_id);
        }
    }
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut stmt = conn
        .prepare_cached("SELECT mime_type, content_hash, byte_len FROM attachments WHERE id=?")?;
    let mut refs = Vec::new();
    for id in ids {
        if let Some((mime_type, hash_blob, byte_len)) = stmt
            .query_row([id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })
            .optional()?
        {
            let content_hash: [u8; 32] = hash_blob
                .try_into()
                .map_err(|_| Error::internal("invalid stored attachment hash length"))?;
            refs.push(crate::cluster::ledger::AttachmentRef {
                id,
                mime_type,
                content_hash,
                byte_len,
            });
        }
    }
    Ok(refs)
}
