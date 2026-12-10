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
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::Semaphore;

use crate::{
    App, Error, Json, Query, Result,
    blobs::{self, MAX_BLOB_BYTES},
    id::{AttachmentId, BranchId, CommitId, ModelId},
    model::Protocol,
    store::{Db, DbTx},
};

pub(crate) const MAX_ATTACHMENT_BYTES: usize = MAX_BLOB_BYTES;

pub fn routes() -> Router<App> {
    Router::new()
        .route("/attachments", get(list_attachments).post(upload))
        .route("/attachments/{id}", get(download).delete(delete_attachment))
}

#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct UploadQuery {
    #[serde(default)]
    filename: Option<String>,
    #[serde(default)]
    save_tmp: Option<bool>,
}

#[derive(serde::Serialize)]
struct Attachment {
    id: AttachmentId,
    mime_type: String,
    filename: String,
    byte_len: i64,
    content_hash: String,
    vfs_path: Option<String>,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TextKind {
    Text,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MediaKind {
    Image,
    Audio,
    Video,
}

#[derive(serde::Serialize)]
pub enum FileKind {
    #[serde(rename = "file")]
    File,
}

/// 消息内容块。支持文本、图片/音频/视频、以及任意文件（不支持的模态在发送给模型时自动优雅降级为文本元数据 + VFS 路径）。
#[derive(serde::Serialize)]
#[serde(untagged)]
pub enum ContentBlock<'a> {
    Text {
        #[serde(rename = "type")]
        kind: TextKind,
        text: &'a str,
    },
    Media {
        #[serde(rename = "type")]
        kind: MediaKind,
        #[serde(skip_serializing_if = "Option::is_none")]
        attachment_id: Option<AttachmentId>,
        #[serde(skip_serializing_if = "Option::is_none")]
        blob_hash: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        filename: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        mime_type: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        vfs_path: Option<&'a str>,
    },
    File {
        #[serde(rename = "type")]
        kind: FileKind,
        #[serde(skip_serializing_if = "Option::is_none")]
        attachment_id: Option<AttachmentId>,
        #[serde(skip_serializing_if = "Option::is_none")]
        blob_hash: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        filename: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        mime_type: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        vfs_path: Option<&'a str>,
    },
}

#[derive(Clone, Debug, Default)]
pub struct PartMediaMeta {
    pub mime_type: String,
    pub filename: Option<String>,
    pub byte_len: Option<i64>,
    pub vfs_path: Option<String>,
    pub blob_hash: Option<String>,
    pub attachment_id: Option<String>,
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

fn sanitize_filename(raw: &str, mime: &str) -> String {
    let base = raw
        .trim()
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .chars()
        .filter(|c| !c.is_control() && *c != '\0' && *c != '/' && *c != '\\')
        .take(120)
        .collect::<String>();
    let cleaned = base.trim_matches('.').trim();
    if !cleaned.is_empty() && cleaned != "." && cleaned != ".." {
        return cleaned.to_owned();
    }
    let ext = match mime.split(';').next().unwrap_or(mime).trim() {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "image/svg+xml" => "svg",
        "audio/mpeg" | "audio/mp3" => "mp3",
        "audio/wav" | "audio/x-wav" => "wav",
        "video/mp4" => "mp4",
        "video/webm" => "webm",
        "application/pdf" => "pdf",
        "text/csv" => "csv",
        "text/tab-separated-values" | "text/tsv" => "tsv",
        "text/markdown" => "md",
        "text/plain" => "txt",
        "application/json" => "json",
        "application/zip" => "zip",
        _ => "bin",
    };
    format!("upload.{ext}")
}

pub fn any_concrete_mime(value: &str) -> Result<mime::Mime> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok("application/octet-stream".parse().unwrap());
    }
    trimmed
        .parse::<mime::Mime>()
        .ok()
        .filter(|m| !m.essence_str().contains('*'))
        .ok_or_else(|| Error::bad("expected a concrete MIME Content-Type"))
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

async fn upload(
    State(app): State<App>,
    Query(q): Query<UploadQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let mut types = headers.get_all(header::CONTENT_TYPE).iter();
    let raw_ct = types.next().and_then(|v| v.to_str().ok()).unwrap_or("");
    if types.next().is_some() {
        return Err(Error::bad("expected one Content-Type"));
    }
    let mime = any_concrete_mime(raw_ct)?;
    let raw_filename = q
        .filename
        .or_else(|| {
            headers
                .get("x-filename")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        })
        .unwrap_or_default();
    let filename = sanitize_filename(&raw_filename, mime.as_ref());
    let save_tmp = q.save_tmp.unwrap_or(true);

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
    let hash_hex = hash.to_hex().to_string();
    let saved = app
        .db
        .write(
            move |tx| {
                let _permits = (slot, budget);
                let id = AttachmentId::new()?;
                let filled =
                    blobs::store_blob_with_hash(tx.conn, hash.as_bytes(), bytes as i64, |blob| {
                        let mut offset = 0;
                        for block in blocks {
                            blob.write_at(&block, offset)?;
                            offset += block.len();
                        }
                        Ok(())
                    })?;
                tx.staged.attachment_presence_changed |= filled > 0;
                let now = crate::utc::now_ms();
                let vfs_path = if save_tmp {
                    let rfc = crate::utc::format_rfc3339_ms(now);
                    let date = &rfc[..10.min(rfc.len())];
                    let tmp_path = format!("/tmp/uploads/{date}/{id}-{filename}");
                    let entry = crate::vfs::write_file_from_hash(
                        tx,
                        &tmp_path,
                        hash.as_bytes(),
                        bytes as i64,
                        Some(mime.as_ref()),
                    )?;
                    Some(entry.path)
                } else {
                    None
                };
                tx.prepare_cached(
                    "INSERT INTO attachments(id,mime_type,filename,content_hash,byte_len,vfs_path,created_at,local_present)
                     VALUES(?1,?2,?3,?4,?5,?6,?7,1)",
                )?
                .execute(params![
                    id,
                    mime.as_ref(),
                    &filename,
                    hash.as_bytes().as_slice(),
                    bytes as i64,
                    vfs_path.as_deref(),
                    now
                ])?;
                Ok(Attachment {
                    id,
                    mime_type: mime.to_string(),
                    filename,
                    byte_len: bytes as i64,
                    content_hash: hash_hex,
                    vfs_path,
                })
            },
            |_, saved| Ok(saved),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(saved)).into_response())
}

pub(crate) fn store_attachment_blob(
    conn: &Connection,
    hash: &[u8; 32],
    len: i64,
    write: impl FnOnce(&mut rusqlite::blob::Blob<'_>) -> Result<()>,
) -> Result<usize> {
    blobs::store_blob_with_hash(conn, hash, len, write)
}

pub fn save_attachment(
    tx: &mut DbTx<'_>,
    mime: &mime::Mime,
    data: &[u8],
    hash: &blake3::Hash,
) -> Result<AttachmentId> {
    save_attachment_with_meta(tx, mime, "", None, data, hash)
}

pub fn save_attachment_with_meta(
    tx: &mut DbTx<'_>,
    mime: &mime::Mime,
    filename: &str,
    vfs_path: Option<&str>,
    data: &[u8],
    hash: &blake3::Hash,
) -> Result<AttachmentId> {
    if data.is_empty() || data.len() > MAX_ATTACHMENT_BYTES {
        return Err(Error::bad("expected 1 byte to 50 MiB of attachment data"));
    }
    let id = AttachmentId::new()?;
    let filled = blobs::store_blob_with_hash(tx.conn, hash.as_bytes(), data.len() as i64, |blob| {
        Ok(blob.write_at(data, 0)?)
    })?;
    tx.staged.attachment_presence_changed |= filled > 0;
    tx.prepare_cached(
        "INSERT INTO attachments(id,mime_type,filename,content_hash,byte_len,vfs_path,created_at,local_present)
         VALUES(?1,?2,?3,?4,?5,?6,?7,1)",
    )?
    .execute(params![
        id,
        mime.as_ref(),
        filename,
        hash.as_bytes().as_slice(),
        data.len() as i64,
        vfs_path,
        crate::utc::now_ms()
    ])?;
    Ok(id)
}

pub fn save_attachment_from_hash(
    tx: &mut DbTx<'_>,
    mime: &str,
    filename: &str,
    vfs_path: Option<&str>,
    hash: &[u8; 32],
    byte_len: i64,
) -> Result<AttachmentId> {
    if byte_len <= 0 || byte_len as usize > MAX_ATTACHMENT_BYTES {
        return Err(Error::bad("expected 1 byte to 50 MiB of attachment data"));
    }
    let present = blobs::blob_present(tx.conn, hash, Some(byte_len))?;
    let id = AttachmentId::new()?;
    tx.prepare_cached(
        "INSERT INTO attachments(id,mime_type,filename,content_hash,byte_len,vfs_path,created_at,local_present)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
    )?
    .execute(params![
        id,
        mime,
        filename,
        hash.as_slice(),
        byte_len,
        vfs_path,
        crate::utc::now_ms(),
        i64::from(present)
    ])?;
    if !present {
        tx.staged.attachment_presence_changed = true;
    }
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
    let deleted_blobs = blobs::gc_orphan_blobs(tx, cutoff_ms, limit)?;
    if deleted > 0 || deleted_blobs > 0 {
        tx.staged.attachment_presence_changed = true;
        tx.clear_validation_cache();
    }
    Ok(deleted + deleted_blobs)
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
                    tracing::warn!(error = %err, "orphan attachment/blob GC sweep failed");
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

const MEDIA_FRAME: usize = 192 * 1024; // Interior blocks must be divisible by three.
const MEDIA_READ: usize = MEDIA_FRAME * 8;
const ENCODED_PREFIX: usize = 1536 * 1024; // Raw bytes eligible for caching per attachment.
const ENCODED_BUDGET: usize = 4 * 1024 * 1024;

#[derive(Clone)]
struct AttachmentBlob {
    id: Option<AttachmentId>,
    mime: Arc<str>,
    filename: Arc<str>,
    hash: [u8; 32],
    rowid: i64,
    len: usize,
}

type EncodedBlockKey = ([u8; 32], usize, usize);

#[derive(Default)]
struct EncodedBlocks {
    entries: VecDeque<(EncodedBlockKey, Bytes)>,
}

impl EncodedBlocks {
    fn get(&mut self, key: &EncodedBlockKey) -> Option<Bytes> {
        let pos = self.entries.iter().position(|(k, _)| k == key)?;
        let hit = self.entries.remove(pos)?;
        let bytes = hit.1.clone();
        self.entries.push_back(hit);
        Some(bytes)
    }

    fn put(&mut self, key: EncodedBlockKey, encoded: String) -> Bytes {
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
        let (mime, filename, rowid, hash, len): (String, String, Option<i64>, [u8; 32], u32) = conn
            .prepare_cached(
                "SELECT a.mime_type, a.filename, b.rowid, a.content_hash, a.byte_len
                 FROM attachments a
                 LEFT JOIN blobs b ON b.content_hash=a.content_hash
                   AND b.byte_len=a.byte_len AND length(b.data)=a.byte_len
                 WHERE a.id=?1",
            )?
            .query_row([id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?;
        let rowid = rowid.ok_or_else(|| {
            Error::conflict(format!("attachment {id} bytes are unavailable locally"))
        })?;
        Ok(Self {
            id: Some(id),
            mime: mime.into(),
            filename: filename.into(),
            hash,
            rowid,
            len: len as usize,
        })
    }

    fn lookup_by_hash(
        conn: &Connection,
        hash: [u8; 32],
        mime: &str,
        filename: &str,
    ) -> Result<Self> {
        let (rowid, len): (i64, u32) = conn
            .prepare_cached(
                "SELECT rowid, byte_len FROM blobs WHERE content_hash=?1 AND length(data)=byte_len",
            )?
            .query_row([hash.as_slice()], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?
            .ok_or_else(|| Error::conflict("blob bytes are unavailable locally"))?;
        Ok(Self {
            id: None,
            mime: mime.into(),
            filename: filename.into(),
            hash,
            rowid,
            len: len as usize,
        })
    }

    fn validate(&self, conn: &Connection) -> Result<()> {
        let current = conn
            .prepare_cached(
                "SELECT 1 FROM blobs WHERE rowid=?1 AND content_hash=?2 AND byte_len=?3 AND length(data)=?3",
            )?
            .exists((self.rowid, &self.hash, self.len as i64))?;
        if !current {
            let label = self
                .id
                .map(|id| format!("attachment {id}"))
                .unwrap_or_else(|| "blob".into());
            return Err(Error::conflict(format!(
                "{label} bytes are unavailable locally"
            )));
        }
        Ok(())
    }

    fn read(&self, conn: &Connection, offset: usize, n: usize) -> Result<Bytes> {
        self.validate(conn)?;
        let blob = conn.blob_open(rusqlite::MAIN_DB, "blobs", "data", self.rowid, true)?;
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
                    let cacheable =
                        cur_offset + MEDIA_READ.min(blob.len - cur_offset) <= ENCODED_PREFIX;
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
    let disp = if blob.filename.is_empty() {
        "inline".to_owned()
    } else {
        let safe = blob.filename.replace('"', "'");
        format!("inline; filename=\"{safe}\"")
    };
    Ok((
        [
            (header::CONTENT_TYPE, blob.mime.to_string()),
            (header::CONTENT_LENGTH, blob.len.to_string()),
            (header::CONTENT_DISPOSITION, disp),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_owned()),
            (
                header::CACHE_CONTROL,
                "private, max-age=31536000, immutable".to_owned(),
            ),
        ],
        Body::from_stream(blob.chunks(app.db)),
    )
        .into_response())
}

// =============================================================================
// Modality Resolution & Graceful Degradation
// =============================================================================

pub fn parse_hex_32(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

pub fn resolve_part_media_meta(conn: &Connection, part: &Value) -> PartMediaMeta {
    let mut meta = PartMediaMeta {
        mime_type: part
            .get("mime_type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        filename: part
            .get("filename")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        byte_len: part.get("byte_len").and_then(Value::as_i64),
        vfs_path: part
            .get("vfs_path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        blob_hash: part
            .get("blob_hash")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        attachment_id: part
            .get("attachment_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
    };

    if let Some(ref aid_str) = meta.attachment_id
        && let Ok(aid) = aid_str.parse::<AttachmentId>()
        && let Ok(Some((mime, fname, hash_hex, blen, vpath))) = conn
            .prepare_cached(
                "SELECT mime_type, filename, lower(hex(content_hash)), byte_len, vfs_path
                 FROM attachments WHERE id=?1",
            )
            .and_then(|mut st| {
                st.query_row([aid], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, Option<String>>(4)?,
                    ))
                })
                .optional()
            })
    {
        if meta.mime_type.is_empty() {
            meta.mime_type = mime;
        }
        if meta.filename.is_none() && !fname.is_empty() {
            meta.filename = Some(fname);
        }
        if meta.blob_hash.is_none() {
            meta.blob_hash = Some(hash_hex);
        }
        if meta.byte_len.is_none() {
            meta.byte_len = Some(blen);
        }
        if meta.vfs_path.is_none() {
            meta.vfs_path = vpath;
        }
    }

    // Resolve vfs_path-only media references against vfs_entries so vision models see VFS images directly.
    if meta.blob_hash.is_none()
        && let Some(ref vp_raw) = meta.vfs_path
        && let Ok(vp) = crate::vfs::normalize_path(vp_raw)
        && let Ok(Some((hash_hex, mime, blen))) = conn
            .prepare_cached(
                "SELECT lower(hex(content_hash)), mime_type, byte_len
                 FROM vfs_entries
                 WHERE path=?1 AND entry_type='file' AND deleted=0 AND content_hash IS NOT NULL",
            )
            .and_then(|mut st| {
                st.query_row([&vp], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                })
                .optional()
            })
    {
        meta.blob_hash = Some(hash_hex);
        if meta.mime_type.is_empty() && !mime.is_empty() {
            meta.mime_type = mime;
        }
        if meta.byte_len.is_none() {
            meta.byte_len = Some(blen);
        }
        if meta.filename.is_none() {
            let bn = crate::vfs::base_name(&vp);
            if !bn.is_empty() {
                meta.filename = Some(bn);
            }
        }
    }

    if meta.byte_len.is_none()
        && let Some(ref h_hex) = meta.blob_hash
        && let Some(h_bytes) = parse_hex_32(h_hex)
        && let Ok(Some(blen)) = conn
            .prepare_cached("SELECT byte_len FROM blobs WHERE content_hash=?1")
            .and_then(|mut st| {
                st.query_row([h_bytes.as_slice()], |r| r.get::<_, i64>(0))
                    .optional()
            })
    {
        meta.byte_len = Some(blen);
    }

    if meta.mime_type.is_empty() {
        meta.mime_type = match part.get("type").and_then(Value::as_str) {
            Some("image") => "image/png".into(),
            Some("audio") => "audio/mpeg".into(),
            Some("video") => "video/mp4".into(),
            _ => meta
                .filename
                .as_deref()
                .map(|f| crate::vfs::guess_mime(f).to_owned())
                .unwrap_or_else(|| "application/octet-stream".into()),
        };
    }
    meta
}

pub fn can_send_inline_media(
    protocol: Protocol,
    modalities: &Value,
    part_kind: &str,
    mime: &str,
) -> bool {
    if part_kind == "file" {
        return false;
    }
    let essence = mime.split(';').next().unwrap_or(mime).trim();
    let family = essence.split_once('/').map_or("", |(f, _)| f);
    if !matches!(family, "image" | "audio" | "video") {
        return false;
    }
    if require(modalities, family).is_err() {
        return false;
    }
    parts::check_protocol_mime(protocol, essence).is_ok()
}

pub fn format_degraded_file_placeholder(
    filename: Option<&str>,
    mime: &str,
    byte_len: Option<i64>,
    live_vfs: Option<&str>,
) -> String {
    let name = filename.filter(|s| !s.is_empty()).unwrap_or("attachment");
    let size = byte_len.map(|n| format!(", {n} bytes")).unwrap_or_default();
    match live_vfs {
        Some(path) => format!(
            "[Attached file: {name} ({mime}{size}) — not sent inline for this model; available in VFS at `{path}` via vfs.read/vfs.readText]"
        ),
        None => format!(
            "[Attached file: {name} ({mime}{size}) — binary content not sent inline for this model and no active VFS copy]"
        ),
    }
}

impl<'a> ContentBlock<'a> {
    fn parse(part: &'a Value) -> Result<Self> {
        let fields = part
            .as_object()
            .ok_or_else(|| Error::bad("expected a content block"))?;
        match part["type"].as_str() {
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
            Some("image" | "audio" | "video" | "file") => {}
            _ => {
                return Err(Error::bad(
                    "expected block type text, image, audio, video or file",
                ));
            }
        };
        for key in fields.keys() {
            if !matches!(
                key.as_str(),
                "type" | "attachment_id" | "blob_hash" | "filename" | "mime_type" | "vfs_path" | "byte_len"
            ) {
                return Err(Error::bad(format!(
                    "unexpected field `{key}` in media/file block"
                )));
            }
        }
        let attachment_id = match part.get("attachment_id") {
            None | Some(Value::Null) => None,
            Some(v) => Some(
                v.as_str()
                    .and_then(|s| s.parse::<AttachmentId>().ok())
                    .ok_or_else(|| Error::bad("invalid attachment_id"))?,
            ),
        };
        let blob_hash = match part.get("blob_hash") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let s = v
                    .as_str()
                    .filter(|s| parse_hex_32(s).is_some())
                    .ok_or_else(|| Error::bad("blob_hash must be a 64-char hex BLAKE3 hash"))?;
                Some(s)
            }
        };
        let vfs_path = match part.get("vfs_path") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let s = v
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::bad("vfs_path must be a nonempty string"))?;
                let _ = crate::vfs::normalize_path(s)?;
                Some(s)
            }
        };
        if attachment_id.is_none() && blob_hash.is_none() && vfs_path.is_none() {
            return Err(Error::bad(
                "media/file block requires attachment_id, blob_hash, or vfs_path",
            ));
        }
        let filename = part.get("filename").and_then(Value::as_str);
        let mime_type = part.get("mime_type").and_then(Value::as_str);
        match part["type"].as_str() {
            Some("image") => Ok(Self::Media {
                kind: MediaKind::Image,
                attachment_id,
                blob_hash,
                filename,
                mime_type,
                vfs_path,
            }),
            Some("audio") => Ok(Self::Media {
                kind: MediaKind::Audio,
                attachment_id,
                blob_hash,
                filename,
                mime_type,
                vfs_path,
            }),
            Some("video") => Ok(Self::Media {
                kind: MediaKind::Video,
                attachment_id,
                blob_hash,
                filename,
                mime_type,
                vfs_path,
            }),
            _ => Ok(Self::File {
                kind: FileKind::File,
                attachment_id,
                blob_hash,
                filename,
                mime_type,
                vfs_path,
            }),
        }
    }

    fn verify_exists(&self, conn: &Connection) -> Result<()> {
        let aid = match self {
            Self::Text { .. } => return Ok(()),
            Self::Media { attachment_id, .. } | Self::File { attachment_id, .. } => *attachment_id,
        };
        if let Some(id) = aid {
            let exists: bool = conn
                .prepare_cached("SELECT EXISTS(SELECT 1 FROM attachments WHERE id=?)")?
                .query_row([id], |row| row.get(0))?;
            if !exists {
                return Err(Error::bad(format!("attachment {id} does not exist")));
            }
        }
        Ok(())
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
    _protocol: Protocol,
    modalities: &Value,
) -> Result<()> {
    require(modalities, "text")?;
    let parts = content
        .as_array()
        .filter(|parts| !parts.is_empty())
        .ok_or_else(|| Error::bad("content must be a nonempty array"))?;
    for (index, part) in parts.iter().enumerate() {
        ContentBlock::parse(part)
            .and_then(|block| block.verify_exists(conn))
            .map_err(|e| at_part(index, e))?;
    }
    Ok(())
}

// Structural validation only: unsupported media/file modalities degrade gracefully to text at wire time.
pub fn check_parts(
    conn: &Connection,
    content: &Value,
    _protocol: Protocol,
    modalities: &Value,
) -> Result<()> {
    require(modalities, "text")?;
    if content.is_string() {
        return Ok(());
    }
    let parts = content
        .as_array()
        .ok_or_else(|| Error::bad("expected text or content parts"))?;
    for (index, part) in parts.iter().enumerate() {
        let checked = match part["type"].as_str() {
            Some("input_text" | "output_text" | "refusal" | "reasoning_text" | "summary_text") => {
                Ok(())
            }
            _ => ContentBlock::parse(part).and_then(|block| block.verify_exists(conn)),
        };
        checked.map_err(|e| at_part(index, e))?;
    }
    Ok(())
}

pub fn check_event(
    conn: &Connection,
    content: &Value,
    protocol: Protocol,
    modalities: &Value,
) -> Result<()> {
    require(modalities, "text")?;
    check_parts(conn, content, protocol, modalities)
}

#[derive(Default)]
pub struct ValidationCache {
    pub(crate) materialized_tip: Option<(BranchId, CommitId)>,
    entries: std::collections::HashMap<BranchId, (ModelId, Protocol, String, i64)>,
}

impl ValidationCache {
    pub fn get_prefix(
        &self,
        bid: BranchId,
        model: ModelId,
        protocol: Protocol,
        modalities: &str,
        end: i64,
    ) -> i64 {
        match self.entries.get(&bid) {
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
        bid: BranchId,
        model: ModelId,
        protocol: Protocol,
        modalities: String,
        end: i64,
    ) {
        if !self.entries.contains_key(&bid)
            && self.entries.len() >= 256
            && let Some(evict) = self.entries.keys().next().copied()
        {
            self.entries.remove(&evict);
        }
        self.entries.insert(bid, (model, protocol, modalities, end));
    }

    pub fn truncate_to(&mut self, bid: BranchId, prefix: i64) {
        if let Some((_, _, _, end)) = self.entries.get_mut(&bid) {
            *end = (*end).min(prefix);
        }
    }

    pub fn invalidate(&mut self, bid: BranchId) {
        self.entries.remove(&bid);
        if self.materialized_tip.is_some_and(|(id, _)| id == bid) {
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
    bid: BranchId,
    model: ModelId,
    protocol: Protocol,
    modalities: &Value,
    end: i64,
    head: Option<CommitId>,
) -> Result<()> {
    let modalities_key = modalities.to_string();
    let prefix = tx
        .validation_cache
        .get_prefix(bid, model, protocol, &modalities_key, end);
    check_branch_after(tx, bid, protocol, modalities, prefix, head)?;
    tx.validation_cache
        .record(bid, model, protocol, modalities_key, end);
    Ok(())
}

pub fn check_branch(
    conn: &Connection,
    bid: BranchId,
    protocol: Protocol,
    modalities: &Value,
) -> Result<()> {
    let head_commit: Option<CommitId> = conn
        .prepare_cached("SELECT head_commit_id FROM branches WHERE id=? AND deleted=0")?
        .query_row([bid], |r| r.get(0))
        .optional()?
        .flatten();
    check_branch_after(conn, bid, protocol, modalities, 0, head_commit)
}

fn check_branch_after(
    conn: &Connection,
    bid: BranchId,
    protocol: Protocol,
    modalities: &Value,
    position: i64,
    head_commit: Option<CommitId>,
) -> Result<()> {
    let queries = [
        "SELECT i.id,i.kind,i.payload FROM branch_context c JOIN items i ON i.id=c.item_id
         WHERE c.branch_id=?1 AND c.position>?2 AND i.kind IN ('user_message','codemode_event','external_event','assistant_message','reasoning','function_call_output')
         ORDER BY c.position",
        if head_commit.is_some() {
            "WITH eligible(id) AS MATERIALIZED (
                 SELECT id FROM llm_calls WHERE input_head=?2
                 UNION
                 SELECT lc.id FROM branch_context ac INDEXED BY branch_context_by_commit
                 CROSS JOIN items ai ON ai.id=ac.item_id
                 CROSS JOIN llm_calls lc ON lc.id=ai.llm_call_id
                 WHERE ac.branch_id=?1 AND ac.commit_id=?2
             )
             SELECT r.id,r.kind,r.payload FROM eligible e
             CROSS JOIN items c INDEXED BY items_by_llm_call ON c.llm_call_id=e.id
             CROSS JOIN items r INDEXED BY items_by_target ON r.target_id=c.id
             WHERE c.branch_id=?1 AND c.kind='function_call'
               AND r.branch_id=c.branch_id AND r.kind='function_call_output'
               AND NOT EXISTS (SELECT 1 FROM commits n WHERE n.item_id=c.id)
             ORDER BY c.id"
        } else {
            "SELECT r.id,r.kind,r.payload FROM items c JOIN items r ON r.branch_id=c.branch_id AND r.target_id=c.id AND r.kind='function_call_output'
             WHERE c.branch_id=?1 AND c.kind='function_call'
               AND NOT EXISTS (SELECT 1 FROM commits n WHERE n.item_id=c.id)
               AND EXISTS (SELECT 1 FROM llm_calls lc WHERE lc.id=c.llm_call_id AND lc.input_head IS ?2)
             ORDER BY c.id"
        },
        "SELECT i.id,i.kind,i.payload FROM pending_inputs p JOIN items i ON i.id=p.item_id
         WHERE p.branch_id=?1 ORDER BY p.item_id",
    ];
    let validator = validation::Validator::new(conn, modalities);
    for (index, query) in queries.into_iter().enumerate() {
        let mut stmt = conn.prepare_cached(query)?;
        let mut rows = match index {
            0 => stmt.query((bid, position))?,
            1 => stmt.query(rusqlite::params![bid, head_commit])?,
            _ => stmt.query([bid])?,
        };
        while let Some(row) = rows.next()? {
            let id: crate::id::ItemId = row.get(0)?;
            let kind: &str = row
                .get_ref(1)?
                .as_str()
                .map_err(|e| Error::internal(e.to_string()))?;
            if let Ok(raw) = row.get_ref(2)?.as_bytes()
                && validator.accepts(kind, raw)
            {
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
                return Err(bad_to_conflict("item", id, err));
            }
        }
    }
    // Validate active context_snapshot commits structurally.
    {
        let mut stmt = conn.prepare_cached(
            "SELECT n.id, n.payload FROM branch_context c
             JOIN commits n ON n.id=c.commit_id
             WHERE c.branch_id=?1 AND c.position>?2 AND c.kind='context_snapshot'
             ORDER BY c.position",
        )?;
        let mut rows = stmt.query((bid, position))?;
        while let Some(row) = rows.next()? {
            let cid: CommitId = row.get(0)?;
            let payload: Value = row.get(1)?;
            if let Err(err) = validate_message(conn, &payload["content"], protocol, modalities) {
                return Err(bad_to_conflict("context_snapshot", cid, err));
            }
        }
    }
    Ok(())
}

fn bad_to_conflict(label: &str, id: impl std::fmt::Display, err: Error) -> Error {
    let status = if err.0 == StatusCode::BAD_REQUEST {
        StatusCode::CONFLICT
    } else {
        err.0
    };
    Error(status, format!("{label} {id}: {err}"))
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
    filename: String,
    byte_len: i64,
    content_hash: String,
    vfs_path: Option<String>,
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
        let (matches, next) = app
            .db
            .call(move |s| {
                let mut stmt = s.conn.prepare_cached(
                    "SELECT id,mime_type,filename,byte_len,lower(hex(content_hash)),vfs_path,created_at,local_present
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
                        filename: row.get(2)?,
                        byte_len: row.get(3)?,
                        content_hash: row.get(4)?,
                        vfs_path: row.get(5)?,
                        created_at: row.get(6)?,
                        referenced,
                        local_present: row.get(7)?,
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
        "SELECT EXISTS(SELECT 1 FROM pending_inputs p WHERE p.item_id = a.item_id),
                EXISTS(SELECT 1 FROM commits c WHERE c.item_id = a.item_id OR c.id = a.item_id),
                EXISTS(SELECT 1 FROM items i
                       JOIN branches b ON b.id = i.branch_id AND b.deleted = 0
                       WHERE i.id = a.item_id
                         AND NOT EXISTS(SELECT 1 FROM items w WHERE w.branch_id = i.branch_id
                                        AND w.kind = 'withdrawal' AND w.target_id = i.id))
         FROM item_attachments a
         WHERE a.attachment_id = ?1",
    )?;
    let mut rows = stmt.query([id])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, bool>(0)? {
            return Ok(Some(
                "attachment is still referenced by pending branch input",
            ));
        }
        if row.get::<_, bool>(1)? {
            return Ok(Some(
                "attachment is still referenced by a commit in the graph",
            ));
        }
        if row.get::<_, bool>(2)? {
            return Ok(Some(
                "attachment is still referenced by an active branch item",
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
    blobs::has_missing_blobs(conn)
}

/// Pins immutable `blob_hash`, `mime_type`, and `byte_len` onto any `vfs_path`-only media/file
/// content parts at message ingest so subsequent VFS edits or deletions cannot retroactively
/// mutate historical messages, break Prompt Cache prefixes, or let GC drop the backing blob.
pub fn pin_vfs_media_parts(conn: &Connection, content: &mut Value) {
    let Some(parts) = content.as_array_mut() else {
        return;
    };
    for part in parts {
        let Some(obj) = part.as_object_mut() else {
            continue;
        };
        let is_media = matches!(
            obj.get("type").and_then(Value::as_str),
            Some("image" | "audio" | "video" | "file")
        );
        if !is_media {
            continue;
        }
        let has_hash = obj
            .get("blob_hash")
            .and_then(Value::as_str)
            .is_some_and(|s| parse_hex_32(s).is_some());
        if has_hash {
            continue;
        }
        let Some(raw_vp) = obj
            .get("vfs_path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let Ok(vp) = crate::vfs::normalize_path(raw_vp) else {
            continue;
        };
        if let Ok(Some((hash_hex, mime, blen))) = conn
            .prepare_cached(
                "SELECT lower(hex(content_hash)), mime_type, byte_len
                 FROM vfs_entries
                 WHERE path=?1 AND entry_type='file' AND deleted=0 AND content_hash IS NOT NULL",
            )
            .and_then(|mut st| {
                st.query_row([&vp], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                })
                .optional()
            })
        {
            obj.insert("blob_hash".into(), Value::String(hash_hex));
            if !mime.is_empty()
                && obj
                    .get("mime_type")
                    .and_then(Value::as_str)
                    .is_none_or(|s| s.trim().is_empty())
            {
                obj.insert("mime_type".into(), Value::String(mime));
            }
            if obj.get("byte_len").and_then(Value::as_i64).is_none() {
                obj.insert("byte_len".into(), Value::from(blen));
            }
            if obj
                .get("filename")
                .and_then(Value::as_str)
                .is_none_or(|s| s.trim().is_empty())
            {
                let bn = crate::vfs::base_name(&vp);
                if !bn.is_empty() {
                    obj.insert("filename".into(), Value::String(bn));
                }
            }
        }
    }
}

pub fn missing_branch_context_blobs(
    conn: &Connection,
    bid: BranchId,
) -> Result<Vec<([u8; 32], Option<i64>)>> {
    use std::collections::BTreeMap;
    let mut needed: BTreeMap<[u8; 32], Option<i64>> = BTreeMap::new();
    let collect_parts = |val: &Value, needed: &mut BTreeMap<[u8; 32], Option<i64>>| {
        let Some(parts) = val
            .get("content")
            .or_else(|| val.get("output"))
            .and_then(Value::as_array)
        else {
            return;
        };
        for part in parts {
            let kind = part.get("type").and_then(Value::as_str).unwrap_or("");
            if !matches!(kind, "image" | "audio" | "video" | "file") {
                continue;
            }
            let meta = resolve_part_media_meta(conn, part);
            if let Some(ref h_hex) = meta.blob_hash
                && let Some(h) = parse_hex_32(h_hex)
            {
                needed.entry(h).or_insert(meta.byte_len);
            }
        }
    };

    {
        let mut st = conn.prepare_cached(
            "SELECT CASE c.kind WHEN 'message_item' THEN i.payload ELSE n.payload END
             FROM branch_context c
             LEFT JOIN items i ON i.id = c.item_id
             LEFT JOIN commits n ON n.id = c.commit_id
             WHERE c.branch_id = ?1
             UNION ALL
             SELECT i.payload
             FROM pending_inputs p
             JOIN items i ON i.id = p.item_id
             WHERE p.branch_id = ?1",
        )?;
        let mut rows = st.query([bid])?;
        while let Some(r) = rows.next()? {
            let raw: Option<String> = r.get(0)?;
            if let Some(s) = raw
                && (s.contains("blob_hash") || s.contains("vfs_path"))
                && let Ok(val) = serde_json::from_str::<Value>(&s)
            {
                collect_parts(&val, &mut needed);
            }
        }
    }

    let mut missing = Vec::new();
    for (h, bl) in needed {
        if !blobs::blob_present(conn, &h, bl)? {
            missing.push((h, bl));
        }
    }
    Ok(missing)
}

pub fn missing_branch_context_attachments(
    conn: &Connection,
    bid: BranchId,
) -> Result<Vec<AttachmentId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT DISTINCT a.id
         FROM item_attachments ia
         JOIN attachments a INDEXED BY attachments_missing ON a.id = ia.attachment_id AND a.local_present = 0
         WHERE EXISTS (SELECT 1 FROM branch_context c WHERE c.branch_id = ?1 AND (c.item_id = ia.item_id OR c.commit_id = ia.item_id))
            OR EXISTS (SELECT 1 FROM pending_inputs p WHERE p.branch_id = ?1 AND p.item_id = ia.item_id)
         ORDER BY a.id",
    )?;
    let missing = stmt
        .query_map([bid], |r| r.get(0))?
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
    let mut stmt = conn.prepare_cached(
        "SELECT mime_type, filename, content_hash, byte_len, vfs_path FROM attachments WHERE id=?",
    )?;
    let mut refs = Vec::new();
    for id in ids {
        if let Some((mime_type, filename, hash_blob, byte_len, vfs_path)) = stmt
            .query_row([id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, Option<String>>(4)?,
                ))
            })
            .optional()?
        {
            let content_hash: [u8; 32] = hash_blob
                .try_into()
                .map_err(|_| Error::internal("invalid stored attachment hash length"))?;
            let blob_data = if byte_len <= 65536 {
                crate::blobs::read_bytes(conn, &content_hash).ok().flatten()
            } else {
                None
            };
            refs.push(crate::cluster::ledger::AttachmentRef {
                id,
                mime_type,
                filename,
                content_hash,
                byte_len,
                vfs_path,
                blob_data,
            });
        }
    }
    Ok(refs)
}
