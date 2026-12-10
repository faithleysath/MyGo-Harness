mod messages;
mod parts;
mod routes;
mod stream;
mod validation;
pub(crate) mod wire;

pub(crate) use routes::{MediaPrincipal, download_source, routes, source_id, upload_pool_stats};
pub(super) use stream::MediaBlob;
pub(crate) use validation::{ValidationCache, check_branch, check_call_input};
pub(crate) use wire::RequestBodyStats;

use rusqlite::Connection;
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Duration};

use crate::{
    Error, Result,
    blobs::{self, BlobSource, PreparedBlob, ResolvedBlobRef},
    id::{EntryId, InboxId, MessageId, RevisionId, UploadId},
    model::Protocol,
    store::{Db, DbTx},
};

pub const LOCAL_PRINCIPAL: &str = "user";
pub(crate) const MAX_ATTACHMENT_BYTES: usize = blobs::MAX_BLOB_BYTES;
const MAX_PARTS: usize = 1024;
const UPLOAD_TTL_MS: i64 = 24 * 60 * 60 * 1000;
const SIGNATURE_BYTES: usize = 4096;

pub fn any_concrete_mime(raw: &str) -> Result<mime::Mime> {
    if raw.len() > 255 || raw.chars().any(char::is_control) {
        return Err(Error::bad("invalid MIME type"));
    }
    raw.trim()
        .parse::<mime::Mime>()
        .ok()
        .filter(|m| !m.essence_str().contains('*'))
        .ok_or_else(|| Error::bad("expected a concrete MIME type"))
}

pub fn attachment_mime(raw: &str) -> Result<mime::Mime> {
    let mime = any_concrete_mime(raw)?;
    if !matches!(mime.type_().as_str(), "image" | "audio" | "video") {
        return Err(Error::bad("expected an image, audio or video MIME type"));
    }
    Ok(mime)
}

fn new_upload(
    tx: &mut DbTx<'_>,
    blob: &PreparedBlob,
    mime: &str,
    filename: &str,
    principal: &str,
) -> Result<(UploadId, ResolvedBlobRef, i64)> {
    if blob.is_empty() || principal.is_empty() {
        return Err(Error::bad("an upload requires nonempty bytes and a caller"));
    }
    blobs::require_active_caller(tx, principal)?;
    let mime = any_concrete_mime(mime)?;
    let mime = mime.essence_str();
    validation::check_signature(mime, &blob.prefix(SIGNATURE_BYTES))?;
    let reference = ResolvedBlobRef {
        hash: blobs::store_prepared(tx, blob)?,
        byte_len: blob.len() as i64,
        mime_type: mime.to_owned(),
        filename: validation::filename(filename, mime),
    };
    let id = UploadId::new()?;
    let expires = crate::utc::now_ms() + UPLOAD_TTL_MS;
    blobs::insert_ref(
        tx,
        "temp_upload",
        id.as_str(),
        "",
        &reference,
        "local",
        Some(expires),
        principal,
    )?;
    Ok((id, reference, expires))
}

pub fn save_prepared_upload(
    tx: &mut DbTx<'_>,
    blob: &PreparedBlob,
    mime: &str,
    filename: &str,
    principal: &str,
) -> Result<UploadId> {
    new_upload(tx, blob, mime, filename, principal).map(|(id, _, _)| id)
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
    Error::new(error.0, format!("content[{index}]: {error}"))
}

fn media_kind(part: &Value) -> Option<&str> {
    part.get("type")?
        .as_str()
        .filter(|kind| matches!(*kind, "image" | "audio" | "video" | "file"))
}

fn source_object(raw: &Value) -> Result<BlobSource> {
    let fields = raw
        .as_object()
        .filter(|v| v.len() == 3)
        .ok_or_else(|| Error::bad("invalid media source"))?;
    let field = |key: &str, max: usize| -> Result<String> {
        fields
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| s.len() <= max)
            .map(str::to_owned)
            .ok_or_else(|| Error::bad(format!("invalid media source {key}")))
    };
    Ok(BlobSource {
        owner_kind: field("owner_kind", 16)?,
        owner_id: field("owner_id", 30)?,
        slot: field("slot", 20)?,
    })
}

fn source_for_part(conn: &Connection, part: &Value) -> Result<BlobSource> {
    let obj = part
        .as_object()
        .filter(|_| media_kind(part).is_some())
        .ok_or_else(|| Error::bad("expected a media or file part"))?;
    if obj.contains_key("blob_hash")
        && !["source", "entry_id", "upload_id", "vfs_path"]
            .iter()
            .any(|k| obj.contains_key(*k))
    {
        return Err(Error::forbidden(
            "a digest does not grant access to a media source",
        ));
    }
    if obj.keys().any(|key| {
        !matches!(
            key.as_str(),
            "type"
                | "source"
                | "entry_id"
                | "revision_id"
                | "upload_id"
                | "vfs_path"
                | "blob_hash"
                | "mime_type"
                | "filename"
                | "byte_len"
        )
    }) {
        return Err(Error::bad("unknown media part field"));
    }
    if ["source", "entry_id", "upload_id", "vfs_path"]
        .iter()
        .filter(|k| obj.contains_key(**k))
        .count()
        != 1
    {
        return Err(Error::bad("expected exactly one media source"));
    }
    if obj.contains_key("revision_id") && !obj.contains_key("entry_id") {
        return Err(Error::bad("revision_id requires entry_id"));
    }
    if let Some(raw) = obj.get("source") {
        return source_object(raw);
    }
    let field = |key: &str| -> Result<&str> {
        obj.get(key)
            .and_then(Value::as_str)
            .ok_or_else(|| Error::bad(format!("invalid {key}")))
    };
    if obj.contains_key("upload_id") {
        return Ok(BlobSource::upload(
            field("upload_id")?
                .parse::<UploadId>()
                .map_err(Error::bad)?,
        ));
    }
    let info = if obj.contains_key("entry_id") {
        let entry_id = field("entry_id")?.parse::<EntryId>().map_err(Error::bad)?;
        if obj.contains_key("revision_id") {
            let revision_id = field("revision_id")?
                .parse::<RevisionId>()
                .map_err(Error::bad)?;
            if !conn
                .prepare_cached("SELECT 1 FROM entry_revisions WHERE id=?1 AND entry_id=?2")?
                .exists((revision_id, entry_id))?
            {
                return Err(Error::not_found("file revision not found"));
            }
            return Ok(BlobSource::revision(revision_id));
        }
        crate::vfs::stat_by_id(conn, entry_id)?
    } else {
        crate::vfs::stat(conn, field("vfs_path")?)?
    }
    .ok_or_else(|| Error::not_found("media file not found"))?;
    if info.entry_type != "file" {
        return Err(Error::bad("media source must be a file"));
    }
    let rev = info
        .revision_id
        .filter(|_| info.heads.len() == 1)
        .ok_or_else(|| Error::conflict("select a file revision for this media part"))?;
    Ok(BlobSource::revision(rev))
}

fn check_part_reference(conn: &Connection, part: &Value, r: &ResolvedBlobRef) -> Result<()> {
    let kind = media_kind(part).ok_or_else(|| Error::bad("expected a media part"))?;
    let mime = any_concrete_mime(&r.mime_type)?;
    if kind != "file" && (r.byte_len == 0 || kind != mime.type_().as_str()) {
        return Err(Error::bad("media type or length conflicts with its source"));
    }
    if let Some(v) = part.get("blob_hash") {
        let hash =
            blobs::hex_decode_32(v.as_str().ok_or_else(|| Error::bad("invalid blob_hash"))?)?;
        if hash != r.hash {
            return Err(Error::conflict("digest differs from authorized source"));
        }
    }
    if let Some(v) = part.get("mime_type") {
        let claimed =
            any_concrete_mime(v.as_str().ok_or_else(|| Error::bad("invalid mime_type"))?)?;
        if claimed.essence_str() != mime.essence_str() {
            return Err(Error::bad("MIME type differs from source"));
        }
    }
    if part
        .get("filename")
        .is_some_and(|v| v.as_str() != Some(&r.filename))
        || part
            .get("byte_len")
            .is_some_and(|v| v.as_i64() != Some(r.byte_len))
    {
        return Err(Error::bad("file metadata differs from source"));
    }
    // A workspace can contain arbitrary file bytes. Check the actual prefix before any inline replay.
    if kind != "file"
        && let Some((prefix, _)) = blobs::read_prefix(conn, &r.hash, SIGNATURE_BYTES)?
    {
        validation::check_signature(mime.essence_str(), &prefix)?;
    }
    Ok(())
}

fn input_source(conn: &Connection, part: &Value, principal: &str) -> Result<BlobSource> {
    if part.get("vfs_path").is_some() || part.get("entry_id").is_some() {
        blobs::require_workspace_read(conn, principal)?;
    }
    source_for_part(conn, part)
}

pub fn resolve_part(conn: &Connection, part: &Value, principal: &str) -> Result<ResolvedBlobRef> {
    let source = input_source(conn, part, principal)?;
    let reference = blobs::resolve_source(conn, &source, principal)?;
    check_part_reference(conn, part, &reference)?;
    Ok(reference)
}

fn replay_inbox_ref(conn: &Connection, source: &BlobSource) -> Result<ResolvedBlobRef> {
    let id = source.owner_id.parse::<InboxId>().map_err(Error::bad)?;
    let idx = source
        .slot
        .parse::<usize>()
        .map_err(|_| Error::bad("invalid inbox part index"))?;
    if idx.to_string() != source.slot
        || !conn
            .prepare_cached("SELECT 1 FROM inbox WHERE id=?1 AND consumed_by_message_id IS NULL")?
            .exists([id])?
    {
        return Err(Error::conflict("inbox media pin has expired"));
    }
    blobs::lookup_ref(conn, "in_flight", id.as_str(), &source.slot)?
        .ok_or_else(|| Error::conflict("missing inbox media pin"))
}

/// The encoder calls this only on a stored message, a live inbox row or a server-rendered revision.
/// In particular, an external client cannot borrow another inbox's private staging pin.
pub(crate) fn resolve_replay_part(conn: &Connection, part: &Value) -> Result<ResolvedBlobRef> {
    let source = source_for_part(conn, part)?;
    let r = match source.owner_kind.as_str() {
        "in_flight" => replay_inbox_ref(conn, &source)?,
        "message_part" | "revision" => blobs::resolve_source(conn, &source, LOCAL_PRINCIPAL)?,
        _ => return Err(Error::conflict("model media needs an immutable source pin")),
    };
    check_part_reference(conn, part, &r)?;
    Ok(r)
}

#[derive(Clone, Copy)]
enum Owner {
    Message(MessageId),
    Inbox(InboxId),
}

impl Owner {
    fn source(self, index: usize) -> BlobSource {
        match self {
            Self::Message(id) => BlobSource::message_part(id, index),
            Self::Inbox(id) => BlobSource::inbox_part(id, index),
        }
    }
}

fn bind_parts(tx: &mut DbTx<'_>, owner: Owner, content: &mut Value, principal: &str) -> Result<()> {
    let Some(parts) = content.as_array_mut() else {
        return Ok(());
    };
    if parts.len() > MAX_PARTS {
        return Err(Error::bad("too many message parts"));
    }
    if parts.iter().any(|p| media_kind(p).is_some()) {
        blobs::require_workspace_write(tx, principal)?;
    }
    let mut uploads = BTreeSet::new();
    for (index, part) in parts.iter_mut().enumerate() {
        let Some(kind) = media_kind(part) else {
            continue;
        };
        let source = input_source(tx, part, principal).map_err(|e| at_part(index, e))?;
        let r = blobs::resolve_source(tx, &source, principal).map_err(|e| at_part(index, e))?;
        check_part_reference(tx, part, &r).map_err(|e| at_part(index, e))?;
        let pin = owner.source(index);
        match owner {
            Owner::Message(_) => blobs::put_ref(
                tx,
                &pin.owner_kind,
                &pin.owner_id,
                &pin.slot,
                &r,
                "workspace",
            )?,
            Owner::Inbox(_) => blobs::insert_ref(
                tx,
                "in_flight",
                &pin.owner_id,
                &pin.slot,
                &r,
                "local",
                None,
                principal,
            )?,
        }
        if source.owner_kind == "temp_upload" {
            uploads.insert(source.owner_id);
        }
        *part = json!({"type":kind,"source":pin});
    }
    // An upload may appear in several slots of one message. Consume it after all pins exist.
    for id in uploads {
        tx.prepare_cached("DELETE FROM blob_refs WHERE owner_kind='temp_upload' AND owner_id=?1 AND slot='' AND created_by=?2")?.execute((id, principal))?;
    }
    Ok(())
}

pub fn bind_message_parts(
    tx: &mut DbTx<'_>,
    id: MessageId,
    content: &mut Value,
    principal: &str,
) -> Result<()> {
    bind_parts(tx, Owner::Message(id), content, principal)
}

pub fn bind_inbox_parts(
    tx: &mut DbTx<'_>,
    id: InboxId,
    content: &mut Value,
    principal: &str,
) -> Result<()> {
    bind_parts(tx, Owner::Inbox(id), content, principal)
}

pub fn consume_inbox_parts(
    tx: &mut DbTx<'_>,
    inbox: InboxId,
    message: MessageId,
    content: &mut Value,
) -> Result<()> {
    if let Some(parts) = content.as_array_mut() {
        if parts.len() > MAX_PARTS {
            return Err(Error::bad("too many message parts"));
        }
        for (index, part) in parts.iter_mut().enumerate() {
            let Some(kind) = media_kind(part) else {
                continue;
            };
            let source = source_for_part(tx, part)?;
            if source.owner_kind != "in_flight"
                || source.owner_id != inbox.as_str()
                || source.slot != index.to_string()
            {
                return Err(Error::conflict(
                    "media slot does not belong to the consumed inbox row",
                ));
            }
            let r = replay_inbox_ref(tx, &source)?;
            let pin = BlobSource::message_part(message, index);
            blobs::put_ref(
                tx,
                "message_part",
                message.as_str(),
                &pin.slot,
                &r,
                "workspace",
            )?;
            *part = json!({"type":kind,"source":pin});
        }
    }
    release_inbox_parts(tx, inbox)
}

pub fn release_inbox_parts(tx: &mut DbTx<'_>, inbox: InboxId) -> Result<()> {
    tx.prepare_cached("DELETE FROM blob_refs WHERE owner_kind='in_flight' AND owner_id=?1")?
        .execute([inbox])?;
    Ok(())
}

pub fn can_send_inline_media(
    protocol: Protocol,
    modalities: &Value,
    kind: &str,
    mime: &str,
) -> bool {
    matches!(kind, "image" | "audio" | "video")
        && mime
            .split_once('/')
            .is_some_and(|(family, _)| family == kind)
        && require(modalities, kind).is_ok()
        && parts::check_protocol_mime(protocol, mime).is_ok()
}

fn file_placeholder(r: &ResolvedBlobRef, live_path: Option<&str>) -> String {
    let name = if r.filename.is_empty() {
        "file"
    } else {
        &r.filename
    };
    let description = format!("{name} ({}, {} bytes)", r.mime_type, r.byte_len);
    match live_path {
        Some(path) => {
            format!("[Attached file: {description}. Read the workspace copy at `{path}`.]")
        }
        None => format!(
            "[Attached file: {description}. The binary content was omitted from this request.]"
        ),
    }
}

pub async fn reap_orphan_blobs(db: Db, stopping: tokio_util::sync::CancellationToken) {
    let mut cursor = (i64::MIN, i64::MIN);
    let mut delay = Duration::ZERO;
    loop {
        tokio::select! {
            biased;
            _ = stopping.cancelled() => return,
            _ = tokio::time::sleep(delay) => (),
        }
        let cutoff = crate::utc::now_ms() - UPLOAD_TTL_MS;
        for _ in 0..16 {
            if stopping.is_cancelled() {
                return;
            }
            match db
                .write(
                    move |tx| {
                        let expired_plans =
                            crate::plans::expire_staged(tx, crate::utc::now_ms(), 8)?;
                        let (removed, next) = blobs::gc_batch(tx, cutoff, cursor, 64)?;
                        Ok((expired_plans == 8 || removed >= 64, next))
                    },
                    |_, result| Ok(result),
                )
                .await
            {
                Ok((_, Some(next))) => {
                    cursor = next;
                    delay = Duration::from_secs(1);
                }
                Ok((true, None)) => {
                    cursor = (i64::MIN, i64::MIN);
                    delay = Duration::from_secs(1);
                }
                Ok((false, None)) => {
                    cursor = (i64::MIN, i64::MIN);
                    delay = Duration::from_secs(3600);
                    break;
                }
                Err(e) => {
                    tracing::warn!(error=%e,"blob garbage collection failed");
                    delay = Duration::from_secs(60);
                    break;
                }
            }
            tokio::task::yield_now().await;
        }
    }
}
