mod source;
pub use source::BlobSource;
pub(crate) use source::{require_workspace_read, require_workspace_write, resolve_source};
mod reader;
mod stream;
mod validation;
use mygo_model::input::media_kind;
use mygo_types::{
    BlobOwnerKind, ResolvedBlobRef,
    id::{EntryId, InboxId, RevisionId, UploadId},
};
pub(crate) use reader::MediaBlob;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use tokio::sync::SemaphorePermit;
pub use validation::filename;

use crate::{
    Error, Result,
    blobs::{self, PreparedBlob},
    mime_types::any_concrete_mime,
    store::{Db, DbTx},
};

use crate::principal::LOCAL_PRINCIPAL;

const MAX_PARTS: usize = 1024;
pub const UPLOAD_TTL_MS: i64 = 24 * 60 * 60 * 1000;
const SIGNATURE_BYTES: usize = 4096;

pub fn attachment_mime(raw: &str) -> Result<mime::Mime> {
    let mime = any_concrete_mime(raw)?;
    if !matches!(mime.type_().as_str(), "image" | "audio" | "video") {
        return Err(Error::bad("expected an image, audio or video MIME type"));
    }
    Ok(mime)
}

impl Db {
    pub async fn record_upload(
        &self,
        blob: PreparedBlob,
        mime: String,
        filename: String,
        principal: String,
        permits: (SemaphorePermit<'static>, SemaphorePermit<'static>),
    ) -> Result<Value> {
        self.write(
            move |tx| {
                let _permits = permits;
                let (id, r, expires_at) = new_upload(tx, &blob, &mime, &filename, &principal)?;
                Ok(json!({
                    "upload_id":id, "mime_type":r.mime_type, "filename":r.filename,
                    "byte_len":r.byte_len, "expires_at":expires_at,
                }))
            },
            |_, v| Ok(v),
        )
        .await
    }

    pub async fn save_media_file(
        &self,
        source: BlobSource,
        path: String,
        base_revision: Option<RevisionId>,
        principal: String,
    ) -> Result<crate::vfs::VfsEntryInfo> {
        if source.owner_kind != BlobOwnerKind::TempUpload {
            let (r, present) = self
                .download_source_info(source.clone(), principal.clone())
                .await?;
            if !present {
                self.hydrate(r.hash).await?;
            }
        }
        self.write(
            move |tx| {
                crate::media::require_workspace_write(tx, &principal)?;
                let r = crate::media::resolve_source(tx, &source, &principal)?;
                crate::vfs::write_file_from_source(tx, &path, &r, base_revision.as_slice())
            },
            |s, entry| {
                s.publish_global(
                    "vfs.updated",
                    json!({
                        "path":entry.path, "entry_id":entry.entry_id,
                        "revision_id":entry.revision_id, "op":"write",
                    }),
                );
                if crate::vfs::is_skill_descendant(&entry.path) {
                    s.publish_global("skills.updated", json!({"path":entry.path}));
                }
                Ok(entry)
            },
        )
        .await
    }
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
    source::require_active_caller(tx, principal)?;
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
    let expires = mygo_base::utc::now_ms() + UPLOAD_TTL_MS;
    blobs::stage(
        tx,
        "temp_upload",
        id.as_str(),
        "",
        &reference,
        principal,
        expires,
    )?;
    Ok((id, reference, expires))
}

pub(crate) fn save_prepared_upload(
    tx: &mut DbTx<'_>,
    blob: &PreparedBlob,
    mime: &str,
    filename: &str,
    principal: &str,
) -> Result<UploadId> {
    new_upload(tx, blob, mime, filename, principal).map(|(id, _, _)| id)
}

fn at_part(index: usize, error: Error) -> Error {
    Error::new(error.0, format!("content[{index}]: {error}"))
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
        owner_kind: field("owner_kind", 16)?.parse().map_err(Error::bad)?,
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
        crate::media::require_workspace_read(conn, principal)?;
    }
    source_for_part(conn, part)
}

// A resource can contain a text prefix and links to other files. Resolve the
// revision again instead of taking a digest from a replicated observation.
pub(crate) fn missing_resources(
    conn: &Connection,
    observed: &[crate::graph::Observation],
    expected_present: bool,
) -> Result<BTreeSet<[u8; 32]>> {
    let mut hashes = BTreeSet::new();
    if !blobs::has_missing_blobs(conn)? {
        return Ok(hashes);
    }
    for obs in observed {
        for dep in obs.deps_json.as_array().into_iter().flatten() {
            if dep["target_kind"] != "revision_bytes"
                || dep["local_present"] != expected_present
                || dep["hash"].is_null()
            {
                continue;
            }
            let rev = dep["target_id"]
                .as_str()
                .ok_or_else(|| Error::bad("invalid revision dependency"))?
                .parse()
                .map_err(Error::bad)?;
            let r = match resolve_source(conn, &BlobSource::revision(rev), LOCAL_PRINCIPAL) {
                Err(e) if e.is_not_found() => continue,
                x => x?,
            };
            if !blobs::blob_present(conn, &r.hash, Some(r.byte_len))? {
                hashes.insert(r.hash);
            }
        }
    }
    Ok(hashes)
}

pub(crate) fn input_parts(
    conn: &Connection,
    parts: &[Value],
    principal: &str,
) -> Result<Vec<crate::store::retention::Part>> {
    if parts.len() > MAX_PARTS {
        return Err(Error::bad("too many media parts"));
    }
    let mut refs = Vec::new();
    for part in parts
        .iter()
        .filter(|p| media_kind(p).is_some() && p.get("upload_id").is_none())
    {
        let r = resolve_part(conn, part, principal)?;
        refs.push((r.hash, r.byte_len));
    }
    Ok(refs)
}

pub(crate) fn resolve_part(
    conn: &Connection,
    part: &Value,
    principal: &str,
) -> Result<ResolvedBlobRef> {
    let source = input_source(conn, part, principal)?;
    let reference = crate::media::resolve_source(conn, &source, principal)?;
    check_part_reference(conn, part, &reference)?;
    Ok(reference)
}

// Only database records and the internal resource renderer reach this path.
// All client inputs must go through input_source and resolve_source first.
pub(crate) fn resolve_replay_part(conn: &Connection, part: &Value) -> Result<ResolvedBlobRef> {
    let r = if let Some(raw) = part.get("source") {
        let source = source_object(raw)?;
        if source.owner_kind != BlobOwnerKind::Revision {
            return Err(Error::bad("invalid rendered media source"));
        }
        resolve_source(conn, &source, LOCAL_PRINCIPAL)?
    } else {
        stored_reference(part)?
    };
    check_part_reference(conn, part, &r)?;
    Ok(r)
}

pub(crate) fn stored_parts<'a>(kind: &'a str, payload: &'a Value) -> Result<&'a [Value]> {
    let (kind, body) = crate::graph::replay_message(kind, payload)?;
    let field = if kind == "tool_result"
        || (kind == "codemode_event" && body["type"] == "function_call_output")
    {
        "output"
    } else {
        "content"
    };
    Ok(body[field].as_array().map_or(&[], Vec::as_slice))
}

fn stored_reference(part: &Value) -> Result<ResolvedBlobRef> {
    let invalid = || Error::bad("invalid stored media metadata");
    let kind = media_kind(part).ok_or_else(invalid)?;
    let mime_type = part["mime_type"].as_str().ok_or_else(invalid)?;
    let filename = part["filename"].as_str().ok_or_else(invalid)?;
    let byte_len = part["byte_len"].as_i64().ok_or_else(invalid)?;
    if part.as_object().is_none_or(|m| m.len() != 5)
        || !(0..=mygo_types::MAX_BLOB_BYTES as i64).contains(&byte_len)
        || filename.len() > 255
        || filename.chars().any(char::is_control)
        || mime_type.len() > 255
    {
        return Err(invalid());
    }
    let mime = any_concrete_mime(mime_type)?;
    if kind != "file" && (byte_len == 0 || mime.type_().as_str() != kind) {
        return Err(invalid());
    }
    Ok(ResolvedBlobRef {
        hash: blobs::hex_decode_32(part["blob_hash"].as_str().ok_or_else(invalid)?)?,
        byte_len,
        mime_type: mime_type.into(),
        filename: filename.into(),
    })
}

pub(crate) fn attachments(kind: &str, payload: &Value) -> Result<Vec<([u8; 32], i64)>> {
    stored_parts(kind, payload)?
        .iter()
        .filter(|p| media_kind(p).is_some())
        .map(|p| {
            let r = stored_reference(p)?;
            Ok((r.hash, r.byte_len))
        })
        .collect()
}

pub(crate) fn acquire_parts(tx: &mut DbTx<'_>, parts: &[([u8; 32], i64)]) -> Result<()> {
    for ((hash, len), count) in crate::store::retention::counts(parts.iter().copied()) {
        blobs::acquire_count(tx, &hash, len, count)?;
    }
    Ok(())
}

pub(crate) fn bind_parts(tx: &mut DbTx<'_>, content: &mut Value, principal: &str) -> Result<()> {
    let Some(parts) = content.as_array_mut() else {
        return Ok(());
    };
    if parts.len() > MAX_PARTS {
        return Err(Error::bad("too many message parts"));
    }
    if parts.iter().any(|p| media_kind(p).is_some()) {
        require_workspace_write(tx, principal)?;
    }
    let mut uploads = BTreeSet::new();
    for (index, part) in parts.iter_mut().enumerate() {
        let Some(kind) = media_kind(part) else {
            continue;
        };
        let source = input_source(tx, part, principal).map_err(|e| at_part(index, e))?;
        let r = resolve_source(tx, &source, principal).map_err(|e| at_part(index, e))?;
        blobs::require_ready(tx, &r.hash, r.byte_len)?;
        check_part_reference(tx, part, &r).map_err(|e| at_part(index, e))?;
        if source.owner_kind == BlobOwnerKind::TempUpload {
            uploads.insert(source.owner_id);
        }
        *part = json!({"type":kind,"blob_hash":mygo_base::hex_encode(&r.hash),"byte_len":r.byte_len,"mime_type":r.mime_type,"filename":r.filename});
    }
    for id in uploads {
        if blobs::unstage(tx, "temp_upload", &id, principal)? != 1 {
            return Err(Error::conflict("upload expired"));
        }
    }
    Ok(())
}

pub(crate) fn inbox_holds(conn: &Connection, id: InboxId) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM inbox i JOIN branches b ON b.id=i.branch_id
        WHERE i.id=? AND b.deleted=0 AND i.withdrawn=0 AND i.consumed_by_message_id IS NULL",
        )?
        .exists([id])?)
}

pub(crate) fn release_parts(tx: &DbTx<'_>, parts: &[([u8; 32], i64)], start: usize) -> Result<()> {
    let parts = parts
        .get(start..)
        .ok_or_else(|| Error::conflict("invalid inbox retirement cursor"))?;
    for ((hash, len), count) in crate::store::retention::counts(parts.iter().copied()) {
        blobs::release(tx, &hash, len, count)?;
    }
    Ok(())
}
