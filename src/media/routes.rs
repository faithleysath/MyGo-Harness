use axum::{
    Router,
    body::{Body, Bytes},
    extract::{FromRequestParts, Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use super::{LOCAL_PRINCIPAL, MAX_ATTACHMENT_BYTES, MediaBlob, any_concrete_mime, new_upload};
use crate::{
    App, Error, Json, Query, Result,
    blobs::{self, BlobSource},
    id::RevisionId,
};

/// Populated by trusted internal dispatch. IPC and the authenticated HTTP listener represent the local user.
#[derive(Clone, Debug)]
pub(crate) struct MediaPrincipal(pub String);

impl<S: Sync> FromRequestParts<S> for MediaPrincipal {
    type Rejection = Error;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self> {
        let ctx = crate::delegation::current()?;
        let actor = parts
            .extensions
            .get::<Self>()
            .map(|p| p.0.as_str())
            .unwrap_or(LOCAL_PRINCIPAL);
        if actor.is_empty() {
            return Err(Error::forbidden("missing caller principal"));
        }
        if let crate::delegation::OriginPrincipal::RemoteNode { node_id } = &ctx.origin {
            let peer = format!("peer:{node_id}");
            if actor != peer && actor != LOCAL_PRINCIPAL {
                return Ok(Self(format!("{peer}/{actor}")));
            }
            return Ok(Self(peer));
        }
        Ok(Self(actor.to_owned()))
    }
}

pub fn routes() -> Router<App> {
    Router::new()
        .route("/uploads", post(upload))
        .route("/uploads/{id}/raw", get(upload_raw))
        .route("/uploads/{id}/save", post(save_upload))
        .route("/messages/{id}/parts/{idx}/raw", get(message_raw))
        .route("/messages/{id}/parts/{idx}/save", post(save_message_part))
}

const UPLOAD_CLIENTS: usize = 8;
const UPLOAD_BUDGET: usize = 2 * MAX_ATTACHMENT_BYTES;
const BLOCK_BYTES: usize = 64 * 1024;
static UPLOAD_SLOTS: Semaphore = Semaphore::const_new(UPLOAD_CLIENTS);
static UPLOAD_BYTES: Semaphore = Semaphore::const_new(UPLOAD_BUDGET);

pub(crate) fn upload_pool_stats() -> (usize, usize, usize, usize) {
    (
        UPLOAD_CLIENTS - UPLOAD_SLOTS.available_permits(),
        UPLOAD_CLIENTS,
        UPLOAD_BUDGET - UPLOAD_BYTES.available_permits(),
        UPLOAD_BUDGET,
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UploadQuery {
    filename: Option<String>,
}

async fn upload(
    State(app): State<App>,
    principal: MediaPrincipal,
    Query(query): Query<UploadQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let mut content_types = headers.get_all(header::CONTENT_TYPE).iter();
    let raw_mime = content_types
        .next()
        .map(|v| v.to_str().map_err(|_| Error::bad("invalid Content-Type")))
        .transpose()?
        .unwrap_or("application/octet-stream");
    if content_types.next().is_some() {
        return Err(Error::bad("expected one Content-Type"));
    }
    let mime = any_concrete_mime(raw_mime)?.essence_str().to_owned();
    let name = query
        .filename
        .as_deref()
        .or_else(|| headers.get("x-filename").and_then(|v| v.to_str().ok()))
        .unwrap_or("");
    let filename = super::validation::filename(name, &mime);
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .ok_or_else(|| Error::bad("invalid Content-Length"))
        })
        .transpose()?;
    let limit = || {
        Error::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "upload exceeds 50 MiB".into(),
        )
    };
    if declared.is_some_and(|n| n > MAX_ATTACHMENT_BYTES) {
        return Err(limit());
    }
    let busy = |_| {
        Error::new(
            StatusCode::TOO_MANY_REQUESTS,
            "upload capacity exhausted".into(),
        )
    };
    let slot = UPLOAD_SLOTS.try_acquire().map_err(busy)?;
    let mut budget = UPLOAD_BYTES
        .try_acquire_many(declared.unwrap_or(0) as u32)
        .map_err(busy)?;
    let mut blocks = Vec::<Bytes>::new();
    let mut current = Vec::<u8>::new();
    let mut received = 0usize;
    let mut stream = body.into_data_stream();
    loop {
        let frame = tokio::select! {
            biased;
            _ = app.stopping.cancelled() => return Err(Error::new(StatusCode::SERVICE_UNAVAILABLE,"daemon stopping".into())),
            frame = stream.next() => frame,
        };
        let Some(frame) = frame else { break };
        let frame = frame.map_err(|_| Error::bad("incomplete upload body"))?;
        if frame.len() > MAX_ATTACHMENT_BYTES - received {
            return Err(limit());
        }
        if declared.is_some_and(|n| received + frame.len() > n) {
            return Err(Error::bad("upload differs from Content-Length"));
        }
        let mut slice = frame.as_ref();
        while !slice.is_empty() {
            if current.capacity() == 0 {
                let cap = BLOCK_BYTES.min(declared.unwrap_or(MAX_ATTACHMENT_BYTES) - received);
                if declared.is_none() {
                    budget.merge(UPLOAD_BYTES.try_acquire_many(cap as u32).map_err(busy)?);
                }
                current = Vec::with_capacity(cap);
            }
            let n = slice.len().min(current.capacity() - current.len());
            current.extend_from_slice(&slice[..n]);
            received += n;
            slice = &slice[n..];
            if current.len() == current.capacity() {
                blocks.push(std::mem::take(&mut current).into());
            }
        }
    }
    if received == 0 || declared.is_some_and(|n| n != received) {
        return Err(Error::bad("expected a complete, nonempty upload"));
    }
    if !current.is_empty() {
        blocks.push(current.into());
    }
    let blob = blobs::prepare_blocks(blocks).await?;
    let saved = app.db.write(move |tx| {
        let _permits = (slot,budget);
        let (id,r,expires_at) = new_upload(tx,&blob,&mime,&filename,&principal.0)?;
        Ok(json!({"upload_id":id,"mime_type":r.mime_type,"filename":r.filename,"byte_len":r.byte_len,"expires_at":expires_at}))
    }, |_,v| Ok(v)).await?;
    Ok((StatusCode::CREATED, Json(saved)).into_response())
}

async fn upload_raw(
    State(app): State<App>,
    Path(id): Path<String>,
    principal: MediaPrincipal,
) -> Result<Response> {
    download_source(&app, &BlobSource::upload(source_id(&id)?), &principal.0).await
}

async fn message_raw(
    State(app): State<App>,
    Path((id, idx)): Path<(String, usize)>,
    principal: MediaPrincipal,
) -> Result<Response> {
    download_source(
        &app,
        &BlobSource::message_part(source_id(&id)?, idx),
        &principal.0,
    )
    .await
}

pub async fn download_source(app: &App, source: &BlobSource, principal: &str) -> Result<Response> {
    if source.owner_kind == "revision" && source.slot.is_empty() {
        app.cluster
            .sync
            .hydrate_pending_revision(
                source.owner_id.parse().map_err(Error::bad)?,
                principal.to_owned(),
            )
            .await?;
    }
    let (handle, actor) = (source.clone(), principal.to_owned());
    let (r, present) = app
        .db
        .call(move |s| {
            let r = blobs::resolve_source(&s.conn, &handle, &actor)?;
            let present = blobs::blob_present(&s.conn, &r.hash, Some(r.byte_len))?;
            Ok((r, present))
        })
        .await?;
    if !present {
        app.cluster
            .ensure_blob_ref(&source.owner_kind, &source.owner_id, &source.slot, r.hash)
            .await?;
    }
    // Recheck ownership after a peer fetch. A live entry or temporary upload can disappear meanwhile.
    let (handle, actor) = (source.clone(), principal.to_owned());
    let stream = app
        .db
        .call(move |s| {
            let current = blobs::resolve_source(&s.conn, &handle, &actor)?;
            if current != r {
                return Err(Error::conflict("media source changed during fetch"));
            }
            MediaBlob::from_resolved(&s.conn, current)
        })
        .await?;
    let mime = any_concrete_mime(&stream.reference.mime_type)?;
    let mime = mime.essence_str();
    let inline = matches!(
        mime,
        "image/png"
            | "image/jpeg"
            | "image/webp"
            | "image/gif"
            | "text/plain"
            | "audio/mpeg"
            | "audio/wav"
            | "video/mp4"
            | "video/webm"
    );
    let disposition = content_disposition(&stream.reference.filename, inline);
    let headers = [
        (
            header::CONTENT_TYPE,
            HeaderValue::from_str(mime).map_err(|_| Error::conflict("invalid stored MIME type"))?,
        ),
        (
            header::CONTENT_LENGTH,
            HeaderValue::from(stream.reference.byte_len as u64),
        ),
        (header::CONTENT_DISPOSITION, disposition),
        (
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(
                "sandbox; default-src 'none'; base-uri 'none'; form-action 'none'",
            ),
        ),
        (
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        ),
        (
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, no-store"),
        ),
    ];
    Ok((
        headers,
        Body::from_stream(stream.raw_chunks(app.db.clone(), source.clone(), principal.to_owned())),
    )
        .into_response())
}

fn content_disposition(filename: &str, inline: bool) -> HeaderValue {
    let disposition = if inline { "inline" } else { "attachment" };
    if filename.is_empty() {
        return HeaderValue::from_static(disposition);
    }
    let mut out = format!("{disposition}; filename=\"");
    for c in filename.chars() {
        out.push(
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ' ') {
                c
            } else {
                '_'
            },
        );
    }
    out.push_str("\"; filename*=UTF-8''");
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &b in filename.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 15) as usize] as char);
        }
    }
    HeaderValue::from_str(&out).unwrap_or(HeaderValue::from_static("attachment"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Save {
    path: String,
    base_revision: Option<RevisionId>,
}

pub(crate) fn source_id<K: crate::id::Prefix>(id: &str) -> Result<crate::id::Id<K>> {
    if blobs::hex_decode_32(id).is_ok() {
        return Err(Error::forbidden(
            "a digest does not grant access to a media source",
        ));
    }
    id.parse().map_err(Error::bad)
}

async fn save_upload(
    State(app): State<App>,
    Path(id): Path<String>,
    principal: MediaPrincipal,
    Json(input): Json<Save>,
) -> Result<(StatusCode, Json<Value>)> {
    let source = BlobSource::upload(source_id(&id)?);
    save(app, source, principal, input).await
}

async fn save_message_part(
    State(app): State<App>,
    Path((id, idx)): Path<(String, usize)>,
    principal: MediaPrincipal,
    Json(input): Json<Save>,
) -> Result<(StatusCode, Json<Value>)> {
    let source = BlobSource::message_part(source_id(&id)?, idx);
    save(app, source, principal, input).await
}

async fn save(
    app: App,
    source: BlobSource,
    principal: MediaPrincipal,
    input: Save,
) -> Result<(StatusCode, Json<Value>)> {
    let entry = app.db.write(move |tx| {
        blobs::require_workspace_write(tx,&principal.0)?;
        let r = blobs::resolve_source(tx,&source,&principal.0)?;
        crate::vfs::write_file_from_source(tx,&input.path,&r,input.base_revision.as_slice())
    },|s,entry| {
        s.publish_global("vfs.updated",json!({"path":entry.path,"entry_id":entry.entry_id,"revision_id":entry.revision_id,"op":"write"}));
        if entry.path.starts_with("/skills/") { s.publish_global("skills.updated",json!({"path":entry.path})); }
        Ok(entry)
    }).await?;
    Ok((StatusCode::CREATED, Json(json!({"entry":entry}))))
}
