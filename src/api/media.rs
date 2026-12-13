use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::StreamExt;
use mygo_types::{BlobOwnerKind, id::RevisionId};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::api::http::{ApiResult, Json, Query};
use crate::{Error, Result, daemon::App};
use mygo_state::blobs::{self, BlobSource};
use mygo_state::mime_types::any_concrete_mime;
use mygo_tools::limits::MAX_ATTACHMENT_BYTES;

use crate::api::principal::MediaPrincipal;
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
) -> ApiResult<Response> {
    let mut content_types = headers.get_all(header::CONTENT_TYPE).iter();
    let raw_mime = content_types
        .next()
        .map(|v| v.to_str().map_err(|_| Error::bad("invalid Content-Type")))
        .transpose()?
        .unwrap_or("application/octet-stream");
    if content_types.next().is_some() {
        return Err(Error::bad("expected one Content-Type").into());
    }
    let mime = any_concrete_mime(raw_mime)?.essence_str().to_owned();
    let name = query
        .filename
        .as_deref()
        .or_else(|| headers.get("x-filename").and_then(|v| v.to_str().ok()))
        .unwrap_or("");
    let filename = mygo_state::media::filename(name, &mime);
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
        return Err(limit().into());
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
            _ = app.stopping.cancelled() => return Err(Error::new(StatusCode::SERVICE_UNAVAILABLE,"daemon stopping".into()).into()),
            frame = stream.next() => frame,
        };
        let Some(frame) = frame else { break };
        let frame = frame.map_err(|_| Error::bad("incomplete upload body"))?;
        if frame.len() > MAX_ATTACHMENT_BYTES - received {
            return Err(limit().into());
        }
        if declared.is_some_and(|n| received + frame.len() > n) {
            return Err(Error::bad("upload differs from Content-Length").into());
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
        return Err(Error::bad("expected a complete, nonempty upload").into());
    }
    if !current.is_empty() {
        blocks.push(current.into());
    }
    let blob = blobs::prepare_blocks(blocks).await?;
    let saved = app
        .db
        .record_upload(blob, mime, filename, principal.0, (slot, budget))
        .await?;
    Ok((StatusCode::CREATED, Json(saved)).into_response())
}

async fn upload_raw(
    State(app): State<App>,
    Path(id): Path<String>,
    principal: MediaPrincipal,
) -> ApiResult<Response> {
    download_source(&app, &BlobSource::upload(source_id(&id)?), &principal.0)
        .await
        .map_err(Into::into)
}

async fn message_raw(
    State(app): State<App>,
    Path((id, idx)): Path<(String, usize)>,
    principal: MediaPrincipal,
) -> ApiResult<Response> {
    download_source(
        &app,
        &BlobSource::message_part(source_id(&id)?, idx),
        &principal.0,
    )
    .await
    .map_err(Into::into)
}

pub async fn download_source(app: &App, source: &BlobSource, principal: &str) -> Result<Response> {
    if source.owner_kind == BlobOwnerKind::Revision && source.slot.is_empty() {
        app.cluster
            .sync
            .hydrate_pending_revision(
                source.owner_id.parse().map_err(Error::bad)?,
                principal.to_owned(),
            )
            .await?;
    }
    let (r, present) = app
        .db
        .download_source_info(source.clone(), principal.to_owned())
        .await?;
    if !present {
        app.cluster
            .sync
            .ensure_blob_ref(source.owner_kind, &source.owner_id, &source.slot, r.hash)
            .await?;
    }
    let stream = app
        .db
        .open_download(source.clone(), principal.to_owned(), r)
        .await?;
    let mime = any_concrete_mime(&stream.reference().mime_type)?;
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
    let disposition = content_disposition(&stream.reference().filename, inline);
    let headers = [
        (
            header::CONTENT_TYPE,
            HeaderValue::from_str(mime).map_err(|_| Error::conflict("invalid stored MIME type"))?,
        ),
        (
            header::CONTENT_LENGTH,
            HeaderValue::from(stream.reference().byte_len as u64),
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
        Body::from_stream(stream.raw_chunks(app.db.clone())),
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

pub(crate) fn source_id<K: mygo_types::id::Prefix>(id: &str) -> Result<mygo_types::id::Id<K>> {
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
) -> ApiResult<(StatusCode, Json<Value>)> {
    let source = BlobSource::upload(source_id(&id)?);
    save(app, source, principal, input)
        .await
        .map_err(Into::into)
}

async fn save_message_part(
    State(app): State<App>,
    Path((id, idx)): Path<(String, usize)>,
    principal: MediaPrincipal,
    Json(input): Json<Save>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let source = BlobSource::message_part(source_id(&id)?, idx);
    save(app, source, principal, input)
        .await
        .map_err(Into::into)
}

async fn save(
    app: App,
    source: BlobSource,
    principal: MediaPrincipal,
    input: Save,
) -> Result<(StatusCode, Json<Value>)> {
    let entry = app
        .db
        .save_media_file(source, input.path, input.base_revision, principal.0)
        .await?;
    Ok((StatusCode::CREATED, Json(json!({"entry":entry}))))
}
