mod merge;
pub(crate) mod skills_routes;
use crate::api::http::{ApiResult, Json, Query};
use crate::api::principal::MediaPrincipal;
use crate::{Error, Result, daemon::App};
use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use mygo_engine::vfs::{fork_snapshot, get_snapshot, hydrate, restore_snapshot};
use mygo_state::blobs;
use mygo_state::vfs::{
    VfsEntryInfo,
    access::{ListQuery, PreviewSource},
    command, current_revision, join, merge_parents, normalize_path, prepare_file, snapshot,
    validate_name,
};
use mygo_types::{
    BlobOwnerKind,
    id::{BranchId, EntryId, RevisionId, SnapshotId},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

const PREVIEW: usize = 64 * 1024;
const MAX_PREVIEW: usize = 8 * 1024 * 1024;
static WRITERS: Semaphore = Semaphore::const_new(2);

pub fn routes() -> Router<App> {
    Router::new()
        .route("/vfs", get(index))
        .route("/vfs/file", get(read).put(write).delete(delete))
        .route("/vfs/mkdir", post(make_dir))
        .route("/vfs/copy", post(copy))
        .route("/vfs/move", post(rename))
        .route("/vfs/import-nodefs", post(import_nodefs))
        .route("/entries/{id}", get(entry))
        .route("/entries/{id}/raw", get(raw))
        .route("/entries/{id}/merge", post(merge::merge))
        .route("/snapshots", get(snapshots).post(snapshot_create))
        .route("/snapshots/{id}", get(snapshot_get))
        .route("/snapshots/{id}/file", get(snapshot_file))
        .route("/snapshots/{id}/restore", post(restore))
        .route("/snapshots/{id}/fork", post(fork))
        .merge(skills_routes::routes())
}

async fn index(
    State(app): State<App>,
    actor: MediaPrincipal,
    Query(q): Query<ListQuery>,
) -> ApiResult<Json<Value>> {
    Ok(Json(app.db.vfs_index(q, actor.0).await?))
}

async fn entry(
    State(app): State<App>,
    actor: MediaPrincipal,
    Path(id): Path<EntryId>,
) -> ApiResult<Json<Value>> {
    Ok(Json(app.db.vfs_entry(id, actor.0).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawQuery {
    rev: Option<RevisionId>,
}
async fn raw(
    State(app): State<App>,
    Path(id): Path<String>,
    Query(q): Query<RawQuery>,
    principal: MediaPrincipal,
) -> ApiResult<Response> {
    let id: EntryId = crate::api::media::source_id(&id)?;
    let rev = app.db.file_revision(id, q.rev, principal.0.clone()).await?;
    crate::api::media::download_source(&app, &blobs::BlobSource::revision(rev), &principal.0)
        .await
        .map_err(Into::into)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadQuery {
    path: String,
    max_bytes: Option<usize>,
}

fn preview_limit(max: Option<usize>) -> Result<usize> {
    let n = max.unwrap_or(PREVIEW);
    if n > MAX_PREVIEW {
        return Err(Error::bad("preview limit exceeds 8 MiB"));
    }
    Ok(n)
}

async fn preview(
    app: &App,
    source: PreviewSource,
    actor: MediaPrincipal,
    hash: [u8; 32],
    limit: usize,
    entry: Value,
) -> Result<Response> {
    let (bytes, truncated) = app.db.preview_file(source, actor.0, hash, limit).await?;
    tokio::task::spawn_blocking(move || {
        let text = match std::str::from_utf8(&bytes) {
            Ok(s) => Some(s),
            Err(e) if truncated && e.error_len().is_none() => {
                std::str::from_utf8(&bytes[..e.valid_up_to()]).ok()
            }
            Err(_) => None,
        };
        let encoded = text.is_none().then(|| BASE64_STANDARD.encode(&bytes));
        Json(json!({
            "entry": entry, "truncated": truncated, "content": text,
            "is_binary": text.is_none(), "content_base64": encoded,
        }))
        .into_response()
    })
    .await
    .map_err(|e| Error::internal(e.to_string()))
}

async fn read(
    State(app): State<App>,
    actor: MediaPrincipal,
    Query(q): Query<ReadQuery>,
) -> ApiResult<Response> {
    let limit = preview_limit(q.max_bytes)?;
    let (mut e, hash) = app.db.get_readable_file(&q.path, &actor.0).await?;
    let source = PreviewSource::Revision(current_revision(&e)?);
    hydrate(app.engine.capabilities(), &e, hash).await?;
    e.local_present = true;
    preview(&app, source, actor, hash, limit, json!(e))
        .await
        .map_err(Into::into)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteReq {
    path: Option<String>,
    entry_id: Option<EntryId>,
    command_id: Option<String>,
    content: Option<String>,
    content_base64: Option<String>,
    mime_type: Option<String>,
    base_revision: Option<RevisionId>,
    parent_ids: Option<Vec<RevisionId>>,
    blob_hash: Option<String>,
}

async fn write(
    State(app): State<App>,
    actor: MediaPrincipal,
    headers: HeaderMap,
    body: Body,
) -> ApiResult<Json<Value>> {
    if !crate::api::http::is_json_content_type(&headers) {
        return Err(Error::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected a JSON body".into(),
        )
        .into());
    }
    let _slot = WRITERS.try_acquire().map_err(|_| {
        Error::new(
            StatusCode::TOO_MANY_REQUESTS,
            "VFS write capacity exhausted".into(),
        )
    })?;
    let body = to_bytes(body, 68 * 1024 * 1024).await.map_err(|_| {
        Error::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "VFS request exceeds 68 MiB".into(),
        )
    })?;
    let (path, entry_id, command_id, data, mime, parents, asserted) =
        tokio::task::spawn_blocking(move || -> Result<_> {
            let req: WriteReq = serde_json::from_slice(&body).map_err(|e| {
                #[derive(Deserialize)]
                struct Claim {
                    blob_hash: Option<serde::de::IgnoredAny>,
                    content: Option<serde::de::IgnoredAny>,
                    content_base64: Option<serde::de::IgnoredAny>,
                }
                if serde_json::from_slice::<Claim>(&body).is_ok_and(|c| {
                    c.blob_hash.is_some() && c.content.is_none() && c.content_base64.is_none()
                }) {
                    Error::forbidden("a digest requires an authorized source handle or fresh bytes")
                } else {
                    Error::bad(e.to_string())
                }
            })?;
            let data = match (req.content, req.content_base64) {
                (Some(text), None) => text.into_bytes(),
                (None, Some(b64)) => BASE64_STANDARD
                    .decode(b64.trim())
                    .map_err(|_| Error::bad("invalid base64 content"))?,
                (None, None) if req.blob_hash.is_some() => {
                    return Err(Error::forbidden(
                        "a digest requires an authorized source handle or fresh bytes",
                    ));
                }
                _ => {
                    return Err(Error::bad(
                        "supply exactly one of content or content_base64",
                    ));
                }
            };
            let path = req.path.as_deref().map(normalize_path).transpose()?;
            if path.is_none() && req.entry_id.is_none() {
                return Err(Error::bad("supply path or entry_id"));
            }
            if req.command_id.as_ref().is_some_and(|id| {
                id.is_empty() || id.len() > 128 || !id.bytes().all(|b| b.is_ascii_graphic())
            }) {
                return Err(Error::bad(
                    "command_id must contain 1..128 printable non-space ASCII characters",
                ));
            }
            let parents = match (req.base_revision, req.parent_ids) {
                (Some(rev), None) => vec![rev],
                (None, None) => vec![],
                (None, Some(ids)) => merge_parents(ids)?,
                (Some(_), Some(_)) => {
                    return Err(Error::bad("supply either base_revision or parent_ids"));
                }
            };
            Ok((
                path,
                req.entry_id,
                req.command_id,
                data,
                req.mime_type,
                parents,
                req.blob_hash,
            ))
        })
        .await
        .map_err(|e| Error::internal(e.to_string()))??;
    let blob = prepare_file(data).await?;
    if let Some(hex) = asserted
        && &blobs::hex_decode_32(&hex)? != blob.hash()
    {
        return Err(Error::bad("asserted blob hash does not match supplied bytes").into());
    }
    let command = command::FileCommand {
        path,
        entry_id,
        command_id,
        mime,
        parents,
    };
    Ok(Json(command.execute(&app.db, blob, actor.0).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteQuery {
    path: String,
    #[serde(default)]
    recursive: bool,
}
async fn delete(
    State(app): State<App>,
    actor: MediaPrincipal,
    Query(q): Query<DeleteQuery>,
) -> ApiResult<Json<Value>> {
    let n = app.db.remove_vfs(q.path, q.recursive, actor.0).await?;
    Ok(Json(json!({"removed":n})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PathReq {
    path: String,
}
async fn make_dir(
    State(app): State<App>,
    actor: MediaPrincipal,
    Json(req): Json<PathReq>,
) -> ApiResult<Json<VfsEntryInfo>> {
    Ok(Json(app.db.create_directory(req.path, actor.0).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Transfer {
    from: String,
    to: String,
}
async fn transfer(
    app: App,
    req: Transfer,
    moving: bool,
    actor: MediaPrincipal,
) -> Result<Json<Value>> {
    let n = app
        .db
        .transfer_vfs(req.from, req.to, moving, actor.0)
        .await?;
    Ok(Json(if moving {
        json!({"moved":n})
    } else {
        json!({"copied":n})
    }))
}
async fn copy(
    State(app): State<App>,
    actor: MediaPrincipal,
    Json(req): Json<Transfer>,
) -> ApiResult<Json<Value>> {
    transfer(app, req, false, actor).await.map_err(Into::into)
}
async fn rename(
    State(app): State<App>,
    actor: MediaPrincipal,
    Json(req): Json<Transfer>,
) -> ApiResult<Json<Value>> {
    transfer(app, req, true, actor).await.map_err(Into::into)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Import {
    node: String,
    source_path: String,
    vfs_path: Option<String>,
    base_revision: Option<RevisionId>,
}
async fn import_nodefs(
    State(app): State<App>,
    actor: MediaPrincipal,
    Json(req): Json<Import>,
) -> ApiResult<(StatusCode, Json<VfsEntryInfo>)> {
    app.db.require_workspace_write(actor.0.clone()).await?;
    let _slot = WRITERS.try_acquire().map_err(|_| {
        Error::new(
            StatusCode::TOO_MANY_REQUESTS,
            "VFS write capacity exhausted".into(),
        )
    })?;
    let target = match req.vfs_path {
        Some(p) => normalize_path(&p)?,
        None => {
            let name = req.source_path.rsplit(['/', '\\']).next().unwrap_or("");
            validate_name(name)?;
            join("/files", name)
        }
    };
    let file = app
        .engine
        .read_host_node_file(&req.node, &req.source_path)
        .await?;
    let mime = file.mime;
    let b = prepare_file(file.bytes).await?;
    let e = app
        .db
        .import_file(target, b, mime, req.base_revision, actor.0)
        .await?;
    Ok((StatusCode::CREATED, Json(e)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapQuery {
    path: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotListQuery {
    path: Option<String>,
    entry_id: Option<EntryId>,
}
async fn snapshots(
    State(app): State<App>,
    actor: MediaPrincipal,
    Query(q): Query<SnapshotListQuery>,
) -> ApiResult<Json<Value>> {
    Ok(Json(
        app.db.snapshot_page(q.entry_id, q.path, actor.0).await?,
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapReq {
    path: String,
    branch_id: Option<BranchId>,
    #[serde(default)]
    label: String,
}
async fn snapshot_create(
    State(app): State<App>,
    actor: MediaPrincipal,
    Json(req): Json<SnapReq>,
) -> ApiResult<(StatusCode, Json<snapshot::VfsSnapshotView>)> {
    Ok((
        StatusCode::CREATED,
        Json(snapshot::create_as(&app.db, &req.path, req.branch_id, &req.label, &actor.0).await?),
    ))
}
async fn snapshot_get(
    State(app): State<App>,
    actor: MediaPrincipal,
    Path(id): Path<SnapshotId>,
) -> ApiResult<Response> {
    let snapshot = get_snapshot(app.engine.capabilities(), id, &actor.0).await?;
    tokio::task::spawn_blocking(move || Json(json!({"snapshot":snapshot})).into_response())
        .await
        .map_err(|e| Error::internal(e.to_string()))
        .map_err(Into::into)
}
async fn snapshot_file(
    State(app): State<App>,
    Path(id): Path<SnapshotId>,
    actor: MediaPrincipal,
    Query(q): Query<ReadQuery>,
) -> ApiResult<Response> {
    let limit = preview_limit(q.max_bytes)?;
    let view = get_snapshot(app.engine.capabilities(), id, &actor.0).await?;
    let e = view
        .entries
        .unwrap()
        .into_iter()
        .find(|e| e.path == q.path && e.kind == "file")
        .ok_or_else(|| Error::not_found("snapshot file missing"))?;
    let hash = blobs::hex_decode_32(e.content_hash.as_deref().unwrap())?;
    let revision = e.revision_id.unwrap();
    let len = e.byte_len;
    let present = app
        .db
        .snapshot_file_present(id, revision, hash, len, actor.0.clone())
        .await?;
    if !present {
        app.cluster
            .sync
            .ensure_blob_ref(
                BlobOwnerKind::Snapshot,
                id.as_str(),
                &snapshot::slot(revision),
                hash,
            )
            .await?;
    }
    preview(
        &app,
        PreviewSource::Snapshot(id, revision),
        actor,
        hash,
        limit,
        json!(e),
    )
    .await
    .map_err(Into::into)
}
async fn restore(
    State(app): State<App>,
    Path(id): Path<SnapshotId>,
    actor: MediaPrincipal,
    body: Bytes,
) -> ApiResult<Json<snapshot::VfsSnapshotView>> {
    let path = if body.is_empty() {
        None
    } else {
        serde_json::from_slice::<SnapQuery>(&body)
            .map_err(|e| Error::bad(e.to_string()))?
            .path
    };
    Ok(Json(
        restore_snapshot(app.engine.capabilities(), path.as_deref(), id, &actor.0).await?,
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForkReq {
    dest_path: String,
}
async fn fork(
    State(app): State<App>,
    Path(id): Path<SnapshotId>,
    actor: MediaPrincipal,
    Json(req): Json<ForkReq>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let dest = normalize_path(&req.dest_path)?;
    let count = fork_snapshot(app.engine.capabilities(), id, &dest, &actor.0).await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"snapshot_id":id,"dest_path":dest,"count":count})),
    ))
}
