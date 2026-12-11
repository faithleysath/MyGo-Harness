use super::*;
use crate::principal::BlobOwnerKind;
use crate::{
    Json, Query,
    id::{BranchId, SnapshotId},
    principal::MediaPrincipal,
};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use tokio::sync::Semaphore;

const PREVIEW: usize = 64 * 1024;
const MAX_PREVIEW: usize = 8 * 1024 * 1024;
pub(super) static WRITERS: Semaphore = Semaphore::const_new(2);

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
        .route("/entries/{id}/merge", post(super::merge::merge))
        .route("/snapshots", get(snapshots).post(snapshot_create))
        .route("/snapshots/{id}", get(snapshot_get))
        .route("/snapshots/{id}/file", get(snapshot_file))
        .route("/snapshots/{id}/restore", post(restore))
        .route("/snapshots/{id}/fork", post(fork))
        .merge(skills::routes())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    path: Option<String>,
    directory_id: Option<EntryId>,
    #[serde(default)]
    recursive: bool,
    glob: Option<String>,
    #[serde(default)]
    directory_index: bool,
    after: Option<EntryId>,
}
async fn index(
    State(app): State<App>,
    actor: MediaPrincipal,
    Query(q): Query<ListQuery>,
) -> Result<Json<Value>> {
    app.db.call(move |s| {
        let conn = &s.conn;
        blobs::require_workspace_read(conn, &actor.0)?;
        if q.directory_index {
            if q.directory_id.is_some() || q.path.is_some() || q.recursive || q.glob.is_some() {
                return Err(Error::bad("directory_index cannot be combined with a directory, path, recursive listing or glob"));
            }
            let (entries, next) = directory_page(conn, q.after)?;
            return Ok(Json(json!({"entries":entries,"next":next,"directory_id":null,"commit_cursor":crate::store::commit_cursor(conn)?})));
        }
        if q.after.is_some() { return Err(Error::bad("after requires directory_index")); }
        let (entries, directory_id) = if let Some(id) = q.directory_id {
            if q.path.is_some() || q.glob.is_some() { return Err(Error::bad("supply directory_id, path or glob")); }
            let (path, _) = projection::path_for_id(conn, id)?.ok_or_else(|| Error::not_found("directory not found"))?;
            (list(conn, &path, q.recursive)?, Some(id.to_string()))
        } else if let Some(pat) = q.glob {
            (glob(conn, &pat)?, None)
        } else {
            let path = normalize_path(q.path.as_deref().unwrap_or("/"))?;
            let directory = locate(conn, &path)?.map(|loc| match loc.node {
                Node::Root => String::new(), Node::Recovered => "/_recovered".into(), Node::Entry(id) => id.to_string(),
            });
            (list(conn, &path, q.recursive)?, directory)
        };
        Ok(Json(json!({"entries":entries,"directory_id":directory_id,"commit_cursor":crate::store::commit_cursor(conn)?})))
    }).await
}

async fn entry(
    State(app): State<App>,
    actor: MediaPrincipal,
    Path(id): Path<EntryId>,
) -> Result<Json<Value>> {
    app.db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &actor.0)?;
            let entry =
                stat_by_id(&s.conn, id)?.ok_or_else(|| Error::not_found("entry not found"))?;
            let mut view = json!(entry);
            view["commit_cursor"] = json!(crate::store::commit_cursor(&s.conn)?);
            Ok(Json(view))
        })
        .await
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
) -> Result<Response> {
    let id: EntryId = crate::media::source_id(&id)?;
    let reader = principal.0.clone();
    let rev=app.db.call(move|s|{
        blobs::require_workspace_read(&s.conn,&reader)?;
        if let Some(rev)=q.rev {
            let ok=s.conn.prepare_cached("SELECT 1 FROM entries e JOIN entry_revisions r ON r.entry_id=e.id WHERE e.id=? AND r.id=? AND e.kind='file' AND e.deleted=0")?.exists(params![id,rev])?;
            if !ok{return Err(Error::not_found("file revision missing"));}Ok(rev)
        }else{
            let e=stat_by_id(&s.conn,id)?.filter(|e|e.entry_type=="file").ok_or_else(||Error::not_found("file missing"))?;
            current_revision(&e)
        }
    }).await?;
    crate::media::download_source(&app, &blobs::BlobSource::revision(rev), &principal.0).await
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

enum PreviewSource {
    Revision(RevisionId),
    Snapshot(SnapshotId, String),
}

async fn preview(
    app: &App,
    source: PreviewSource,
    actor: MediaPrincipal,
    hash: [u8; 32],
    limit: usize,
    entry: Value,
) -> Result<Response> {
    let (bytes, truncated) = app
        .db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &actor.0)?;
            let reference = match source {
                PreviewSource::Revision(rev) => {
                    blobs::resolve_source(&s.conn, &blobs::BlobSource::revision(rev), &actor.0)?
                }
                PreviewSource::Snapshot(id, slot) => {
                    blobs::lookup_ref(&s.conn, BlobOwnerKind::Snapshot, id.as_str(), &slot)?
                        .ok_or_else(|| Error::conflict("snapshot file reference missing"))?
                }
            };
            if reference.hash != hash {
                return Err(Error::conflict("preview source changed"));
            }
            blobs::read_prefix(&s.conn, &hash, limit)?
                .ok_or_else(|| Error::conflict("file bytes unavailable locally"))
        })
        .await?;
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
) -> Result<Response> {
    let limit = preview_limit(q.max_bytes)?;
    let (mut e, hash) = get_readable_file(&app, &q.path, &actor.0).await?;
    let source = PreviewSource::Revision(current_revision(&e)?);
    hydrate(&app, &e, hash).await?;
    e.local_present = true;
    preview(&app, source, actor, hash, limit, json!(e)).await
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
) -> Result<Json<Value>> {
    if !crate::is_json_content_type(&headers) {
        return Err(Error::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected a JSON body".into(),
        ));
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
        return Err(Error::bad(
            "asserted blob hash does not match supplied bytes",
        ));
    }
    let command = command::FileCommand {
        path,
        entry_id,
        command_id,
        mime,
        parents,
    };
    app.db
        .write(
            move |tx| command.commit(tx, &blob, &actor.0),
            |s, saved| {
                if let Some(ack) = saved.event {
                    let path = saved.response["path"]
                        .as_str()
                        .expect("file response has a path");
                    changed(
                        s,
                        path,
                        "write",
                        json!({"entry_id":ack["entry_id"],"revision_id":ack["new_revision"]}),
                    );
                    if !ack["command_id"].is_null() {
                        s.publish_global("command.committed", ack);
                    }
                }
                Ok(Json(saved.response))
            },
        )
        .await
}

fn changed(s: &crate::store::Store, path: &str, op: &str, mut event: Value) {
    event["path"] = json!(path);
    event["op"] = json!(op);
    s.publish_global("vfs.updated", event);
    if path == "/skills" || path.starts_with("/skills/") {
        s.publish_global("skills.updated", json!({"path":path}));
    }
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
) -> Result<Json<Value>> {
    let path = normalize_path(&q.path)?;
    let n = app
        .db
        .write(
            move |tx| {
                blobs::require_workspace_write(tx, &actor.0)?;
                let n = remove(tx, &path, q.recursive)?;
                Ok((n, path))
            },
            |s, (n, p)| {
                if n > 0 {
                    changed(s, &p, "delete", json!({"removed":n}));
                }
                Ok(n)
            },
        )
        .await?;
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
) -> Result<Json<VfsEntryInfo>> {
    Ok(Json(
        app.db
            .write(
                move |tx| {
                    blobs::require_workspace_write(tx, &actor.0)?;
                    mkdir(tx, &req.path)
                },
                |s, e| {
                    changed(s, &e.path, "mkdir", json!({"entry_id":e.entry_id}));
                    Ok(e)
                },
            )
            .await?,
    ))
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
    let from = normalize_path(&req.from)?;
    let to = normalize_path(&req.to)?;
    let n = app
        .db
        .write(
            move |tx| {
                let n = if moving {
                    blobs::require_workspace_write(tx, &actor.0)?;
                    move_tree(tx, &from, &to)?
                } else {
                    copy_tree_as(tx, &from, &to, &actor.0)?
                };
                Ok((n, from, to))
            },
            move |s, (n, from, to)| {
                changed(
                    s,
                    &to,
                    if moving { "move" } else { "copy" },
                    json!({"from":from,"count":n}),
                );
                if moving
                    && (from == "/skills" || from.starts_with("/skills/"))
                    && !(to == "/skills" || to.starts_with("/skills/"))
                {
                    s.publish_global("skills.updated", json!({"path":from}));
                }
                Ok(n)
            },
        )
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
) -> Result<Json<Value>> {
    transfer(app, req, false, actor).await
}
async fn rename(
    State(app): State<App>,
    actor: MediaPrincipal,
    Json(req): Json<Transfer>,
) -> Result<Json<Value>> {
    transfer(app, req, true, actor).await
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
) -> Result<(StatusCode, Json<VfsEntryInfo>)> {
    let writer = actor.0.clone();
    app.db
        .call(move |s| blobs::require_workspace_write(&s.conn, &writer))
        .await?;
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
    let file = crate::host_files::read_host_node_file(&app, &req.node, &req.source_path).await?;
    let mime = file.mime;
    let b = prepare_file(file.bytes).await?;
    let e = app
        .db
        .write(
            move |tx| {
                Ok(write_prepared_as(
                    tx,
                    &target,
                    &b,
                    Some(&mime),
                    req.base_revision.as_slice(),
                    &actor.0,
                )?
                .entry)
            },
            |s, e| {
                changed(
                    s,
                    &e.path,
                    "import_nodefs",
                    json!({"entry_id":e.entry_id,"revision_id":e.revision_id}),
                );
                Ok(e)
            },
        )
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
) -> Result<Json<Value>> {
    app.db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &actor.0)?;
            let views = match (q.entry_id, q.path) {
                (Some(_), Some(_)) => return Err(Error::bad("supply entry_id or path")),
                (Some(id), None) => snapshot::list_by_entry(&s.conn, id)?,
                (None, path) => list_snapshots(&s.conn, path.as_deref().unwrap_or("/"))?,
            };
            Ok(Json(
                json!({"snapshots":views,"commit_cursor":crate::store::commit_cursor(&s.conn)?}),
            ))
        })
        .await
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
) -> Result<(StatusCode, Json<snapshot::VfsSnapshotView>)> {
    Ok((
        StatusCode::CREATED,
        Json(snapshot::create_as(&app, &req.path, req.branch_id, &req.label, &actor.0).await?),
    ))
}
async fn snapshot_get(
    State(app): State<App>,
    actor: MediaPrincipal,
    Path(id): Path<SnapshotId>,
) -> Result<Response> {
    let snapshot = get_snapshot(&app, id, &actor.0).await?;
    tokio::task::spawn_blocking(move || Json(json!({"snapshot":snapshot})).into_response())
        .await
        .map_err(|e| Error::internal(e.to_string()))
}
async fn snapshot_file(
    State(app): State<App>,
    Path(id): Path<SnapshotId>,
    actor: MediaPrincipal,
    Query(q): Query<ReadQuery>,
) -> Result<Response> {
    let limit = preview_limit(q.max_bytes)?;
    let view = get_snapshot(&app, id, &actor.0).await?;
    let e = view
        .entries
        .unwrap()
        .into_iter()
        .find(|e| e.path == q.path && e.kind == "file")
        .ok_or_else(|| Error::not_found("snapshot file missing"))?;
    let hash = blobs::hex_decode_32(e.content_hash.as_deref().unwrap())?;
    let slot = format!("entry:{}", e.revision_id.unwrap());
    let len = e.byte_len;
    let verify_slot = slot.clone();
    let reader = actor.0.clone();
    let present = app
        .db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &reader)?;
            blobs::lookup_ref(&s.conn, BlobOwnerKind::Snapshot, id.as_str(), &verify_slot)?
                .filter(|b| b.hash == hash && b.byte_len == len)
                .ok_or_else(|| Error::conflict("snapshot file reference missing"))?;
            blobs::blob_present(&s.conn, &hash, Some(len))
        })
        .await?;
    if !present {
        app.cluster
            .ensure_blob_ref(BlobOwnerKind::Snapshot, id.as_str(), &slot, hash)
            .await?;
    }
    preview(
        &app,
        PreviewSource::Snapshot(id, slot),
        actor,
        hash,
        limit,
        json!(e),
    )
    .await
}
async fn restore(
    State(app): State<App>,
    Path(id): Path<SnapshotId>,
    actor: MediaPrincipal,
    body: Bytes,
) -> Result<Json<snapshot::VfsSnapshotView>> {
    let path = if body.is_empty() {
        None
    } else {
        serde_json::from_slice::<SnapQuery>(&body)
            .map_err(|e| Error::bad(e.to_string()))?
            .path
    };
    Ok(Json(
        snapshot::materialize(&app, id, path.as_deref(), true, &actor.0)
            .await?
            .0,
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
) -> Result<(StatusCode, Json<Value>)> {
    let dest = normalize_path(&req.dest_path)?;
    let count = snapshot::materialize(&app, id, Some(&dest), false, &actor.0)
        .await?
        .1;
    Ok((
        StatusCode::CREATED,
        Json(json!({"snapshot_id":id,"dest_path":dest,"count":count})),
    ))
}
