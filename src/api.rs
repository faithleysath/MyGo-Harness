use crate::{
    App, Error, ErrorBody, Json, Query, Result, agent,
    cluster::exec::{DeleteGateGuard, WriterTarget},
    events,
    id::{BlockId, BranchId, CommitId, ItemId, ModelId, PointerId},
    store::{self, Branch, BranchStatus, branch},
    update::config::ReleaseSettings,
};
use axum::{
    Router,
    body::Body,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post, put},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use tokio::io::AsyncReadExt;

pub async fn authorize_tcp(
    State(token): State<Arc<str>>,
    mut request: Request,
    next: axum::middleware::Next,
) -> Response {
    let mut headers = request.headers().get_all(header::AUTHORIZATION).iter();
    let authorized = headers
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .is_some_and(|(scheme, credential)| {
            scheme.eq_ignore_ascii_case("Bearer")
                && bool::from(
                    token
                        .as_bytes()
                        .ct_eq(credential.trim_start_matches(' ').as_bytes()),
                )
        });
    if authorized && headers.next().is_none() {
        request
            .headers_mut()
            .remove(crate::extensions::runtime::SANDBOX_HEADER);
        next.run(request).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            Json(ErrorBody {
                error: "unauthorized".into(),
            }),
        )
            .into_response()
    }
}

async fn sandbox_guard(request: Request, next: axum::middleware::Next) -> Response {
    if request
        .headers()
        .contains_key(crate::extensions::runtime::SANDBOX_HEADER)
    {
        let path = request.uri().path();
        let is_read = matches!(*request.method(), axum::http::Method::GET | axum::http::Method::HEAD);
        let forbidden = path.starts_with("/nodes/")
            || path == "/vfs/import-nodefs"
            || (!is_read
                && (path == "/system"
                    || path.starts_with("/system/")
                    || path == "/settings"
                    || path.starts_with("/settings/")
                    || path == "/cluster"
                    || path.starts_with("/cluster/")))
            || (!is_read
                && path.starts_with("/extensions/")
                && (path.contains("/services/") || path.ends_with("/events")));
        if forbidden {
            return (
                StatusCode::FORBIDDEN,
                Json(ErrorBody {
                    error: format!("route {} {} is not permitted from sandbox", request.method(), path),
                }),
            )
                .into_response();
        }
    }
    next.run(request).await
}

pub fn routes(app: App) -> Router {
    let system = crate::system::routes(app.clone());
    Router::new()
        .route("/events", get(events::subscribe_global))
        .route(
            "/settings/release",
            get(get_release_settings).put(put_release_settings),
        )
        .route("/branches", get(list_branches).post(create_branch))
        .route(
            "/branches/{bid}",
            get(get_branch).patch(patch_branch).delete(delete_branch),
        )
        .route("/branches/{bid}/turns", post(create_turn))
        .route("/branches/{bid}/messages", post(enqueue).get(messages))
        .route("/branches/{bid}/messages/{mid}", delete(withdraw))
        .route(
            "/branches/{bid}/run",
            put(agent::start).post(agent::start).delete(agent::pause),
        )
        .route("/branches/{bid}/history", get(history))
        .route("/branches/{bid}/context", get(context))
        .route(
            "/branches/{bid}/events",
            get(events::subscribe).post(enqueue_external_event),
        )
        .route("/branches/{bid}/tasks", get(list_tasks))
        .route(
            "/branches/{bid}/tasks/{tid}",
            get(get_task).delete(kill_task),
        )
        .route("/nodes/{target}/fs/raw", get(read_node_fs_raw))
        .merge(crate::graph::routes())
        .merge(crate::blobs::routes())
        .merge(crate::vfs::routes())
        .merge(crate::blocks::routes())
        .merge(crate::extensions::routes())
        .merge(crate::cluster::api::routes())
        .merge(crate::catalog::routes())
        .merge(crate::mcp::routes())
        .merge(crate::mcp::diagnostics::routes())
        .merge(crate::media::routes())
        .merge(crate::calls::routes())
        .merge(crate::observability::routes())
        .with_state(app)
        .merge(system)
        .layer(axum::middleware::from_fn(sandbox_guard))
}

// The service owns this router until shutdown. Handler state only points back weakly.
pub fn bind_routes(app: &mut App) -> (Router, Arc<Router>) {
    let mut public = Router::new();
    let internal = Arc::new_cyclic(|weak| {
        app.internal_router = weak.clone();
        public = routes(app.clone());
        public
            .clone()
            .merge(crate::docs::openapi_route())
            .merge(crate::webui::asset_routes())
    });
    // Single-hop node proxy lives ONLY on the outer authenticated router, never on internal_router.
    let public = public.merge(crate::cluster::api::proxy_routes(app.clone()));
    (public, internal)
}

async fn get_release_settings(State(app): State<App>) -> Result<Json<ReleaseSettings>> {
    let settings = app.db.call(|s| Ok(ReleaseSettings::read(&s.conn)?)).await?;
    Ok(Json(settings))
}

async fn put_release_settings(
    State(app): State<App>,
    Json(settings): Json<ReleaseSettings>,
) -> Result<Json<ReleaseSettings>> {
    if !matches!(settings.release_channel.as_str(), "stable" | "prerelease") {
        return Err(Error::bad("invalid release channel"));
    }
    crate::update::config::release_sources(&settings.release_source)
        .map_err(|_| Error::bad("invalid release source"))?;
    let settings = app
        .db
        .call(move |s| {
            let changed = s.conn.execute(
                "UPDATE local_node SET release_channel=?1, release_source=?2 WHERE id=1",
                params![settings.release_channel, settings.release_source],
            )?;
            if changed == 0 {
                return Err(rusqlite::Error::QueryReturnedNoRows.into());
            }
            Ok(settings)
        })
        .await?;
    Ok(Json(settings))
}

type Document = Json<Map<String, Value>>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    model_id: Option<ModelId>,
    reasoning_effort: Option<String>,
    #[serde(default)]
    cache_ttl: Option<String>,
}

impl Selection {
    fn apply(self, fields: Map<String, Value>) -> Result<Self> {
        if fields.get("model_id").is_some_and(Value::is_null) {
            return Err(Error::bad("model_id cannot be null"));
        }
        let mut data = json!(self);
        data.as_object_mut().unwrap().extend(fields);
        serde_json::from_value(data).map_err(|e| Error::bad(e.to_string()))
    }

    fn validate(&self, conn: &Connection) -> Result<(Value, crate::model::Protocol)> {
        let Some(id) = self.model_id else {
            return Err(Error::bad("model_id is required"));
        };
        crate::catalog::validate_model_selection(
            conn,
            id,
            self.reasoning_effort.as_deref(),
            self.cache_ttl.as_deref(),
        )
    }
}

pub(crate) async fn sync_graph_if_clustered(app: &App) -> Result<()> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_graph_on_demand().await?;
    }
    Ok(())
}

fn parse_opt_id<T: std::str::FromStr<Err = String>>(
    fields: &mut Map<String, Value>,
    key: &str,
    expected_desc: &str,
    allow_null: bool,
) -> Result<Option<T>> {
    match fields.remove(key) {
        None => Ok(None),
        Some(Value::Null) if allow_null => Ok(None),
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| Error::bad(format!("{key} must be {expected_desc}")))?;
            Ok(Some(s.parse().map_err(|e: String| {
                Error::bad(format!("invalid {key}: {e}"))
            })?))
        }
    }
}

fn check_view_token(s: &store::Store, bid: BranchId, expected: Option<&str>) -> Result<String> {
    let view = s.view_token(bid);
    if let Some(exp) = expected
        && exp != view
    {
        return Err(Error::conflict("history view changed; reload from tail"));
    }
    Ok(view)
}

fn extract_title(fields: &mut Map<String, Value>) -> Result<Option<String>> {
    let Some(value) = fields.remove("title") else {
        return Ok(None);
    };
    let title = value
        .as_str()
        .ok_or_else(|| Error::bad("title must be a string"))?;
    if title.len() > 256 || title.contains('\0') {
        return Err(Error::bad("title must be at most 256 bytes without NUL"));
    }
    Ok(Some(title.to_owned()))
}

fn extract_extensions(fields: &mut Map<String, Value>) -> Result<Option<Vec<Value>>> {
    let Some(value) = fields
        .remove("attached_extensions")
        .or_else(|| fields.remove("extensions"))
    else {
        return Ok(None);
    };
    let arr = value
        .as_array()
        .ok_or_else(|| Error::bad("extensions must be a JSON array"))?;
    if arr.len() > 64 {
        return Err(Error::bad("at most 64 extensions per branch"));
    }
    for ext in arr {
        let valid = ext.as_str().is_some_and(|s| !s.trim().is_empty())
            || ext
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty());
        if !valid {
            return Err(Error::bad(
                "each extension entry must be a nonempty string id or object with string id",
            ));
        }
    }
    Ok(Some(arr.clone()))
}

fn validate_canvas_block(conn: &Connection, canvas_id: &BlockId) -> Result<()> {
    let kind: Option<String> = conn
        .prepare_cached("SELECT kind FROM blocks WHERE id=?1 AND deleted=0")?
        .query_row([canvas_id], |r| r.get(0))
        .optional()?;
    match kind.as_deref() {
        Some("canvas") => Ok(()),
        Some(_) => Err(Error::bad("canvas_id must reference a block with kind='canvas'")),
        None => Err(Error::not_found(format!("canvas block not found: {canvas_id}"))),
    }
}

async fn create_branch(
    State(app): State<App>,
    body: Option<Document>,
) -> Result<(StatusCode, Json<Branch>)> {
    let mut fields = body.map(|x| x.0).unwrap_or_default();
    let title = extract_title(&mut fields)?.unwrap_or_default();
    let explicit_extensions = extract_extensions(&mut fields)?;
    let canvas_id_req: Option<BlockId> =
        parse_opt_id(&mut fields, "canvas_id", "a blk_ ID string", true)?;
    let head_commit_req: Option<CommitId> =
        parse_opt_id(&mut fields, "head_commit_id", "a cmt_ ID string", true)?;
    let from_branch_req: Option<BranchId> =
        parse_opt_id(&mut fields, "from_branch_id", "a brn_ ID string", true)?;

    if head_commit_req.is_some() || from_branch_req.is_some() {
        sync_graph_if_clustered(&app).await?;
    }

    let created = app
        .db
        .write(
            move |conn| {
                let source_branch = from_branch_req
                    .map(|fid| branch(conn, fid))
                    .transpose()?;
                let base_selection = match &source_branch {
                    Some(b) => Selection {
                        model_id: Some(b.model_id),
                        reasoning_effort: b.reasoning_effort.clone(),
                        cache_ttl: b.cache_ttl.clone(),
                    },
                    None => Selection {
                        model_id: None,
                        reasoning_effort: None,
                        cache_ttl: None,
                    },
                };
                let next = base_selection.apply(fields)?;
                let (modalities, protocol) = next.validate(conn)?;
                let model_id = next
                    .model_id
                    .ok_or_else(|| Error::bad("model_id is required"))?;
                let extensions = explicit_extensions
                    .or_else(|| source_branch.as_ref().map(|b| b.extensions.clone()))
                    .unwrap_or_default();
                let extensions_json = serde_json::to_string(&extensions)
                    .map_err(|e| Error::internal(e.to_string()))?;

                let canvas_id = if let Some(cid) = canvas_id_req {
                    validate_canvas_block(conn, &cid)?;
                    cid.to_string()
                } else if let Some(src_cid) = source_branch
                    .as_ref()
                    .map(|b| b.canvas_id.as_str())
                    .filter(|s| !s.is_empty())
                {
                    src_cid.to_owned()
                } else {
                    crate::blocks::ensure_default_canvas(conn)?.to_string()
                };

                let head_commit_id = head_commit_req
                    .or_else(|| source_branch.as_ref().and_then(|b| b.head_commit_id));
                if let Some(hid) = head_commit_id
                    && !crate::graph::is_valid_branch_point(conn, hid)?
                {
                    return Err(Error::conflict(
                        "target head_commit_id must be a complete commit without unclosed tool calls",
                    ));
                }

                let id = BranchId::new()?;
                let now = crate::utc::now_ms();
                let ts = conn.tick_hlc()?;
                let rev = crate::cluster::ledger::next_catalog_rev(conn)?;
                let head_ts = if head_commit_id.is_some() {
                    ts.as_str()
                } else {
                    ""
                };
                conn.execute(
                    "INSERT INTO branches(id,canvas_id,canvas_ts,title,title_ts,created_at,updated_at,status_ts,model_id,reasoning_effort,cache_ttl,selection_ts,attached_extensions_json,attached_extensions_ts,head_commit_id,head_ts,sync_rev)
                     VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    params![
                        id,
                        canvas_id,
                        ts,
                        title,
                        ts,
                        now,
                        now,
                        ts,
                        model_id,
                        next.reasoning_effort,
                        next.cache_ttl,
                        ts,
                        extensions_json,
                        ts,
                        head_commit_id,
                        head_ts,
                        rev
                    ],
                )?;
                if head_commit_id.is_some() {
                    crate::cluster::ledger::reconcile_branch_context(conn, id)?;
                    let end = crate::store::max_context_position(conn, id)?;
                    crate::media::check_call_input(
                        conn,
                        id,
                        model_id,
                        protocol,
                        &modalities,
                        end,
                        head_commit_id,
                    )?;
                }
                conn.stage_catalog();
                branch(conn, id)
            },
            |s, created| {
                let view = s.branch_view(created);
                s.streams
                    .publish_global_serializable("branch.created", &view);
                s.publish_global("graph.changed", json!({ "branch_id": view.id }));
                Ok(view)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn get_branch(State(app): State<App>, Path(bid): Path<BranchId>) -> Result<Json<Branch>> {
    sync_graph_if_clustered(&app).await?;
    app.db
        .call(move |s| Ok(Json(s.branch_view(branch(&s.conn, bid)?))))
        .await
}

async fn patch_branch(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Json(fields): Document,
) -> Result<Json<Branch>> {
    if fields.is_empty() {
        return Err(Error::bad("expected branch settings"));
    }
    let probe_remote = fields.contains_key("head_commit_id");
    match app.exec.resolve_branch_writer(bid, probe_remote).await? {
        WriterTarget::Remote(peer_id) => app
            .exec
            .patch_branch_remote(&peer_id, bid, fields)
            .await
            .map(Json),
        WriterTarget::Local => patch_branch_local(&app, bid, fields).await.map(Json),
    }
}

pub(crate) async fn patch_branch_local(
    app: &App,
    bid: BranchId,
    mut fields: Map<String, Value>,
) -> Result<Branch> {
    if fields.is_empty() {
        return Err(Error::bad("expected branch settings"));
    }
    let has_selection = fields.contains_key("model_id")
        || fields.contains_key("reasoning_effort")
        || fields.contains_key("cache_ttl");
    let title = extract_title(&mut fields)?;
    let extensions_req = extract_extensions(&mut fields)?;
    let canvas_id_req: Option<BlockId> =
        parse_opt_id(&mut fields, "canvas_id", "a blk_ ID string", false)?;
    let head_commit_req: Option<CommitId> =
        parse_opt_id(&mut fields, "head_commit_id", "a cmt_ ID string", false)?;
    app.db
        .write(
            move |conn| {
                let cur_br = branch(conn, bid)?;
                if let Some(ref cid) = canvas_id_req {
                    validate_canvas_block(conn, cid)?;
                }
                if head_commit_req.is_some()
                    && matches!(cur_br.status, BranchStatus::Running | BranchStatus::Pausing)
                {
                    return Err(Error::conflict(
                        "pause the branch before moving head_commit_id",
                    ));
                }
                let mut switched_head = false;
                if let Some(target_head) = head_commit_req {
                    if !crate::graph::is_valid_branch_point(conn, target_head)? {
                        return Err(Error::conflict(
                            "target head_commit_id must be a complete commit without unclosed tool calls",
                        ));
                    }
                    if cur_br.head_commit_id != Some(target_head) {
                        let ts = conn.tick_hlc()?;
                        conn.execute(
                            "UPDATE branches SET head_commit_id=?2, head_ts=?3 WHERE id=?1",
                            params![bid, target_head, ts],
                        )?;
                        switched_head = matches!(
                            crate::cluster::ledger::reconcile_branch_context(conn, bid)?,
                            crate::cluster::ledger::ActiveContextChange::Switched(_)
                                | crate::cluster::ledger::ActiveContextChange::Cleared
                        );
                    }
                }
                let current = Selection {
                    model_id: Some(cur_br.model_id),
                    reasoning_effort: cur_br.reasoning_effort,
                    cache_ttl: cur_br.cache_ttl,
                };
                let old_id = current.model_id;
                let next = current.apply(fields)?;
                let capabilities = has_selection.then(|| next.validate(conn)).transpose()?;
                let model_id = next
                    .model_id
                    .ok_or_else(|| Error::bad("model_id is required"))?;
                let head = head_commit_req.or(cur_br.head_commit_id);
                if next.model_id != old_id || head != cur_br.head_commit_id {
                    if next.model_id != old_id {
                        conn.invalidate_validation(bid);
                    }
                    let (modalities, protocol) = match capabilities {
                        Some(caps) => caps,
                        None => crate::catalog::model_input_modalities(conn, model_id)?,
                    };
                    let end = crate::store::max_context_position(conn, bid)?;
                    crate::media::check_call_input(conn, bid, model_id, protocol, &modalities, end, head)?;
                }
                let now = crate::utc::now_ms();
                let ts = conn.tick_hlc()?;
                let rev = crate::cluster::ledger::next_catalog_rev(conn)?;
                let title_ts = title.as_ref().map(|_| ts.as_str());
                let sel_ts = has_selection.then_some(ts.as_str());
                let canvas_str = canvas_id_req.map(|c| c.to_string());
                let canvas_ts = canvas_str.as_ref().map(|_| ts.as_str());
                let ext_json = extensions_req
                    .as_ref()
                    .map(|e| serde_json::to_string(e).map_err(|err| Error::internal(err.to_string())))
                    .transpose()?;
                let ext_ts = ext_json.as_ref().map(|_| ts.as_str());
                conn.execute(
                    "UPDATE branches
                     SET model_id=?2,
                         reasoning_effort=?3,
                         cache_ttl=?4,
                         selection_ts=coalesce(?5, selection_ts),
                         title=coalesce(?6, title),
                         title_ts=coalesce(?7, title_ts),
                         attached_extensions_json=coalesce(?8, attached_extensions_json),
                         attached_extensions_ts=coalesce(?9, attached_extensions_ts),
                         canvas_id=coalesce(?10, canvas_id),
                         canvas_ts=coalesce(?11, canvas_ts),
                         updated_at=max(updated_at, ?12),
                         sync_rev=?13
                     WHERE id=?1 AND deleted=0",
                    params![
                        bid,
                        model_id,
                        next.reasoning_effort,
                        next.cache_ttl,
                        sel_ts,
                        title,
                        title_ts,
                        ext_json,
                        ext_ts,
                        canvas_str,
                        canvas_ts,
                        now,
                        rev
                    ],
                )?;
                conn.stage_catalog();
                Ok((branch(conn, bid)?, switched_head))
            },
            move |s, (updated, switched_head)| {
                if switched_head {
                    crate::codemode::stop_branch(s, bid);
                    let view = s.bump_view_rev(bid);
                    s.bump_reset_gen(bid);
                    s.streams
                        .publish_branch(bid, "branch.reset", json!({ "view": view }));
                }
                s.publish_global("graph.changed", json!({ "branch_id": bid }));
                Ok(s.publish_branch_updated(bid, updated))
            },
        )
        .await
}

async fn delete_branch(State(app): State<App>, Path(bid): Path<BranchId>) -> Result<StatusCode> {
    sync_graph_if_clustered(&app).await?;
    let delete_gate = app.exec.acquire_delete_gate(bid).await?;
    // The SQLite job can outlive its HTTP caller. Keep its grant through commit or rollback.
    app.extensions.scratch.clear_branch(bid);
    app.workers
        .clone()
        .spawn(finish_delete(app, bid, delete_gate))
        .await
        .map_err(|_| Error::internal("branch delete interrupted; check branch state"))?
}

async fn finish_delete(
    app: App,
    bid: BranchId,
    delete_gate: DeleteGateGuard,
) -> Result<StatusCode> {
    let res = app
        .db
        .call(move |s| {
            let current = branch(&s.conn, bid)?;
            if s.is_branch_busy(bid, &current.status) {
                return Err(Error::conflict(
                    "pause the branch and stop active tasks before deleting",
                ));
            }
            s.transaction(|tx| crate::cluster::ledger::tombstone_branch(tx, bid))?;
            s.mcp.forget_branch(bid);
            s.streams.remove_branch(bid);
            s.wake_sequences.remove(&bid);
            s.bump_run_gen(bid);
            s.bump_reset_gen(bid);
            s.publish_global("branch.deleted", json!({ "id": bid }));
            s.publish_global("graph.changed", json!({ "branch_id": bid }));
            Ok(())
        })
        .await;
    delete_gate.release_now().await;
    res?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BranchListPage {
    after: Option<BranchId>,
    #[serde(default = "default_limit")]
    limit: i64,
}
pub(crate) fn default_limit() -> i64 {
    50
}
pub(crate) fn check_limit(limit: i64) -> Result<()> {
    if !(1..=200).contains(&limit) {
        Err(Error::bad("expected limit 1..200"))
    } else {
        Ok(())
    }
}

async fn list_branches(
    State(app): State<App>,
    Query(page): Query<BranchListPage>,
) -> Result<Json<Vec<Branch>>> {
    check_limit(page.limit)?;
    app.db
        .call(move |s| {
            let after = page.after.as_ref().map_or("", BranchId::as_str);
            let rows = s.branch_page(after, page.limit)?;
            Ok(Json(rows))
        })
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LayoutPos {
    x: f64,
    y: f64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTurnRequest {
    content: Value,
    #[serde(default)]
    parent_ids: Option<Vec<CommitId>>,
    #[serde(default)]
    extra_parent_ids: Vec<CommitId>,
    #[serde(default)]
    block_ids: Vec<BlockId>,
    #[serde(default)]
    layout: Option<LayoutPos>,
    #[serde(default = "default_true")]
    auto_run: bool,
    #[serde(default)]
    node: Option<String>,
}

#[derive(Serialize)]
struct CreateTurnResponse {
    item_id: ItemId,
    commit_id: CommitId,
    branch: Branch,
}

fn collect_content_block_ids(content: &Value, out: &mut Vec<BlockId>, seen: &mut HashSet<BlockId>) {
    match content {
        Value::String(s) => {
            for bid in crate::blocks::extract_markdown_block_ids(s) {
                if seen.insert(bid) {
                    out.push(bid);
                }
            }
        }
        Value::Array(arr) => {
            for part in arr {
                if let Some(txt) = part.get("text").and_then(Value::as_str) {
                    for bid in crate::blocks::extract_markdown_block_ids(txt) {
                        if seen.insert(bid) {
                            out.push(bid);
                        }
                    }
                }
            }
        }
        _ => {}
    }
}

async fn resolve_custom_block_texts(
    app: &App,
    block_ids: &[BlockId],
) -> Result<HashMap<BlockId, String>> {
    let mut custom_block_texts: HashMap<BlockId, String> = HashMap::new();
    if block_ids.is_empty() {
        return Ok(custom_block_texts);
    }
    let bids = block_ids.to_vec();
    let loaded = app
        .db
        .call(move |s| {
            let mut out = Vec::new();
            for id in bids {
                if let Ok(b) = crate::blocks::get_block(&s.conn, id) {
                    out.push(b);
                }
            }
            Ok(out)
        })
        .await?;
    for b in loaded {
        if let Some((ext_id, sub_kind)) = crate::blocks::parse_plugin_kind(&b.kind)
            && let Ok(val) = app
                .extensions
                .run_block_handler(
                    app,
                    ext_id,
                    "format_context",
                    sub_kind,
                    &b,
                    None,
                    Value::Null,
                )
                .await
            && let Some(text) = val
                .as_str()
                .or_else(|| val.get("text").and_then(Value::as_str))
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            custom_block_texts.insert(b.id, text.to_owned());
        }
    }
    Ok(custom_block_texts)
}

fn materialize_input_block_pointers(
    tx: &mut crate::store::DbTx<'_>,
    block_ids: Vec<BlockId>,
    custom_block_texts: &mut HashMap<BlockId, String>,
    parents: &mut Vec<CommitId>,
) -> Result<()> {
    for blk_id in block_ids {
        let custom_txt = custom_block_texts.remove(&blk_id);
        let ptr_id = PointerId::new()?;
        let Ok((snap_payload, snap_hash, c_hash)) =
            crate::blocks::build_block_snapshot_payload(tx.conn, blk_id, ptr_id, custom_txt)
        else {
            continue;
        };
        let target_kind = snap_payload
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("doc")
            .to_owned();
        let target_title = snap_payload
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let snap_cid = crate::graph::insert_commit(
            tx,
            "context_snapshot",
            &[],
            &snap_payload,
            true,
            None,
            None,
        )?;
        crate::blocks::insert_context_pointer(
            tx,
            ptr_id,
            snap_cid,
            "in",
            blk_id,
            &target_kind,
            &target_title,
            &snap_payload,
            &snap_hash,
            &c_hash,
            false,
        )?;
        parents.push(snap_cid);
    }
    Ok(())
}

async fn create_turn(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    headers: HeaderMap,
    Json(req): Json<CreateTurnRequest>,
) -> Result<(StatusCode, Json<CreateTurnResponse>)> {
    let key = parse_idempotency_key(&headers)?;
    if app.exec.presence().known_peer_count() > 0
        && let WriterTarget::Remote(_) = app.exec.resolve_branch_writer(bid, true).await?
    {
        return Err(Error::conflict(
            "branch is actively running on another node; pause before starting a new turn",
        ));
    }

    // Deduplicate explicit block_ids + any `block://blk_...` links inside user Markdown content.
    let mut block_ids = Vec::new();
    let mut seen_blocks = HashSet::new();
    for b in req.block_ids {
        if seen_blocks.insert(b) {
            block_ids.push(b);
        }
    }
    collect_content_block_ids(&req.content, &mut block_ids, &mut seen_blocks);

    // Resolve optional plugin `format_context` hooks outside the DB write lock (fail-open).
    let mut custom_block_texts = resolve_custom_block_texts(&app, &block_ids).await?;

    let layout = req.layout.map(|l| (l.x, l.y));
    let mut content = req.content;
    let explicit_parents = req.parent_ids;
    let extra_parents = req.extra_parent_ids;

    let (item_id, commit_id, created, mut updated_branch) = app
        .db
        .write(
            move |tx| {
                crate::media::pin_vfs_media_parts(tx, &mut content);
                if let Some(ref k) = key
                    && let Some((existing_item, existing_cid)) =
                        crate::graph::lookup_idempotent_turn(tx.conn, bid, k, &content)?
                {
                    let Some(cid) = existing_cid else {
                        return Err(Error::conflict(
                            "idempotency key already belongs to a queued message",
                        ));
                    };
                    return Ok((existing_item, cid, false, branch(tx, bid)?));
                }
                let cur = branch(tx, bid)?;
                let mut parents: Vec<CommitId> = match explicit_parents {
                    Some(p) => p,
                    None => {
                        let mut v: Vec<CommitId> = cur.head_commit_id.into_iter().collect();
                        v.extend(extra_parents);
                        v
                    }
                };
                // Materialize each referenced live Block into an immutable `context_snapshot` + one-shot `in` pointer!
                materialize_input_block_pointers(
                    tx,
                    block_ids,
                    &mut custom_block_texts,
                    &mut parents,
                )?;
                let (item_id, commit_id) = crate::graph::enqueue_turn_with_parents(
                    tx, bid, content, &parents, key, layout,
                )?;
                Ok((item_id, commit_id, true, branch(tx, bid)?))
            },
            move |s, (item_id, commit_id, created, updated)| {
                if !created {
                    return Ok((item_id, commit_id, false, s.branch_view(updated)));
                }
                let view = s.bump_view_rev(bid);
                let _ = s.item_saved(bid, item_id);
                s.streams
                    .publish_branch(bid, "branch.reset", json!({ "view": view }));
                s.publish_global(
                    "graph.changed",
                    json!({ "branch_id": bid, "commit_id": commit_id }),
                );
                let br_view = s.publish_branch_updated(bid, updated);
                Ok((item_id, commit_id, true, br_view))
            },
        )
        .await?;

    if created && req.auto_run {
        updated_branch = crate::agent::start_branch(&app, bid, req.node).await?;
    }

    Ok((
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(CreateTurnResponse {
            item_id,
            commit_id,
            branch: updated_branch,
        }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Message {
    content: Value,
    #[serde(default)]
    parent_ids: Option<Vec<CommitId>>,
    #[serde(default)]
    block_ids: Vec<BlockId>,
    #[serde(default)]
    layout: Option<LayoutPos>,
}
#[derive(Serialize)]
struct MessageId {
    id: ItemId,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit_id: Option<CommitId>,
}

#[derive(Serialize)]
struct QueuedMessage {
    id: ItemId,
    content: Value,
    status: String,
}

async fn enqueue(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    headers: HeaderMap,
    Json(mut message): Json<Message>,
) -> Result<(StatusCode, Json<MessageId>)> {
    let key = parse_idempotency_key(&headers)?;
    if let Some(parent_ids) = message.parent_ids {
        if app.exec.presence().known_peer_count() > 0
            && let WriterTarget::Remote(_) = app.exec.resolve_branch_writer(bid, false).await?
        {
            return Err(Error::conflict(
                "branch is actively running on another node; pause before multi-parent turn creation",
            ));
        }
        let mut block_ids = Vec::new();
        let mut seen_blocks = HashSet::new();
        for b in message.block_ids {
            if seen_blocks.insert(b) {
                block_ids.push(b);
            }
        }
        collect_content_block_ids(&message.content, &mut block_ids, &mut seen_blocks);
        let mut custom_block_texts = resolve_custom_block_texts(&app, &block_ids).await?;

        let mut content = message.content;
        let layout = message.layout.map(|l| (l.x, l.y));
        let (id, cid, created) = app
            .db
            .write(
                move |tx| {
                    crate::media::pin_vfs_media_parts(tx, &mut content);
                    if let Some(ref k) = key
                        && let Some((existing_item, existing_cid)) =
                            crate::graph::lookup_idempotent_turn(tx.conn, bid, k, &content)?
                    {
                        let Some(cid) = existing_cid else {
                            return Err(Error::conflict(
                                "idempotency key already belongs to a queued message",
                            ));
                        };
                        return Ok((existing_item, cid, false, branch(tx, bid)?));
                    }
                    let mut parents = parent_ids;
                    materialize_input_block_pointers(
                        tx,
                        block_ids,
                        &mut custom_block_texts,
                        &mut parents,
                    )?;
                    let (id, cid) = crate::graph::enqueue_turn_with_parents(
                        tx,
                        bid,
                        content,
                        &parents,
                        key,
                        layout,
                    )?;
                    Ok((id, cid, true, branch(tx, bid)?))
                },
                move |s, (id, cid, created, updated)| {
                    if !created {
                        return Ok((id, cid, false));
                    }
                    crate::codemode::stop_branch(s, bid);
                    let view = s.bump_view_rev(bid);
                    s.bump_reset_gen(bid);
                    s.streams
                        .publish_branch(bid, "branch.reset", json!({ "view": view }));
                    s.publish_global(
                        "graph.changed",
                        json!({ "branch_id": bid, "commit_id": cid }),
                    );
                    s.publish_branch_updated(bid, updated);
                    Ok((id, cid, true))
                },
            )
            .await?;
        return Ok((
            if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            },
            Json(MessageId {
                id,
                commit_id: Some(cid),
            }),
        ));
    }
    // Preserve explicit `block_ids` on queued/steered messages so `take_pending` materializes them.
    if !message.block_ids.is_empty() {
        let mut already_in_content = Vec::new();
        let mut seen = HashSet::new();
        collect_content_block_ids(&message.content, &mut already_in_content, &mut seen);
        let extra: Vec<BlockId> = message
            .block_ids
            .into_iter()
            .filter(|id| seen.insert(*id))
            .collect();
        if !extra.is_empty() {
            let refs = extra
                .iter()
                .map(|id| format!("(block://{id})"))
                .collect::<Vec<_>>()
                .join(", ");
            let line = format!("[Referenced Blocks: {refs}]");
            match &mut message.content {
                Value::String(s) => {
                    if !s.is_empty() {
                        s.push_str("\n\n");
                    }
                    s.push_str(&line);
                }
                Value::Array(arr) => {
                    arr.push(json!({ "type": "text", "text": line }));
                }
                _ => {}
            }
        }
    }
    let (created, id) = if app.exec.presence().known_peer_count() > 0
        && let WriterTarget::Remote(peer_id) = app.exec.resolve_branch_writer(bid, false).await?
    {
        app.exec
            .enqueue_remote(&peer_id, bid, message.content, key)
            .await?
    } else {
        match app.db.enqueue(bid, message.content, key).await? {
            store::Enqueued::Created(id) => (true, id),
            store::Enqueued::Existing(id) => (false, id),
        }
    };
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(MessageId {
            id,
            commit_id: None,
        }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filter {
    id: Option<ItemId>,
    status: Option<String>,
    after: Option<ItemId>,
    #[serde(default = "default_limit")]
    limit: i64,
}

macro_rules! messages_sql {
    ($filter:literal) => {
        concat!(
            "SELECT i.id, json_extract(i.payload,'$.content'),
                    CASE
                      WHEN i.idempotency_key IS NOT NULL THEN
                        CASE
                          WHEN EXISTS(
                            SELECT 1 FROM items k
                            JOIN commits c ON c.item_id=k.id
                            WHERE k.branch_id=i.branch_id AND k.idempotency_key=i.idempotency_key AND k.kind='user_message'
                          ) THEN 'included'
                          WHEN EXISTS(
                            SELECT 1 FROM items k INDEXED BY items_by_idempotency
                            CROSS JOIN items w INDEXED BY items_by_target ON w.branch_id=k.branch_id AND w.kind='withdrawal' AND w.target_id=k.id
                            WHERE k.branch_id=i.branch_id AND k.idempotency_key=i.idempotency_key AND k.kind='user_message'
                          ) THEN 'withdrawn'
                          ELSE 'queued'
                        END
                      ELSE
                        CASE
                          WHEN EXISTS(SELECT 1 FROM commits c WHERE c.item_id=i.id) THEN 'included'
                          WHEN EXISTS(SELECT 1 FROM items w INDEXED BY items_by_target WHERE w.branch_id=i.branch_id AND w.kind='withdrawal' AND w.target_id=i.id) THEN 'withdrawn'
                          ELSE 'queued'
                        END
                    END AS status
             FROM items i ",
            $filter
        )
    };
}

fn query_messages(
    conn: &Connection,
    sql: &str,
    args: &[&dyn rusqlite::ToSql],
) -> rusqlite::Result<Vec<QueuedMessage>> {
    let mut stmt = conn.prepare_cached(sql)?;
    stmt.query_map(args, |r| {
        Ok(QueuedMessage {
            id: r.get(0)?,
            content: r.get(1)?,
            status: r.get(2)?,
        })
    })?
    .collect()
}

async fn messages(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(q): Query<Filter>,
) -> Result<Json<Vec<QueuedMessage>>> {
    check_limit(q.limit)?;
    if !matches!(
        q.status.as_deref(),
        None | Some("queued" | "included" | "withdrawn")
    ) {
        return Err(Error::bad("unknown message status"));
    }
    sync_graph_if_clustered(&app).await?;
    app.db
        .call(move |s| {
            branch(&s.conn, bid)?;
            let after = q.after.as_ref().map_or("", ItemId::as_str);
            let (sql, args): (&str, &[&dyn rusqlite::ToSql]) = if let Some(ref id) = q.id {
                (
                    messages_sql!(
                        "WHERE i.id=?1 AND i.branch_id=?2 AND i.kind='user_message'
                           AND i.id>?3 AND (?4 IS NULL OR status=?4)"
                    ),
                    &[id, &bid, &after, &q.status],
                )
            } else {
                (
                    messages_sql!(
                        "WHERE i.branch_id=?1 AND i.kind='user_message'
                           AND (i.idempotency_key IS NULL OR i.id = (
                             SELECT min(k.id) FROM items k
                             WHERE k.branch_id=i.branch_id
                               AND k.idempotency_key=i.idempotency_key
                               AND k.kind='user_message'
                           ))
                           AND i.id>?2 AND (?3 IS NULL OR status=?3)
                         ORDER BY i.id LIMIT (?4+0)"
                    ),
                    &[&bid, &after, &q.status, &q.limit],
                )
            };
            let data = query_messages(&s.conn, sql, args)?;
            Ok(Json(data))
        })
        .await
}

async fn withdraw(
    State(app): State<App>,
    Path((bid, mid)): Path<(BranchId, ItemId)>,
) -> Result<StatusCode> {
    match app.exec.resolve_branch_writer(bid, true).await? {
        WriterTarget::Remote(peer_id) => app.exec.withdraw_remote(&peer_id, bid, mid).await?,
        WriterTarget::Local => withdraw_local(&app, bid, mid).await?,
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn withdraw_local(app: &App, bid: BranchId, mid: ItemId) -> Result<()> {
    app.db
        .write(
            move |conn| {
                let idemp_key: Option<String> = conn
                    .prepare_cached(
                        "SELECT idempotency_key FROM items WHERE branch_id=?1 AND id=?2 AND kind='user_message'",
                    )?
                    .query_row((bid, mid), |r| r.get(0))?;
                let (withdrawn, included) = match idemp_key.as_deref() {
                    Some(key) => conn
                        .prepare_cached(
                            "SELECT EXISTS(
                                    SELECT 1 FROM items k INDEXED BY items_by_idempotency
                                    CROSS JOIN items w INDEXED BY items_by_target ON w.branch_id=k.branch_id AND w.kind='withdrawal' AND w.target_id=k.id
                                    WHERE k.branch_id=?1 AND k.idempotency_key=?2 AND k.kind='user_message'
                                ),
                                EXISTS(
                                    SELECT 1 FROM items k
                                    JOIN commits c ON c.item_id=k.id
                                    WHERE k.branch_id=?1 AND k.idempotency_key=?2 AND k.kind='user_message'
                                )",
                        )?
                        .query_row((bid, key), |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)))?,
                    None => conn
                        .prepare_cached(
                            "SELECT EXISTS(SELECT 1 FROM items INDEXED BY items_by_target WHERE branch_id=?1 AND kind='withdrawal' AND target_id=?2),
                                    EXISTS(SELECT 1 FROM commits WHERE item_id=?2)",
                        )?
                        .query_row((bid, mid), |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)))?,
                };
                if included {
                    return Err(Error::conflict("message already included"));
                }
                if !withdrawn {
                    let id = store::add_item(conn, bid, "withdrawal", &json!({}), Some(mid), None)?;
                    Ok(Some(id))
                } else {
                    Ok(None)
                }
            },
            move |s, created| {
                if let Some(id) = created {
                    s.item_saved(bid, id)?;
                }
                Ok(())
            },
        )
        .await
}

fn check_page_mode(has_after: bool, has_before: bool, tail: bool, limit: i64) -> Result<()> {
    let modes = usize::from(has_after) + usize::from(has_before) + usize::from(tail);
    if modes > 1 {
        return Err(Error::bad("specify at most one of after, before, or tail"));
    }
    if !(1..=200).contains(&limit) {
        return Err(Error::bad("expected limit 1..200"));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExternalEventRequest {
    source: String,
    event_type: String,
    #[serde(default)]
    group_key: Option<String>,
    #[serde(default = "default_true")]
    notify: bool,
    #[serde(default = "default_true")]
    wake: bool,
    #[serde(default)]
    metadata: Option<Value>,
    content: Value,
}

fn default_true() -> bool {
    true
}

fn parse_idempotency_key(headers: &HeaderMap) -> Result<Option<String>> {
    let mut keys = headers.get_all("idempotency-key").iter();
    let key = keys
        .next()
        .map(|v| {
            v.to_str()
                .map(str::trim)
                .map(String::from)
                .map_err(|_| Error::bad("invalid idempotency key"))
        })
        .transpose()?;
    if keys.next().is_some() || key.as_ref().is_some_and(|k| k.is_empty() || k.len() > 256) {
        return Err(Error::bad("invalid idempotency key"));
    }
    Ok(key)
}

fn deliver_event_publish(
    s: &mut store::Store,
    app: &App,
    bid: BranchId,
    outcome: store::Enqueued,
    wake: bool,
) -> Result<(bool, ItemId)> {
    match outcome {
        store::Enqueued::Created(id) => {
            s.item_saved(bid, id)?;
            if wake {
                s.wake_waiters(bid);
                if !s.closing
                    && !s.active.contains_key(&bid)
                    && s.presence.remote_owner(bid).is_none()
                    && branch(&s.conn, bid).is_ok_and(|cur| cur.status == BranchStatus::Idle)
                {
                    if let Some(pending) = s.pending_wakes.get_mut(&bid) {
                        pending.again = true;
                    } else {
                        s.pending_wakes.insert(
                            bid,
                            store::PendingWake {
                                ticket: id,
                                again: false,
                            },
                        );
                        app.wake(bid, id);
                    }
                }
            }
            Ok((true, id))
        }
        store::Enqueued::Existing(id) => Ok((false, id)),
    }
}

async fn enqueue_external_event(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    headers: HeaderMap,
    Json(req): Json<ExternalEventRequest>,
) -> Result<(StatusCode, Json<MessageId>)> {
    let key = parse_idempotency_key(&headers)?;
    let wake = req.wake && req.notify;
    let input = store::ExternalEventInput {
        source: req.source,
        event_type: req.event_type,
        group_key: req.group_key,
        notify: req.notify,
        metadata: req.metadata,
        content: req.content,
        idempotency_key: key,
    };
    let app_for_wake = app.clone();
    let (created, id) = app
        .db
        .write(
            move |tx| store::insert_external_event(tx, bid, input),
            move |s, outcome| deliver_event_publish(s, &app_for_wake, bid, outcome, wake),
        )
        .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(MessageId {
            id,
            commit_id: None,
        }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryPage {
    after: Option<ItemId>,
    before: Option<ItemId>,
    #[serde(default)]
    tail: bool,
    #[serde(default = "default_limit")]
    limit: i64,
    view: Option<String>,
    ids: Option<String>,
    q: Option<String>,
    kinds: Option<String>,
    #[serde(default)]
    all_branches: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ContextPage {
    after: Option<i64>,
    before: Option<i64>,
    #[serde(default)]
    tail: bool,
    #[serde(default = "default_limit")]
    limit: i64,
    view: Option<String>,
}

fn json_response(body: axum::body::Body, view: &str) -> Response {
    let mut res = ([(header::CONTENT_TYPE, "application/json")], body).into_response();
    if let Ok(hv) = HeaderValue::from_str(view) {
        res.headers_mut().insert("x-history-view", hv);
    }
    res
}

async fn history(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(page): Query<HistoryPage>,
) -> Result<Response> {
    let parsed_ids: Option<Vec<ItemId>> = if let Some(ref raw) = page.ids {
        if page.after.is_some()
            || page.before.is_some()
            || page.tail
            || page.q.as_deref().is_some_and(|s| !s.trim().is_empty())
        {
            return Err(Error::bad(
                "ids cannot be combined with after, before, tail, or q",
            ));
        }
        let mut out = Vec::new();
        for tok in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let id: ItemId = tok
                .parse()
                .map_err(|e: String| Error::bad(format!("invalid item id {tok}: {e}")))?;
            out.push(id);
            if out.len() > 200 {
                return Err(Error::bad("at most 200 ids per request"));
            }
        }
        Some(out)
    } else {
        check_page_mode(
            page.after.is_some(),
            page.before.is_some(),
            page.tail,
            page.limit,
        )?;
        None
    };
    let parsed_kinds: Option<Vec<String>> = page.kinds.as_deref().map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect()
    });
    let has_filter = page.q.as_deref().is_some_and(|s| !s.trim().is_empty())
        || parsed_kinds.as_ref().is_some_and(|v| !v.is_empty())
        || page.all_branches;
    sync_graph_if_clustered(&app).await?;
    let expected_view = page.view.clone();
    let db = app.db.clone();
    let (body, view) = app
        .db
        .call(move |s| {
            branch(&s.conn, bid)?;
            let view = check_view_token(s, bid, expected_view.as_deref())?;
            let items = if let Some(ref ids) = parsed_ids {
                store::history_by_ids(&s.conn, bid, ids)?
            } else if has_filter {
                store::history_search_snapshot(
                    &s.conn,
                    bid,
                    page.after,
                    page.before,
                    page.tail,
                    page.limit,
                    page.q.as_deref(),
                    parsed_kinds.as_deref(),
                    page.all_branches,
                )?
            } else {
                store::history_snapshot(
                    &s.conn,
                    bid,
                    page.after,
                    page.before,
                    page.tail,
                    page.limit,
                )?
            };
            Ok((store::history_body(&s.conn, db, items)?, view))
        })
        .await?;
    Ok(json_response(body, &view))
}

async fn context(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(page): Query<ContextPage>,
) -> Result<Response> {
    check_page_mode(
        page.after.is_some(),
        page.before.is_some(),
        page.tail,
        page.limit,
    )?;
    if page.after.is_some_and(|v| v < 0) || page.before.is_some_and(|v| v <= 0) {
        return Err(Error::bad(
            "expected after >= 0, before > 0, and limit 1..200",
        ));
    }
    sync_graph_if_clustered(&app).await?;
    let expected_view = page.view.clone();
    let db = app.db.clone();
    let (body, view) = app
        .db
        .call(move |s| {
            branch(&s.conn, bid)?;
            let view = check_view_token(s, bid, expected_view.as_deref())?;
            let items = store::context_snapshot(
                &s.conn,
                bid,
                page.after,
                page.before,
                page.tail,
                page.limit,
            )?;
            Ok((store::context_body(&s.conn, db, items)?, view))
        })
        .await?;
    Ok(json_response(body, &view))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ListTasksQuery {
    #[serde(default)]
    include_output: bool,
}

async fn list_tasks(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(q): Query<ListTasksQuery>,
) -> Result<Json<Value>> {
    sync_graph_if_clustered(&app).await?;
    app.exec.list_tasks(bid, q.include_output).await.map(Json)
}

async fn get_task(
    State(app): State<App>,
    Path((bid, tid)): Path<(BranchId, String)>,
) -> Result<Json<Value>> {
    sync_graph_if_clustered(&app).await?;
    app.exec.get_task(bid, tid).await.map(Json)
}

async fn kill_task(
    State(app): State<App>,
    Path((bid, tid)): Path<(BranchId, String)>,
) -> Result<Json<Value>> {
    sync_graph_if_clustered(&app).await?;
    app.exec.kill_task(bid, tid).await.map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeFsRawQuery {
    path: String,
}

/// Reads a bounded file directly from the local or a remote cluster node's host filesystem
/// while strictly enforcing `LocalCapCeiling` and cluster `fs` ACLs. Never writes bytes to SQLite.
pub async fn read_host_node_file(app: &App, target: &str, path: &str) -> Result<(String, Vec<u8>)> {
    let target = target.trim();
    let path = path.trim();
    if target.is_empty() || path.is_empty() || path.contains('\0') {
        return Err(Error::bad("target and path are required"));
    }
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let target_owned = target.to_owned();
    let resolved_peer = app
        .db
        .call(move |s| {
            let local = crate::cluster::identity::load_local_node(&s.conn)?;
            if target_owned.eq_ignore_ascii_case("local")
                || target_owned.eq_ignore_ascii_case("self")
                || target_owned == local.node_id
                || target_owned.eq_ignore_ascii_case(&local.name)
            {
                if !ceiling.allowed_provide.fs {
                    return Err(Error::forbidden(
                        "local filesystem read disabled by node capability ceiling",
                    ));
                }
                return Ok(None);
            }
            if !local.is_clustered() {
                return Err(Error::not_found(format!(
                    "node '{target_owned}' not found (standalone mode)"
                )));
            }
            let peers = crate::cluster::identity::list_peers(&s.conn)?;
            let Some(peer) = peers.into_iter().find(|p| {
                p.node_id == target_owned || p.name.eq_ignore_ascii_case(&target_owned)
            }) else {
                return Err(Error::not_found(format!("node not found: {target_owned}")));
            };
            let Some(target_gov) = crate::cluster::gov::load_gov_node(&s.conn, &peer.node_id)?
            else {
                return Err(Error::forbidden("target node is not admitted in governance"));
            };
            if !target_gov.is_active() {
                return Err(Error::forbidden("target node is revoked or expired"));
            }
            let self_acl = crate::cluster::gov::self_effective_acl(&s.conn, &ceiling)?;
            let eff = crate::cluster::gov::effective_remote_capabilities(
                &self_acl,
                &target_gov.acl,
                &local.node_id,
                &peer.node_id,
                &crate::cluster::gov::LocalCapCeiling::default(),
            );
            if !eff.fs {
                return Err(Error::forbidden(
                    "remote filesystem read denied by cluster ACL",
                ));
            }
            Ok(Some(peer))
        })
        .await?;

    let bytes = match resolved_peer {
        None => {
            let mut file =
                crate::codemode::files::open_stream_read(app, path, &app.stopping)
                    .await
                    .map_err(|e| match e.code() {
                        Some("ENOENT") => Error::not_found(e.message().to_owned()),
                        Some("EACCES" | "EPERM") => Error::forbidden(e.message().to_owned()),
                        _ => Error::bad(e.message().to_owned()),
                    })?;
            let max_bytes = crate::blobs::MAX_BLOB_BYTES;
            let mut buf = Vec::new();
            let mut limited = (&mut file).take((max_bytes + 1) as u64);
            limited
                .read_to_end(&mut buf)
                .await
                .map_err(|e| Error::bad(format!("failed reading local file: {e}")))?;
            if buf.len() > max_bytes {
                return Err(Error::bad(format!(
                    "file exceeds maximum preview size ({max_bytes} bytes)"
                )));
            }
            buf
        }
        Some(peer) => crate::cluster::cap::read_remote_fs_bytes(
            app,
            &peer,
            path,
            crate::blobs::MAX_BLOB_BYTES,
        )
        .await
        .map_err(|e| match e.code() {
            Some("ENOENT") => Error::not_found(e.message().to_owned()),
            Some("EACCES" | "EPERM") => Error::forbidden(e.message().to_owned()),
            Some("ENODEUNREACH") => Error(StatusCode::SERVICE_UNAVAILABLE, e.message().to_owned()),
            _ => Error::bad(e.message().to_owned()),
        })?,
    };
    let mime = crate::vfs::guess_mime(path).to_owned();
    Ok((mime, bytes))
}

async fn read_node_fs_raw(
    State(app): State<App>,
    Path(target): Path<String>,
    Query(q): Query<NodeFsRawQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let (mime, bytes) = read_host_node_file(&app, &target, &q.path).await?;
    let hash = blake3::hash(&bytes);
    let etag = format!("\"{}\"", &hash.to_hex()[..16]);
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|p| p.trim() == etag))
    {
        return Ok((
            StatusCode::NOT_MODIFIED,
            [
                (header::ETAG, HeaderValue::from_str(&etag).unwrap()),
                (
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("private, max-age=60"),
                ),
            ],
        )
            .into_response());
    }
    let mut res = Response::new(Body::from(bytes));
    *res.status_mut() = StatusCode::OK;
    if let Ok(v) = HeaderValue::from_str(&mime) {
        res.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    if let Ok(v) = HeaderValue::from_str(&etag) {
        res.headers_mut().insert(header::ETAG, v);
    }
    res.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=60"),
    );
    res.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    Ok(res)
}
