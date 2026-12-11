mod dialogue;

use crate::{
    App, Error, ErrorBody, Json, Query, Result, agent,
    cluster::exec::{DeleteGateGuard, WriterTarget},
    events,
    id::{BranchId, EntryId, MessageId, ModelId},
    store::{self, Branch, BranchStatus, branch},
    update::config::ReleaseSettings,
};
use axum::{
    Router,
    body::Body,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, put},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::io::AsyncReadExt;

pub(crate) use dialogue::{enqueue_user_local, withdraw_local};

pub async fn authorize_tcp(
    State(token): State<Arc<str>>,
    request: Request,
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

pub fn routes(app: App) -> Router {
    use crate::delegation::Domain;
    let system = crate::system::routes(app.clone());
    let workspace = Router::new()
        .route("/events", get(events::subscribe_global))
        .route("/branches", get(list_branches).post(create_branch))
        .route(
            "/branches/{bid}",
            get(get_branch).patch(patch_branch).delete(delete_branch),
        )
        .merge(dialogue::routes())
        .route(
            "/branches/{bid}/run",
            put(agent::start).post(agent::start).delete(agent::pause),
        )
        .route("/branches/{bid}/tasks", get(list_tasks))
        .route(
            "/branches/{bid}/tasks/{tid}",
            get(get_task).delete(kill_task),
        )
        .merge(crate::graph::routes())
        .merge(crate::vfs::routes())
        .merge(crate::resources::routes())
        .merge(crate::media::routes())
        .merge(crate::calls::routes());
    Domain::Workspace
        .protect(workspace)
        .route(
            "/settings/release",
            get(get_release_settings).put(put_release_settings),
        )
        .route("/nodes/{target}/fs/raw", get(read_node_fs_raw))
        .merge(Domain::Catalog.protect(crate::extensions::routes()))
        .merge(crate::cluster::api::routes())
        .merge(Domain::Catalog.protect(crate::catalog::routes()))
        .merge(Domain::Catalog.protect(crate::mcp::routes()))
        .merge(crate::mcp::diagnostics::routes())
        .merge(crate::observability::routes())
        .with_state(app)
        .merge(system)
}

// The service owns this router until shutdown. Handler state only points back weakly.
pub fn bind_routes(app: &mut App) -> (Router, Arc<Router>) {
    let mut public = Router::new();
    let internal = Arc::new_cyclic(|weak| {
        app.internal_router = weak.clone();
        public = routes(app.clone()).layer(axum::middleware::from_fn_with_state(
            app.clone(),
            crate::delegation::dispatch,
        ));
        public
            .clone()
            .merge(crate::docs::openapi_route())
            .merge(crate::webui::asset_routes())
    });
    // Single-hop node proxy lives ONLY on the outer authenticated router, never on internal_router.
    let public = public
        .merge(crate::cluster::api::proxy_routes(app.clone()).layer(
            axum::middleware::from_fn_with_state(app.clone(), crate::delegation::dispatch),
        ))
        .layer(axum::Extension(
            crate::delegation::DelegationContext::direct(app),
        ));
    (public, internal)
}

async fn get_release_settings(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
) -> Result<Json<ReleaseSettings>> {
    let settings = app.db.call(|s| Ok(ReleaseSettings::read(&s.conn)?)).await?;
    Ok(Json(settings))
}

async fn put_release_settings(
    _: crate::delegation::DirectAdmin,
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
        .write(
            move |tx| {
                settings.write(tx)?;
                Ok(settings)
            },
            |_, settings| Ok(settings),
        )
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

#[derive(Default)]
struct BranchExtensions {
    entries: Vec<Value>,
    configs: Map<String, Value>,
}

fn extract_extensions(fields: &mut Map<String, Value>) -> Result<Option<BranchExtensions>> {
    let Some(value) = fields
        .remove("attached_extensions")
        .or_else(|| fields.remove("extensions"))
    else {
        return Ok(None);
    };
    let Value::Array(mut entries) = value else {
        return Err(Error::bad("extensions must be a JSON array"));
    };
    if entries.len() > 64 {
        return Err(Error::bad("at most 64 extensions per branch"));
    }
    let mut configs = Map::new();
    let mut ids = std::collections::HashSet::new();
    for ext in &mut entries {
        let id = ext
            .as_str()
            .or_else(|| ext.get("id").and_then(Value::as_str))
            .ok_or_else(|| Error::bad("expected extension id"))?
            .to_owned();
        crate::extensions::registry::validate_ext_id(&id)?;
        if !ids.insert(id.clone()) {
            return Err(Error::bad("duplicate branch extension id"));
        }
        if let Some(config) = ext.as_object_mut().and_then(|obj| obj.remove("config")) {
            let obj = config
                .as_object()
                .ok_or_else(|| Error::bad("extension config must be an object"))?;
            if !obj.is_empty() {
                configs.insert(id, config);
            }
        }
    }
    Ok(Some(BranchExtensions { entries, configs }))
}

fn write_branch_configs(
    tx: &mut store::DbTx<'_>,
    bid: BranchId,
    configs: Map<String, Value>,
    ts: &str,
) -> Result<()> {
    let mut ctx = (*crate::delegation::current()?).clone();
    ctx.refresh(tx, tx.ceiling)?;
    if !ctx.data_scopes.secrets_write {
        return Err(Error::forbidden(
            "branch extension config requires secrets_write",
        ));
    }
    let raw = Value::Object(configs).to_string();
    if raw.len() > 65536 {
        return Err(Error::bad("branch extension configs exceed 64 KiB"));
    }
    tx.execute(
        "UPDATE branches SET extension_configs_json=?, extension_configs_ts=? WHERE id=?",
        (raw, ts, bid),
    )?;
    tx.stage_catalog();
    Ok(())
}

fn readable_configs(conn: &Connection, branch: &Branch) -> Result<Map<String, Value>> {
    if branch.extensions.iter().any(Value::is_object)
        && crate::delegation::current()?.data_scopes.secrets_read
    {
        crate::extensions::registry::branch_configs(conn, branch.id)
    } else {
        Ok(Map::new())
    }
}

fn attach_configs(branch: &mut Branch, mut configs: Map<String, Value>) {
    if configs.is_empty() {
        return;
    }
    for ext in &mut branch.extensions {
        if let Some(obj) = ext.as_object_mut()
            && let Some(config) = obj
                .get("id")
                .and_then(Value::as_str)
                .and_then(|id| configs.remove(id))
        {
            obj.insert("config".into(), config);
        }
    }
}

fn take_directory(fields: &mut Map<String, Value>) -> Result<Option<String>> {
    fields
        .remove("directory_id")
        .map(|value| match value {
            Value::Null => Ok(String::new()),
            Value::String(s) if s.is_empty() => Ok(s),
            Value::String(s) => s
                .parse::<EntryId>()
                .map(|id| id.to_string())
                .map_err(Error::bad),
            _ => Err(Error::bad("directory_id must be an entry ID or the root")),
        })
        .transpose()
}

fn validate_directory(conn: &Connection, id: &str) -> Result<()> {
    if id.is_empty() {
        return Ok(());
    }
    let kind: Option<String> = conn
        .prepare_cached("SELECT kind FROM entries WHERE id=? AND deleted=0")?
        .query_row([id], |r| r.get(0))
        .optional()?;
    match kind.as_deref() {
        Some("dir") => Ok(()),
        Some(_) => Err(Error::bad("directory_id must identify a directory")),
        None => Err(Error::not_found("directory not found")),
    }
}

async fn create_branch(
    State(app): State<App>,
    body: Option<Document>,
) -> Result<(StatusCode, Json<Branch>)> {
    let mut fields = body.map(|x| x.0).unwrap_or_default();
    let title = extract_title(&mut fields)?.unwrap_or_default();
    let extensions = extract_extensions(&mut fields)?;
    let directory = take_directory(&mut fields)?;
    let explicit_head: Option<MessageId> =
        parse_opt_id(&mut fields, "head_message_id", "a message ID", true)?;
    let from: Option<BranchId> = parse_opt_id(&mut fields, "from_branch_id", "a branch ID", true)?;
    let created = app
        .db
        .write(
            move |tx| {
                let source = from.map(|id| branch(tx, id)).transpose()?;
                let base = Selection {
                    model_id: source.as_ref().map(|b| b.model_id),
                    reasoning_effort: source.as_ref().and_then(|b| b.reasoning_effort.clone()),
                    cache_ttl: source.as_ref().and_then(|b| b.cache_ttl.clone()),
                };
                let next = base.apply(fields)?;
                let (modalities, protocol) = next.validate(tx)?;
                let model = next.model_id.ok_or_else(|| Error::bad("model_id is required"))?;
                let directory = directory
                    .or_else(|| source.as_ref().map(|b| b.directory_id.clone()))
                    .unwrap_or_default();
                validate_directory(tx, &directory)?;
                let head = match (explicit_head, from) {
                    (Some(id), _) => Some(id),
                    (None, Some(bid)) => crate::graph::single_head(tx, bid)?,
                    (None, None) => None,
                };
                let extensions = match (extensions, source) {
                    (Some(explicit), _) => explicit,
                    (None, Some(parent)) => {
                        let configs = crate::extensions::registry::branch_configs(tx, parent.id)?;
                        if !configs.is_empty() && !crate::delegation::current()?.data_scopes.secrets_read {
                            return Err(Error::forbidden("inheriting extension configs requires secrets_read"));
                        }
                        BranchExtensions { entries: parent.extensions, configs }
                    }
                    _ => BranchExtensions::default(),
                };
                let id = BranchId::new()?;
                let now = crate::utc::now_ms();
                let ts = tx.tick_hlc()?;
                tx.prepare_cached(
                    "INSERT INTO branches(id,directory_id,directory_ts,title,title_ts,created_at,updated_at,
                         status_ts,model_id,reasoning_effort,cache_ttl,selection_ts,attached_extensions_json,attached_extensions_ts)
                     VALUES(?1,?2,?3,?4,?3,?5,?5,?3,?6,?7,?8,?3,?9,?3)",
                )?.execute(params![id, directory, ts, title, now, model, next.reasoning_effort, next.cache_ttl, json!(extensions.entries)])?;
                if !extensions.configs.is_empty() {
                    write_branch_configs(tx, id, extensions.configs, &ts)?;
                }
                if head.is_some() {
                    crate::graph::set_head(tx, id, head)?;
                    let end = store::max_context_position(tx, id)?;
                    crate::media::check_call_input(tx, id, model, protocol, &modalities, end, head)?;
                }
                tx.stage_graph();
                let created = branch(tx, id)?;
                let configs = readable_configs(tx, &created)?;
                Ok((created, configs))
            },
            |s, (created, configs)| {
                let mut view = s.branch_view(created);
                s.streams.publish_global_serializable("branch.created", &view);
                attach_configs(&mut view, configs);
                Ok(view)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn get_branch(State(app): State<App>, Path(bid): Path<BranchId>) -> Result<Json<Branch>> {
    app.db
        .call(move |s| {
            let mut view = s.branch_view(branch(&s.conn, bid)?);
            let configs = readable_configs(&s.conn, &view)?;
            attach_configs(&mut view, configs);
            Ok(Json(view))
        })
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
    let probe_remote = fields.contains_key("head_message_id");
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
    let directory = take_directory(&mut fields)?;
    let head: Option<MessageId> =
        parse_opt_id(&mut fields, "head_message_id", "a message ID", false)?;
    app.db
        .write(
            move |tx| {
                let current = branch(tx, bid)?;
                if let Some(id) = &directory {
                    validate_directory(tx, id)?;
                }
                let mut switched = false;
                if let Some(target) = head && crate::graph::single_head(tx, bid)? != Some(target) {
                    if matches!(current.status, BranchStatus::Running | BranchStatus::Pausing) {
                        return Err(Error::conflict("pause the branch before moving its head"));
                    }
                    crate::graph::set_head(tx, bid, Some(target))?;
                    switched = true;
                }
                let next = Selection {
                    model_id: Some(current.model_id),
                    reasoning_effort: current.reasoning_effort,
                    cache_ttl: current.cache_ttl,
                }.apply(fields)?;
                let model = next.model_id.ok_or_else(|| Error::bad("model_id is required"))?;
                let capabilities = has_selection.then(|| next.validate(tx)).transpose()?;
                if model != current.model_id || switched {
                    let (modalities, protocol) = match capabilities {
                        Some(caps) => caps,
                        None => crate::catalog::model_input_modalities(tx, model)?,
                    };
                    tx.invalidate_validation(bid);
                    let head = crate::graph::single_head(tx, bid)?;
                    let end = store::max_context_position(tx, bid)?;
                    crate::media::check_call_input(tx, bid, model, protocol, &modalities, end, head)?;
                }
                let now = crate::utc::now_ms();
                let ts = tx.tick_hlc()?;
                let extensions = if let Some(next) = extensions_req {
                    if next.configs != crate::extensions::registry::branch_configs(tx, bid)? {
                        write_branch_configs(tx, bid, next.configs, &ts)?;
                    }
                    Some(json!(next.entries))
                } else { None };
                tx.prepare_cached(
                    "UPDATE branches SET model_id=?2, reasoning_effort=?3, cache_ttl=?4,
                         selection_ts=CASE WHEN ?5 THEN ?6 ELSE selection_ts END,
                         title=coalesce(?7,title), title_ts=CASE WHEN ?7 IS NULL THEN title_ts ELSE ?6 END,
                         attached_extensions_json=coalesce(?8,attached_extensions_json),
                         attached_extensions_ts=CASE WHEN ?8 IS NULL THEN attached_extensions_ts ELSE ?6 END,
                         directory_id=coalesce(?9,directory_id), directory_ts=CASE WHEN ?9 IS NULL THEN directory_ts ELSE ?6 END,
                         updated_at=max(updated_at,?10) WHERE id=?1 AND deleted=0",
                )?.execute(params![bid, model, next.reasoning_effort, next.cache_ttl, has_selection, ts, title, extensions, directory, now])?;
                tx.stage_graph();
                let updated = branch(tx, bid)?;
                let configs = readable_configs(tx, &updated)?;
                Ok((updated, switched, configs))
            },
            move |s, (updated, switched, configs)| {
                if switched {
                    crate::codemode::stop_branch(s, bid);
                    let view = s.bump_view_rev(bid);
                    s.bump_reset_gen(bid);
                    s.streams.publish_branch(bid, "branch.reset", json!({"view": view}));
                }
                let mut view = s.publish_branch_updated(bid, updated);
                attach_configs(&mut view, configs);
                Ok(view)
            },
        )
        .await
}

async fn delete_branch(State(app): State<App>, Path(bid): Path<BranchId>) -> Result<StatusCode> {
    let delete_gate = app.exec.acquire_delete_gate(bid).await?;
    // The SQLite job can outlive its HTTP caller. Keep its grant through commit or rollback.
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
            Ok(())
        })
        .await;
    if res.is_ok() {
        app.extensions.scratch.clear_branch(bid);
    }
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
            let mut rows = s.branch_page(after, page.limit)?;
            for row in &mut rows {
                let configs = readable_configs(&s.conn, row)?;
                attach_configs(row, configs);
            }
            Ok(Json(rows))
        })
        .await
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
    app.exec.list_tasks(bid, q.include_output).await.map(Json)
}

async fn get_task(
    State(app): State<App>,
    Path((bid, tid)): Path<(BranchId, String)>,
) -> Result<Json<Value>> {
    app.exec.get_task(bid, tid).await.map(Json)
}

async fn kill_task(
    State(app): State<App>,
    Path((bid, tid)): Path<(BranchId, String)>,
) -> Result<Json<Value>> {
    if !crate::delegation::current()?.can_exec_control {
        return Err(Error::forbidden("exec.control required"));
    }
    app.exec.kill_task(bid, tid).await.map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeFsRawQuery {
    path: String,
}

/// Reads a bounded file directly from the local or a remote cluster node's host filesystem
/// while strictly enforcing `LocalCapCeiling` and cluster `fs` ACLs. Never writes bytes to SQLite.
pub struct HostFile {
    pub mime: String,
    pub bytes: Vec<u8>,
    _capacity: tokio::sync::SemaphorePermit<'static>,
}
impl AsRef<[u8]> for HostFile {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

pub async fn read_host_node_file(app: &App, target: &str, path: &str) -> Result<HostFile> {
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);
    static BYTES: tokio::sync::Semaphore =
        tokio::sync::Semaphore::const_new(2 * crate::blobs::MAX_BLOB_BYTES);
    let busy = |_| {
        Error::new(
            StatusCode::TOO_MANY_REQUESTS,
            "host file read capacity exhausted".into(),
        )
    };
    let ctx = crate::delegation::current()?.checked(app).await?;
    ctx.require_cap(crate::cluster::gov::CapPrimitive::Fs)?;
    let _slot = SLOTS.try_acquire().map_err(busy)?;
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
            {
                if !ceiling.allowed_provide.fs {
                    return Err(Error::forbidden(
                        "local filesystem read disabled by node capability ceiling",
                    ));
                }
                return Ok(None);
            }
            use crate::cluster::identity::{ResolvedNode, resolve_node_target};
            if ctx.is_remote() && !target_owned.eq_ignore_ascii_case(&local.name) {
                return Err(Error::forbidden(
                    "multi-hop node filesystem access is not allowed",
                ));
            }
            let peer = match resolve_node_target(&s.conn, &target_owned) {
                Ok(ResolvedNode::Local { .. }) => return Ok(None),
                Ok(ResolvedNode::Remote(_)) if ctx.is_remote() => {
                    return Err(Error::forbidden(
                        "multi-hop node filesystem access is not allowed",
                    ));
                }
                Ok(ResolvedNode::Remote(p)) => p,
                Err(("ENODEAMBIGUOUS", msg)) => return Err(Error::conflict(msg)),
                Err(("ENODENOTFOUND", msg)) => return Err(Error::not_found(msg)),
                Err((_, msg)) => return Err(Error::internal(msg)),
            };
            let Some(target_gov) = crate::cluster::gov::load_gov_node(&s.conn, &peer.node_id)?
            else {
                return Err(Error::forbidden(
                    "target node is not admitted in governance",
                ));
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

    let capacity;
    let bytes = match resolved_peer {
        None => {
            let mut file = crate::codemode::files::open_stream_read(app, path, &app.stopping)
                .await
                .map_err(|e| match e.code() {
                    Some("ENOENT") => Error::not_found(e.message().to_owned()),
                    Some("EACCES" | "EPERM") => Error::forbidden(e.message().to_owned()),
                    _ => Error::bad(e.message().to_owned()),
                })?;
            let max_bytes = crate::blobs::MAX_BLOB_BYTES;
            let len = file.metadata().await?.len();
            if len > max_bytes as u64 {
                return Err(Error::bad("host file exceeds maximum preview size"));
            }
            capacity = BYTES.try_acquire_many(len as u32).map_err(busy)?;
            let mut buf = vec![0; len as usize];
            file.read_exact(&mut buf)
                .await
                .map_err(|e| Error::conflict(format!("file changed or could not be read: {e}")))?;
            if file.read(&mut [0]).await? != 0 {
                return Err(Error::conflict("file grew during read"));
            }
            buf
        }
        Some(peer) => {
            capacity = BYTES
                .try_acquire_many(crate::blobs::MAX_BLOB_BYTES as u32)
                .map_err(busy)?;
            crate::cluster::cap::read_remote_fs_bytes(
                app,
                &peer,
                path,
                crate::blobs::MAX_BLOB_BYTES,
            )
            .await
            .map_err(|e| match e.code() {
                Some("ENOENT") => Error::not_found(e.message().to_owned()),
                Some("EACCES" | "EPERM") => Error::forbidden(e.message().to_owned()),
                Some("ENODEUNREACH") => {
                    Error::new(StatusCode::SERVICE_UNAVAILABLE, e.message().to_owned())
                }
                _ => Error::bad(e.message().to_owned()),
            })?
        }
    };
    let mime = crate::vfs::guess_mime(path).to_owned();
    Ok(HostFile {
        mime,
        bytes,
        _capacity: capacity,
    })
}

async fn read_node_fs_raw(
    State(app): State<App>,
    Path(target): Path<String>,
    Query(q): Query<NodeFsRawQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let file = read_host_node_file(&app, &target, &q.path).await?;
    let (file, hash) = tokio::task::spawn_blocking(move || {
        let hash = blake3::hash(&file.bytes);
        (file, hash)
    })
    .await
    .map_err(|e| Error::internal(e.to_string()))?;
    let mime = file.mime.clone();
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
    let mut res = Response::new(Body::from(axum::body::Bytes::from_owner(file)));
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
