use crate::{
    App, Error, ErrorBody, Result, agent,
    cluster::exec::{DeleteGateGuard, WriterTarget},
    events,
    id::{ContextNodeId, ItemId, ModelId, ProfileId, SessionId},
    update::config::ReleaseSettings,
    store::{self, Session, SessionStatus, session},
};
use axum::{
    Json, Router,
    extract::{Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post, put},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::sync::Arc;
use subtle::ConstantTimeEq;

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

pub fn routes(app: App) -> Router {
    let system = crate::system::routes(app.clone());
    Router::new()
        .route("/events", get(events::subscribe_global))
        .route(
            "/settings/release",
            get(get_release_settings).put(put_release_settings),
        )
        .route("/sessions", get(list_sessions).post(create_session))
        .route(
            "/sessions/{sid}",
            get(get_session).patch(patch_session).delete(delete_session),
        )
        .route("/sessions/{sid}/fork", post(fork_session))
        .route("/sessions/{sid}/branches/{head_id}", delete(delete_branch))
        .route("/sessions/{sid}/messages", post(enqueue).get(messages))
        .route("/sessions/{sid}/messages/{mid}", delete(withdraw))
        .route("/sessions/{sid}/run", put(agent::start).delete(agent::pause))
        .route("/sessions/{sid}/history", get(history))
        .route("/sessions/{sid}/context", get(context))
        .route(
            "/sessions/{sid}/events",
            get(events::subscribe).post(enqueue_external_event),
        )
        .route("/sessions/{sid}/tasks", get(list_tasks))
        .route("/sessions/{sid}/tasks/{tid}", get(get_task).delete(kill_task))
        .merge(crate::graph::routes())
        .merge(crate::profiles::routes())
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
        let (modalities, efforts, cache_ttls, protocol) =
            crate::catalog::available_capabilities(conn, id)?;
        if let Some(effort) = &self.reasoning_effort
            && !efforts
                .as_array()
                .is_some_and(|opts| opts.iter().any(|v| v.as_str() == Some(effort)))
        {
            return Err(Error::bad(format!(
                "model {id} does not support effort {effort}; available: {efforts}"
            )));
        }
        if let Some(cache_ttl) = &self.cache_ttl
            && !cache_ttls
                .as_array()
                .is_some_and(|opts| opts.iter().any(|v| v.as_str() == Some(cache_ttl)))
        {
            return Err(Error::bad(format!(
                "model {id} does not support cache_ttl {cache_ttl}; available: {cache_ttls}"
            )));
        }
        Ok((modalities, protocol))
    }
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
    let Some(value) = fields.remove("extensions") else {
        return Ok(None);
    };
    let arr = value
        .as_array()
        .ok_or_else(|| Error::bad("extensions must be a JSON array"))?;
    if arr.len() > 64 {
        return Err(Error::bad("at most 64 extensions per session"));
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

async fn create_session(
    State(app): State<App>,
    body: Option<Document>,
) -> Result<(StatusCode, Json<Session>)> {
    let mut fields = body.map(|x| x.0).unwrap_or_default();
    let title = extract_title(&mut fields)?.unwrap_or_default();
    let profile_id: Option<ProfileId> = match fields.remove("profile_id") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| Error::bad("profile_id must be a prf_ ID string"))?;
            Some(
                s.parse()
                    .map_err(|e: String| Error::bad(format!("invalid profile_id: {e}")))?,
            )
        }
    };
    let explicit_extensions = extract_extensions(&mut fields)?;
    let created = app
        .db
        .write(
            move |conn| {
                let profile = profile_id
                    .map(|pid| crate::profiles::get_profile(conn, pid))
                    .transpose()?;
                let base_selection = match &profile {
                    Some(p) => Selection {
                        model_id: Some(p.model_id),
                        reasoning_effort: p.reasoning_effort.clone(),
                        cache_ttl: p.cache_ttl.clone(),
                    },
                    None => Selection {
                        model_id: None,
                        reasoning_effort: None,
                        cache_ttl: None,
                    },
                };
                let next = base_selection.apply(fields)?;
                next.validate(conn)?;
                let model_id = next
                    .model_id
                    .ok_or_else(|| Error::bad("model_id is required"))?;
                let extensions = explicit_extensions
                    .or_else(|| profile.as_ref().map(|p| p.extensions.clone()))
                    .unwrap_or_default();
                let extensions_json = serde_json::to_string(&extensions)
                    .map_err(|e| Error::internal(e.to_string()))?;
                let id = SessionId::new()?;
                let now = chrono::Utc::now().timestamp_millis();
                let ts = conn.tick_hlc()?;
                let rev = crate::cluster::ledger::next_catalog_rev(conn)?;
                conn.execute(
                    "INSERT INTO sessions(id,title,title_ts,created_at,updated_at,status_ts,model_id,reasoning_effort,cache_ttl,selection_ts,profile_id,extensions_json,extensions_ts,sync_rev)
                     VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    params![
                        id,
                        title,
                        ts,
                        now,
                        now,
                        ts,
                        model_id,
                        next.reasoning_effort,
                        next.cache_ttl,
                        ts,
                        profile_id,
                        extensions_json,
                        ts,
                        rev
                    ],
                )?;
                if let Some(ref p) = profile {
                    crate::profiles::materialize_profile_blocks(conn, id, p)?;
                }
                crate::cluster::ledger::touch_hot_session(conn, id, now)?;
                conn.stage_catalog();
                session(conn, id)
            },
            |s, created| {
                let view = s.session_view(created);
                s.streams
                    .publish_global_serializable("session.created", &view);
                Ok(view)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn get_session(State(app): State<App>, Path(sid): Path<SessionId>) -> Result<Json<Session>> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    app.db
        .call(move |s| Ok(Json(s.session_view(session(&s.conn, sid)?))))
        .await
}

async fn patch_session(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
    Json(fields): Document,
) -> Result<Json<Session>> {
    if fields.is_empty() {
        return Err(Error::bad("expected session settings"));
    }
    let probe_remote = fields.contains_key("active_head");
    match app.exec.resolve_session_writer(sid, probe_remote).await? {
        WriterTarget::Remote(peer_id) => app
            .exec
            .patch_session_remote(&peer_id, sid, fields)
            .await
            .map(Json),
        WriterTarget::Local => patch_session_local(&app, sid, fields).await.map(Json),
    }
}

pub(crate) async fn patch_session_local(
    app: &App,
    sid: SessionId,
    mut fields: Map<String, Value>,
) -> Result<Session> {
    if fields.is_empty() {
        return Err(Error::bad("expected session settings"));
    }
    let has_selection = fields.contains_key("model_id")
        || fields.contains_key("reasoning_effort")
        || fields.contains_key("cache_ttl");
    let title = extract_title(&mut fields)?;
    let extensions_req = extract_extensions(&mut fields)?;
    let active_head_req: Option<crate::id::ContextNodeId> = match fields.remove("active_head") {
        None => None,
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| Error::bad("active_head must be a ctx_ ID string"))?;
            Some(
                s.parse()
                    .map_err(|e: String| Error::bad(format!("invalid active_head: {e}")))?,
            )
        }
    };
    app.db
        .write(
            move |conn| {
                let cur_sess = session(conn, sid)?;
                if active_head_req.is_some()
                    && matches!(
                        cur_sess.status,
                        SessionStatus::Running | SessionStatus::Pausing
                    )
                {
                    return Err(Error::conflict(
                        "pause the session before switching active branch",
                    ));
                }
                let mut switched_branch = false;
                if let Some(target_head) = active_head_req {
                    if !crate::graph::is_valid_branch_point(conn, sid, target_head)? {
                        return Err(Error::conflict(
                            "target active_head must be a complete node without unclosed tool calls",
                        ));
                    }
                    if cur_sess.active_head != Some(target_head) {
                        let ts = conn.tick_hlc()?;
                        conn.execute(
                            "UPDATE sessions SET active_head=?2, active_head_ts=?3 WHERE id=?1",
                            params![sid, target_head, ts],
                        )?;
                        switched_branch = matches!(
                            crate::cluster::ledger::reconcile_active_context(conn, sid)?,
                            crate::cluster::ledger::ActiveContextChange::Switched(_)
                                | crate::cluster::ledger::ActiveContextChange::Cleared
                        );
                    }
                }
                let current = Selection {
                    model_id: Some(cur_sess.model_id),
                    reasoning_effort: cur_sess.reasoning_effort,
                    cache_ttl: cur_sess.cache_ttl,
                };
                let old_id = current.model_id;
                let next = current.apply(fields)?;
                let capabilities = has_selection.then(|| next.validate(conn)).transpose()?;
                let model_id = next
                    .model_id
                    .ok_or_else(|| Error::bad("model_id is required"))?;
                let head = active_head_req.or(cur_sess.active_head);
                if next.model_id != old_id || head != cur_sess.active_head {
                    if next.model_id != old_id {
                        conn.invalidate_validation(sid);
                    }
                    let (modalities, protocol) = match capabilities {
                        Some(caps) => caps,
                        None => crate::catalog::model_input_modalities(conn, model_id)?,
                    };
                    let end = crate::store::max_context_position(conn, sid)?;
                    crate::media::check_call_input(conn, sid, model_id, protocol, &modalities, end, head)?;
                }
                let now = chrono::Utc::now().timestamp_millis();
                let ts = conn.tick_hlc()?;
                let rev = crate::cluster::ledger::next_catalog_rev(conn)?;
                let title_ts = title.as_ref().map(|_| ts.as_str());
                let sel_ts = has_selection.then(|| ts.as_str());
                let ext_json = extensions_req
                    .as_ref()
                    .map(|e| serde_json::to_string(e).map_err(|err| Error::internal(err.to_string())))
                    .transpose()?;
                let ext_ts = ext_json.as_ref().map(|_| ts.as_str());
                conn.execute(
                    "UPDATE sessions
                     SET model_id=?2,
                         reasoning_effort=?3,
                         cache_ttl=?4,
                         selection_ts=coalesce(?5, selection_ts),
                         title=coalesce(?6, title),
                         title_ts=coalesce(?7, title_ts),
                         extensions_json=coalesce(?8, extensions_json),
                         extensions_ts=coalesce(?9, extensions_ts),
                         updated_at=max(updated_at, ?10),
                         sync_rev=?11
                     WHERE id=?1 AND deleted=0",
                    params![
                        sid,
                        model_id,
                        next.reasoning_effort,
                        next.cache_ttl,
                        sel_ts,
                        title,
                        title_ts,
                        ext_json,
                        ext_ts,
                        now,
                        rev
                    ],
                )?;
                conn.stage_catalog();
                Ok((session(conn, sid)?, switched_branch))
            },
            move |s, (updated, switched_branch)| {
                if switched_branch {
                    crate::codemode::stop_session(s, sid);
                    let view = s.bump_view_rev(sid);
                    s.bump_reset_gen(sid);
                    s.streams
                        .publish_session(sid, "session.reset", json!({ "view": view }));
                }
                let view = s.session_view(updated);
                let data = json!(view);
                s.streams.publish_session(sid, "session.updated", data.clone());
                s.publish_global("session.updated", data);
                Ok(view)
            },
        )
        .await
}

async fn fork_session(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
    body: Option<Document>,
) -> Result<(StatusCode, Json<Session>)> {
    let mut fields = body.map(|x| x.0).unwrap_or_default();
    let title_override = extract_title(&mut fields)?;
    let from_head_req: Option<ContextNodeId> = match fields.remove("from_head") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| Error::bad("from_head must be a ctx_ ID string"))?;
            Some(
                s.parse()
                    .map_err(|e: String| Error::bad(format!("invalid from_head: {e}")))?,
            )
        }
    };
    let from_item_req: Option<ItemId> = match fields.remove("from_item") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| Error::bad("from_item must be an itm_ ID string"))?;
            Some(
                s.parse()
                    .map_err(|e: String| Error::bad(format!("invalid from_item: {e}")))?,
            )
        }
    };
    if from_head_req.is_some() && from_item_req.is_some() {
        return Err(Error::bad("specify at most one of from_head or from_item"));
    }
    let has_model_override = fields.contains_key("model_id")
        || fields.contains_key("reasoning_effort")
        || fields.contains_key("cache_ttl");
    if !fields.is_empty() {
        if fields.get("model_id").is_some_and(Value::is_null) {
            return Err(Error::bad("model_id cannot be null"));
        }
        let _: Selection = serde_json::from_value(Value::Object(fields.clone()))
            .map_err(|e| Error::bad(e.to_string()))?;
    }

    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
        let need_sync = app
            .db
            .call(move |s| {
                match store::resolve_fork_target_node(
                    &s.conn,
                    sid,
                    from_head_req,
                    from_item_req,
                ) {
                    Ok(Some(h)) => {
                        Ok(!crate::cluster::ledger::node_branch_complete(&s.conn, sid, h)?)
                    }
                    Ok(None) => Ok(false),
                    Err(_) => Ok(true),
                }
            })
            .await?;
        if need_sync {
            let _ = app.cluster.sync.sync_session_best_effort(sid).await;
        }
    }

    let created = app
        .db
        .write(
            move |conn| {
                let target_node = store::resolve_fork_target_node(
                    conn,
                    sid,
                    from_head_req,
                    from_item_req,
                )?;
                let model_override = if has_model_override {
                    let cur_sess = session(conn, sid)?;
                    let next = Selection {
                        model_id: Some(cur_sess.model_id),
                        reasoning_effort: cur_sess.reasoning_effort,
                        cache_ttl: cur_sess.cache_ttl,
                    }
                    .apply(fields)?;
                    let mid = next
                        .model_id
                        .ok_or_else(|| Error::bad("model_id is required"))?;
                    Some((mid, next.reasoning_effort, next.cache_ttl))
                } else {
                    None
                };
                store::fork_session_from_node(
                    conn,
                    sid,
                    target_node,
                    title_override,
                    model_override,
                )
            },
            |s, created| {
                let view = s.session_view(created);
                s.streams
                    .publish_global_serializable("session.created", &view);
                Ok(view)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn delete_branch(
    State(app): State<App>,
    Path((sid, head_id)): Path<(SessionId, ContextNodeId)>,
) -> Result<Json<Session>> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    let delete_gate = app.exec.acquire_delete_gate(sid).await?;
    app.workers
        .clone()
        .spawn(finish_delete_branch(app, sid, head_id, delete_gate))
        .await
        .map_err(|_| Error::internal("branch delete interrupted; check session state"))?
}

async fn finish_delete_branch(
    app: App,
    sid: SessionId,
    head_id: ContextNodeId,
    delete_gate: DeleteGateGuard,
) -> Result<Json<Session>> {
    let res = app
        .db
        .call(move |s| {
            let current = session(&s.conn, sid)?;
            if s.is_local_busy(sid)
                || matches!(current.status, SessionStatus::Running | SessionStatus::Pausing)
                || s.presence.local_owner(sid).is_some()
                || s.presence.remote_owner(sid).is_some()
            {
                return Err(Error::conflict(
                    "pause the session and stop active tasks before deleting a branch",
                ));
            }
            s.transaction(|tx| crate::cluster::ledger::prune_session_branch(tx, sid, head_id))?;
            let updated = session(&s.conn, sid)?;
            let view = s.session_view(updated);
            let data = json!(view);
            s.streams.publish_session(sid, "session.updated", data.clone());
            s.publish_global("session.updated", data);
            Ok(view)
        })
        .await;
    delete_gate.release_now().await;
    res.map(Json)
}

async fn delete_session(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
) -> Result<StatusCode> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    let delete_gate = app.exec.acquire_delete_gate(sid).await?;
    // The SQLite job can outlive its HTTP caller. Keep its grant through commit or rollback.
    app.extensions.scratch.clear_session(sid);
    app.workers
        .clone()
        .spawn(finish_delete(app, sid, delete_gate))
        .await
        .map_err(|_| Error::internal("session delete interrupted; check session state"))?
}

async fn finish_delete(app: App, sid: SessionId, delete_gate: DeleteGateGuard) -> Result<StatusCode> {
    let res = app
        .db
        .call(move |s| {
            let current = session(&s.conn, sid)?;
            if s.is_local_busy(sid)
                || matches!(current.status, SessionStatus::Running | SessionStatus::Pausing)
                || s.presence.local_owner(sid).is_some()
                || s.presence.remote_owner(sid).is_some()
            {
                return Err(Error::conflict(
                    "pause the session and stop active tasks before deleting",
                ));
            }
            s.transaction(|tx| crate::cluster::ledger::tombstone_session(tx, sid))?;
            s.mcp.forget_session(sid);
            s.streams.remove_session(sid);
            s.wake_sequences.remove(&sid);
            s.bump_run_gen(sid);
            s.bump_reset_gen(sid);
            s.publish_global("session.deleted", json!({"id": sid}));
            Ok(())
        })
        .await;
    delete_gate.release_now().await;
    res?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionListPage {
    after: Option<SessionId>,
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

async fn list_sessions(
    State(app): State<App>,
    Query(page): Query<SessionListPage>,
) -> Result<Json<Vec<Session>>> {
    check_limit(page.limit)?;
    app.db
        .call(move |s| {
            let after = page.after.as_ref().map_or("", SessionId::as_str);
            let rows = s.session_page(after, page.limit)?;
            Ok(Json(rows))
        })
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Message {
    content: Value,
    #[serde(default)]
    parent_ids: Option<Vec<ContextNodeId>>,
}
#[derive(Serialize)]
struct MessageId {
    id: ItemId,
    #[serde(skip_serializing_if = "Option::is_none")]
    node_id: Option<ContextNodeId>,
}

#[derive(Serialize)]
struct QueuedMessage {
    id: ItemId,
    content: Value,
    status: String,
}

async fn enqueue(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
    headers: HeaderMap,
    Json(message): Json<Message>,
) -> Result<(StatusCode, Json<MessageId>)> {
    let key = parse_idempotency_key(&headers)?;
    if let Some(parent_ids) = message.parent_ids {
        if app.exec.presence().known_peer_count() > 0
            && let WriterTarget::Remote(_) = app.exec.resolve_session_writer(sid, false).await?
        {
            return Err(Error::conflict(
                "session is actively running on another node; pause before branching or merging",
            ));
        }
        let content = message.content;
        let (id, nid) = app
            .db
            .write(
                move |tx| {
                    let (id, nid) = crate::graph::enqueue_message_with_parents(
                        tx,
                        sid,
                        content,
                        &parent_ids,
                        key,
                    )?;
                    Ok((id, nid, session(tx, sid)?))
                },
                move |s, (id, nid, updated)| {
                    crate::codemode::stop_session(s, sid);
                    let view = s.bump_view_rev(sid);
                    s.bump_reset_gen(sid);
                    s.streams
                        .publish_session(sid, "session.reset", json!({ "view": view }));
                    s.streams.publish_session(
                        sid,
                        "graph.updated",
                        json!({ "view": view, "node_id": nid }),
                    );
                    let sv = s.session_view(updated);
                    let data = json!(sv);
                    s.streams.publish_session(sid, "session.updated", data.clone());
                    s.publish_global("session.updated", data);
                    Ok((id, nid))
                },
            )
            .await?;
        return Ok((
            StatusCode::CREATED,
            Json(MessageId {
                id,
                node_id: Some(nid),
            }),
        ));
    }
    let (status, id) = if app.exec.presence().known_peer_count() == 0 {
        match app.db.enqueue(sid, message.content, key).await? {
            store::Enqueued::Created(id) => (StatusCode::CREATED, id),
            store::Enqueued::Existing(id) => (StatusCode::OK, id),
        }
    } else {
        match app.exec.resolve_session_writer(sid, false).await? {
            WriterTarget::Remote(peer_id) => {
                match app
                    .exec
                    .enqueue_remote(&peer_id, sid, message.content, key)
                    .await?
                {
                    (true, id) => (StatusCode::CREATED, id),
                    (false, id) => (StatusCode::OK, id),
                }
            }
            WriterTarget::Local => match app.db.enqueue(sid, message.content, key).await? {
                store::Enqueued::Created(id) => (StatusCode::CREATED, id),
                store::Enqueued::Existing(id) => (StatusCode::OK, id),
            },
        }
    };
    Ok((status, Json(MessageId { id, node_id: None })))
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
                            JOIN context_nodes c ON c.session_id=k.session_id AND c.item_id=k.id
                            WHERE k.session_id=i.session_id AND k.idempotency_key=i.idempotency_key AND k.kind='user_message'
                          ) THEN 'included'
                          WHEN EXISTS(
                            SELECT 1 FROM items k INDEXED BY items_by_idempotency
                            CROSS JOIN items w INDEXED BY items_by_target ON w.session_id=k.session_id AND w.kind='withdrawal' AND w.target_id=k.id
                            WHERE k.session_id=i.session_id AND k.idempotency_key=i.idempotency_key AND k.kind='user_message'
                          ) THEN 'withdrawn'
                          ELSE 'queued'
                        END
                      ELSE
                        CASE
                          WHEN EXISTS(SELECT 1 FROM context_nodes c WHERE c.session_id=i.session_id AND c.item_id=i.id) THEN 'included'
                          WHEN EXISTS(SELECT 1 FROM items w INDEXED BY items_by_target WHERE w.session_id=i.session_id AND w.kind='withdrawal' AND w.target_id=i.id) THEN 'withdrawn'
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
    Path(sid): Path<SessionId>,
    Query(q): Query<Filter>,
) -> Result<Json<Vec<QueuedMessage>>> {
    check_limit(q.limit)?;
    if !matches!(
        q.status.as_deref(),
        None | Some("queued" | "included" | "withdrawn")
    ) {
        return Err(Error::bad("unknown message status"));
    }
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    app.db
        .call(move |s| {
            session(&s.conn, sid)?;
            let after = q.after.as_ref().map_or("", ItemId::as_str);
            let (sql, args): (&str, &[&dyn rusqlite::ToSql]) = if let Some(ref id) = q.id {
                (
                    messages_sql!(
                        "WHERE i.id=?1 AND i.session_id=?2 AND i.kind='user_message'
                           AND i.id>?3 AND (?4 IS NULL OR status=?4)"
                    ),
                    &[id, &sid, &after, &q.status],
                )
            } else {
                (
                    messages_sql!(
                        "WHERE i.session_id=?1 AND i.kind='user_message'
                           AND (i.idempotency_key IS NULL OR i.id = (
                             SELECT min(k.id) FROM items k
                             WHERE k.session_id=i.session_id
                               AND k.idempotency_key=i.idempotency_key
                               AND k.kind='user_message'
                           ))
                           AND i.id>?2 AND (?3 IS NULL OR status=?3)
                         ORDER BY i.id LIMIT (?4+0)"
                    ),
                    &[&sid, &after, &q.status, &q.limit],
                )
            };
            let data = query_messages(&s.conn, sql, args)?;
            Ok(Json(data))
        })
        .await
}
async fn withdraw(
    State(app): State<App>,
    Path((sid, mid)): Path<(SessionId, ItemId)>,
) -> Result<StatusCode> {
    match app.exec.resolve_session_writer(sid, true).await? {
        WriterTarget::Remote(peer_id) => app.exec.withdraw_remote(&peer_id, sid, mid).await?,
        WriterTarget::Local => withdraw_local(&app, sid, mid).await?,
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn withdraw_local(app: &App, sid: SessionId, mid: ItemId) -> Result<()> {
    app.db
        .write(
            move |conn| {
                let idemp_key: Option<String> = conn.prepare_cached(
                    "SELECT idempotency_key FROM items WHERE session_id=?1 AND id=?2 AND kind='user_message'",
                )?.query_row((sid, mid), |r| r.get(0))?;
                let (withdrawn, included) = match idemp_key.as_deref() {
                    Some(key) => conn.prepare_cached(
                        "SELECT EXISTS(
                                SELECT 1 FROM items k INDEXED BY items_by_idempotency
                                CROSS JOIN items w INDEXED BY items_by_target ON w.session_id=k.session_id AND w.kind='withdrawal' AND w.target_id=k.id
                                WHERE k.session_id=?1 AND k.idempotency_key=?2 AND k.kind='user_message'
                            ),
                            EXISTS(
                                SELECT 1 FROM items k
                                JOIN context_nodes c ON c.session_id=k.session_id AND c.item_id=k.id
                                WHERE k.session_id=?1 AND k.idempotency_key=?2 AND k.kind='user_message'
                            )",
                    )?.query_row((sid, key), |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)))?,
                    None => conn.prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM items INDEXED BY items_by_target WHERE session_id=?1 AND kind='withdrawal' AND target_id=?2),
                                EXISTS(SELECT 1 FROM context_nodes WHERE session_id=?1 AND item_id=?2)",
                    )?.query_row((sid, mid), |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)))?,
                };
                if included {
                    return Err(Error::conflict("message already included"));
                }
                if !withdrawn {
                    let id = store::add_item(conn, sid, "withdrawal", &json!({}), Some(mid), None)?;
                    Ok(Some(id))
                } else {
                    Ok(None)
                }
            },
            move |s, created| {
                if let Some(id) = created {
                    s.item_saved(sid, id)?;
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

async fn enqueue_external_event(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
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
    let outcome = app
        .db
        .write(
            move |tx| store::insert_external_event(tx, sid, input),
            move |s, outcome| {
                let id = match outcome {
                    store::Enqueued::Created(id) => {
                        s.item_saved(sid, id)?;
                        if wake {
                            s.wake_waiters(sid);
                            if !s.closing
                                && !s.active.contains_key(&sid)
                                && s.presence.remote_owner(sid).is_none()
                                && session(&s.conn, sid)
                                    .is_ok_and(|cur| cur.status == SessionStatus::Idle)
                            {
                                if let Some(pending) = s.pending_wakes.get_mut(&sid) {
                                    pending.again = true;
                                } else {
                                    s.pending_wakes.insert(
                                        sid,
                                        store::PendingWake {
                                            ticket: id,
                                            again: false,
                                        },
                                    );
                                    app_for_wake.wake(sid, id);
                                }
                            }
                        }
                        (StatusCode::CREATED, id)
                    }
                    store::Enqueued::Existing(id) => (StatusCode::OK, id),
                };
                Ok(id)
            },
        )
        .await?;
    Ok((
        outcome.0,
        Json(MessageId {
            id: outcome.1,
            node_id: None,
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
    Path(sid): Path<SessionId>,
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
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    let expected_view = page.view.clone();
    let db = app.db.clone();
    let (body, view) = app
        .db
        .call(move |s| {
            session(&s.conn, sid)?;
            let view = s.view_token(sid);
            if let Some(expected) = expected_view.as_deref()
                && expected != view
            {
                return Err(Error::conflict("history view changed; reload from tail"));
            }
            let items = if let Some(ref ids) = parsed_ids {
                store::history_by_ids(&s.conn, sid, ids)?
            } else if has_filter {
                store::history_search_snapshot(
                    &s.conn,
                    sid,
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
                    sid,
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
    Path(sid): Path<SessionId>,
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
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    let expected_view = page.view.clone();
    let db = app.db.clone();
    let (body, view) = app
        .db
        .call(move |s| {
            session(&s.conn, sid)?;
            let view = s.view_token(sid);
            if let Some(expected) = expected_view.as_deref()
                && expected != view
            {
                return Err(Error::conflict("history view changed; reload from tail"));
            }
            let items = store::context_snapshot(
                &s.conn,
                sid,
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
    Path(sid): Path<SessionId>,
    Query(q): Query<ListTasksQuery>,
) -> Result<Json<Value>> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    app.exec.list_tasks(sid, q.include_output).await.map(Json)
}

async fn get_task(
    State(app): State<App>,
    Path((sid, tid)): Path<(SessionId, String)>,
) -> Result<Json<Value>> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    app.exec.get_task(sid, tid).await.map(Json)
}

async fn kill_task(
    State(app): State<App>,
    Path((sid, tid)): Path<(SessionId, String)>,
) -> Result<Json<Value>> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    app.exec.kill_task(sid, tid).await.map(Json)
}
