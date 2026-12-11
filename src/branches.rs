use crate::cluster::exec::LocalBranchSettings;
use crate::{
    App, Error, Json, Query, Result,
    cluster::exec::{DeleteGateGuard, WriterTarget},
    id::{BranchId, EntryId, MessageId, ModelId},
    store::{self, Branch, BranchStatus, branch},
};
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
pub(crate) fn routes() -> Router<App> {
    Router::new()
        .route("/branches", get(list_branches).post(create_branch))
        .route(
            "/branches/{bid}",
            get(get_branch).patch(patch_branch).delete(delete_branch),
        )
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

pub(crate) fn check_view_token(
    s: &store::Store,
    bid: BranchId,
    expected: Option<&str>,
) -> Result<String> {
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
                let (modalities, _) = next.validate(tx)?;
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
                let id = BranchId::new()?;
                let now = crate::utc::now_ms();
                let ts = tx.tick_hlc()?;
                tx.prepare_cached(
                    "INSERT INTO branches(id,directory_id,directory_ts,title,title_ts,created_at,updated_at,
                         status_ts,model_id,reasoning_effort,cache_ttl,selection_ts)
                     VALUES(?1,?2,?3,?4,?3,?5,?5,?3,?6,?7,?8,?3)",
                )?.execute(params![id, directory, ts, title, now, model, next.reasoning_effort, next.cache_ttl])?;
                if head.is_some() {
                    crate::graph::set_head(tx, id, head)?;
                    let end = store::max_context_position(tx, id)?;
                    crate::model::validation::check_call_input(tx, id, &modalities, end, head)?;
                }
                tx.stage_graph();
                let created = branch(tx, id)?;
                Ok(created)
            },
            |s, created| {
                let view = s.branch_view(created);
                s.streams.publish_global_serializable("branch.created", &view);
                Ok(view)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn get_branch(State(app): State<App>, Path(bid): Path<BranchId>) -> Result<Json<Branch>> {
    app.db
        .call(move |s| {
            let view = s.branch_view(branch(&s.conn, bid)?);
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
        WriterTarget::Local => app.patch_branch_local(bid, fields).await.map(Json),
    }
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
            s.runtime.mcp.forget_branch(bid);
            s.streams.remove_branch(bid);
            s.runtime.wake_sequences.remove(&bid);
            s.bump_run_gen(bid);
            s.bump_reset_gen(bid);
            s.publish_global("branch.deleted", json!({ "id": bid }));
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

impl LocalBranchSettings for App {
    async fn patch_branch_local(
        &self,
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
        let directory = take_directory(&mut fields)?;
        let head: Option<MessageId> =
            parse_opt_id(&mut fields, "head_message_id", "a message ID", false)?;
        self.db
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
                    let (modalities, _) = match capabilities {
                        Some(caps) => caps,
                        None => crate::catalog::model_input_modalities(tx, model)?,
                    };

                    let head = crate::graph::single_head(tx, bid)?;
                    let end = store::max_context_position(tx, bid)?;
                    crate::model::validation::check_call_input(tx, bid, &modalities, end, head)?;
                }
                let now = crate::utc::now_ms();
                let ts = tx.tick_hlc()?;
                tx.prepare_cached(
                    "UPDATE branches SET model_id=?2, reasoning_effort=?3, cache_ttl=?4,
                         selection_ts=CASE WHEN ?5 THEN ?6 ELSE selection_ts END,
                         title=coalesce(?7,title), title_ts=CASE WHEN ?7 IS NULL THEN title_ts ELSE ?6 END,
                         directory_id=coalesce(?8,directory_id), directory_ts=CASE WHEN ?8 IS NULL THEN directory_ts ELSE ?6 END,
                         updated_at=max(updated_at,?9) WHERE id=?1 AND deleted=0",
                )?.execute(params![bid, model, next.reasoning_effort, next.cache_ttl, has_selection, ts, title, directory, now])?;
                tx.stage_graph();
                let updated = branch(tx, bid)?;
                Ok((updated, switched))
            },
            move |s, (updated, switched)| {
                if switched {
                    crate::codemode::stop_branch(s, bid);
                    let view = s.bump_view_rev(bid);
                    s.bump_reset_gen(bid);
                    s.streams.publish_branch(bid, "branch.reset", json!({"view": view}));
                }
                let view = s.publish_branch_updated(bid, updated);
                Ok(view)
            },
        )
        .await
    }
}
