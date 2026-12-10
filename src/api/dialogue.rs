mod history;
mod inbox;

use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

use crate::{
    App, Error, Json, Result,
    cluster::exec::WriterTarget,
    events, graph,
    id::{BranchId, EntryId, InboxId, MessageId},
    media::{self, MediaPrincipal},
    store::{self, BranchStatus, DbTx, Enqueued, branch},
};

pub(crate) use inbox::withdraw_local;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/messages", post(append_message))
        .route("/messages/{id}", get(get_message))
        .route("/branches/{bid}/turns", post(create_turn))
        .route("/branches/{bid}/inbox", get(inbox::list).post(enqueue))
        .route(
            "/branches/{bid}/inbox/{iid}",
            get(inbox::get).delete(inbox::withdraw),
        )
        .route("/branches/{bid}/history", get(history::history))
        .route("/branches/{bid}/context", get(history::context))
        .route(
            "/branches/{bid}/events",
            get(events::subscribe).post(external_event),
        )
}

fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>> {
    let mut values = headers.get_all("idempotency-key").iter();
    let key = values
        .next()
        .map(|v| {
            v.to_str()
                .map(str::trim)
                .map_err(|_| Error::bad("invalid idempotency key"))
        })
        .transpose()?;
    if values.next().is_some() || key.is_some_and(|s| s.is_empty() || s.len() > 256) {
        return Err(Error::bad("invalid idempotency key"));
    }
    Ok(key.map(str::to_owned))
}

fn default_true() -> bool {
    true
}

// Omitted means use the current head. An explicit null requires an empty branch.
fn read_parent<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<Option<MessageId>>, D::Error> {
    Option::<MessageId>::deserialize(d).map(Some)
}

fn writable_head(
    tx: &DbTx<'_>,
    bid: BranchId,
    expected: Option<Option<MessageId>>,
) -> Result<Option<MessageId>> {
    let current = branch(tx, bid)?;
    if matches!(
        current.status,
        BranchStatus::Running | BranchStatus::Pausing
    ) {
        return Err(Error::conflict(
            "branch is running; queue input in its inbox",
        ));
    }
    let head = graph::single_head(tx, bid)?;
    if !crate::cluster::ledger::branch_complete(tx, bid)? {
        return Err(Error::conflict(
            "the selected message prefix is unavailable on this node",
        ));
    }
    if expected.is_some_and(|id| id != head) {
        return Err(Error::conflict("branch head changed"));
    }
    Ok(head)
}

async fn require_local_writer(app: &App, bid: BranchId) -> Result<()> {
    if app.exec.presence().known_peer_count() > 0
        && matches!(
            app.exec.resolve_branch_writer(bid, true).await?,
            WriterTarget::Remote(_)
        )
    {
        return Err(Error::conflict("branch is running on another node"));
    }
    Ok(())
}

const MAX_REFERENCES: usize = 16;
const MAX_RENDER_BYTES: usize = 512 * 1024;

fn render_references(
    conn: &Connection,
    content: &mut Value,
    ids: Vec<EntryId>,
    principal: &str,
) -> Result<Vec<graph::Observation>> {
    if ids.len() > MAX_REFERENCES {
        return Err(Error::bad(
            "at most 16 explicit resource references are allowed",
        ));
    }
    let mut authorized = false;
    let mut authorize = || -> Result<()> {
        if !authorized {
            crate::blobs::require_workspace_read(conn, principal)?;
            authorized = true;
        }
        Ok(())
    };
    if !ids.is_empty() {
        authorize()?;
    }
    let mut references = Vec::new();
    let mut add = |id| -> Result<()> {
        if !references.contains(&id) {
            if references.len() == MAX_REFERENCES {
                return Err(Error::bad("too many resource references"));
            }
            references.push(id);
        }
        Ok(())
    };
    for id in ids {
        add(id)?;
    }
    let mut scan = |text: &str| -> Result<()> {
        if text.contains("entry://") || text.contains("vfs://") {
            authorize()?;
            for id in crate::resources::extract_references(conn, text)? {
                add(id)?;
            }
        }
        Ok(())
    };
    match &*content {
        Value::String(text) => scan(text)?,
        Value::Array(parts) => {
            if parts.len() > 1024 {
                return Err(Error::bad("too many content parts"));
            }
            for part in parts {
                if matches!(part["type"].as_str(), Some("text" | "input_text"))
                    && let Some(text) = part["text"].as_str()
                {
                    scan(text)?;
                }
            }
        }
        _ => return Err(Error::bad("expected text or content parts")),
    }
    if references.is_empty() {
        return Ok(Vec::new());
    }
    let mut parts = match content.take() {
        Value::Array(parts) => parts,
        text => vec![json!({"type":"text","text":text})],
    };
    let mut observations = Vec::with_capacity(references.len());
    let mut used = 0usize;
    for id in references {
        let resource = crate::resources::render_resource(conn, id, None)?;
        let observation = resource.observation();
        let extra = resource.content_parts();
        used = used
            .saturating_add(resource.text.len())
            .saturating_add(observation.to_string().len());
        if used > MAX_RENDER_BYTES || parts.len() + extra.len() > 1024 {
            return Err(Error::bad("referenced resources exceed the message budget"));
        }
        parts.extend(extra);
        observations
            .push(serde_json::from_value(observation).map_err(|e| Error::internal(e.to_string()))?);
    }
    *content = Value::Array(parts);
    Ok(observations)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppendMessage {
    branch_id: BranchId,
    #[serde(default, deserialize_with = "read_parent")]
    parent_id: Option<Option<MessageId>>,
    kind: String,
    payload: Value,
    #[serde(default)]
    entry_ids: Vec<EntryId>,
}

async fn append_message(
    State(app): State<App>,
    MediaPrincipal(author): MediaPrincipal,
    Json(mut req): Json<AppendMessage>,
) -> Result<(StatusCode, Json<Value>)> {
    let bid = req.branch_id;
    graph::validate_message(&req.kind, &req.payload)?;
    require_local_writer(&app, bid).await?;
    let id = app
        .db
        .write(
            move |tx| {
                let parent = writable_head(tx, bid, req.parent_id)?;
                let observations = if req.kind == "user" {
                    render_references(tx, &mut req.payload["content"], req.entry_ids, &author)?
                } else if req.entry_ids.is_empty() {
                    Vec::new()
                } else {
                    return Err(Error::bad("entry_ids require a user message"));
                };
                let id = graph::append_message_as(
                    tx,
                    bid,
                    parent,
                    &req.kind,
                    &req.payload,
                    &observations,
                    None,
                    &author,
                )?;
                Ok((id, branch(tx, bid)?))
            },
            move |s, (id, updated)| {
                s.item_saved(bid, id)?;
                s.publish_branch_updated(bid, updated);
                Ok(id)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(json!({"message_id":id}))))
}

async fn get_message(State(app): State<App>, Path(mid): Path<MessageId>) -> Result<Response> {
    let body: String = app.db.call(move |s| {
        Ok(s.conn.prepare_cached("SELECT json_object('id',id,'parent_id',parent_id,'depth',depth,
            'branch_origin_id',branch_origin_id,'inbox_id',inbox_id,'turn_id',turn_id,'run_id',run_id,'kind',kind,
            'payload',json(payload_json),'observations',json(observations_json),'source_origin_ids',json(source_origin_ids_json),
            'send_to_llm',json(CASE send_to_llm WHEN 1 THEN 'true' ELSE 'false' END),'created_at',created_at)
            FROM messages WHERE id=?")?.query_row([mid],|r| r.get(0))?)
    }).await?;
    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueueRequest {
    content: Value,
    #[serde(default)]
    entry_ids: Vec<EntryId>,
}

#[derive(Serialize)]
struct TurnResponse {
    inbox_id: InboxId,
    message_id: Option<MessageId>,
    branch: store::Branch,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TurnRequest {
    content: Value,
    #[serde(default)]
    entry_ids: Vec<EntryId>,
    #[serde(default, deserialize_with = "read_parent")]
    parent_id: Option<Option<MessageId>>,
    #[serde(default = "default_true")]
    auto_run: bool,
    node: Option<String>,
}

// Compare the original operation before rendering live resources or promoting temporary uploads.
fn request_digest(key: &Option<String>, input: impl Serialize) -> Result<Option<String>> {
    if key.is_none() {
        return Ok(None);
    }
    let mut hash = blake3::Hasher::new();
    serde_json::to_writer(&mut hash, &input).map_err(|e| Error::bad(e.to_string()))?;
    Ok(Some(hash.finalize().to_hex().to_string()))
}

fn existing_input(
    conn: &Connection,
    bid: BranchId,
    key: Option<&str>,
    digest: Option<&str>,
) -> Result<Option<InboxId>> {
    let Some(key) = key else {
        return Ok(None);
    };
    let existing: Option<(InboxId, Option<String>)> = conn.prepare_cached(
        "SELECT id,CASE WHEN withdrawn=0 THEN json_extract(delegation_json,'$.request_hash') END FROM inbox WHERE branch_id=? AND idempotency_key=? ORDER BY origin_node_id=(SELECT node_id FROM local_node WHERE id=1) DESC,id LIMIT 1",
    )?.query_row((bid,key),|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    match existing {
        Some((id, Some(saved))) if Some(saved.as_str()) == digest => Ok(Some(id)),
        Some(_) => Err(Error::conflict(
            "idempotency key reused for a different operation",
        )),
        None => Ok(None),
    }
}

struct UserInput {
    bid: BranchId,
    content: Value,
    entry_ids: Vec<EntryId>,
    key: Option<String>,
    digest: Option<String>,
    principal: String,
}

impl UserInput {
    fn insert(
        mut self,
        tx: &mut DbTx<'_>,
        new_turn: bool,
        target: Option<&str>,
    ) -> Result<InboxId> {
        let observations =
            render_references(tx, &mut self.content, self.entry_ids, &self.principal)?;
        let payload = json!({"role":"user","content":self.content});
        let saved = store::enqueue_user_as(
            tx,
            self.bid,
            &payload,
            &observations,
            self.key.as_deref(),
            &self.principal,
            store::UserDelivery {
                new_turn,
                request_hash: self.digest.as_deref(),
                target,
            },
        )?;
        let Enqueued::Created(id) = saved else {
            return Err(Error::conflict("idempotency key is already in use"));
        };
        Ok(id)
    }
}

pub(crate) async fn enqueue_user_local(
    app: &App,
    bid: BranchId,
    content: Value,
    entry_ids: Vec<EntryId>,
    key: Option<String>,
    principal: String,
) -> Result<(bool, InboxId)> {
    let digest = request_digest(&key, ("inbox", &principal, &content, &entry_ids))?;
    let input = UserInput {
        bid,
        content,
        entry_ids,
        key,
        digest,
        principal,
    };
    app.db
        .write(
            move |tx| {
                branch(tx, bid)?;
                if let Some(id) =
                    existing_input(tx, bid, input.key.as_deref(), input.digest.as_deref())?
                {
                    return Ok((false, id));
                }
                Ok((true, input.insert(tx, false, None)?))
            },
            move |s, (created, id)| {
                if created {
                    s.wake_waiters(bid);
                    s.item_saved(bid, id)?;
                }
                Ok((created, id))
            },
        )
        .await
}

fn receipt(created: bool, id: InboxId) -> (StatusCode, Json<Value>) {
    (
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(json!({"inbox_id":id})),
    )
}

async fn enqueue(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    MediaPrincipal(principal): MediaPrincipal,
    headers: HeaderMap,
    Json(req): Json<QueueRequest>,
) -> Result<(StatusCode, Json<Value>)> {
    let key = idempotency_key(&headers)?;
    let (created, id) = if app.exec.presence().known_peer_count() > 0
        && let WriterTarget::Remote(peer) = app.exec.resolve_branch_writer(bid, false).await?
    {
        if principal != media::LOCAL_PRINCIPAL {
            return Err(Error::forbidden(
                "delegated input cannot be forwarded to another execution node",
            ));
        }
        app.exec
            .enqueue_remote(&peer, bid, req.content, req.entry_ids, key)
            .await?
    } else {
        enqueue_user_local(&app, bid, req.content, req.entry_ids, key, principal).await?
    };
    Ok(receipt(created, id))
}

async fn create_turn(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    MediaPrincipal(principal): MediaPrincipal,
    headers: HeaderMap,
    Json(req): Json<TurnRequest>,
) -> Result<(StatusCode, Json<TurnResponse>)> {
    if req.auto_run {
        crate::delegation::current()?.require_exec()?;
    }
    let key = idempotency_key(&headers)?;
    require_local_writer(&app, bid).await?;
    let digest = request_digest(
        &key,
        (
            "turn",
            &principal,
            &req.content,
            &req.entry_ids,
            req.parent_id.is_some(),
            req.parent_id,
            req.auto_run,
            &req.node,
        ),
    )?;
    let input = UserInput {
        bid,
        content: req.content,
        entry_ids: req.entry_ids,
        key,
        digest,
        principal: principal.clone(),
    };
    let target = req.node.clone();
    let (created, inbox_id, mut message_id, mut updated) = app
        .db
        .write(
            move |tx| {
                let current = branch(tx, bid)?;
                if let Some(id) =
                    existing_input(tx, bid, input.key.as_deref(), input.digest.as_deref())?
                {
                    let message = tx
                        .prepare_cached(
                            "SELECT consumed_by_message_id FROM inbox WHERE id=? AND withdrawn=0",
                        )?
                        .query_row([id], |r| r.get::<_, Option<MessageId>>(0))?;
                    return Ok((false, id, message, current));
                }
                writable_head(tx, bid, req.parent_id)?;
                let id = input.insert(
                    tx,
                    true,
                    if req.auto_run {
                        target.as_deref()
                    } else {
                        None
                    },
                )?;
                let message = if req.auto_run {
                    None
                } else {
                    store::consume_inbox(tx, bid, &[id])?.pop()
                };
                Ok((true, id, message, branch(tx, bid)?))
            },
            move |s, (created, inbox, message, updated)| {
                let branch = if created {
                    s.item_saved(
                        bid,
                        message
                            .map(crate::id::HistoryId::Message)
                            .unwrap_or(crate::id::HistoryId::Inbox(inbox)),
                    )?;
                    s.publish_branch_updated(bid, updated)
                } else {
                    s.branch_view(updated)
                };
                Ok((created, inbox, message, branch))
            },
        )
        .await?;
    if req.auto_run && message_id.is_none() {
        updated = crate::agent::start_branch_as(&app, bid, req.node, principal).await?;
        message_id = app
            .db
            .call(move |s| {
                Ok(s.conn
                    .prepare_cached("SELECT consumed_by_message_id FROM inbox WHERE id=?")?
                    .query_row([inbox_id], |r| r.get(0))?)
            })
            .await?;
    }
    Ok((
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(TurnResponse {
            inbox_id,
            message_id,
            branch: updated,
        }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExternalEventRequest {
    source: String,
    event_type: String,
    group_key: Option<String>,
    #[serde(default = "default_true")]
    notify: bool,
    #[serde(default = "default_true")]
    wake: bool,
    metadata: Option<Value>,
    content: Value,
}

async fn external_event(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    MediaPrincipal(principal): MediaPrincipal,
    headers: HeaderMap,
    Json(req): Json<ExternalEventRequest>,
) -> Result<(StatusCode, Json<Value>)> {
    let wake = req.wake && req.notify;
    let key = idempotency_key(&headers)?;
    let input = store::ExternalEventInput {
        source: req.source,
        event_type: req.event_type,
        group_key: req.group_key,
        notify: req.notify,
        metadata: req.metadata,
        content: req.content,
        idempotency_key: key,
    };
    let worker = app.clone();
    let (created, id) = app
        .db
        .write(
            move |tx| store::insert_external_event_as(tx, bid, input, &principal),
            move |s, saved| {
                let id = match saved {
                    Enqueued::Created(id) => id,
                    Enqueued::Existing(id) => return Ok((false, id)),
                };
                let ticket = crate::id::HistoryId::Inbox(id);
                s.item_saved(bid, ticket)?;
                if wake {
                    s.wake_waiters(bid);
                    if !s.closing
                        && !s.active.contains_key(&bid)
                        && s.presence.remote_owner(bid).is_none()
                        && branch(&s.conn, bid).is_ok_and(|b| b.status == BranchStatus::Idle)
                    {
                        if let Some(pending) = s.pending_wakes.get_mut(&bid) {
                            pending.again = true;
                        } else {
                            s.pending_wakes.insert(
                                bid,
                                store::PendingWake {
                                    ticket,
                                    again: false,
                                },
                            );
                            worker.wake(bid, ticket);
                        }
                    }
                }
                Ok((true, id))
            },
        )
        .await?;
    Ok(receipt(created, id))
}
