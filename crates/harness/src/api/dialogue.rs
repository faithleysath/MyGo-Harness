pub(crate) mod diagnostics;
pub(crate) mod events;
mod history;
mod inbox;

use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use mygo_types::id::{BranchId, EntryId, InboxId, MessageId};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};

use crate::api::http::{ApiResult, Json};
use crate::api::principal::MediaPrincipal;
use crate::{Error, Result, daemon::App};
use mygo_mesh::WriterTarget;
use mygo_state::{
    graph,
    store::{self, TurnInput, TurnReceipt},
};

pub(crate) fn routes() -> Router<App> {
    Router::new()
        .route("/branches/{bid}/merge", post(merge_route))
        .route("/branches/{bid}/subscriptions", put(subscription_route))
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

async fn require_local_writer(app: &App, bid: BranchId) -> Result<()> {
    if app.cluster.exec.presence().known_peer_count() > 0
        && matches!(
            app.cluster.exec.resolve_branch_writer(bid, true).await?,
            WriterTarget::Remote(_)
        )
    {
        return Err(Error::conflict("branch is running on another node"));
    }
    Ok(())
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
    Json(req): Json<AppendMessage>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let bid = req.branch_id;
    let input = store::AppendInput::new(req.kind, req.payload, req.entry_ids)?;
    require_local_writer(&app, bid).await?;
    let id = app
        .db
        .append_message(bid, req.parent_id, input, author)
        .await?;
    Ok((StatusCode::CREATED, Json(json!({"message_id":id}))))
}

async fn get_message(State(app): State<App>, Path(mid): Path<MessageId>) -> ApiResult<Response> {
    let body = app.db.message_json(mid).await?;
    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueueRequest {
    content: Value,
    #[serde(default)]
    entry_ids: Vec<EntryId>,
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
) -> ApiResult<(StatusCode, Json<Value>)> {
    let key = idempotency_key(&headers)?;
    let (created, id) = if app.cluster.exec.presence().known_peer_count() > 0
        && let WriterTarget::Remote(peer) =
            app.cluster.exec.resolve_branch_writer(bid, false).await?
    {
        if principal != mygo_state::store::principal::LOCAL_PRINCIPAL {
            return Err(Error::forbidden(
                "delegated input cannot be forwarded to another execution node",
            )
            .into());
        }
        app.cluster
            .exec
            .enqueue_remote(&peer, bid, req.content, req.entry_ids, key)
            .await?
    } else {
        app.db
            .enqueue_user_local(bid, req.content, req.entry_ids, key, principal)
            .await?
    };
    Ok(receipt(created, id))
}

async fn create_turn(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    MediaPrincipal(principal): MediaPrincipal,
    headers: HeaderMap,
    Json(req): Json<TurnRequest>,
) -> ApiResult<(StatusCode, Json<TurnReceipt>)> {
    if req.auto_run {
        store::delegation::current()?.require_exec()?;
    }
    let key = idempotency_key(&headers)?;
    require_local_writer(&app, bid).await?;
    let input = TurnInput {
        content: req.content,
        entry_ids: req.entry_ids,
        parent_id: req.parent_id,
        auto_run: req.auto_run,
        node: req.node.clone(),
    };
    let (created, mut receipt) = app
        .db
        .create_turn(bid, input, key, principal.clone())
        .await?;
    if req.auto_run && receipt.message_id.is_none() {
        receipt.branch = app.engine.start(bid, req.node, principal).await?;
        receipt.message_id = app.db.consumed_message(receipt.inbox_id).await?;
    }
    Ok((
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(receipt),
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
) -> ApiResult<(StatusCode, Json<Value>)> {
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
    let (created, id) = app
        .db
        .post_external_event(
            bid,
            input,
            principal,
            wake.then(|| app.engine.wake_dispatch()),
        )
        .await?;
    Ok(receipt(created, id))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MergeRequest {
    source_branch_id: Option<BranchId>,
    source_head: MessageId,
    target_head: Option<MessageId>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Subscription {
    target_kind: String,
    target_id: String,
    muted: bool,
}

async fn merge_route(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Json(req): Json<MergeRequest>,
) -> ApiResult<Json<graph::Change>> {
    if let WriterTarget::Remote(peer) = app.cluster.exec.resolve_branch_writer(bid, true).await? {
        return Err(Error::conflict(format!("branch is running on {peer}")).into());
    }
    Ok(Json(
        app.db
            .merge_history(bid, req.target_head, req.source_head, req.source_branch_id)
            .await?,
    ))
}

async fn subscription_route(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Json(req): Json<Subscription>,
) -> ApiResult<StatusCode> {
    app.db
        .set_branch_subscription(bid, req.target_kind, req.target_id, req.muted)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
