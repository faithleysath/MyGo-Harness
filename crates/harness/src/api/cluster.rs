use mygo_types::id::BranchId;
use std::collections::{BTreeMap, HashMap, HashSet};

use axum::{
    Router,
    extract::{Path, Request, State},
    http::{HeaderName, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{any, delete, get, patch, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use zeroize::Zeroizing;

use crate::api::http::{ApiResult, Json};
use crate::{Error, Result, daemon::App};
use futures_util::{StreamExt, TryStreamExt};
use mygo_mesh::SyncSummary;
use mygo_state::{
    cluster::gov::{Member, encode_identity_export},
    cluster::identity::{ClusterSnapshot, LocalNode, SelfGovernanceSummary},
    cluster::presence::PeerWorkload,
};

pub fn routes() -> Router<App> {
    Router::new()
        .route("/cluster", get(status))
        .route("/cluster/self", patch(patch_self))
        .route("/cluster/identity", get(get_identity))
        .route("/cluster/init", post(init_cluster))
        .route("/cluster/owner/export", post(export_owner))
        .route("/cluster/owner/import", post(import_owner))
        .route("/cluster/owner/password", post(change_password))
        .route("/cluster/owner/transfer", post(transfer_owner))
        .route("/cluster/workers", post(set_worker))
        .route("/cluster/workers/{node_id}", delete(remove_worker))
        .route("/cluster/tickets", post(create_ticket))
        .route("/cluster/grants", post(create_grant))
        .route("/cluster/join", post(join))
        .route("/cluster/leave", post(leave))
        .route("/cluster/resolve", post(resolve_conflict))
        .route("/cluster/nodes/{node_id}", delete(revoke_node))
        .route("/cluster/sync", post(sync_now))
}

fn no_store_json<T: Serialize>(status: StatusCode, body: T) -> Response {
    (status, [(header::CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

fn build_self_node_status(
    app: &App,
    local: LocalNode,
    hlc_drift_ms: i64,
    gov_summary: SelfGovernanceSummary,
) -> Value {
    json!({
        "node_id": local.node_id,
        "name": local.name,
        "description": local.description,
        "eager_seed": local.eager_seed,
        "missing_blobs": gov_summary.missing_blobs,
        "missing_bytes": gov_summary.missing_bytes,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "meta_seq": local.meta_seq,
        "p2p_port": app.cluster.net.bound_p2p_port(),
        "default_p2p_port": app.cluster.net.default_p2p_port(),
        "bound_addrs": app.cluster.net.bound_addrs(),
        "hlc_drift_ms": hlc_drift_ms,
        "revoked": gov_summary.revoked,
        "net": app.cluster.net.self_net_report(),
    })
}

async fn load_cluster_status(app: &App) -> Result<Value> {
    let online_set: HashSet<String> = app.cluster.net.online_peer_ids().into_iter().collect();
    let ClusterSnapshot {
        local,
        peers,
        members,
        owner_node_id,
        workers,
        self_gov_summary,
        hlc_drift_ms,
    } = app.db.cluster_snapshot().await?;

    let mode = if local.is_clustered() {
        "cluster"
    } else {
        "standalone"
    };
    let cluster_id = local.cluster_id.clone();
    let self_id = local.node_id.clone();
    let mut members_by_id: HashMap<String, Member> = members
        .into_iter()
        .map(|n| (n.node_id.clone(), n))
        .collect();
    type PeerSortKey = (bool, String, String);
    let mut peer_map: BTreeMap<String, (PeerSortKey, Value)> = BTreeMap::new();

    for p in peers {
        if p.node_id == self_id {
            continue;
        }
        let member = members_by_id.remove(&p.node_id);
        let online = online_set.contains(&p.node_id);
        let connection = online
            .then(|| app.cluster.net.peer_connection_info(&p.node_id))
            .flatten();
        let sync = app
            .cluster
            .sync
            .peer_sync_stats(&p.node_id)
            .unwrap_or_default();
        if member.is_none() {
            continue;
        }
        let can_proxy_api = !self_gov_summary.revoked && local.conflict_digest.is_none();
        let net = app.cluster.exec.presence().peer_net(&p.node_id);
        let workload = app.cluster.exec.presence().peer_workload(&p.node_id);
        let sort_key = (!online, p.name.clone(), p.node_id.clone());
        peer_map.insert(
            p.node_id.clone(),
            (
                sort_key,
                json!({
                    "node_id": p.node_id,
                    "name": p.name,
                    "description": p.description,
                    "os": p.os,
                    "arch": p.arch,
                    "meta_seq": p.meta_seq,
                    "last_seen_at": p.last_seen_at,
                    "online": online,
                    "can_proxy_api": can_proxy_api,
                    "net": net,
                    "connection": connection,
                    "workload": workload,
                    "sync": sync,
                }),
            ),
        );
    }

    // Show paired devices that have not connected yet.
    for nid in members_by_id.into_keys() {
        if nid == self_id {
            continue;
        }
        let name = if nid.len() > 12 {
            format!("{}…", &nid[..12])
        } else {
            nid.clone()
        };
        let sort_key = (true, name.clone(), nid.clone());
        peer_map.insert(
            nid.clone(),
            (
                sort_key,
                json!({
                    "node_id": nid,
                    "name": name,
                    "description": "",
                    "os": "",
                    "arch": "",
                    "meta_seq": 0,
                    "last_seen_at": 0,
                    "online": false,
                    "can_proxy_api":false,
                    "net": null,
                    "connection": null,
                    "workload": PeerWorkload::default(),
                    "sync": app.cluster.sync.peer_sync_stats(&nid).unwrap_or_default(),
                }),
            ),
        );
    }

    let mut peers_sorted: Vec<_> = peer_map.into_values().collect();
    peers_sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let peer_list: Vec<Value> = peers_sorted.into_iter().map(|(_, v)| v).collect();

    Ok(json!({
        "mode": mode,
        "cluster_id": cluster_id,
        "version": local.version,
        "owner_node_id": owner_node_id,
        "workers": workers,
        "owner_pubkey": local.owner_pubkey.map(|k|k.key()).transpose()?.map(|key|key.to_string()),
        "conflict_digest":local.conflict_digest.map(|d|d.iter().map(|b|format!("{b:02x}")).collect::<String>()),
        "active_ticket_count": app.cluster.net.active_ticket_count(local.version),
        "self": build_self_node_status(app, local, hlc_drift_ms, self_gov_summary),
        "peers": peer_list,
    }))
}

async fn status(State(app): State<App>) -> ApiResult<Json<Value>> {
    Ok(Json(load_cluster_status(&app).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchSelf {
    name: Option<String>,
    description: Option<String>,
    eager_seed: Option<bool>,
}

async fn patch_self(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<PatchSelf>,
) -> ApiResult<Json<Value>> {
    let eager_seed = body.eager_seed;
    let (local, hlc_drift_ms, gov_summary) = app
        .db
        .patch_local_node(body.name, body.description, eager_seed)
        .await?;
    if eager_seed.is_some() {
        app.cluster.sync.wake_eager_seed();
    }
    Ok(Json(build_self_node_status(
        &app,
        local,
        hlc_drift_ms,
        gov_summary,
    )))
}

async fn get_identity(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
) -> ApiResult<Json<Value>> {
    let local = app.db.public_node_identity().await?;
    let identity = encode_identity_export(&local)?;
    Ok(Json(json!({
        "node_id": local.node_id,
        "name": local.name,
        "identity": identity,
    })))
}

struct OwnerJson<T>(T);
impl<S: Send + Sync, T: serde::de::DeserializeOwned> axum::extract::FromRequest<S>
    for OwnerJson<T>
{
    type Rejection = crate::api::http::ApiError;
    async fn from_request(req: Request, _: &S) -> ApiResult<Self> {
        if !crate::api::http::is_json_content_type(req.headers()) {
            return Err(
                Error::new(StatusCode::UNSUPPORTED_MEDIA_TYPE, "expected JSON".into()).into(),
            );
        }
        let mut raw = Zeroizing::new(Vec::with_capacity(16384));
        let mut stream = req.into_body().into_data_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| Error::bad("invalid Owner request body"))?;
            if chunk.len() > 16384 - raw.len() {
                return Err(Error::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "Owner request too large".into(),
                )
                .into());
            }
            raw.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&raw)
            .map(Self)
            .map_err(|_| Error::bad("invalid Owner request").into())
    }
}

async fn init_cluster(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    OwnerJson(body): OwnerJson<OwnerBody>,
) -> ApiResult<Response> {
    let outcome = app.cluster.init_cluster(body.password).await?;
    Ok(no_store_json(StatusCode::CREATED, outcome))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTicketBody {
    #[serde(deserialize_with = "secret")]
    password: Zeroizing<String>,
    target_identity: String,
    ticket_ttl_secs: Option<i64>,
}

async fn create_ticket(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    OwnerJson(body): OwnerJson<CreateTicketBody>,
) -> ApiResult<Response> {
    let password = body.password;
    let outcome = app
        .cluster
        .create_enrollment_ticket(password, body.target_identity, body.ticket_ttl_secs)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, outcome))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateGrantBody {
    #[serde(deserialize_with = "secret")]
    password: Zeroizing<String>,
    target_identity: String,
}

async fn create_grant(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    OwnerJson(body): OwnerJson<CreateGrantBody>,
) -> ApiResult<Response> {
    let password = body.password;
    let outcome = app
        .cluster
        .create_offline_grant(password, body.target_identity)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, outcome))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinBody {
    token: String,
    #[serde(default)]
    force: bool,
    #[serde(default)]
    destroy_owner_key: bool,
}

async fn join(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<JoinBody>,
) -> ApiResult<Json<Value>> {
    let outcome = app
        .cluster
        .join_with_token(body.token, body.force, body.destroy_owner_key)
        .await?;
    Ok(Json(json!({
        "joined": true,
        "cluster_id": outcome.cluster_id,
        "peer": {
            "node_id": outcome.peer.node_id,
            "name": outcome.peer.name,
            "description": outcome.peer.description,
            "os": outcome.peer.os,
            "arch": outcome.peer.arch,
        },
        "renamed": outcome.renamed,
    })))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct LeaveBody {
    #[serde(default)]
    destroy_owner_key: bool,
}

async fn leave(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    body: Option<Json<LeaveBody>>,
) -> ApiResult<Json<Value>> {
    let _ = app
        .cluster
        .leave_cluster(body.is_some_and(|Json(b)| b.destroy_owner_key))
        .await?;
    Ok(Json(load_cluster_status(&app).await?))
}

async fn resolve_conflict(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    OwnerJson(body): OwnerJson<OwnerBody>,
) -> ApiResult<StatusCode> {
    app.cluster.resolve_conflict(body.password).await?;
    Ok(StatusCode::NO_CONTENT)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnerBody {
    #[serde(deserialize_with = "secret")]
    password: Zeroizing<String>,
}

fn secret<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Zeroizing<String>, D::Error> {
    String::deserialize(d).map(Zeroizing::new)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportBody {
    #[serde(deserialize_with = "secret")]
    password: Zeroizing<String>,
    vault: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PasswordBody {
    #[serde(deserialize_with = "secret")]
    password: Zeroizing<String>,
    #[serde(deserialize_with = "secret")]
    new_password: Zeroizing<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransferBody {
    #[serde(deserialize_with = "secret")]
    password: Zeroizing<String>,
    node_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerBody {
    #[serde(deserialize_with = "secret")]
    password: Zeroizing<String>,
    worker: mygo_trust::gov::Worker,
}
async fn export_owner(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    OwnerJson(body): OwnerJson<OwnerBody>,
) -> ApiResult<Response> {
    Ok(no_store_json(
        StatusCode::OK,
        json!({"vault":app.cluster.export_vault(body.password).await?}),
    ))
}
async fn import_owner(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    OwnerJson(body): OwnerJson<ImportBody>,
) -> ApiResult<StatusCode> {
    app.cluster.import_vault(body.password, body.vault).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn change_password(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    OwnerJson(body): OwnerJson<PasswordBody>,
) -> ApiResult<StatusCode> {
    app.cluster
        .change_password(body.password, body.new_password)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn transfer_owner(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    OwnerJson(body): OwnerJson<TransferBody>,
) -> ApiResult<StatusCode> {
    app.cluster
        .transfer_owner(body.password, body.node_id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn set_worker(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    OwnerJson(body): OwnerJson<WorkerBody>,
) -> ApiResult<StatusCode> {
    app.cluster.set_worker(body.password, body.worker).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn remove_worker(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Path(id): Path<String>,
    OwnerJson(body): OwnerJson<OwnerBody>,
) -> ApiResult<StatusCode> {
    app.cluster.remove_worker(body.password, id).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn revoke_node(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Path(node_id): Path<String>,
    OwnerJson(body): OwnerJson<OwnerBody>,
) -> ApiResult<StatusCode> {
    let password = body.password;
    app.cluster.revoke_node(password, node_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct SyncBody {
    branch_id: Option<BranchId>,
}

async fn sync_now(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    body: Option<Json<SyncBody>>,
) -> ApiResult<Json<SyncSummary>> {
    let bid = body.and_then(|b| b.0.branch_id);
    let summary = app.cluster.sync.sync_now(bid).await?;
    Ok(Json(summary))
}

/// Single-hop remote node HTTP/SSE reverse proxy.
/// Mounted ONLY on the outer authenticated router (never on `internal_router`),
/// structurally preventing A -> B -> C multi-hop chaining.
pub fn proxy_routes(app: App) -> Router {
    Router::new()
        .route("/nodes/{node_id}/api/{*rest}", any(proxy_node_api))
        .with_state(app)
}

fn is_hop_or_sensitive_req_header(name: &str) -> bool {
    matches!(
        name,
        "authorization"
            | "cookie"
            | "host"
            | "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
            | "origin"
            | "referer"
    ) || name.starts_with("x-forwarded-")
}

fn is_hop_or_unsafe_resp_header(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "set-cookie"
            | "content-length"
    )
}

async fn proxy_node_api(
    State(app): State<App>,
    Path((node_id, rest)): Path<(String, String)>,
    request: Request,
) -> ApiResult<Response> {
    if !mygo_trust::crypto::is_valid_node_id(&node_id) {
        return Err(Error::bad("invalid node_id").into());
    }
    let clean_rest = rest.trim_start_matches('/');
    if clean_rest.is_empty()
        || clean_rest
            .bytes()
            .any(|b| b.is_ascii_control() || b == b' ')
        || clean_rest.split('/').any(|seg| seg == "..")
    {
        return Err(Error::bad("invalid proxied API path").into());
    }

    let root = clean_rest.split('/').next().unwrap_or_default();
    if clean_rest.contains(['?', '#', '%', '\\'])
        || (root == "cluster" && clean_rest != "cluster")
        || matches!(root, "settings" | "system")
            && !matches!(
                clean_rest,
                "system/info" | "system/changelog" | "system/updates"
            )
    {
        return Err(Error::forbidden("local administration only").into());
    }
    let query = request.uri().query();
    let target_path = match query {
        Some(q) if !q.is_empty() => format!("/{clean_rest}?{q}"),
        _ => format!("/{clean_rest}"),
    };

    let peer = app.db.authorized_api_peer(node_id).await?;

    let (parts, body) = request.into_parts();
    let mut forwarded_headers = Map::new();
    for (name, val) in &parts.headers {
        let lower = name.as_str().to_ascii_lowercase();
        if is_hop_or_sensitive_req_header(&lower) {
            continue;
        }
        if let Ok(text) = val.to_str() {
            forwarded_headers.insert(lower, Value::String(text.to_owned()));
        }
    }

    let proxied = app
        .cluster
        .net
        .proxy_remote_http(
            &peer,
            parts.method.as_str(),
            &target_path,
            forwarded_headers,
            body.into_data_stream()
                .map_err(std::io::Error::other)
                .boxed(),
        )
        .await
        .map_err(|err| {
            let status = match err.code() {
                Some("EACCES") => StatusCode::FORBIDDEN,
                Some("ENODEUNREACH") => StatusCode::SERVICE_UNAVAILABLE,
                Some("EINVAL") => StatusCode::BAD_REQUEST,
                Some("ETIMEDOUT") => StatusCode::GATEWAY_TIMEOUT,
                _ => StatusCode::BAD_GATEWAY,
            };
            Error::new(status, err.message().to_owned())
        })?;

    // Never allow a remote node to forge HTTP 401 and wipe the host browser session.
    let status = if proxied.status == StatusCode::UNAUTHORIZED.as_u16() {
        StatusCode::BAD_GATEWAY
    } else {
        StatusCode::from_u16(proxied.status).unwrap_or(StatusCode::BAD_GATEWAY)
    };
    let mut builder = Response::builder().status(status);
    for (k, v) in proxied.headers {
        let lower = k.to_ascii_lowercase();
        if is_hop_or_unsafe_resp_header(&lower) {
            continue;
        }
        let Ok(hname) = HeaderName::from_bytes(lower.as_bytes()) else {
            continue;
        };
        match v {
            Value::String(s) => {
                if let Ok(hv) = HeaderValue::from_str(&s) {
                    builder = builder.header(hname, hv);
                }
            }
            Value::Array(arr) => {
                for item in arr {
                    if let Some(s) = item.as_str()
                        && let Ok(hv) = HeaderValue::from_str(s)
                    {
                        builder = builder.header(hname.clone(), hv);
                    }
                }
            }
            _ => {}
        }
    }
    builder
        .body(
            proxied
                .body
                .map(axum::body::Body::from_stream)
                .unwrap_or_default(),
        )
        .map_err(|e| Error::internal(format!("build proxy response: {e}")))
        .map_err(Into::into)
}
