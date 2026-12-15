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
use mygo_trust::acl::{AclPreset, LocalCapCeiling, NodeAcl, effective_remote_capabilities};

pub fn routes() -> Router<App> {
    Router::new()
        .route("/cluster", get(status))
        .route("/cluster/self", patch(patch_self))
        .route("/cluster/identity", get(get_identity))
        .route("/cluster/init", post(init_cluster))
        .route("/cluster/tickets", post(create_ticket))
        .route("/cluster/grants", post(create_grant))
        .route("/cluster/join", post(join))
        .route("/cluster/leave", post(leave))
        .route("/cluster/nodes/{node_id}/acl", patch(update_node_acl))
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
    let mut public_addrs = app.cluster.net.public_addrs();
    if public_addrs.is_empty() && !local.last_public_addrs.is_empty() {
        public_addrs = local
            .last_public_addrs
            .iter()
            .map(ToString::to_string)
            .collect();
    }
    json!({
        "node_id": local.node_id,
        "iroh_endpoint_id": local.node_id,
        "name": local.name,
        "description": local.description,
        "domain": local.domain,
        "eager_seed": local.eager_seed,
        "missing_blobs": gov_summary.missing_blobs,
        "missing_bytes": gov_summary.missing_bytes,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "meta_seq": local.meta_seq,
        "addrs": app.cluster.net.endpoint_addrs(),
        "p2p_port": app.cluster.net.bound_p2p_port(),
        "default_p2p_port": app.cluster.net.default_p2p_port(),
        "bound_addrs": app.cluster.net.bound_addrs(),
        "public_addrs": public_addrs,
        "local_only": app.cluster.net.is_local_only(),
        "hlc_drift_ms": hlc_drift_ms,
        "preset": gov_summary.preset,
        "acl": gov_summary.acl,
        "expires_at": gov_summary.expires_at,
        "revoked": gov_summary.revoked,
        "cap_ceiling": app.cluster.local.ceiling,
        "net": app.cluster.net.self_net_report(),
        "iroh_metrics": app.cluster.net.iroh_metrics(),
    })
}

async fn load_cluster_status(app: &App) -> Result<Value> {
    let online_set: HashSet<String> = app.cluster.net.online_peer_ids().into_iter().collect();
    let ClusterSnapshot {
        local,
        peers,
        members,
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
    let now_ms = mygo_base::utc::now_ms();
    let mut members_by_id: HashMap<String, Member> = members
        .into_iter()
        .map(|n| (n.node_id.clone(), n))
        .collect();
    type PeerSortKey = (bool, String, String);
    let mut peer_map: BTreeMap<String, (PeerSortKey, Value)> = BTreeMap::new();

    let can_proxy_peer = |nid: &str, acl: &NodeAcl, expired: bool| {
        !expired
            && !self_gov_summary.revoked
            && effective_remote_capabilities(
                &self_gov_summary.acl,
                acl,
                &self_id,
                nid,
                &LocalCapCeiling::default(),
            )
            .mygo_api
    };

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
        let Some(Member {
            preset,
            acl,
            expires_at,
            ..
        }) = member
        else {
            continue;
        };
        let expired = expires_at.is_some_and(|exp| now_ms >= exp);
        let can_proxy_api = can_proxy_peer(&p.node_id, &acl, expired);
        let net = app.cluster.exec.presence().peer_net(&p.node_id);
        let workload = app.cluster.exec.presence().peer_workload(&p.node_id);
        let sort_key = (!online, p.name.clone(), p.node_id.clone());
        peer_map.insert(
            p.node_id.clone(),
            (
                sort_key,
                json!({
                    "node_id": p.node_id,
                    "iroh_endpoint_id": p.node_id,
                    "name": p.name,
                    "description": p.description,
                    "domain": p.domain,
                    "os": p.os,
                    "arch": p.arch,
                    "meta_seq": p.meta_seq,
                    "addrs": p.addrs,
                    "last_seen_at": p.last_seen_at,
                    "online": online,
                    "preset": preset,
                    "acl": acl,
                    "expires_at": expires_at,
                    "revoked": false,
                    "expired": expired,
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
    for (nid, g) in members_by_id {
        if nid == self_id {
            continue;
        }
        let expired = g.expires_at.is_some_and(|exp| now_ms >= exp);
        let can_proxy_api = can_proxy_peer(&nid, &g.acl, expired);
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
                    "iroh_endpoint_id": nid,
                    "name": name,
                    "description": "",
                    "domain": "",
                    "os": "",
                    "arch": "",
                    "meta_seq": 0,
                    "addrs": [],
                    "last_seen_at": 0,
                    "online": false,
                    "preset": g.preset,
                    "acl": g.acl,
                    "expires_at": g.expires_at,
                    "revoked": false,
                    "expired": expired,
                    "can_proxy_api": can_proxy_api,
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
    domain: Option<String>,
    eager_seed: Option<bool>,
}

async fn patch_self(State(app): State<App>, Json(body): Json<PatchSelf>) -> ApiResult<Json<Value>> {
    let eager_seed = body.eager_seed;
    let (local, hlc_drift_ms, gov_summary) = app
        .db
        .patch_local_node(body.name, body.description, body.domain, eager_seed)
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

async fn get_identity(State(app): State<App>) -> ApiResult<Json<Value>> {
    let local = app.db.public_node_identity().await?;
    let identity = encode_identity_export(&local)?;
    Ok(Json(json!({
        "node_id": local.node_id,
        "iroh_endpoint_id": local.node_id,
        "name": local.name,
        "identity": identity,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InitClusterBody {
    #[serde(default = "init_import_default")]
    import_existing: bool,
}

fn init_import_default() -> bool {
    true
}

async fn init_cluster(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<InitClusterBody>,
) -> ApiResult<Response> {
    let outcome = app.cluster.init_cluster(body.import_existing).await?;
    Ok(no_store_json(StatusCode::CREATED, outcome))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTicketBody {
    owner_key: String,
    target_identity: String,
    #[serde(default = "default_ticket_preset")]
    preset: AclPreset,
    acl: Option<NodeAcl>,
    node_expires_in_secs: Option<i64>,
    ticket_ttl_secs: Option<i64>,
}

fn default_ticket_preset() -> AclPreset {
    AclPreset::Worker
}

async fn create_ticket(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<CreateTicketBody>,
) -> ApiResult<Response> {
    let owner_key = Zeroizing::new(body.owner_key);
    let outcome = app
        .cluster
        .create_enrollment_ticket(
            owner_key,
            body.target_identity,
            body.preset,
            body.acl,
            body.node_expires_in_secs,
            body.ticket_ttl_secs,
        )
        .await?;
    Ok(no_store_json(StatusCode::CREATED, outcome))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateGrantBody {
    owner_key: String,
    target_identity: String,
    #[serde(default = "default_ticket_preset")]
    preset: AclPreset,
    acl: Option<NodeAcl>,
    node_expires_in_secs: Option<i64>,
}

async fn create_grant(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<CreateGrantBody>,
) -> ApiResult<Response> {
    let owner_key = Zeroizing::new(body.owner_key);
    let outcome = app
        .cluster
        .create_offline_grant(
            owner_key,
            body.target_identity,
            body.preset,
            body.acl,
            body.node_expires_in_secs,
        )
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
    import_existing: bool,
}

async fn join(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<JoinBody>,
) -> ApiResult<Json<Value>> {
    let outcome = app
        .cluster
        .join_with_token(body.token, body.force, body.import_existing)
        .await?;
    Ok(Json(json!({
        "joined": true,
        "cluster_id": outcome.cluster_id,
        "preset": outcome.preset,
        "acl": outcome.acl,
        "expires_at": outcome.expires_at,
        "peer": {
            "node_id": outcome.peer.node_id,
            "iroh_endpoint_id": outcome.peer.node_id,
            "name": outcome.peer.name,
            "description": outcome.peer.description,
            "os": outcome.peer.os,
            "arch": outcome.peer.arch,
        },
        "renamed": outcome.renamed,
    })))
}

async fn leave(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
) -> ApiResult<Json<Value>> {
    let _ = app.cluster.leave_cluster().await?;
    Ok(Json(load_cluster_status(&app).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateNodeAclBody {
    owner_key: String,
    preset: AclPreset,
    acl: Option<NodeAcl>,
    expires_at: Option<i64>,
    expires_in_secs: Option<i64>,
}

fn resolve_expires_at(
    expires_in_secs: Option<i64>,
    expires_at: Option<i64>,
) -> Result<Option<i64>> {
    match expires_in_secs {
        Some(secs) if secs <= 0 => Err(Error::bad("expires_in_secs must be positive")),
        Some(secs) => secs
            .checked_mul(1000)
            .and_then(|v| mygo_base::utc::now_ms().checked_add(v))
            .map(Some)
            .ok_or_else(|| Error::bad("invalid expiry")),
        None => Ok(expires_at),
    }
}

async fn update_node_acl(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Path(node_id): Path<String>,
    Json(body): Json<UpdateNodeAclBody>,
) -> ApiResult<Json<Value>> {
    let owner_key = Zeroizing::new(body.owner_key);
    let expires_at = resolve_expires_at(body.expires_in_secs, body.expires_at)?;
    app.cluster
        .update_node_acl(owner_key, node_id, body.preset, body.acl, expires_at)
        .await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeNodeBody {
    owner_key: String,
}

async fn revoke_node(
    _: crate::api::access::DirectAdmin,
    State(app): State<App>,
    Path(node_id): Path<String>,
    Json(body): Json<RevokeNodeBody>,
) -> ApiResult<StatusCode> {
    let owner_key = Zeroizing::new(body.owner_key);
    app.cluster.revoke_node(owner_key, node_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct SyncBody {
    branch_id: Option<BranchId>,
}

async fn sync_now(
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
