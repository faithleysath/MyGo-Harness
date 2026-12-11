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

use crate::{
    App, Error, Json, Result,
    cluster::{
        exec::PeerWorkload,
        gov::{
            self, AclPreset, GovAdminRecord, GovNodeRecord, LocalCapCeiling, NodeAcl,
            NodeIdentityExport, RootNodeOverride, encode_identity_export,
        },
        identity::{
            LocalNode, current_arch, current_os, encode_endpoint_addrs, list_peers,
            load_local_node, update_self_meta,
        },
        sync::{SyncEngine, SyncSummary},
    },
    id::BranchId,
};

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
        .route("/cluster/admin/prepare", post(prepare_admin))
        .route("/cluster/root/grant-admin", post(root_grant_admin))
        .route("/cluster/root/revoke-admin", post(root_revoke_admin))
        .route("/cluster/root/override-node", post(root_override_node))
        .route("/cluster/sync", post(sync_now))
}

fn no_store_json<T: Serialize>(status: StatusCode, body: T) -> Response {
    (status, [(header::CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

struct SelfGovernanceSummary {
    preset: AclPreset,
    acl: NodeAcl,
    expires_at: Option<i64>,
    revoked: bool,
    has_admin_vault: bool,
    local_admin_key_id: Option<String>,
    is_active_admin: bool,
    missing_blobs: i64,
    missing_bytes: i64,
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
        "iroh_endpoint_id": local.iroh_endpoint_id,
        "name": local.name,
        "description": local.description,
        "domain": local.domain,
        "eager_seed": local.eager_seed,
        "missing_blobs": gov_summary.missing_blobs,
        "missing_bytes": gov_summary.missing_bytes,
        "os": current_os(),
        "arch": current_arch(),
        "meta_seq": local.meta_seq,
        "addrs": encode_endpoint_addrs(&app.cluster.net.endpoint_addr()),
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
        "has_admin_vault": gov_summary.has_admin_vault,
        "local_admin_key_id": gov_summary.local_admin_key_id,
        "is_active_admin": gov_summary.is_active_admin,
        "cap_ceiling": app.cluster.net.local_cap_ceiling(),
        "net": app.cluster.net.self_net_report(),
        "iroh_metrics": app.cluster.net.iroh_metrics(),
    })
}

fn load_self_gov_summary(
    conn: &rusqlite::Connection,
    local: &LocalNode,
    ceiling: &LocalCapCeiling,
    admins: &[GovAdminRecord],
    self_gov: Option<&GovNodeRecord>,
) -> Result<SelfGovernanceSummary> {
    let now_ms = crate::utc::now_ms();
    let vault = if local.is_clustered() {
        gov::load_local_admin_vault(conn, &local.cluster_id)?
    } else {
        None
    };
    let local_admin_key_id = vault.as_ref().map(|v| v.admin_key_id.clone());
    let is_active_admin = local_admin_key_id.as_deref().is_some_and(|aid| {
        admins.iter().any(|a| {
            a.admin_key_id == aid && !a.revoked && a.expires_at.is_none_or(|exp| now_ms < exp)
        })
    });
    let (preset, acl, expires_at, revoked) = if local.is_clustered() {
        let (preset, expires_at, revoked) = self_gov
            .map(|n| (n.preset, n.expires_at, n.revoked))
            .unwrap_or((AclPreset::Custom, None, false));
        (
            preset,
            gov::self_effective_acl(conn, ceiling)?,
            expires_at,
            revoked,
        )
    } else {
        let preset = if ceiling.worker_mode {
            AclPreset::Worker
        } else {
            AclPreset::Admin
        };
        (
            preset,
            ceiling.apply_to_self_acl(&NodeAcl::full_member()),
            None,
            false,
        )
    };
    let visible = crate::delegation::current()?
        .data_scopes
        .intersect(&acl.data);
    let (missing_blobs, missing_bytes) = SyncEngine::missing_blob_counts(conn, &visible)?;
    Ok(SelfGovernanceSummary {
        preset,
        acl,
        expires_at,
        revoked,
        has_admin_vault: vault.is_some(),
        local_admin_key_id,
        is_active_admin,
        missing_blobs,
        missing_bytes,
    })
}

async fn load_cluster_status(app: &App) -> Result<Value> {
    let online_set: HashSet<String> = app.cluster.net.online_peer_ids().into_iter().collect();
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let (local, gov_rev, peers, gov_nodes, admins, self_gov_summary, hlc_drift_ms) = app
        .db
        .call(move |s| {
            let local = load_local_node(&s.conn)?;
            let gov_rev: i64 =
                s.conn
                    .query_row("SELECT gov_rev FROM local_node WHERE id=1", [], |r| {
                        r.get(0)
                    })?;
            let peers = list_peers(&s.conn)?;
            let gov_nodes = gov::list_gov_nodes(&s.conn)?;
            let admins = gov::list_gov_admins(&s.conn)?;
            let self_gov = gov_nodes.iter().find(|n| n.node_id == local.node_id);
            let self_gov_summary =
                load_self_gov_summary(&s.conn, &local, &ceiling, &admins, self_gov)?;
            let drift = s.hlc_drift_ms();
            Ok((
                local,
                gov_rev,
                peers,
                gov_nodes,
                admins,
                self_gov_summary,
                drift,
            ))
        })
        .await?;

    let mode = if local.is_clustered() {
        "cluster"
    } else {
        "standalone"
    };
    let cluster_id = local.cluster_id.clone();
    let self_id = local.node_id.clone();
    let now_ms = crate::utc::now_ms();
    let active_admin_nodes: HashSet<&str> = admins
        .iter()
        .filter(|a| !a.revoked && a.expires_at.is_none_or(|exp| now_ms < exp))
        .map(|a| a.bound_node_id.as_str())
        .collect();

    let mut gov_by_id: HashMap<String, GovNodeRecord> = gov_nodes
        .into_iter()
        .map(|n| (n.node_id.clone(), n))
        .collect();
    type PeerSortKey = (bool, bool, String, String);
    let mut peer_map: BTreeMap<String, (PeerSortKey, Value)> = BTreeMap::new();

    let can_proxy_peer = |nid: &str, acl: &NodeAcl, revoked: bool, expired: bool| {
        !revoked
            && !expired
            && !self_gov_summary.revoked
            && gov::effective_remote_capabilities(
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
        let gov_rec = gov_by_id.remove(&p.node_id);
        let online = online_set.contains(&p.node_id);
        let connection = online
            .then(|| app.cluster.net.peer_connection_info(&p.node_id))
            .flatten();
        let sync = app
            .cluster
            .sync
            .peer_sync_stats(&p.node_id)
            .unwrap_or_default();
        let (iroh_endpoint_id, preset, acl, expires_at, revoked) = match gov_rec {
            Some(g) => (
                if p.iroh_endpoint_id.is_empty() {
                    g.iroh_endpoint_id
                } else {
                    p.iroh_endpoint_id
                },
                g.preset,
                g.acl,
                g.expires_at,
                g.revoked,
            ),
            None => (
                p.iroh_endpoint_id,
                AclPreset::Custom,
                NodeAcl::worker(),
                None,
                false,
            ),
        };
        let expired = expires_at.is_some_and(|exp| now_ms >= exp);
        let is_admin = active_admin_nodes.contains(p.node_id.as_str());
        let can_proxy_api = can_proxy_peer(&p.node_id, &acl, revoked, expired);
        let net = app.exec.presence().peer_net(&p.node_id);
        let workload = app.exec.presence().peer_workload(&p.node_id);
        let sort_key = (revoked, !online, p.name.clone(), p.node_id.clone());
        peer_map.insert(
            p.node_id.clone(),
            (
                sort_key,
                json!({
                    "node_id": p.node_id,
                    "iroh_endpoint_id": iroh_endpoint_id,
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
                    "revoked": revoked,
                    "expired": expired,
                    "is_admin": is_admin,
                    "can_proxy_api": can_proxy_api,
                    "net": net,
                    "connection": connection,
                    "workload": workload,
                    "sync": sync,
                }),
            ),
        );
    }

    // Include governance-known nodes not yet in cluster_peers (e.g. pending offline grants or revoked history).
    for (nid, g) in gov_by_id {
        if nid == self_id {
            continue;
        }
        let expired = g.expires_at.is_some_and(|exp| now_ms >= exp);
        let is_admin = active_admin_nodes.contains(nid.as_str());
        let can_proxy_api = can_proxy_peer(&nid, &g.acl, g.revoked, expired);
        let name = if nid.len() > 12 {
            format!("{}…", &nid[..12])
        } else {
            nid.clone()
        };
        let sort_key = (g.revoked, true, name.clone(), nid.clone());
        peer_map.insert(
            nid.clone(),
            (
                sort_key,
                json!({
                    "node_id": nid,
                    "iroh_endpoint_id": g.iroh_endpoint_id,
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
                    "revoked": g.revoked,
                    "expired": expired,
                    "is_admin": is_admin,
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
        "gov_rev": gov_rev,
        "active_ticket_count": app.cluster.net.active_ticket_count(),
        "self": build_self_node_status(app, local, hlc_drift_ms, self_gov_summary),
        "peers": peer_list,
        "admins": admins,
    }))
}

async fn status(State(app): State<App>) -> Result<Json<Value>> {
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

async fn patch_self(State(app): State<App>, Json(body): Json<PatchSelf>) -> Result<Json<Value>> {
    let public_meta = body.name.is_some() || body.description.is_some() || body.domain.is_some();
    let eager_seed = body.eager_seed;
    if !public_meta && eager_seed.is_none() {
        return Err(Error::bad(
            "expected name, description, domain, or eager_seed",
        ));
    }
    if eager_seed.is_some() {
        crate::delegation::current()?.require_local_admin()?;
    }
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let (local, hlc_drift_ms, gov_summary) = app
        .db
        .write(
            move |tx| {
                if let Some(enabled) = eager_seed {
                    tx.execute("UPDATE local_node SET eager_seed=?1 WHERE id=1", [enabled])?;
                }
                if public_meta {
                    update_self_meta(tx, body.name, body.description, body.domain)
                } else {
                    load_local_node(tx)
                }
            },
            move |s, updated| {
                if public_meta {
                    s.presence.set_local_node_name(updated.name.clone());
                    s.sync_tx.notify_self_meta();
                }
                let admins = gov::list_gov_admins(&s.conn)?;
                let self_gov = gov::load_gov_node(&s.conn, &updated.node_id)?;
                let summary =
                    load_self_gov_summary(&s.conn, &updated, &ceiling, &admins, self_gov.as_ref())?;
                Ok((updated, s.hlc_drift_ms(), summary))
            },
        )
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

async fn get_identity(State(app): State<App>) -> Result<Json<Value>> {
    let local = app.db.call(|s| load_local_node(&s.conn)).await?;
    let export = NodeIdentityExport {
        node_id: local.node_id.clone(),
        node_pq_pubkey: local.node_pq_pubkey,
        iroh_endpoint_id: local.iroh_endpoint_id.clone(),
        name: local.name.clone(),
    };
    let identity = encode_identity_export(&export)?;
    Ok(Json(json!({
        "node_id": local.node_id,
        "iroh_endpoint_id": local.iroh_endpoint_id,
        "name": local.name,
        "identity": identity,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InitClusterBody {
    admin_passphrase: String,
    #[serde(default = "init_import_default")]
    import_existing: bool,
    label: Option<String>,
}

fn init_import_default() -> bool {
    true
}

async fn init_cluster(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<InitClusterBody>,
) -> Result<Response> {
    let passphrase = Zeroizing::new(body.admin_passphrase);
    let outcome = app
        .cluster
        .init_cluster(passphrase, body.label, body.import_existing)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, outcome))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTicketBody {
    admin_passphrase: String,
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
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<CreateTicketBody>,
) -> Result<Response> {
    let passphrase = Zeroizing::new(body.admin_passphrase);
    let outcome = app
        .cluster
        .create_enrollment_ticket(
            passphrase,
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
    admin_passphrase: String,
    target_identity: String,
    #[serde(default = "default_ticket_preset")]
    preset: AclPreset,
    acl: Option<NodeAcl>,
    node_expires_in_secs: Option<i64>,
}

async fn create_grant(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<CreateGrantBody>,
) -> Result<Response> {
    let passphrase = Zeroizing::new(body.admin_passphrase);
    let outcome = app
        .cluster
        .create_offline_grant(
            passphrase,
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
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<JoinBody>,
) -> Result<Json<Value>> {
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
            "iroh_endpoint_id": outcome.peer.iroh_endpoint_id,
            "name": outcome.peer.name,
            "description": outcome.peer.description,
            "os": outcome.peer.os,
            "arch": outcome.peer.arch,
        },
        "renamed": outcome.renamed,
    })))
}

async fn leave(_: crate::delegation::DirectAdmin, State(app): State<App>) -> Result<Json<Value>> {
    let _ = app.cluster.leave_cluster().await?;
    Ok(Json(load_cluster_status(&app).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateNodeAclBody {
    admin_passphrase: String,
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
        Some(secs) => Ok(Some(crate::utc::now_ms() + secs * 1000)),
        None => Ok(expires_at),
    }
}

async fn update_node_acl(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Path(node_id): Path<String>,
    Json(body): Json<UpdateNodeAclBody>,
) -> Result<Json<Value>> {
    let passphrase = Zeroizing::new(body.admin_passphrase);
    let expires_at = resolve_expires_at(body.expires_in_secs, body.expires_at)?;
    app.cluster
        .update_node_acl(passphrase, node_id, body.preset, body.acl, expires_at)
        .await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeNodeBody {
    admin_passphrase: String,
    #[serde(default)]
    reason: String,
}

async fn revoke_node(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Path(node_id): Path<String>,
    Json(body): Json<RevokeNodeBody>,
) -> Result<StatusCode> {
    let passphrase = Zeroizing::new(body.admin_passphrase);
    app.cluster
        .revoke_node(passphrase, node_id, body.reason)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrepareAdminBody {
    #[serde(default)]
    force: bool,
    admin_passphrase: String,
    cluster_id: Option<String>,
    label: Option<String>,
}

async fn prepare_admin(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<PrepareAdminBody>,
) -> Result<Response> {
    let passphrase = Zeroizing::new(body.admin_passphrase);
    let outcome = app
        .cluster
        .prepare_admin_vault(passphrase, body.cluster_id, body.label, body.force)
        .await?;
    Ok(no_store_json(StatusCode::CREATED, outcome))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RootGrantAdminBody {
    mnemonic: String,
    admin_request: String,
    expires_in_secs: Option<i64>,
}

async fn root_grant_admin(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<RootGrantAdminBody>,
) -> Result<Json<Value>> {
    let mnemonic = Zeroizing::new(body.mnemonic);
    let outcome = app
        .cluster
        .root_grant_admin(mnemonic, body.admin_request, body.expires_in_secs)
        .await?;
    Ok(Json(json!(outcome)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RootRevokeAdminBody {
    mnemonic: String,
    admin_key_id: String,
    valid_through_seq: Option<u64>,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    also_revoke_node: bool,
}

async fn root_revoke_admin(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<RootRevokeAdminBody>,
) -> Result<Json<Value>> {
    let mnemonic = Zeroizing::new(body.mnemonic);
    app.cluster
        .root_revoke_admin(
            mnemonic,
            body.admin_key_id,
            body.valid_through_seq,
            body.reason,
            body.also_revoke_node,
        )
        .await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RootOverrideAction {
    SetAcl,
    Revoke,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RootOverrideNodeBody {
    mnemonic: String,
    node_id: String,
    action: RootOverrideAction,
    preset: Option<AclPreset>,
    acl: Option<NodeAcl>,
    expires_at: Option<i64>,
    expires_in_secs: Option<i64>,
    #[serde(default)]
    reason: String,
}

async fn root_override_node(
    _: crate::delegation::DirectAdmin,
    State(app): State<App>,
    Json(body): Json<RootOverrideNodeBody>,
) -> Result<Json<Value>> {
    let mnemonic = Zeroizing::new(body.mnemonic);
    let state = match body.action {
        RootOverrideAction::SetAcl => {
            let preset = body
                .preset
                .ok_or_else(|| Error::bad("preset is required when action is set_acl"))?;
            let acl = body.acl.unwrap_or_else(|| preset.default_acl());
            let expires_at = resolve_expires_at(body.expires_in_secs, body.expires_at)?;
            RootNodeOverride::SetAcl {
                preset,
                acl,
                expires_at,
            }
        }
        RootOverrideAction::Revoke => RootNodeOverride::Revoke {
            reason: body.reason,
        },
    };
    app.cluster
        .root_override_node(mnemonic, body.node_id, state)
        .await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct SyncBody {
    branch_id: Option<BranchId>,
}

async fn sync_now(
    State(app): State<App>,
    body: Option<Json<SyncBody>>,
) -> Result<Json<SyncSummary>> {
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
) -> Result<Response> {
    if !super::is_valid_node_id(&node_id) {
        return Err(Error::bad("invalid node_id"));
    }
    let clean_rest = rest.trim_start_matches('/');
    if clean_rest.is_empty()
        || clean_rest
            .bytes()
            .any(|b| b.is_ascii_control() || b == b' ')
        || clean_rest.split('/').any(|seg| seg == "..")
    {
        return Err(Error::bad("invalid proxied API path"));
    }

    let query = request.uri().query();
    let target_path = match query {
        Some(q) if !q.is_empty() => format!("/{clean_rest}?{q}"),
        _ => format!("/{clean_rest}"),
    };

    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let target_id = node_id.clone();
    let peer = app
        .db
        .call(move |s| {
            let local = load_local_node(&s.conn)?;
            if !local.is_clustered() {
                return Err(Error::bad("this node is not in a cluster"));
            }
            if local.node_id == target_id {
                return Err(Error::bad(
                    "cannot proxy to the local node itself; call the local API directly",
                ));
            }
            let Some(peer) = list_peers(&s.conn)?
                .into_iter()
                .find(|p| p.node_id == target_id)
            else {
                return Err(Error::new(StatusCode::NOT_FOUND, "node not found".into()));
            };
            let Some(target_gov) = gov::load_gov_node(&s.conn, &target_id)? else {
                return Err(Error::forbidden(
                    "target node is not admitted in cluster governance",
                ));
            };
            if !target_gov.is_active() {
                return Err(Error::forbidden("target node is revoked or expired"));
            }
            let self_acl = gov::self_effective_acl(&s.conn, &ceiling)?;
            let eff = gov::effective_remote_capabilities(
                &self_acl,
                &target_gov.acl,
                &local.node_id,
                &target_id,
                &LocalCapCeiling::default(),
            );
            if !eff.mygo_api {
                return Err(Error::forbidden(
                    "remote API ('mygo_api') is not permitted for this node by cluster ACL",
                ));
            }
            Ok(peer)
        })
        .await?;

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

    let proxied = crate::cluster::cap::proxy_remote_http(
        &app,
        &peer,
        parts.method.as_str(),
        &target_path,
        forwarded_headers,
        body,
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
        .body(proxied.body)
        .map_err(|e| Error::internal(format!("build proxy response: {e}")))
}
