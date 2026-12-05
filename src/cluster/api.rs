use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{delete, get, patch, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    App, Error, Result,
    cluster::{
        exec::{PeerNetSummary, PeerWorkload},
        identity::{
            current_arch, current_os, delete_peer, encode_endpoint_addrs, encode_invite,
            list_peers, load_local_node, update_self_meta,
        },
        net::{IrohMetricsSnapshot, PeerConnectionInfo, SelfNetReport},
        sync::SyncSummary,
    },
    id::SessionId,
};

pub fn routes() -> Router<App> {
    Router::new()
        .route("/cluster", get(status))
        .route("/cluster/self", patch(patch_self))
        .route("/cluster/invite", post(invite))
        .route("/cluster/join", post(join))
        .route("/cluster/leave", post(leave))
        .route("/cluster/peers/{node_id}", delete(remove_peer))
        .route("/cluster/sync", post(sync_now))
}

#[derive(Serialize)]
struct SelfNodeStatus {
    node_id: String,
    name: String,
    description: String,
    os: &'static str,
    arch: &'static str,
    meta_seq: i64,
    addrs: Vec<String>,
    local_only: bool,
    hlc_drift_ms: i64,
    net: Option<SelfNetReport>,
    iroh_metrics: Option<IrohMetricsSnapshot>,
}

#[derive(Serialize)]
struct PeerSyncView {
    last_sync_at: Option<i64>,
    last_sync_duration_ms: Option<i64>,
    last_sync_error: Option<String>,
    catalog_rev_cursor: Option<i64>,
}

#[derive(Serialize)]
struct ClusterPeerView {
    node_id: String,
    name: String,
    description: String,
    os: String,
    arch: String,
    meta_seq: i64,
    addrs: Vec<String>,
    last_seen_at: i64,
    online: bool,
    net: Option<PeerNetSummary>,
    connection: Option<PeerConnectionInfo>,
    workload: PeerWorkload,
    sync: PeerSyncView,
}

#[derive(Serialize)]
struct ClusterStatus {
    #[serde(rename = "self")]
    self_node: SelfNodeStatus,
    peers: Vec<ClusterPeerView>,
}

async fn status(State(app): State<App>) -> Result<Json<ClusterStatus>> {
    let addrs = encode_endpoint_addrs(&app.cluster.net.endpoint_addr());
    let online_set: std::collections::HashSet<String> =
        app.cluster.net.online_peer_ids().into_iter().collect();
    let local_only = app.cluster.net.is_local_only();
    let self_net = app.cluster.net.self_net_report();
    let iroh_metrics = app.cluster.net.iroh_metrics();
    let (local, peers, hlc_drift_ms, cursors) = app
        .db
        .call(|s| {
            let local = load_local_node(&s.conn)?;
            let peers = list_peers(&s.conn)?;
            let drift = s.hlc_drift_ms();
            let mut stmt = s
                .conn
                .prepare_cached("SELECT peer_node_id, last_remote_rev FROM peer_catalog_cursors")?;
            let cursors: std::collections::HashMap<String, i64> = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            Ok((local, peers, drift, cursors))
        })
        .await?;
    let self_node = SelfNodeStatus {
        node_id: local.node_id,
        name: local.name,
        description: local.description,
        os: current_os(),
        arch: current_arch(),
        meta_seq: local.meta_seq,
        addrs,
        local_only,
        hlc_drift_ms,
        net: self_net,
        iroh_metrics,
    };
    let peers = peers
        .into_iter()
        .map(|p| {
            let online = online_set.contains(&p.node_id);
            let connection = if online {
                app.cluster.net.peer_connection_info(&p.node_id)
            } else {
                None
            };
            let net = app.exec.presence().peer_net(&p.node_id);
            let workload = app.exec.presence().peer_workload(&p.node_id);
            let st = app.cluster.sync.peer_sync_stats(&p.node_id);
            let sync = PeerSyncView {
                last_sync_at: st.as_ref().and_then(|v| v.last_sync_at),
                last_sync_duration_ms: st.as_ref().and_then(|v| v.last_sync_duration_ms),
                last_sync_error: st.and_then(|v| v.last_sync_error),
                catalog_rev_cursor: cursors.get(&p.node_id).copied(),
            };
            ClusterPeerView {
                node_id: p.node_id,
                name: p.name,
                description: p.description,
                os: p.os,
                arch: p.arch,
                meta_seq: p.meta_seq,
                addrs: p.addrs,
                last_seen_at: p.last_seen_at,
                online,
                net,
                connection,
                workload,
                sync,
            }
        })
        .collect();
    Ok(Json(ClusterStatus { self_node, peers }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchSelf {
    name: Option<String>,
    description: Option<String>,
}

async fn patch_self(
    State(app): State<App>,
    Json(body): Json<PatchSelf>,
) -> Result<Json<SelfNodeStatus>> {
    if body.name.is_none() && body.description.is_none() {
        return Err(Error::bad("expected name or description"));
    }
    let addrs = encode_endpoint_addrs(&app.cluster.net.endpoint_addr());
    let local_only = app.cluster.net.is_local_only();
    let self_net = app.cluster.net.self_net_report();
    let iroh_metrics = app.cluster.net.iroh_metrics();
    let (local, hlc_drift_ms) = app
        .db
        .write(
            move |conn| update_self_meta(conn, body.name, body.description),
            |s, updated| {
                s.sync_tx.notify_self_meta();
                Ok((updated, s.hlc_drift_ms()))
            },
        )
        .await?;
    Ok(Json(SelfNodeStatus {
        node_id: local.node_id,
        name: local.name,
        description: local.description,
        os: current_os(),
        arch: current_arch(),
        meta_seq: local.meta_seq,
        addrs,
        local_only,
        hlc_drift_ms,
        net: self_net,
        iroh_metrics,
    }))
}

#[derive(Serialize)]
struct InviteResponse {
    invite: String,
}

async fn invite(State(app): State<App>) -> Result<Json<InviteResponse>> {
    let local = app.db.call(|s| load_local_node(&s.conn)).await?;
    let addr = app.cluster.net.ensure_endpoint().await?.addr();
    let invite = encode_invite(&local, &addr)?;
    Ok(Json(InviteResponse { invite }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinBody {
    invite: String,
    #[serde(default)]
    force: bool,
}

async fn join(State(app): State<App>, Json(body): Json<JoinBody>) -> Result<Json<Value>> {
    let outcome = app.cluster.join_cluster(body.invite, body.force).await?;
    Ok(Json(json!({
        "joined": true,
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

async fn leave(State(app): State<App>) -> Result<Json<ClusterStatus>> {
    let local = app.cluster.leave_cluster().await?;
    let addrs = encode_endpoint_addrs(&app.cluster.net.endpoint_addr());
    let local_only = app.cluster.net.is_local_only();
    let self_net = app.cluster.net.self_net_report();
    let iroh_metrics = app.cluster.net.iroh_metrics();
    let hlc_drift_ms = app.db.call(|s| Ok(s.hlc_drift_ms())).await?;
    let self_node = SelfNodeStatus {
        node_id: local.node_id,
        name: local.name,
        description: local.description,
        os: current_os(),
        arch: current_arch(),
        meta_seq: local.meta_seq,
        addrs,
        local_only,
        hlc_drift_ms,
        net: self_net,
        iroh_metrics,
    };
    Ok(Json(ClusterStatus {
        self_node,
        peers: Vec::new(),
    }))
}

async fn remove_peer(
    State(app): State<App>,
    Path(node_id): Path<String>,
) -> Result<StatusCode> {
    let target = node_id.clone();
    let removed = app
        .db
        .write(move |tx| delete_peer(tx, &target), |_, removed| Ok(removed))
        .await?;
    if !removed {
        return Err(rusqlite::Error::QueryReturnedNoRows.into());
    }
    app.cluster.net.disconnect_peer(&node_id);
    app.exec.on_peer_offline(&node_id);
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct SyncBody {
    session_id: Option<SessionId>,
}

async fn sync_now(
    State(app): State<App>,
    body: Option<Json<SyncBody>>,
) -> Result<Json<SyncSummary>> {
    let sid = body.and_then(|b| b.0.session_id);
    let summary = app.cluster.sync.sync_now(sid).await?;
    Ok(Json(summary))
}
