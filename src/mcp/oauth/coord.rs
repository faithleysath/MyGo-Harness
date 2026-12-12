use super::refresh_shared_as_coordinator;
use crate::{
    Error, Result,
    cluster::sync::{OAuthRefreshOutcome, OAuthRefreshStatus, SyncEngine},
    id::McpServerId,
};
pub(super) use mygo_state::store::mcp::oauth::RefreshCoordination;
use mygo_state::{
    cluster::ledger::McpServerWire,
    store::mcp::oauth::{PendingRefreshState, ReconciledOAuth, RefreshPlan},
};

fn into_coordination(result: ReconciledOAuth) -> RefreshCoordination {
    match result {
        ReconciledOAuth::GoneOrReauth => RefreshCoordination::Delegated {
            reauth_required: true,
        },
        ReconciledOAuth::Rotated => RefreshCoordination::Delegated {
            reauth_required: false,
        },
        ReconciledOAuth::Unchanged => RefreshCoordination::PendingConfirmation,
    }
}

async fn sync_and_evaluate_oauth(
    sync: &SyncEngine,
    mgen: i64,
    server_id: McpServerId,
    generation: String,
    pending: PendingRefreshState,
    priority_peer: Option<&str>,
    clear_if_same_and_valid: bool,
) -> Result<ReconciledOAuth> {
    sync.sync_catalog_for_oauth(mgen, priority_peer).await;

    sync.db()
        .reconcile_mcp_refresh(
            mgen,
            server_id,
            generation,
            pending,
            clear_if_same_and_valid,
        )
        .await
}

pub(crate) async fn handle_refresh_rpc(
    sync: &SyncEngine,
    source: (&str, i64),
    server_id: McpServerId,
    generation: String,
    caller_server: Option<McpServerWire>,
    rejected_token_hash: Option<[u8; 32]>,
    hops_left: u8,
) -> Result<OAuthRefreshOutcome> {
    let (peer, conn_gen) = source;
    let lock = sync.mcp_lock(server_id);
    let _guard = lock.lock().await;
    sync.check_oauth_peer(peer, conn_gen, server_id).await?;
    if let Some(caller_wire) = caller_server {
        sync.merge_mcp_wire(peer, server_id, conn_gen, caller_wire, true)
            .await?;
    }
    if hops_left > 0 {
        let remote_holders = sync.query_mcp_participants(server_id).await;
        let next_coord = remote_holders
            .into_iter()
            .filter(|p| p.as_str() < sync.local.node_id.as_str())
            .min();
        if let Some(next_coord) = next_coord {
            let local_wire = sync
                .db()
                .mcp_refresh_wire(server_id, Some(conn_gen))
                .await?;
            let res = sync
                .send_oauth_refresh_rpc(
                    (&next_coord, conn_gen),
                    server_id,
                    generation,
                    local_wire,
                    rejected_token_hash,
                    hops_left - 1,
                )
                .await
                .map_err(|_| Error::internal("upstream OAuth refresh coordinator unreachable"))?;
            if let Some(ref w) = res.server {
                let notify = res.status == OAuthRefreshStatus::Refreshed
                    || res.status == OAuthRefreshStatus::ReauthRequired;
                let changed = sync
                    .merge_mcp_wire(&next_coord, server_id, conn_gen, w.clone(), notify)
                    .await?;
                if !changed && notify {
                    sync.signal().notify_changes(true, false);
                }
            }
            return Ok(res);
        }
    }
    let coord =
        refresh_shared_as_coordinator(sync.db(), server_id, &generation, rejected_token_hash)
            .await?;
    if coord.status == OAuthRefreshStatus::Refreshed
        || coord.status == OAuthRefreshStatus::ReauthRequired
    {
        sync.signal().notify_changes(true, false);
    }
    Ok(OAuthRefreshOutcome {
        status: coord.status,
        server: coord.server,
        error: coord.error,
    })
}

pub(crate) async fn coordinate_refresh(
    sync: &SyncEngine,
    server_id: McpServerId,
    generation: &str,
    rejected_token_hash: Option<[u8; 32]>,
) -> Result<RefreshCoordination> {
    let mgen = sync.net().membership_gen();
    let gen_owned = generation.to_owned();
    let (current_fp, active_pending, pending_raw) = match sync
        .db()
        .mcp_refresh_plan(mgen, server_id, generation)
        .await?
    {
        RefreshPlan::Local => return Ok(RefreshCoordination::Local),
        RefreshPlan::ReauthRequired => {
            return Ok(RefreshCoordination::Delegated {
                reauth_required: true,
            });
        }
        RefreshPlan::Shared {
            current_fp,
            active_pending,
            pending_raw,
        } => (current_fp, active_pending, pending_raw),
    };
    let mut pending_raw_for_cas = pending_raw;
    let mut reused_delegation: Option<PendingRefreshState> = None;
    if let Some(pr) = active_pending {
        let coord = sync
            .net()
            .is_peer_online(&pr.coordinator)
            .then_some(pr.coordinator.as_str());
        let recheck = sync_and_evaluate_oauth(
            sync,
            mgen,
            server_id,
            gen_owned.clone(),
            pr.clone(),
            coord,
            false,
        )
        .await?;
        match recheck {
            ReconciledOAuth::Unchanged => {
                let remote_holders = sync.query_mcp_participants(server_id).await;
                if remote_holders.iter().any(|p| p == &pr.coordinator) {
                    reused_delegation = Some(pr);
                } else {
                    let cleared = sync
                        .db()
                        .clear_stale_mcp_refresh(mgen, server_id, generation, pr.clone())
                        .await?;
                    if !cleared {
                        return Ok(RefreshCoordination::PendingConfirmation);
                    }
                    tracing::warn!(
                        %server_id,
                        coordinator = %pr.coordinator,
                        "cleared stale or orphaned OAuth pending_refresh"
                    );
                    pending_raw_for_cas = None;
                }
            }
            other => return Ok(into_coordination(other)),
        }
    }

    let delegation = if let Some(pr) = reused_delegation {
        pr
    } else {
        let mut participants = sync.query_mcp_participants(server_id).await;
        participants.push(sync.local.node_id.clone());
        participants.sort();
        participants.dedup();
        let chosen = participants.first().cloned().unwrap_or_default();
        if chosen == sync.local.node_id.as_str() || chosen.is_empty() {
            return Ok(RefreshCoordination::Local);
        }
        let pending = PendingRefreshState {
            coordinator: chosen,
            fp: current_fp,
            created_at: crate::utc::now_secs(),
        };
        let gate = sync.db().mcp_refresh_gate(generation).await?;
        let _claim_guard = gate.lock_owned().await;
        let claim = sync
            .db()
            .claim_mcp_refresh(mgen, server_id, generation, &pending, pending_raw_for_cas)
            .await?;
        if let Err(outcome) = claim {
            return Ok(outcome);
        }
        pending
    };

    let coordinator = delegation.coordinator.clone();
    let caller_server = sync.db().mcp_refresh_wire(server_id, Some(mgen)).await?;
    let rpc_res = sync
        .send_oauth_refresh_rpc(
            (&coordinator, mgen),
            server_id,
            gen_owned.clone(),
            caller_server,
            rejected_token_hash,
            2,
        )
        .await;

    match rpc_res {
        Ok(res) => {
            if let Some(w) = res.server {
                let lock = sync.mcp_lock(server_id);
                let _guard = lock.lock().await;
                sync.merge_mcp_wire(&coordinator, server_id, mgen, w, false)
                    .await?;
            }
            if res.status == OAuthRefreshStatus::ReauthRequired {
                sync.db()
                    .clear_mcp_refresh(mgen, server_id, gen_owned, delegation)
                    .await?;
                return Ok(RefreshCoordination::Delegated {
                    reauth_required: true,
                });
            }
            let post = sync
                .db()
                .reconcile_mcp_refresh(mgen, server_id, gen_owned, delegation, true)
                .await?;
            Ok(into_coordination(post))
        }
        Err(_) => {
            let post = sync_and_evaluate_oauth(
                sync,
                mgen,
                server_id,
                gen_owned,
                delegation,
                Some(&coordinator),
                false,
            )
            .await?;
            Ok(into_coordination(post))
        }
    }
}
