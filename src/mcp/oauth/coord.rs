use rusqlite::{OptionalExtension, params};

use super::{
    PendingRefreshState, credentials_fingerprint, credentials_need_refresh,
    refresh_shared_as_coordinator,
};
use crate::{
    Error, Result,
    cluster::{
        identity::assert_membership_gen,
        ledger::{McpServerWire, load_mcp_wire},
        sync::{OAuthRefreshOutcome, OAuthRefreshStatus, SyncEngine},
    },
    id::McpServerId,
};

pub enum RefreshCoordination {
    Local,
    Delegated { reauth_required: bool },
    PendingConfirmation,
}

enum ReconciledOAuth {
    GoneOrReauth,
    Rotated,
    Unchanged,
}

impl ReconciledOAuth {
    fn into_coordination(self) -> RefreshCoordination {
        match self {
            Self::GoneOrReauth => RefreshCoordination::Delegated {
                reauth_required: true,
            },
            Self::Rotated => RefreshCoordination::Delegated {
                reauth_required: false,
            },
            Self::Unchanged => RefreshCoordination::PendingConfirmation,
        }
    }
}

fn evaluate_oauth_after_sync(
    conn: &rusqlite::Connection,
    mgen: i64,
    server_id: McpServerId,
    generation: &str,
    pending: &PendingRefreshState,
    clear_if_same_and_valid: bool,
) -> Result<ReconciledOAuth> {
    assert_membership_gen(conn, mgen)?;
    let row: Option<(Option<String>, bool)> = conn
        .prepare_cached(
            "SELECT o.credentials, o.rejected
             FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
             WHERE o.server_id=?1 AND o.generation=?2 AND m.deleted=0",
        )?
        .query_row(params![server_id, generation], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    let Some((raw_creds, rejected)) = row else {
        return Ok(ReconciledOAuth::GoneOrReauth);
    };
    let Some(new_fp) = credentials_fingerprint(raw_creds.as_deref()) else {
        pending.clear_if_current(conn, server_id, generation)?;
        return Ok(ReconciledOAuth::GoneOrReauth);
    };
    if new_fp != pending.fp
        || (clear_if_same_and_valid && !credentials_need_refresh(raw_creds.as_deref(), rejected))
    {
        pending.clear_if_current(conn, server_id, generation)?;
        return Ok(ReconciledOAuth::Rotated);
    }
    Ok(ReconciledOAuth::Unchanged)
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
        .call(move |s| {
            evaluate_oauth_after_sync(
                &s.conn,
                mgen,
                server_id,
                &generation,
                &pending,
                clear_if_same_and_valid,
            )
        })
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
            .filter(|p| p.as_str() < sync.net().local_node_id())
            .min();
        if let Some(next_coord) = next_coord {
            let local_wire = sync
                .db()
                .call(move |s| {
                    assert_membership_gen(&s.conn, conn_gen)?;
                    load_mcp_wire(&s.conn, server_id)
                })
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
    let (shared_active, raw_creds, pending_raw) = sync
        .db()
        .call({
            let gen_q = gen_owned.clone();
            move |s| {
                assert_membership_gen(&s.conn, mgen)?;
                let shared: Option<(bool, bool)> = s
                    .conn
                    .prepare_cached("SELECT shared, deleted FROM mcp_servers WHERE id=?")?
                    .query_row([server_id], |r| Ok((r.get(0)?, r.get(1)?)))
                    .optional()?;
                let shared_active = matches!(shared, Some((true, false)));
                let oauth_row: Option<(Option<String>, Option<String>)> = s
                    .conn
                    .prepare_cached(
                        "SELECT credentials, pending_refresh
                         FROM mcp_oauth WHERE server_id=?1 AND generation=?2",
                    )?
                    .query_row(params![server_id, gen_q], |r| Ok((r.get(0)?, r.get(1)?)))
                    .optional()?;
                let (raw_creds, pending_raw) = oauth_row.unwrap_or((None, None));
                Ok((shared_active, raw_creds, pending_raw))
            }
        })
        .await?;

    if !shared_active {
        return Ok(RefreshCoordination::Local);
    }
    let Some(current_fp) = credentials_fingerprint(raw_creds.as_deref()) else {
        return Ok(RefreshCoordination::Delegated {
            reauth_required: true,
        });
    };
    let active_pending = pending_raw
        .as_deref()
        .and_then(|raw| serde_json::from_str::<PendingRefreshState>(raw).ok())
        .filter(|pr| pr.fp == current_fp);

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
                        .write(
                            {
                                let gen_q = gen_owned.clone();
                                let pr = pr.clone();
                                move |conn| {
                                    assert_membership_gen(conn, mgen)?;
                                    let now_secs = crate::utc::now_secs();
                                    if pr.is_stale_or_orphaned(conn, now_secs)? {
                                        pr.clear_if_current(conn, server_id, &gen_q)?;
                                        Ok(true)
                                    } else {
                                        Ok(false)
                                    }
                                }
                            },
                            |_, cleared| Ok(cleared),
                        )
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
            other => return Ok(other.into_coordination()),
        }
    }

    let delegation = if let Some(pr) = reused_delegation {
        pr
    } else {
        let mut participants = sync.query_mcp_participants(server_id).await;
        participants.push(sync.net().local_node_id().to_owned());
        participants.sort();
        participants.dedup();
        let chosen = participants.first().cloned().unwrap_or_default();
        if chosen == sync.net().local_node_id() || chosen.is_empty() {
            return Ok(RefreshCoordination::Local);
        }
        let pending = PendingRefreshState {
            coordinator: chosen,
            fp: current_fp,
            created_at: crate::utc::now_secs(),
        };
        let pending_json =
            serde_json::to_string(&pending).map_err(|e| Error::internal(e.to_string()))?;
        let gate = sync
            .db()
            .call({
                let generation = gen_owned.clone();
                move |s| Ok(s.runtime.mcp.refresh_gate(&generation))
            })
            .await?;
        let _claim_guard = gate.lock_owned().await;
        let claim = sync
            .db()
            .write(
                {
                    let gen_q = gen_owned.clone();
                    let fp = pending.fp.clone();
                    move |conn| {
                        assert_membership_gen(conn, mgen)?;
                        let cur: Option<Option<String>> = conn
                            .prepare_cached(
                                "SELECT credentials FROM mcp_oauth WHERE server_id=?1 AND generation=?2",
                            )?
                            .query_row(params![server_id, gen_q], |r| r.get(0))
                            .optional()?;
                        let Some(raw) = cur else {
                            return Ok(Err(RefreshCoordination::Delegated {
                                reauth_required: true,
                            }));
                        };
                        let latest_fp = credentials_fingerprint(raw.as_deref());
                        if latest_fp.as_deref() != Some(fp.as_str()) {
                            return Ok(Err(RefreshCoordination::Delegated {
                                reauth_required: latest_fp.is_none(),
                            }));
                        }
                        let changed = conn.execute(
                            "UPDATE mcp_oauth SET pending_refresh=?1
                             WHERE server_id=?2 AND generation=?3 AND pending_refresh IS ?4",
                            params![pending_json, server_id, gen_q, pending_raw_for_cas],
                        )?;
                        if changed == 0 {
                            return Ok(Err(RefreshCoordination::PendingConfirmation));
                        }
                        Ok(Ok(()))
                    }
                },
                |_, res| Ok(res),
            )
            .await?;
        if let Err(outcome) = claim {
            return Ok(outcome);
        }
        pending
    };

    let coordinator = delegation.coordinator.clone();
    let caller_server = sync
        .db()
        .call(move |s| {
            assert_membership_gen(&s.conn, mgen)?;
            load_mcp_wire(&s.conn, server_id)
        })
        .await?;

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
                    .write(
                        {
                            let gen_q = gen_owned.clone();
                            move |conn| {
                                assert_membership_gen(conn, mgen)?;
                                delegation.clear_if_current(conn, server_id, &gen_q)?;
                                Ok(())
                            }
                        },
                        |_, ()| Ok(()),
                    )
                    .await?;
                return Ok(RefreshCoordination::Delegated {
                    reauth_required: true,
                });
            }
            let post = sync
                .db()
                .call(move |s| {
                    evaluate_oauth_after_sync(
                        &s.conn,
                        mgen,
                        server_id,
                        &gen_owned,
                        &delegation,
                        true,
                    )
                })
                .await?;
            Ok(post.into_coordination())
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
            Ok(post.into_coordination())
        }
    }
}
