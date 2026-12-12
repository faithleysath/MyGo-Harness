use super::presence::RunClaim;
use crate::{
    Error, Result,
    cluster::{
        gov::{self, NodeAcl},
        identity::{PeerInfo, ResolvedNode, get_peer, resolve_node_target},
        ledger::{branch_complete, probe_heads},
    },
    id::{BranchId, MessageId},
    store::delegation::{self, DelegationContext},
    store::{BranchStatus, Db, branch},
};
use rusqlite::OptionalExtension;
use std::collections::HashSet;

#[derive(Clone, Copy)]
pub(super) enum GatePurpose {
    Run { require_model_caps: bool },
    Delete,
}

#[derive(Default)]
pub(super) struct Occupancy {
    pub(super) runner_node_id: Option<String>,
    pub(super) status: Option<BranchStatus>,
    pub(super) active_tasks: usize,
    pub(super) occupied_by_claim: bool,
    pub(super) branch_deleted: bool,
    pub(super) heads: Vec<MessageId>,
}

impl Db {
    pub(super) async fn authorize_exec_peer(
        &self,
        caller_id: String,
    ) -> Result<(NodeAcl, NodeAcl, DelegationContext)> {
        self.call(move |s| {
            let peer_gov = gov::load_gov_node(&s.conn, &caller_id)?
                .filter(gov::GovNodeRecord::is_active)
                .ok_or_else(|| Error::forbidden("peer is not active in governance"))?;
            let self_acl = gov::self_effective_acl(&s.conn, &s.ceiling)?;
            let ctx = delegation::remote(&s.conn, &caller_id, &s.local_node_id, &s.ceiling)?;
            Ok((peer_gov.acl, self_acl, ctx))
        })
        .await
    }

    pub(super) async fn exec_run_peers(&self, online: Vec<String>) -> Result<Vec<String>> {
        self.call(move |s| {
            let self_acl = gov::self_effective_acl(&s.conn, &s.ceiling)?;
            if !self_acl.exec.run && !self_acl.exec.control {
                return Ok(Vec::new());
            }
            let mut out = Vec::new();
            for pid in online {
                if let Some(g) = gov::load_gov_node(&s.conn, &pid)?
                    && g.is_active()
                    && g.acl.exec.run
                {
                    out.push(pid);
                }
            }
            Ok(out)
        })
        .await
    }

    pub(super) async fn presence_readers(
        &self,
        target_ids: Vec<String>,
    ) -> Result<HashSet<String>> {
        self.call(move |s| {
            let mut set = HashSet::new();
            for pid in target_ids {
                if let Some(g) = gov::load_gov_node(&s.conn, &pid)?
                    && g.is_active()
                    && (g.acl.data.sessions_read || g.acl.exec.control)
                {
                    set.insert(pid);
                }
            }
            Ok(set)
        })
        .await
    }

    pub(super) async fn peer_can_run(&self, peer_id: String) -> Result<bool> {
        self.call(move |s| {
            Ok(gov::load_gov_node(&s.conn, &peer_id)?
                .is_some_and(|g| g.is_active() && g.acl.exec.run))
        })
        .await
    }

    pub(super) async fn publish_presence_changes(&self, changed: Vec<BranchId>) -> Result<()> {
        self.call(move |s| {
            for bid in changed {
                if let Ok(info) = branch(&s.conn, bid) {
                    let view = s.branch_view(info);
                    s.notify_status(bid, view.status.as_str(), &view.last_error, view.updated_at);
                }
            }
            Ok(())
        })
        .await
    }

    pub(super) async fn exec_peer(&self, peer_id: String) -> Result<PeerInfo> {
        self.call(move |s| {
            get_peer(&s.conn, &peer_id)?
                .ok_or_else(|| Error::conflict(format!("unknown cluster node {peer_id}")))
        })
        .await
    }

    pub(super) async fn resolve_exec_target(&self, target: String) -> Result<ResolvedNode> {
        self.call(move |s| {
            resolve_node_target(&s.conn, &target).map_err(|(code, msg)| match code {
                "ENODENOTFOUND" => Error::not_found(msg),
                "ENODEAMBIGUOUS" => Error::conflict(msg),
                _ => Error::internal(msg),
            })
        })
        .await
    }

    pub(super) async fn check_occupancy(
        &self,
        from_peer: &str,
        bid: BranchId,
        claim: Option<RunClaim>,
        share_heads: bool,
    ) -> Result<Occupancy> {
        if claim.as_ref().is_some_and(|c| c.node_id != from_peer) {
            return Err(Error::bad("invalid claim node_id"));
        }
        let claim_owner = from_peer.to_owned();
        self.call(move |s| {
            let branch_deleted = s
                .conn
                .prepare_cached("SELECT deleted FROM branches WHERE id=?1")?
                .query_row([bid], |r| r.get::<_, bool>(0))
                .optional()?
                .unwrap_or(false);
            if branch_deleted {
                return Ok(Occupancy {
                    branch_deleted: true,
                    ..Occupancy::default()
                });
            }
            let presence = &s.presence;
            let heads = if share_heads {
                probe_heads(&s.conn, bid)?
            } else {
                Vec::new()
            };
            let local_occ = presence.local_owner(bid);
            let local_active_tasks = s.task_count(bid);
            let (runner_node_id, status, active_tasks, occupied_by_claim) =
                if s.is_local_busy(bid) || local_occ.is_some() {
                    let status = local_occ
                        .map(|o| o.status)
                        .or_else(|| branch(&s.conn, bid).ok().map(|r| r.status));
                    (
                        Some(s.local_node_id.clone()),
                        status,
                        local_active_tasks,
                        false,
                    )
                } else if let Some((owner_id, remote_occ)) = presence.remote_owner(bid)
                    && owner_id != claim_owner
                {
                    (
                        Some(owner_id),
                        Some(remote_occ.status),
                        remote_occ.active_tasks,
                        false,
                    )
                } else if let Some(ref c) = claim {
                    match presence.check_or_register_remote_claim(bid, c) {
                        Err((holder, by_claim)) => (Some(holder), None, 0, by_claim),
                        Ok(()) => (None, None, 0, false),
                    }
                } else if let Some((holder, by_claim)) =
                    presence.active_claim_holder_excluding(bid, &claim_owner)
                {
                    (Some(holder), None, 0, by_claim)
                } else {
                    (None, None, 0, false)
                };
            Ok(Occupancy {
                runner_node_id,
                status,
                active_tasks,
                occupied_by_claim,
                branch_deleted: false,
                heads,
            })
        })
        .await
    }

    pub(super) async fn unseen_heads(&self, bid: BranchId, heads: Vec<MessageId>) -> Result<bool> {
        if heads.is_empty() {
            return Ok(false);
        }
        if heads.len() > 256 {
            return Err(Error::bad("too many heads in occupancy response"));
        }
        self.call(move |s| {
            let mut stmt = s.conn.prepare_cached(
                "SELECT 1 FROM branch_context WHERE branch_id=?1 AND message_id=?2
                UNION ALL SELECT 1 FROM branch_heads WHERE branch_id=?1 AND message_id=?2 LIMIT 1",
            )?;
            for id in heads {
                if !stmt.exists((bid, id))? {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await
    }

    pub(super) async fn validate_pre_probe_preconditions(
        &self,
        bid: BranchId,
        purpose: GatePurpose,
        require_branch_complete: bool,
    ) -> Result<String> {
        self.call(move |s| {
            let current = branch(&s.conn, bid)?;
            match purpose {
                GatePurpose::Delete => {
                    if s.is_local_busy(bid)
                        || matches!(
                            current.status,
                            BranchStatus::Running | BranchStatus::Pausing
                        )
                        || s.presence.local_owner(bid).is_some()
                        || s.presence.remote_owner(bid).is_some()
                    {
                        return Err(Error::conflict(
                            "pause the branch and stop active tasks before deleting",
                        ));
                    }
                }
                GatePurpose::Run { require_model_caps } => {
                    if require_model_caps {
                        crate::catalog::available_capabilities(&s.conn, current.model_id)?;
                        if current.status == BranchStatus::Pausing {
                            return Err(Error::conflict("branch is pausing"));
                        }
                    }
                    if require_branch_complete && !branch_complete(&s.conn, bid)? {
                        return Err(Error::conflict(
                            "branch needs a single fully materialized message head",
                        ));
                    }
                }
            }
            Ok(s.local_node_id.clone())
        })
        .await
    }

    pub(super) async fn validate_post_probe_run_ready(&self, bid: BranchId) -> Result<bool> {
        self.call(move |s| {
            let current = branch(&s.conn, bid)?;
            if current.status == BranchStatus::Pausing {
                return Err(Error::conflict("branch is pausing"));
            }
            if !branch_complete(&s.conn, bid)? {
                return Err(Error::conflict(
                    "branch needs a single fully materialized message head",
                ));
            }
            Ok(s.conn
                .prepare_cached(
                    "SELECT 1 FROM branch_context c JOIN blob_refs r
                    ON r.owner_kind='message_part' AND r.owner_id=c.message_id
                    WHERE c.branch_id=?1 AND NOT EXISTS(SELECT 1 FROM blobs b
                        WHERE b.content_hash=r.blob_hash AND b.byte_len=r.byte_len) LIMIT 1",
                )?
                .exists([bid])?)
        })
        .await
    }
}
