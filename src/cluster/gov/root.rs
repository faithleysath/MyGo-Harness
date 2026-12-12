use super::{
    self as gov, AclPreset, AdminRequestExport, GovAction, NodeAcl, ReplayOutcome,
    RootNodeOverride, VerifiedEvents, load_gov_node, max_root_seq,
};
use crate::{
    Error, Result,
    cluster::{crypto::TaggedPubKey, identity},
    store::Db,
};
use rusqlite::params;

pub(crate) enum RootChange {
    Grant {
        request: AdminRequestExport,
        expires_at: Option<i64>,
    },
    Revoke {
        admin_key_id: String,
        valid_through_seq: Option<u64>,
        reason: String,
        also_revoke_node: bool,
    },
    Override {
        node_id: String,
        state: RootNodeOverride,
    },
}

// Keep the exact membership and epoch across the off-thread signing gap.
pub(crate) struct RootEpoch {
    pub(crate) cluster_id: String,
    pub(crate) root: TaggedPubKey,
    pub(crate) next_root: u64,
    generation: i64,
    purge_peer: Option<String>,
}

pub(crate) struct RootPlan {
    pub(crate) epoch: RootEpoch,
    pub(crate) actions: Vec<(GovAction, String)>,
}

impl Db {
    pub(crate) async fn gov_node_active(&self, node_id: String) -> Result<bool> {
        self.call(move |s| Ok(load_gov_node(&s.conn, &node_id)?.is_some_and(|n| n.is_active())))
            .await
    }

    pub(crate) async fn prepare_root_change(&self, change: RootChange) -> Result<RootPlan> {
        self.call(move |s| {
            let local = identity::load_local_node(&s.conn)?;
            if !local.is_clustered() {
                return Err(Error::bad("node is not in a cluster"));
            }
            let mut purge_peer = None;
            let actions = match change {
                RootChange::Grant {
                    request,
                    expires_at,
                } => vec![
                    GovAction::AdmitNode {
                        node_id: request.node_id.clone(),
                        node_pq_pubkey: request.node_pq_pubkey,
                        iroh_endpoint_id: request.iroh_endpoint_id,
                        preset: AclPreset::Admin,
                        acl: NodeAcl::full_member(),
                        expires_at: None,
                        ticket_id: None,
                    },
                    GovAction::GrantAdmin {
                        admin_key_id: request.admin_key_id,
                        admin_pubkey: request.admin_pubkey,
                        bound_node_id: request.node_id,
                        label: request.label,
                        expires_at,
                    },
                ],
                RootChange::Revoke {
                    admin_key_id,
                    valid_through_seq,
                    reason,
                    also_revoke_node,
                } => {
                    let admin = gov::list_gov_admins(&s.conn)?
                        .into_iter()
                        .find(|a| a.admin_key_id == admin_key_id)
                        .ok_or_else(|| Error::not_found("admin_key_id not found in governance"))?;
                    let resolved_vts = match valid_through_seq {
                        Some(v) => v,
                        None => {
                            let known: i64 = s.conn.query_row(
                                "SELECT coalesce(max(signer_seq), 0) FROM gov_events
                                 WHERE cluster_id=?1 AND signer_id=?2",
                                params![&local.cluster_id, &admin_key_id],
                                |r| r.get(0),
                            )?;
                            known.max(0) as u64
                        }
                    };
                    let mut actions = vec![GovAction::RevokeAdmin {
                        admin_key_id,
                        valid_through_seq: resolved_vts,
                        reason: reason.clone(),
                    }];
                    if also_revoke_node {
                        purge_peer = Some(admin.bound_node_id.clone());
                        actions.push(GovAction::RootOverrideNode {
                            node_id: admin.bound_node_id,
                            state: RootNodeOverride::Revoke { reason },
                        });
                    }
                    actions
                }
                RootChange::Override { node_id, state } => {
                    if load_gov_node(&s.conn, &node_id)?.is_none() {
                        return Err(Error::not_found("node not found in governance"));
                    }
                    if matches!(state, RootNodeOverride::Revoke { .. }) {
                        purge_peer = Some(node_id.clone());
                    }
                    vec![GovAction::RootOverrideNode { node_id, state }]
                }
            };
            let next_root = max_root_seq(&s.conn, &local.cluster_id)? + 1;
            let actions = s.transaction(|tx| {
                actions
                    .into_iter()
                    .map(|action| Ok((action, tx.tick_hlc()?)))
                    .collect()
            })?;
            Ok(RootPlan {
                epoch: RootEpoch {
                    cluster_id: local.cluster_id,
                    root: local
                        .root_pubkey
                        .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?,
                    next_root,
                    generation: local.membership_gen,
                    purge_peer,
                },
                actions,
            })
        })
        .await
    }

    pub(crate) async fn commit_root_change(
        &self,
        epoch: RootEpoch,
        verified: VerifiedEvents,
    ) -> Result<(ReplayOutcome, Option<String>)> {
        self.write(
            move |tx| {
                identity::assert_membership_gen(tx, epoch.generation)?;
                if max_root_seq(tx, &epoch.cluster_id)? + 1 != epoch.next_root {
                    return Err(Error::conflict("root epoch changed while signing"));
                }
                let (_, out) = gov::insert_verified(tx, verified)?;
                if let Some(ref peer) = epoch.purge_peer {
                    let _ = identity::purge_peer_local_records(tx, peer);
                }
                Ok((out, epoch.purge_peer))
            },
            |s, res| {
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok(res)
            },
        )
        .await
    }
}
