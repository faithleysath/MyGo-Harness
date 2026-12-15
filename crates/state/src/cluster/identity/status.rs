use super::{LocalNode, get_peer, list_peers, load_local_node, update_self_meta};
use crate::{
    Error, Result,
    cluster::gov::{self, Member},
    store::Db,
};
use mygo_trust::identity::{NodeIdentityExport, PeerInfo};

pub struct SelfGovernanceSummary {
    pub revoked: bool,
    pub missing_blobs: i64,
    pub missing_bytes: i64,
}

fn load_self_gov_summary(
    conn: &rusqlite::Connection,
    local: &LocalNode,
    self_gov: Option<&Member>,
) -> Result<SelfGovernanceSummary> {
    let (missing_blobs, missing_bytes) = conn
        .prepare_cached(
            "SELECT count(*),coalesce(sum(byte_len),0) FROM blobs WHERE ready=0 AND ref_count>0",
        )?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(SelfGovernanceSummary {
        revoked: local.is_clustered() && self_gov.is_none(),
        missing_blobs,
        missing_bytes,
    })
}

pub struct ClusterSnapshot {
    pub local: LocalNode,
    pub peers: Vec<PeerInfo>,
    pub members: Vec<Member>,
    pub owner_node_id: Option<String>,
    pub workers: Vec<mygo_trust::gov::Worker>,
    pub self_gov_summary: SelfGovernanceSummary,
    pub hlc_drift_ms: i64,
}

impl Db {
    pub async fn local_node(&self) -> Result<LocalNode> {
        self.call(|s| load_local_node(&s.conn)).await
    }

    pub async fn public_node_identity(&self) -> Result<NodeIdentityExport> {
        let local = self.local_node().await?;
        Ok(NodeIdentityExport {
            node_id: local.node_id,
            alg: mygo_trust::crypto::ED25519,
            name: local.name,
        })
    }

    pub async fn cluster_snapshot(&self) -> Result<ClusterSnapshot> {
        self.call(move |s| {
            let local = load_local_node(&s.conn)?;
            let peers = list_peers(&s.conn)?;
            let (members, owner_node_id, workers) = gov::stored(&s.conn)?
                .map(|list| (list.members, Some(list.owner_node_id), list.workers))
                .unwrap_or_default();
            let self_gov = members.iter().find(|n| n.node_id == local.node_id);
            let self_gov_summary = load_self_gov_summary(&s.conn, &local, self_gov)?;
            let drift = s.hlc_drift_ms();
            Ok(ClusterSnapshot {
                local,
                peers,
                members,
                owner_node_id,
                workers,
                self_gov_summary,
                hlc_drift_ms: drift,
            })
        })
        .await
    }

    pub async fn patch_local_node(
        &self,
        name: Option<String>,
        description: Option<String>,
        eager_seed: Option<bool>,
    ) -> Result<(LocalNode, i64, SelfGovernanceSummary)> {
        let public_meta = name.is_some() || description.is_some();
        if !public_meta && eager_seed.is_none() {
            return Err(Error::bad("expected name, description, or eager_seed"));
        }
        if eager_seed.is_some() {
            crate::delegation::current()?.require_local_admin()?;
        }
        self.write(
            move |tx| {
                if let Some(enabled) = eager_seed {
                    tx.execute("UPDATE local_node SET eager_seed=?1 WHERE id=1", [enabled])?;
                }
                if public_meta {
                    update_self_meta(tx, name, description)
                } else {
                    load_local_node(tx)
                }
            },
            move |s, updated| {
                if public_meta {
                    s.sync_tx.notify_self_meta();
                }
                let members = gov::members(&s.conn)?;
                let self_gov = members.iter().find(|m| m.node_id == updated.node_id);
                let summary = load_self_gov_summary(&s.conn, &updated, self_gov)?;
                Ok((updated, s.hlc_drift_ms(), summary))
            },
        )
        .await
    }

    pub async fn authorized_api_peer(&self, target_id: String) -> Result<PeerInfo> {
        self.call(move |s| {
            let local = load_local_node(&s.conn)?;
            if !local.is_clustered() {
                return Err(Error::bad("this node is not in a cluster"));
            }
            if local.node_id == target_id {
                return Err(Error::bad(
                    "cannot proxy to the local node itself; call the local API directly",
                ));
            }
            let Some(peer) = get_peer(&s.conn, &target_id)? else {
                return Err(Error::not_found("node not found"));
            };
            gov::active_peer(&s.conn, &local.node_id)?;
            gov::active_peer(&s.conn, &target_id)?;
            Ok(peer)
        })
        .await
    }
}
