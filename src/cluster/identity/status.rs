use super::{LocalNode, PeerInfo, list_peers, load_local_node, update_self_meta};
use crate::{
    Error, Result,
    cluster::{
        gov::{
            self, AclPreset, GovAdminRecord, GovNodeRecord, LocalCapCeiling, NodeAcl,
            NodeIdentityExport,
        },
        records,
    },
    store::Db,
};
use rusqlite::OptionalExtension;

pub(crate) struct SelfGovernanceSummary {
    pub(crate) preset: AclPreset,
    pub(crate) acl: NodeAcl,
    pub(crate) expires_at: Option<i64>,
    pub(crate) revoked: bool,
    pub(crate) has_admin_vault: bool,
    pub(crate) local_admin_key_id: Option<String>,
    pub(crate) is_active_admin: bool,
    pub(crate) missing_blobs: i64,
    pub(crate) missing_bytes: i64,
}

fn load_self_gov_summary(
    conn: &rusqlite::Connection,
    local: &LocalNode,
    ceiling: &LocalCapCeiling,
    admins: &[GovAdminRecord],
    self_gov: Option<&GovNodeRecord>,
) -> Result<SelfGovernanceSummary> {
    let now_ms = crate::utc::now_ms();
    let local_admin_key_id: Option<String> = if local.is_clustered() {
        conn.prepare_cached(
            "SELECT admin_key_id FROM local_admin_vault WHERE cluster_id=?1 LIMIT 1",
        )?
        .query_row([&local.cluster_id], |r| r.get(0))
        .optional()?
    } else {
        None
    };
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
    let (missing_blobs, missing_bytes) = records::missing_blob_counts(conn, &visible)?;
    Ok(SelfGovernanceSummary {
        preset,
        acl,
        expires_at,
        revoked,
        has_admin_vault: local_admin_key_id.is_some(),
        local_admin_key_id,
        is_active_admin,
        missing_blobs,
        missing_bytes,
    })
}

pub(crate) struct ClusterSnapshot {
    pub(crate) local: LocalNode,
    pub(crate) gov_rev: i64,
    pub(crate) peers: Vec<PeerInfo>,
    pub(crate) gov_nodes: Vec<GovNodeRecord>,
    pub(crate) admins: Vec<GovAdminRecord>,
    pub(crate) self_gov_summary: SelfGovernanceSummary,
    pub(crate) hlc_drift_ms: i64,
}

impl Db {
    pub(crate) async fn local_node(&self) -> Result<LocalNode> {
        self.call(|s| load_local_node(&s.conn)).await
    }

    pub(crate) async fn public_node_identity(&self) -> Result<NodeIdentityExport> {
        let local = self.local_node().await?;
        Ok(NodeIdentityExport {
            node_id: local.node_id,
            node_pq_pubkey: local.node_pq_pubkey,
            iroh_endpoint_id: local.iroh_endpoint_id,
            name: local.name,
        })
    }

    pub(crate) async fn cluster_snapshot(&self) -> Result<ClusterSnapshot> {
        self.call(move |s| {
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
                load_self_gov_summary(&s.conn, &local, &s.ceiling, &admins, self_gov)?;
            let drift = s.hlc_drift_ms();
            Ok(ClusterSnapshot {
                local,
                gov_rev,
                peers,
                gov_nodes,
                admins,
                self_gov_summary,
                hlc_drift_ms: drift,
            })
        })
        .await
    }

    pub(crate) async fn patch_local_node(
        &self,
        name: Option<String>,
        description: Option<String>,
        domain: Option<String>,
        eager_seed: Option<bool>,
    ) -> Result<(LocalNode, i64, SelfGovernanceSummary)> {
        let public_meta = name.is_some() || description.is_some() || domain.is_some();
        if !public_meta && eager_seed.is_none() {
            return Err(Error::bad(
                "expected name, description, domain, or eager_seed",
            ));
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
                    update_self_meta(tx, name, description, domain)
                } else {
                    load_local_node(tx)
                }
            },
            move |s, updated| {
                if public_meta {
                    s.sync_tx.notify_self_meta();
                }
                let admins = gov::list_gov_admins(&s.conn)?;
                let self_gov = gov::load_gov_node(&s.conn, &updated.node_id)?;
                let summary = load_self_gov_summary(
                    &s.conn,
                    &updated,
                    &s.ceiling,
                    &admins,
                    self_gov.as_ref(),
                )?;
                Ok((updated, s.hlc_drift_ms(), summary))
            },
        )
        .await
    }

    pub(crate) async fn authorized_api_peer(&self, target_id: String) -> Result<PeerInfo> {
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
            let Some(peer) = list_peers(&s.conn)?
                .into_iter()
                .find(|p| p.node_id == target_id)
            else {
                return Err(Error::not_found("node not found"));
            };
            let Some(target_gov) = gov::load_gov_node(&s.conn, &target_id)? else {
                return Err(Error::forbidden(
                    "target node is not admitted in cluster governance",
                ));
            };
            if !target_gov.is_active() {
                return Err(Error::forbidden("target node is revoked or expired"));
            }
            let self_acl = gov::self_effective_acl(&s.conn, &s.ceiling)?;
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
        .await
    }
}
