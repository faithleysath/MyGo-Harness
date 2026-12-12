use super::{
    self as gov, GovAction, LocalAdminVaultRecord, OfflineGrantWire, ReplayOutcome, VerifiedEvents,
    allocate_local_admin_seq, encode_offline_grant, load_gov_node, max_root_seq,
};
use crate::{
    Error, Result,
    cluster::{
        EndpointAddr,
        identity::{self, LocalNode, PeerInfo},
    },
    store::{Db, DbTx, Store},
};
use rusqlite::{OptionalExtension, params};

pub(crate) struct LockedAdmin {
    cluster_id: String,
    admin_key_id: String,
    envelope: Vec<u8>,
}

impl LockedAdmin {
    pub(crate) fn unlock(
        self,
        passphrase: &str,
    ) -> Result<(String, mygo_trust::crypto::UnlockedAdmin)> {
        let admin = mygo_trust::crypto::unlock_admin(
            &self.cluster_id,
            &self.admin_key_id,
            passphrase,
            &self.envelope,
        )?;
        Ok((self.admin_key_id, admin))
    }
}

impl LocalAdminVaultRecord {
    pub(in crate::cluster) fn insert(&self, tx: &DbTx<'_>) -> Result<()> {
        tx.conn.execute(
            "INSERT INTO local_admin_vault(
                admin_key_id, cluster_id, alg, public_key, vault_envelope, next_admin_seq, created_at
             ) VALUES(?1,?2,?3,?4,?5,1,?6)",
            params![
                self.admin_key_id,
                self.cluster_id,
                self.public_key.alg as i64,
                self.public_key.bytes,
                self.vault_envelope,
                self.created_at,
            ],
        )?;
        Ok(())
    }
}

pub(crate) struct AdminEvent {
    pub(crate) generation: i64,
    pub(crate) event_id: String,
    pub(crate) verified: VerifiedEvents,
}

impl AdminEvent {
    fn apply(self, tx: &mut DbTx<'_>) -> Result<(String, ReplayOutcome)> {
        identity::assert_membership_gen(tx, self.generation)?;
        Ok((self.event_id, gov::insert_verified(tx, self.verified)?.1))
    }
}

impl Store {
    fn reserve_admin_stamp(&mut self, aid: &str) -> Result<(u64, String)> {
        self.transaction(|tx| Ok((allocate_local_admin_seq(tx.conn, aid)?, tx.tick_hlc()?)))
    }
}

impl Db {
    pub(crate) async fn active_admin_vault(&self) -> Result<(LocalNode, LockedAdmin, u64)> {
        self.call(|s| {
            let local = identity::load_local_node(&s.conn)?;
            if !local.is_clustered() {
                return Err(Error::bad("node is not in a cluster"));
            }
            let vault = s
                .conn
                .prepare_cached(
                    "SELECT admin_key_id, vault_envelope FROM local_admin_vault
                     WHERE cluster_id=?1 LIMIT 1",
                )?
                .query_row([&local.cluster_id], |r| {
                    Ok(LockedAdmin {
                        admin_key_id: r.get(0)?,
                        cluster_id: local.cluster_id.clone(),
                        envelope: r.get(1)?,
                    })
                })
                .optional()?
                .ok_or_else(|| Error::forbidden("this node does not hold an admin key vault"))?;
            let active = gov::list_gov_admins(&s.conn)?.into_iter().any(|a| {
                a.admin_key_id == vault.admin_key_id
                    && !a.revoked
                    && a.expires_at.is_none_or(|exp| crate::utc::now_ms() < exp)
            });
            if !active {
                return Err(Error::forbidden(
                    "local admin key is not authorized or has been revoked",
                ));
            }
            let root_epoch = max_root_seq(&s.conn, &local.cluster_id)?;
            Ok((local, vault, root_epoch))
        })
        .await
    }

    pub(crate) async fn save_admin_vault(
        &self,
        vault: LocalAdminVaultRecord,
        force: bool,
    ) -> Result<()> {
        self.write(
            move |tx| {
                if force {
                    tx.execute(
                        "DELETE FROM local_admin_vault WHERE cluster_id=?1",
                        [&vault.cluster_id],
                    )?;
                } else if tx
                    .prepare_cached("SELECT 1 FROM local_admin_vault WHERE cluster_id=?")?
                    .exists([&vault.cluster_id])?
                {
                    return Err(Error::conflict(
                        "admin vault already exists for this cluster",
                    ));
                }
                vault.insert(tx)
            },
            |s, ()| {
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok(())
            },
        )
        .await
    }

    pub(crate) async fn reserve_ticket(&self, aid: String) -> Result<(u64, String)> {
        self.call(move |s| s.reserve_admin_stamp(&aid)).await
    }

    pub(crate) async fn prepare_admin_event(
        &self,
        aid: String,
        action: GovAction,
    ) -> Result<(u64, String, GovAction)> {
        self.call(move |s| {
            let conn = &s.conn;
            match &action {
                GovAction::AdmitNode { .. } => (),
                GovAction::UpdateNodeAcl { node_id, .. } => {
                    let target = load_gov_node(conn, node_id)?
                        .ok_or_else(|| Error::not_found("node not found in governance"))?;
                    if target.revoked {
                        return Err(Error::conflict("cannot update ACL of a revoked node"));
                    }
                    if gov::list_gov_admins(conn)?
                        .iter()
                        .any(|a| !a.revoked && a.bound_node_id == *node_id && a.admin_key_id != aid)
                    {
                        return Err(Error::forbidden(
                            "only the Root key can modify another Admin node",
                        ));
                    }
                }
                GovAction::RevokeNode { node_id, .. } => {
                    if load_gov_node(conn, node_id)?.is_none() {
                        return Err(Error::not_found("node not found in governance"));
                    }
                    if gov::list_gov_admins(conn)?
                        .iter()
                        .any(|a| !a.revoked && a.bound_node_id == *node_id)
                    {
                        return Err(Error::forbidden(
                            "only the Root key can revoke an Admin node",
                        ));
                    }
                }
                _ => return Err(Error::forbidden("invalid Admin governance action")),
            }
            let (seq, hlc) = s.reserve_admin_stamp(&aid)?;
            Ok((seq, hlc, action))
        })
        .await
    }

    pub(crate) async fn commit_node_change(
        &self,
        event: AdminEvent,
        revoke: Option<String>,
    ) -> Result<ReplayOutcome> {
        self.write(
            move |tx| {
                let (_, out) = event.apply(tx)?;
                if let Some(peer) = revoke {
                    identity::purge_peer_local_records(tx, &peer)?;
                }
                Ok(out)
            },
            |s, res| {
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok(res)
            },
        )
        .await
    }

    pub(crate) async fn commit_offline_grant(
        &self,
        event: AdminEvent,
        proof_target: String,
        endpoint_addr: EndpointAddr,
        bootstrap_peers: Vec<PeerInfo>,
    ) -> Result<String> {
        self.write(
            move |tx| {
                let (event_id, _) = event.apply(tx)?;
                // Encoding and its size check must still be able to roll back admission.
                let issuer = identity::load_local_node(tx)?;
                if !gov::load_gov_node(tx, &proof_target)?
                    .is_some_and(|n| n.is_active() && n.last_event_id == event_id)
                {
                    return Err(Error::conflict("grant did not admit target"));
                }
                encode_offline_grant(&OfflineGrantWire {
                    cluster_id: issuer.cluster_id.clone(),
                    root_pubkey: issuer
                        .root_pubkey
                        .clone()
                        .ok_or_else(|| Error::conflict("missing cluster root"))?,
                    issuer_peer: identity::self_peer_info(&issuer, &endpoint_addr),
                    bootstrap_peers,
                    gov_events: gov::admission_proof(
                        tx,
                        &issuer.cluster_id,
                        &[tx.node_id, &proof_target],
                    )?,
                })
            },
            |s, grant| {
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok(grant)
            },
        )
        .await
    }
}
