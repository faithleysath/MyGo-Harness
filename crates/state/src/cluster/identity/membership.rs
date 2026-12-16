use super::peers::upsert_peer;
use super::{JoinOutcome, LocalNode, load_local_node};
use crate::{
    Error, Result,
    cluster::gov,
    store::{Db, DbTx},
};
use mygo_trust::{gov::Verified, identity::PeerInfo};
use rusqlite::params;
fn clear_cluster_state_tables(tx: &DbTx<'_>) -> Result<()> {
    crate::cluster::records::reset(tx)?;
    let conn = tx.conn;
    conn.execute("UPDATE local_node SET owner_key_vault=NULL", [])?;
    conn.execute("DELETE FROM cluster_membership", [])?;
    conn.execute("DELETE FROM cluster_peers", [])?;
    Ok(())
}

fn apply_init_cluster(tx: &mut DbTx<'_>, genesis: Verified) -> Result<i64> {
    let cluster_id = mygo_trust::crypto::derive_cluster_id(&genesis.list().owner_pubkey)?;
    let local = load_local_node(tx.conn)?;
    if local.is_clustered() {
        return Err(Error::conflict(
            "node already belongs to a cluster; leave the current cluster first",
        ));
    }
    let next_gen = local.membership_gen + 1;
    clear_cluster_state_tables(tx)?;
    tx.execute(
        "UPDATE local_node SET cluster_id=?,membership_gen=? WHERE id=1",
        params![cluster_id, next_gen],
    )?;
    gov::install(tx, genesis)?;
    gov::active_peer(tx, &local.node_id)?;
    crate::cluster::records::initialize(tx)?;
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok(next_gen)
}

fn apply_join_cluster(tx: &mut DbTx<'_>, join: JoinCluster) -> Result<(i64, JoinOutcome)> {
    let JoinCluster {
        cluster_id,
        issuer_peer,
        membership,
        force,
    } = join;
    let local = load_local_node(tx.conn)?;
    if local.cluster_id == cluster_id {
        return Err(Error::conflict("cluster changed during admission"));
    }
    if local.is_clustered() && !force {
        return Err(Error::conflict(
            "node already belongs to another cluster; pass force=true to switch clusters",
        ));
    }
    let next_gen = local.membership_gen + 1;
    clear_cluster_state_tables(tx)?;
    tx.execute(
        "UPDATE local_node SET cluster_id=?,membership_gen=? WHERE id=1",
        params![cluster_id, next_gen],
    )?;
    gov::install(tx, membership)?;
    gov::active_peer(tx, &local.node_id)?;
    gov::active_peer(tx, &issuer_peer.node_id)?;
    crate::cluster::records::initialize(tx)?;
    let now = mygo_base::utc::now_ms();
    upsert_peer(tx, &local.node_id, &issuer_peer, now)?;
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok((
        next_gen,
        JoinOutcome {
            cluster_id,
            peer: issuer_peer,
        },
    ))
}

fn apply_leave(tx: &mut DbTx<'_>) -> Result<(i64, LocalNode)> {
    let local = load_local_node(tx.conn)?;
    let next_gen = local.membership_gen + 1;
    clear_cluster_state_tables(tx)?;
    tx.conn.execute(
        "UPDATE local_node
         SET cluster_id='',membership_gen=?1 WHERE id=1",
        params![next_gen],
    )?;
    tx.stage_peers_changed();
    let updated = load_local_node(tx.conn)?;
    Ok((next_gen, updated))
}

pub struct JoinCluster {
    pub cluster_id: String,
    pub issuer_peer: PeerInfo,
    pub membership: Verified,
    pub force: bool,
}

impl Db {
    pub async fn commit_genesis(
        &self,
        genesis: Verified,
        vault: String,
        activate: impl FnOnce(i64) + Send + 'static,
    ) -> Result<()> {
        self.write(
            move |tx| {
                let generation = apply_init_cluster(tx, genesis)?;
                tx.execute(
                    "UPDATE local_node SET owner_key_vault=? WHERE id=1",
                    [vault.as_bytes()],
                )?;
                Ok(generation)
            },
            move |s, generation| {
                activate(generation);
                s.presence.clear_all_remote();
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok(())
            },
        )
        .await
    }

    pub async fn current_join_outcome(
        &self,
        peer: PeerInfo,
        generation: i64,
    ) -> Result<JoinOutcome> {
        self.call(move |s| {
            s.transaction(|tx| {
                super::assert_membership_gen(tx, generation)?;
                let local = load_local_node(tx)?;
                gov::active_peer(tx, &local.node_id)?;
                gov::active_peer(tx, &peer.node_id)?;
                let now = mygo_base::utc::now_ms();
                upsert_peer(tx, &local.node_id, &peer, now)?;
                Ok(JoinOutcome {
                    cluster_id: local.cluster_id,
                    peer,
                })
            })
        })
        .await
    }
    pub async fn join_cluster(&self, join: JoinCluster) -> Result<(i64, JoinOutcome)> {
        self.write(
            move |tx| apply_join_cluster(tx, join),
            move |s, (next_gen, outcome)| {
                s.presence.clear_all_remote();
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok((next_gen, outcome))
            },
        )
        .await
    }

    pub async fn leave_cluster(&self) -> Result<(i64, LocalNode)> {
        self.write(apply_leave, move |s, res| {
            s.presence.clear_all_remote();
            s.publish_global("cluster.updated", serde_json::json!({}));
            Ok(res)
        })
        .await
    }
}
