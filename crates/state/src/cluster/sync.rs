pub mod blob_state;
pub mod config_records;
pub mod dialogue;
pub mod index;
mod mcp_state;
pub mod metadata;
pub mod reconcile;

use mygo_trust::identity::PeerInfo;
use mygo_types::id::BranchId;
use std::net::SocketAddr;

use crate::{
    Error, Result,
    cluster::{
        EndpointAddr, gov,
        identity::{
            MAX_PEX_PEERS, list_peers, load_local_node, sample_peers_for_pex, self_peer_info,
            upsert_peer_if_gen, upsert_peer_if_gen_with_live,
        },
    },
    store::Db,
};

// The SQLite job and the data frame must agree on a bounded read size.
pub const MAX_CHUNK_BYTES: usize = 2 * 1024 * 1024;

impl Db {
    pub async fn check_sync_peer(&self, peer: &str, mgen: i64) -> Result<()> {
        self.check_control_peer(mgen, peer.to_owned()).await
    }
    pub async fn reply_peer_exchange(
        &self,
        conn_gen: i64,
        addr: EndpointAddr,
        self_info: PeerInfo,
        peers: Vec<PeerInfo>,
        live_direct: Option<SocketAddr>,
    ) -> Result<(PeerInfo, Vec<PeerInfo>, bool)> {
        self.call(move |s| {
            let (local, changed) = s.transaction(|tx| {
                let local = load_local_node(tx.conn)?;
                if local.membership_gen != conn_gen {
                    return Err(Error::conflict("membership changed during PEX"));
                }
                gov::authorize(tx, &self_info.node_id, conn_gen)?;
                let changed = apply_pex_peers(
                    tx,
                    &local.node_id,
                    &self_info,
                    &peers,
                    live_direct,
                    conn_gen,
                )?;
                Ok((local, changed))
            })?;
            let my_peers = sample_peers_for_pex(list_peers(&s.conn)?, MAX_PEX_PEERS);
            Ok((self_peer_info(&local, &addr), my_peers, changed))
        })
        .await
    }

    pub async fn prepare_peer_exchange(
        &self,
        peer: &str,
        mgen: i64,
        addr: EndpointAddr,
    ) -> Result<(PeerInfo, Vec<PeerInfo>, bool)> {
        let peer = peer.to_owned();
        self.call(move |s| {
            let local = load_local_node(&s.conn)?;
            if local.membership_gen != mgen {
                return Err(Error::conflict("membership changed"));
            }
            gov::authorize(&s.conn, &peer, mgen)?;
            let my_peers = sample_peers_for_pex(list_peers(&s.conn)?, MAX_PEX_PEERS);
            Ok((
                self_peer_info(&local, &addr),
                my_peers,
                s.ceiling.remote.relay,
            ))
        })
        .await
    }

    pub async fn accept_peer_exchange(
        &self,
        mgen: i64,
        self_info: PeerInfo,
        peers: Vec<PeerInfo>,
        live_direct: Option<SocketAddr>,
    ) -> Result<bool> {
        self.call(move |s| {
            s.transaction(|tx| {
                let local = load_local_node(tx.conn)?;
                if local.membership_gen != mgen {
                    return Ok(false);
                }
                gov::authorize(tx, &self_info.node_id, mgen)?;
                apply_pex_peers(tx, &local.node_id, &self_info, &peers, live_direct, mgen)
            })
        })
        .await
    }

    pub async fn require_sync_branch(&self, bid: BranchId) -> Result<()> {
        self.call(move |s| {
            s.conn
                .prepare_cached("SELECT 1 FROM branches WHERE id=?1 AND deleted=0")?
                .query_row([bid], |_| Ok(()))?;
            Ok(())
        })
        .await
    }
}

fn apply_pex_peers(
    tx: &mut crate::store::DbTx<'_>,
    local_node_id: &str,
    self_info: &PeerInfo,
    peers: &[PeerInfo],
    live_direct: Option<SocketAddr>,
    mgen: i64,
) -> Result<bool> {
    let now = mygo_base::utc::now_ms();
    let mut changed =
        upsert_peer_if_gen_with_live(tx, local_node_id, self_info, now, true, live_direct, mgen)?;
    for p in peers {
        changed |= upsert_peer_if_gen(tx, local_node_id, p, now, false, mgen)?;
    }
    Ok(changed)
}
