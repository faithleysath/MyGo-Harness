use crate::{
    Error, Result,
    cluster::{
        gov,
        identity::{load_local_node, upsert_peer},
    },
    store::Db,
};
use mygo_trust::identity::PeerInfo;
impl Db {
    pub async fn check_control_peer(&self, generation: i64, peer_id: String) -> Result<()> {
        self.call(move |s| {
            gov::authorize(&s.conn, &peer_id, generation)?;
            Ok(())
        })
        .await
    }

    pub async fn register_connected_peer(&self, mgen: i64, remote_peer: PeerInfo) -> Result<()> {
        self.call(move |s| {
            s.transaction(|tx| {
                let local = load_local_node(tx.conn)?;
                if local.membership_gen != mgen {
                    return Err(Error::conflict("membership changed during register"));
                }
                gov::active_peer(tx, &local.node_id)?;
                gov::active_peer(tx, &remote_peer.node_id)?;
                let now = mygo_base::utc::now_ms();
                upsert_peer(tx, &local.node_id, &remote_peer, now)?;
                Ok(())
            })
        })
        .await
    }
}
