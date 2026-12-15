use crate::{
    Error, Result,
    cluster::{
        gov,
        identity::{self, list_peers, load_local_node, upsert_peer_if_gen_with_live},
    },
    store::Db,
};
use mygo_trust::identity::PeerInfo;
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
};

pub struct BootstrapPath {
    pub addr: Option<SocketAddr>,
    pub rtt_ms: f64,
}

impl Db {
    pub async fn saved_public_addrs(&self) -> Result<Vec<SocketAddr>> {
        self.call(|s| Ok(load_local_node(&s.conn)?.last_public_addrs))
            .await
    }

    pub async fn save_public_addrs(&self, addrs: Vec<SocketAddr>) -> Result<bool> {
        self.call(move |s| identity::save_local_public_addrs(&s.conn, &addrs))
            .await
    }

    pub async fn reconnect_peers(&self) -> Result<Vec<PeerInfo>> {
        self.call(|s| list_peers(&s.conn)).await
    }

    pub async fn peer_advertises_ip(&self, peer_id: String, target_ip: Ipv4Addr) -> Result<bool> {
        self.call(move |s| {
            let peers = list_peers(&s.conn)?;
            Ok(peers.into_iter().any(|p| {
                p.node_id == peer_id
                    && p.addrs.iter().any(|a| {
                        a.strip_prefix("ip:")
                            .and_then(|raw| raw.parse::<SocketAddr>().ok())
                            .is_some_and(|sa| sa.ip() == IpAddr::V4(target_ip))
                    })
            }))
        })
        .await
    }

    pub async fn bootstrap_candidates(
        &self,
        mut online: HashMap<String, BootstrapPath>,
    ) -> Result<Vec<(PeerInfo, BootstrapPath)>> {
        self.call(move |s| {
            let mut out = Vec::new();
            for p in list_peers(&s.conn)? {
                if let Some(path) = online.remove(&p.node_id) {
                    out.push((p, path));
                }
            }
            Ok(out)
        })
        .await
    }

    pub async fn check_control_peer(&self, generation: i64, peer_id: String) -> Result<()> {
        self.call(move |s| {
            gov::authorize(&s.conn, &peer_id, generation)?;
            Ok(())
        })
        .await
    }

    pub async fn register_connected_peer(
        &self,
        mgen: i64,
        remote_peer: PeerInfo,
        live_direct: Option<SocketAddr>,
    ) -> Result<()> {
        self.call(move |s| {
            s.transaction(|tx| {
                let local = load_local_node(tx.conn)?;
                if local.membership_gen != mgen {
                    return Err(Error::conflict("membership changed during register"));
                }
                gov::active_peer(tx, &local.node_id)?;
                gov::active_peer(tx, &remote_peer.node_id)?;
                let now = mygo_base::utc::now_ms();
                upsert_peer_if_gen_with_live(
                    tx,
                    &local.node_id,
                    &remote_peer,
                    now,
                    true,
                    live_direct,
                    mgen,
                )?;
                Ok(())
            })
        })
        .await
    }
}
