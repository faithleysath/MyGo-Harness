use super::auth::close_auth_failure;
use super::control::PeerStream;
use super::report::{conn_direct_remote_addr, conn_direct_rtt_ms, conn_global_remote_addr};
use super::{
    AuxConnMap, AuxKind, AuxLockMap, AuxPeerEntry, CLUSTER_ALPN, ClusterNet, DIAL_TIMEOUT,
    DialGuard, HANDSHAKE_TIMEOUT, PeerEntry, RECONNECT_INTERVAL,
};
use crate::{
    Error, Result,
    cluster::{
        DEFAULT_P2P_PORT,
        crypto::TaggedPubKey,
        gov::{self},
        identity::{
            PeerInfo, decode_endpoint_addr, extract_known_ports, list_peers, load_local_node,
            upsert_peer_if_gen_with_live,
        },
    },
};
use iroh::{
    Endpoint, EndpointAddr, EndpointId, TransportAddr,
    endpoint::{Connection, RecvStream, SendStream},
};
use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{Arc, Weak, atomic::Ordering},
};
use tokio_util::sync::CancellationToken;

impl ClusterNet {
    pub fn direct_peer_ids(&self, exclude: Option<&str>) -> Vec<String> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        let mut ids: Vec<String> = peers
            .iter()
            .filter(|(id, entry)| {
                exclude != Some(id.as_str())
                    && entry.membership_gen == current_gen
                    && entry.conn.close_reason().is_none()
                    && conn_direct_rtt_ms(&entry.conn).is_some()
            })
            .map(|(_, entry)| entry.conn.remote_id().to_string())
            .collect();
        ids.sort();
        ids
    }

    pub(super) fn with_active_peer<R>(
        &self,
        node_id: &str,
        f: impl FnOnce(&PeerEntry) -> R,
    ) -> Option<R> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        peers
            .get(node_id)
            .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
            .map(f)
    }

    pub fn peer_direct_rtt(&self, node_id: &str) -> Option<f64> {
        self.with_active_peer(node_id, |e| conn_direct_rtt_ms(&e.conn))
            .flatten()
    }

    fn peer_direct_rtt_by_iroh(&self, iroh_id: &str) -> Option<f64> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        let entry = peers.values().find(|e| {
            e.membership_gen == current_gen
                && e.conn.close_reason().is_none()
                && e.conn.remote_id().to_string() == iroh_id
        })?;
        conn_direct_rtt_ms(&entry.conn)
    }

    fn peer_iroh_id(&self, node_id: &str) -> Option<String> {
        self.with_active_peer(node_id, |e| e.conn.remote_id().to_string())
    }

    pub fn peer_direct_remote_addr(&self, node_id: &str) -> Option<SocketAddr> {
        self.with_active_peer(node_id, |e| conn_direct_remote_addr(&e.conn))
            .flatten()
    }

    pub fn peer_global_remote_addr(&self, node_id: &str) -> Option<SocketAddr> {
        self.with_active_peer(node_id, |e| conn_global_remote_addr(&e.conn))
            .flatten()
    }

    pub fn update_peer_helpers(
        &self,
        helper_node_id: &str,
        direct_iroh_peers: Vec<String>,
    ) -> bool {
        let Some(helper_iroh_id) = self.peer_iroh_id(helper_node_id) else {
            return false;
        };
        if self.peer_direct_rtt(helper_node_id).is_none() {
            self.relay_hub.remove_helper(&helper_iroh_id);
            return false;
        }
        let online_irohs: HashSet<String> = {
            let current_gen = self.membership_gen();
            let peers = self.peers.lock().unwrap();
            peers
                .values()
                .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
                .map(|e| e.conn.remote_id().to_string())
                .collect()
        };
        let has_offline_target = direct_iroh_peers
            .iter()
            .any(|id| id != &self.local_iroh_id && !online_irohs.contains(id));
        self.relay_hub
            .update_helper_targets(&helper_iroh_id, direct_iroh_peers);
        has_offline_target
    }

    pub(super) async fn build_dial_addr(
        &self,
        peer: &PeerInfo,
        include_peer_relay: bool,
    ) -> Result<EndpointAddr> {
        let mut addr = decode_endpoint_addr(&peer.iroh_endpoint_id, &peer.addrs)?;
        if !peer.domain.is_empty() {
            let known_ports = extract_known_ports(&peer.addrs);
            let resolved = self
                .dns
                .resolve(
                    &peer.domain,
                    &known_ports,
                    DEFAULT_P2P_PORT,
                    self.config.local_only,
                )
                .await;
            for sa in resolved {
                addr = addr.with_ip_addr(sa);
            }
        }
        if include_peer_relay {
            if let Ok(peer_ep) = peer.iroh_endpoint_id.parse::<EndpointId>()
                && let Some(nat4_addr) = self.punch_hub.active_addr_for_peer(peer_ep)
            {
                addr = addr.with_addrs([TransportAddr::Custom(nat4_addr)]);
            }
            let relay_addrs = self
                .relay_hub
                .pick_relay_addrs(&peer.iroh_endpoint_id, |h| self.peer_direct_rtt_by_iroh(h));
            if !relay_addrs.is_empty() {
                addr = addr.with_addrs(relay_addrs.into_iter().map(TransportAddr::Custom));
            }
        }
        Ok(addr)
    }
}

impl ClusterNet {
    pub fn take_connected_peers(&self) -> Vec<String> {
        self.connected_peers.lock().unwrap().peers.drain().collect()
    }

    pub async fn wait_peer_connected(&self) {
        self.connect_notify.notified().await;
    }

    pub fn online_peer_ids(&self) -> Vec<String> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        let mut ids: Vec<String> = peers
            .iter()
            .filter(|(_, entry)| {
                entry.membership_gen == current_gen && entry.conn.close_reason().is_none()
            })
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    }

    pub fn is_peer_online(&self, node_id: &str) -> bool {
        self.with_active_peer(node_id, |_| ()).is_some()
    }

    pub fn get_connection(&self, node_id: &str, current_gen: i64) -> Option<Connection> {
        let peers = self.peers.lock().unwrap();
        if self.membership_gen() != current_gen {
            return None;
        }
        peers
            .get(node_id)
            .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
            .map(|e| e.conn.clone())
    }

    fn notify_peer_offline(&self, node_id: &str, remote_ep: Option<EndpointId>) {
        self.clear_aux_for_peer(AuxKind::Cap, node_id, 3, b"peer offline");
        self.clear_aux_for_peer(AuxKind::Exec, node_id, 3, b"peer offline");
        if let Some(ep) = remote_ep {
            self.relay_hub.unregister_peer(&ep.to_string());
        }
        self.punch_hub.unregister_peer(node_id, remote_ep);
        self.known_public_witness_peers
            .lock()
            .unwrap()
            .remove(node_id);
        self.connected_peers.lock().unwrap().peers.remove(node_id);
        self.peer_rpc_sems.remove(node_id);
        let plane = self
            .exec_plane
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade);
        if let Some(plane) = plane {
            plane.on_peer_offline(node_id);
        }
    }

    pub fn wake_dialer(&self) {
        if self.endpoint().is_some() {
            self.dial_wake.notify_one();
        }
    }

    pub fn switch_membership(
        &self,
        new_gen: i64,
        cluster_id: String,
        root_pubkey: Option<TaggedPubKey>,
    ) {
        let old_cancel = {
            let mut st = self.auth.lock().unwrap();
            st.cluster_id = cluster_id;
            st.root_pubkey = root_pubkey;
            st.membership_gen = new_gen;
            self.membership_gen_fast.store(new_gen, Ordering::Release);
            std::mem::replace(&mut st.gen_cancel, self.stopping.child_token())
        };
        old_cancel.cancel();
        self.active_tickets.lock().unwrap().clear();
        let entries: Vec<PeerEntry> = self.peers.lock().unwrap().drain().map(|(_, v)| v).collect();
        for entry in entries {
            entry.conn.close(2u32.into(), b"cluster changed");
        }
        self.drain_aux_all(AuxKind::Cap, 2, b"cluster changed");
        self.drain_aux_all(AuxKind::Exec, 2, b"cluster changed");
        self.relay_hub.clear_all();
        self.punch_hub.clear_all();
        self.known_public_witness_peers.lock().unwrap().clear();
        *self.verified_nat1_ip.lock().unwrap() = None;
        self.dialing.lock().unwrap().clear();
        self.peer_rpc_sems.clear();
        self.connected_peers.lock().unwrap().peers.clear();
        let plane = self
            .exec_plane
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade);
        if let Some(plane) = plane {
            plane.on_membership_switched();
        }
        self.dial_wake.notify_one();
    }

    pub fn disconnect_peer(&self, node_id: &str) {
        let ep = if let Some(entry) = self.peers.lock().unwrap().remove(node_id) {
            let ep = entry.conn.remote_id();
            entry.conn.close(3u32.into(), b"peer removed");
            Some(ep)
        } else {
            None
        };
        self.notify_peer_offline(node_id, ep);
    }

    pub fn disconnect_all_peers(&self, reason: &[u8]) {
        let entries: Vec<(String, PeerEntry)> = self.peers.lock().unwrap().drain().collect();
        for (nid, entry) in entries {
            let ep = entry.conn.remote_id();
            entry.conn.close(3u32.into(), reason);
            self.notify_peer_offline(&nid, Some(ep));
        }
        self.drain_aux_all(AuxKind::Cap, 3, reason);
        self.drain_aux_all(AuxKind::Exec, 3, reason);
    }
}

impl ClusterNet {
    pub(super) async fn accept_loop(self: Arc<Self>, endpoint: Endpoint) {
        loop {
            let incoming = tokio::select! {
                _ = self.stopping.cancelled() => break,
                inc = endpoint.accept() => match inc {
                    Some(inc) => inc,
                    None => break,
                },
            };
            let net = self.clone();
            self.tasks.spawn(async move {
                let stop = net.stopping.clone();
                let res = tokio::select! {
                    _ = stop.cancelled() => return,
                    conn_res = async {
                        let connecting = incoming.accept().map_err(|_| ())?;
                        connecting.await.map_err(|_| ())
                    } => conn_res,
                };
                if let Ok(conn) = res {
                    net.handle_incoming_conn(conn).await;
                }
            });
        }
    }

    pub(super) async fn dial_loop(self: Arc<Self>, endpoint: Endpoint) {
        loop {
            if self.stopping.is_cancelled() || endpoint.is_closed() {
                return;
            }
            let (mgen, cluster_id, _, gen_cancel) = self.auth_context();
            if cluster_id.is_empty() {
                tokio::select! {
                    _ = self.stopping.cancelled() => return,
                    _ = endpoint.closed() => return,
                    _ = self.dial_wake.notified() => (),
                    _ = tokio::time::sleep(RECONNECT_INTERVAL) => (),
                }
                continue;
            }
            let peers = match self.db.call(|s| list_peers(&s.conn)).await {
                Ok(p) => p,
                Err(_) => break,
            };
            if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
                continue;
            }
            for peer in peers {
                if self.stopping.is_cancelled() || endpoint.is_closed() {
                    return;
                }
                if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
                    break;
                }
                if peer.node_id == self.local.node_id
                    || peer.iroh_endpoint_id.is_empty()
                    || self.is_peer_online(&peer.node_id)
                {
                    continue;
                }
                {
                    let mut dialing = self.dialing.lock().unwrap();
                    if !dialing.insert(peer.node_id.clone()) {
                        continue;
                    }
                }
                let guard = DialGuard {
                    net: self.clone(),
                    peer_id: peer.node_id.clone(),
                };
                let net = self.clone();
                let endpoint = endpoint.clone();
                self.tasks.spawn(async move {
                    let _guard = guard;
                    let _ = net.dial_peer(&endpoint, &peer).await;
                });
            }
            tokio::select! {
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = self.dial_wake.notified() => (),
                _ = tokio::time::sleep(RECONNECT_INTERVAL) => (),
            }
        }
    }

    async fn dial_peer(self: &Arc<Self>, endpoint: &Endpoint, peer: &PeerInfo) -> Result<()> {
        if peer.node_id == self.local.node_id
            || peer.iroh_endpoint_id.is_empty()
            || self.is_peer_online(&peer.node_id)
        {
            return Ok(());
        }
        let (mgen, cluster_id, root_pubkey, gen_cancel) = self.auth_context();
        let Some(root_pk) = root_pubkey else {
            return Ok(());
        };
        let addr = self.build_dial_addr(peer, true).await?;
        let conn = tokio::select! {
            _ = gen_cancel.cancelled() => return Err(Error::conflict("membership changed during dial")),
            res = tokio::time::timeout(DIAL_TIMEOUT, endpoint.connect(addr, CLUSTER_ALPN)) => {
                match res {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(e)) => {
                        self.dns.invalidate(&peer.domain);
                        return Err(Error::internal(format!("dial failed: {e}")));
                    }
                    Err(_) => {
                        self.dns.invalidate(&peer.domain);
                        return Err(Error::internal("dial timed out"));
                    }
                }
            }
        };
        let remote_ep = conn.remote_id().to_string();
        if remote_ep != peer.iroh_endpoint_id {
            conn.close(1u32.into(), b"endpoint id mismatch");
            return Err(Error::bad("peer transport identity mismatch"));
        }
        let res = tokio::select! {
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return Err(Error::conflict("membership changed during handshake"));
            }
            r = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_outbound(
                    &conn,
                    CLUSTER_ALPN,
                    &cluster_id,
                    &root_pk,
                    Some(&peer.node_id),
                    b"mygo-auth-srv",
                    b"mygo-auth-cli",
                ),
            ) => r,
        };
        let (remote_peer, observed) = match res {
            Ok(Ok(info)) => info,
            Ok(Err(e)) => {
                close_auth_failure(&conn, &e);
                return Err(e);
            }
            Err(_) => {
                conn.close(1u32.into(), b"auth timeout");
                return Err(Error::internal("cluster auth timed out"));
            }
        };
        self.record_observed_addr(observed.as_deref()).await;
        self.register_peer_conn(conn, remote_peer, true, mgen, gen_cancel)
            .await;
        Ok(())
    }
}

impl ClusterNet {
    fn aux_maps(&self, kind: AuxKind) -> (&AuxConnMap, &AuxLockMap) {
        match kind {
            AuxKind::Cap => (&self.cap_peers, &self.cap_dial_locks),
            AuxKind::Exec => (&self.exec_peers, &self.exec_dial_locks),
        }
    }

    fn clear_aux_for_peer(&self, kind: AuxKind, node_id: &str, code: u32, reason: &[u8]) {
        let (peers_map, locks_map) = self.aux_maps(kind);
        if let Some(entries) = peers_map.lock().unwrap().remove(node_id) {
            for entry in entries {
                entry.peer_cancel.cancel();
                entry.conn.close(code.into(), reason);
            }
        }
        locks_map.remove(node_id);
    }

    pub(super) fn drain_aux_all(&self, kind: AuxKind, code: u32, reason: &[u8]) {
        let (peers_map, locks_map) = self.aux_maps(kind);
        let entries: Vec<AuxPeerEntry> = peers_map
            .lock()
            .unwrap()
            .drain()
            .flat_map(|(_, v)| v)
            .collect();
        for entry in entries {
            entry.peer_cancel.cancel();
            entry.conn.close(code.into(), reason);
        }
        locks_map.clear();
    }

    fn aux_dial_lock(&self, kind: AuxKind, node_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let (_, locks_map) = self.aux_maps(kind);
        locks_map.get_or_insert_with(node_id, || tokio::sync::Mutex::new(()))
    }

    fn pick_aux_conn(
        &self,
        kind: AuxKind,
        node_id: &str,
        mgen: i64,
    ) -> Option<(Connection, CancellationToken)> {
        let (peers_map, _) = self.aux_maps(kind);
        let mut peers = peers_map.lock().unwrap();
        let list = peers.get_mut(node_id)?;
        list.retain(|e| {
            e.membership_gen == mgen
                && !e.peer_cancel.is_cancelled()
                && e.conn.close_reason().is_none()
        });
        if list.is_empty() {
            peers.remove(node_id);
            return None;
        }
        let entry = list.last()?;
        Some((entry.conn.clone(), entry.peer_cancel.clone()))
    }

    fn evict_aux_conn(&self, kind: AuxKind, node_id: &str, conn: &Connection) {
        let (peers_map, _) = self.aux_maps(kind);
        let mut peers = peers_map.lock().unwrap();
        if let Some(list) = peers.get_mut(node_id) {
            let sid = conn.stable_id();
            list.retain(|e| {
                if e.conn.stable_id() == sid {
                    e.peer_cancel.cancel();
                    false
                } else {
                    true
                }
            });
            if list.is_empty() {
                peers.remove(node_id);
            }
        }
    }

    pub fn evict_exec_conn(&self, node_id: &str, conn: &Connection) {
        self.evict_aux_conn(AuxKind::Exec, node_id, conn);
    }

    // Reacquisition is confined to CAP stream opening: no application bytes
    // have been sent. Once these halves are returned the caller owns delivery.
    pub(in crate::cluster) async fn open_aux_stream(
        self: &Arc<Self>,
        kind: AuxKind,
        peer: &PeerInfo,
        cancel: &CancellationToken,
    ) -> std::result::Result<(Connection, CancellationToken, SendStream, RecvStream), String> {
        let mut retry = matches!(kind, AuxKind::Cap);
        loop {
            let (conn, revoked) = self.get_or_dial_aux_connection(kind, peer, cancel).await?;
            if matches!(kind, AuxKind::Exec) && revoked.is_cancelled() {
                return Err(format!("connection to '{}' closed", peer.name));
            }
            let stream = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err("cancelled".into()),
                _ = revoked.cancelled() => match kind {
                    AuxKind::Exec => return Err("peer disconnected".into()),
                    AuxKind::Cap => Err("peer cap connection closed".into()),
                },
                result = conn.open_bi() => result.map_err(|e| e.to_string()),
            };
            match stream {
                Ok((send, recv)) => return Ok((conn, revoked, send, recv)),
                Err(error) => {
                    self.evict_aux_conn(kind, &peer.node_id, &conn);
                    if !retry {
                        return Err(match kind {
                            AuxKind::Cap => {
                                format!("failed to open stream to {}: {error}", peer.name)
                            }
                            AuxKind::Exec => format!("exec stream open failed: {error}"),
                        });
                    }
                    retry = false;
                }
            }
        }
    }

    async fn get_or_dial_aux_connection(
        self: &Arc<Self>,
        kind: AuxKind,
        peer: &PeerInfo,
        cancel: &CancellationToken,
    ) -> std::result::Result<(Connection, CancellationToken), String> {
        let tag = kind.tag();
        if cancel.is_cancelled() || self.stopping.is_cancelled() {
            return Err("cancelled".into());
        }
        if !self.is_peer_online(&peer.node_id) {
            return Err(format!("peer {} is offline", peer.node_id));
        }
        let (mgen, _, _, gen_cancel) = self.auth_context();
        if let Some(found) = self.pick_aux_conn(kind, &peer.node_id, mgen) {
            return Ok(found);
        }
        let lock = self.aux_dial_lock(kind, &peer.node_id);
        let _guard = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("cancelled".into()),
            _ = gen_cancel.cancelled() => return Err(format!("membership changed during {tag} dial")),
            g = lock.lock() => g,
        };
        if !self.is_peer_online(&peer.node_id) {
            return Err(format!("peer {} is offline", peer.node_id));
        }
        let (mgen, cluster_id, root_pubkey, gen_cancel) = self.auth_context();
        let Some(root_pk) = root_pubkey else {
            return Err("node is not in a cluster".into());
        };
        if let Some(found) = self.pick_aux_conn(kind, &peer.node_id, mgen) {
            return Ok(found);
        }
        let endpoint = self.endpoint().ok_or("cluster endpoint is offline")?;
        let addr = self
            .build_dial_addr(peer, true)
            .await
            .map_err(|e| e.to_string())?;
        let conn = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("cancelled".into()),
            _ = gen_cancel.cancelled() => return Err(format!("membership changed during {tag} dial")),
            res = tokio::time::timeout(DIAL_TIMEOUT, endpoint.connect(addr, kind.alpn())) => {
                match res {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(e)) => {
                        self.dns.invalidate(&peer.domain);
                        return Err(format!("{tag} dial to {} failed: {e}", peer.node_id));
                    }
                    Err(_) => {
                        self.dns.invalidate(&peer.domain);
                        return Err(format!("{tag} dial to {} timed out", peer.node_id));
                    }
                }
            }
        };
        if conn.remote_id().to_string() != peer.iroh_endpoint_id {
            conn.close(1u32.into(), b"endpoint id mismatch");
            return Err("peer transport identity mismatch".into());
        }
        let (srv_label, cli_label) = kind.auth_labels();
        let auth = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                conn.close(1u32.into(), b"cancelled");
                return Err("cancelled".into());
            }
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return Err(format!("membership changed during {tag} handshake"));
            }
            r = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_outbound(
                    &conn,
                    kind.alpn(),
                    &cluster_id,
                    &root_pk,
                    Some(&peer.node_id),
                    srv_label,
                    cli_label,
                ),
            ) => r,
        };
        match auth {
            Ok(Ok((_, observed))) => {
                self.record_observed_addr(observed.as_deref()).await;
            }
            Ok(Err(e)) => {
                close_auth_failure(&conn, &e);
                return Err(e.to_string());
            }
            Err(_) => {
                conn.close(1u32.into(), b"auth timeout");
                return Err(format!("{tag} auth timed out"));
            }
        }
        let peer_cancel = self
            .register_aux_conn(kind, conn.clone(), peer.node_id.clone(), mgen, gen_cancel)
            .ok_or_else(|| format!("membership changed during {tag} register"))?;
        Ok((conn, peer_cancel))
    }

    pub(super) fn register_aux_conn(
        self: &Arc<Self>,
        kind: AuxKind,
        conn: Connection,
        remote_id: String,
        mgen: i64,
        gen_cancel: CancellationToken,
    ) -> Option<CancellationToken> {
        if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
            conn.close(2u32.into(), b"cluster changed");
            return None;
        }
        let conn_id = self.next_conn_id.fetch_add(1, Ordering::AcqRel);
        let peer_cancel = gen_cancel.child_token();
        let evicted: Vec<AuxPeerEntry> = {
            if self.membership_gen() != mgen || gen_cancel.is_cancelled() {
                conn.close(2u32.into(), b"cluster changed");
                return None;
            }
            let (peers_map, _) = self.aux_maps(kind);
            let mut peers = peers_map.lock().unwrap();
            let list = peers.entry(remote_id.clone()).or_default();
            list.retain(|e| {
                e.membership_gen == mgen
                    && !e.peer_cancel.is_cancelled()
                    && e.conn.close_reason().is_none()
            });
            list.push(AuxPeerEntry {
                conn_id,
                membership_gen: mgen,
                conn: conn.clone(),
                peer_cancel: peer_cancel.clone(),
            });
            let excess = list.len().saturating_sub(kind.max_conns());
            if excess > 0 {
                list.drain(..excess).collect()
            } else {
                Vec::new()
            }
        };
        for old in evicted {
            old.peer_cancel.cancel();
            old.conn.close(4u32.into(), b"connection pool limit");
        }
        let net = self.clone();
        let pc = peer_cancel.clone();
        self.tasks.spawn(async move {
            loop {
                tokio::select! {
                    _ = net.stopping.cancelled() => break,
                    _ = pc.cancelled() => break,
                    _ = conn.closed() => break,
                    bi = conn.accept_bi() => {
                        match bi {
                            Ok((send, recv)) => {
                                let from = remote_id.clone();
                                let stream_cancel = pc.clone();
                                match kind {
                                    AuxKind::Cap => {
                                        let handler = net.cap_handler.lock().unwrap().as_ref().and_then(Weak::upgrade);
                                        net.tasks.spawn(async move {
                                            if let Some(handler) = handler {
                                                handler.handle_stream(from, send, recv, stream_cancel).await;
                                            }
                                        });
                                    }
                                    AuxKind::Exec => {
                                        let handler = net.exec_handler.lock().unwrap().as_ref().and_then(Weak::upgrade);
                                        net.tasks.spawn(async move {
                                            if let Some(handler) = handler {
                                                handler.handle_stream(from, send, recv, stream_cancel).await;
                                            }
                                        });
                                    }
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
            pc.cancel();
            let (peers_map, _) = net.aux_maps(kind);
            let mut peers = peers_map.lock().unwrap();
            if let Some(list) = peers.get_mut(&remote_id) {
                list.retain(|e| e.conn_id != conn_id);
                if list.is_empty() {
                    peers.remove(&remote_id);
                }
            }
        });
        Some(peer_cancel)
    }

    pub(super) async fn register_peer_conn(
        self: &Arc<Self>,
        conn: Connection,
        remote_peer: PeerInfo,
        is_outbound: bool,
        mgen: i64,
        gen_cancel: CancellationToken,
    ) {
        if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
            conn.close(2u32.into(), b"cluster changed");
            return;
        }
        let remote_id = remote_peer.node_id.clone();
        let remote_ep = conn.remote_id();
        let self_id = self.local.node_id.clone();
        let live_direct = conn_direct_remote_addr(&conn);
        let registered = self
            .db
            .call(move |s| {
                s.transaction(|tx| {
                    let local = load_local_node(tx.conn)?;
                    if local.membership_gen != mgen {
                        return Err(Error::conflict("membership changed during register"));
                    }
                    if !crate::cluster::identity::is_peer_active_in_gov(
                        tx.conn,
                        &remote_peer.node_id,
                    )? {
                        return Err(Error::bad("peer revoked"));
                    }
                    let now = crate::utc::now_ms();
                    upsert_peer_if_gen_with_live(
                        tx,
                        &self_id,
                        &remote_peer,
                        now,
                        true,
                        live_direct,
                        mgen,
                    )?;
                    Ok(())
                })
            })
            .await;
        if let Err(err) = registered {
            if err.1 == "peer revoked" {
                conn.close(3u32.into(), b"peer revoked");
            } else {
                conn.close(2u32.into(), b"cluster changed");
            }
            return;
        }
        if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
            conn.close(2u32.into(), b"cluster changed");
            return;
        }

        let conn_id = self.next_conn_id.fetch_add(1, Ordering::AcqRel);
        let old = {
            if self.membership_gen() != mgen || gen_cancel.is_cancelled() {
                conn.close(2u32.into(), b"cluster changed");
                return;
            }
            let mut peers = self.peers.lock().unwrap();
            if let Some(prev) = peers.get(&remote_id)
                && prev.membership_gen == mgen
                && prev.conn.close_reason().is_none()
            {
                let upgrades_to_direct =
                    conn_direct_rtt_ms(&prev.conn).is_none() && conn_direct_rtt_ms(&conn).is_some();
                if !upgrades_to_direct && prev.is_outbound != is_outbound {
                    let keep_prev = (self.local.node_id < remote_id) == prev.is_outbound;
                    if keep_prev {
                        conn.close(4u32.into(), b"duplicate connection");
                        return;
                    }
                }
            }
            peers.insert(
                remote_id.clone(),
                PeerEntry {
                    conn_id,
                    membership_gen: mgen,
                    conn: conn.clone(),
                    is_outbound,
                    connected_since: crate::utc::now_ms(),
                },
            )
        };
        if let Some(prev) = old {
            prev.conn.close(4u32.into(), b"superseded connection");
        }
        let relay_cancel = gen_cancel.child_token();
        self.relay_hub.register_peer_link(
            remote_ep,
            conn_id,
            conn.clone(),
            relay_cancel.clone(),
            &self.tasks,
        );
        let peer_count_now = {
            self.connected_peers
                .lock()
                .unwrap()
                .peers
                .insert(remote_id.clone());
            self.peers.lock().unwrap().len()
        };
        self.connect_notify.notify_one();
        // Refresh PEX with already-online peers so they learn about new direct peer-relay routes.
        if peer_count_now > 1 {
            self.signal.notify_self_meta();
        }

        let net = self.clone();
        let reader_remote = remote_id.clone();
        self.tasks.spawn(async move {
            loop {
                tokio::select! {
                    _ = net.stopping.cancelled() => break,
                    _ = gen_cancel.cancelled() => break,
                    _ = conn.closed() => break,
                    bi = conn.accept_bi() => {
                        match bi {
                            Ok((send, recv)) => {
                                let stream = PeerStream { from_peer: reader_remote.clone(), send, recv, conn_gen: mgen, gen_cancel: gen_cancel.clone() };
                                net.tasks.spawn(net.clone().handle_peer_stream(stream));
                            }
                            Err(_) => break,
                        }
                    }
                    uni = conn.accept_uni() => {
                        match uni {
                            Ok(recv) => {
                                let hub = net.relay_hub.clone();
                                let rc = relay_cancel.clone();
                                let n = net.clone();
                                net.tasks.spawn(async move {
                                    let ceiling = n.local.ceiling.clone();
                                    let allow_relay = n
                                        .db
                                        .call(move |s| {
                                            Ok(gov::self_effective_acl(&s.conn, &ceiling)?.allow_relay)
                                        })
                                        .await
                                        .unwrap_or(false);
                                    if !allow_relay {
                                        return;
                                    }
                                    hub.handle_incoming_uni(remote_ep, recv, rc, move |target| {
                                        n.peer_direct_rtt_by_iroh(target).is_some()
                                    })
                                    .await;
                                });
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
            relay_cancel.cancel();
            let removed = {
                let mut peers = net.peers.lock().unwrap();
                if peers.get(&reader_remote).is_some_and(|e| e.conn_id == conn_id) {
                    peers.remove(&reader_remote).is_some()
                } else {
                    false
                }
            };
            if removed {
                net.notify_peer_offline(&reader_remote, Some(remote_ep));
            }
        });

        let plane = self
            .exec_plane
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade);
        if let Some(plane) = plane {
            plane.on_peer_connected(remote_id).await;
        }
    }
}
