use super::auth::close_auth_failure;
use super::control::PeerStream;
use super::{
    AuxConnMap, AuxKind, AuxLockMap, AuxPeerEntry, CLUSTER_ALPN, ClusterNet, DIAL_TIMEOUT,
    DialGuard, HANDSHAKE_TIMEOUT, PeerEntry, RECONNECT_INTERVAL,
};

use iroh::{
    Endpoint, EndpointAddr,
    endpoint::{Connection, RecvStream, SendStream},
};
use mygo_trust::crypto::TaggedPubKey;
use mygo_trust::identity::PeerInfo;
use std::sync::{Arc, Weak, atomic::Ordering};
use tokio_util::sync::CancellationToken;

impl ClusterNet {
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
}

impl ClusterNet {
    pub(crate) fn take_connected_peers(&self) -> Vec<String> {
        self.connected_peers.lock().unwrap().drain().collect()
    }

    pub(crate) async fn wait_peer_connected(&self) {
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

    // Serialize the check and mutation with removal from the main peer map.
    // A replacement main connection must not revive a cancelled exec stream.
    pub(crate) fn with_online_exec_peer<R>(
        &self,
        node_id: &str,
        cancel: &CancellationToken,
        f: impl FnOnce() -> R,
    ) -> Option<R> {
        self.with_active_peer(node_id, |peer| {
            // An evicted stream can outlive its pool entry until cancellation runs.
            let current = self
                .exec_peers
                .lock()
                .unwrap()
                .get(node_id)
                .is_some_and(|entries| {
                    entries.iter().any(|e| {
                        e.membership_gen == peer.membership_gen && &e.peer_cancel == cancel
                    })
                });
            (current && !cancel.is_cancelled()).then(f)
        })
        .flatten()
    }

    pub(crate) fn is_peer_online(&self, node_id: &str) -> bool {
        self.with_active_peer(node_id, |_| ()).is_some()
    }

    pub(crate) fn get_connection(&self, node_id: &str, current_gen: i64) -> Option<Connection> {
        let peers = self.peers.lock().unwrap();
        if self.membership_gen() != current_gen {
            return None;
        }
        peers
            .get(node_id)
            .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
            .map(|e| e.conn.clone())
    }

    // Caller holds peers through removal and invalidation. Publish only after unlocking.
    fn clear_peer_locked(&self, node_id: &str) -> impl FnOnce() + use<> {
        self.clear_aux_for_peer(AuxKind::Cap, node_id, 3, b"peer offline");
        self.clear_aux_for_peer(AuxKind::Exec, node_id, 3, b"peer offline");
        self.connected_peers.lock().unwrap().remove(node_id);
        self.peer_rpc_sems.remove(node_id);
        let plane = self
            .exec_plane
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade);
        let update = plane.map(|plane| {
            let changed = plane.clear_peer_presence(node_id);
            (plane, changed)
        });
        move || {
            if let Some((plane, changed)) = update {
                plane.publish_presence_changes(changed);
            }
        }
    }

    pub(crate) fn wake_dialer(&self) {
        if self.endpoint().is_some() {
            self.dial_wake.notify_one();
        }
    }

    pub(crate) fn switch_membership(
        &self,
        new_gen: i64,
        cluster_id: String,
        owner_pubkey: Option<TaggedPubKey>,
    ) {
        let old_cancel = {
            let mut st = self.auth.lock().unwrap();
            st.cluster_id = cluster_id;
            st.owner_pubkey = owner_pubkey;
            st.membership_gen = new_gen;
            self.membership_gen_fast.store(new_gen, Ordering::Release);
            std::mem::replace(&mut st.gen_cancel, self.stopping.child_token())
        };
        old_cancel.cancel();
        let entries: Vec<PeerEntry> = self.peers.lock().unwrap().drain().map(|(_, v)| v).collect();
        for entry in entries {
            entry.conn.close(2u32.into(), b"cluster changed");
        }
        self.drain_aux_all(AuxKind::Cap, 2, b"cluster changed");
        self.drain_aux_all(AuxKind::Exec, 2, b"cluster changed");
        self.dialing.lock().unwrap().clear();
        self.peer_rpc_sems.clear();
        self.connected_peers.lock().unwrap().clear();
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

    pub(crate) fn disconnect_peer(&self, node_id: &str) {
        let mut peers = self.peers.lock().unwrap();
        if let Some(entry) = peers.remove(node_id) {
            entry.conn.close(3u32.into(), b"peer removed");
        };
        let publish = self.clear_peer_locked(node_id);
        drop(peers);
        publish();
    }

    pub(crate) fn disconnect_all_peers(&self, reason: &[u8]) {
        let mut peers = self.peers.lock().unwrap();
        let updates: Vec<_> = peers
            .drain()
            .map(|(nid, entry)| {
                entry.conn.close(3u32.into(), reason);
                self.clear_peer_locked(&nid)
            })
            .collect();
        self.drain_aux_all(AuxKind::Cap, 3, reason);
        self.drain_aux_all(AuxKind::Exec, 3, reason);
        drop(peers);
        for publish in updates {
            publish();
        }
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
            let peers = self
                .db
                .membership(mgen)
                .await
                .map(|list| list.members())
                .unwrap_or_default();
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
                if peer.node_id == self.local.node_id || self.is_peer_online(&peer.node_id) {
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
                    if let Err(category) = net.dial_peer(&endpoint, &peer).await {
                        tracing::warn!(peer_id = %peer.node_id, category, "cluster dial failed");
                    }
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

    async fn dial_peer(
        self: &Arc<Self>,
        endpoint: &Endpoint,
        peer: &mygo_trust::gov::Member,
    ) -> Result<(), &'static str> {
        if peer.node_id == self.local.node_id || self.is_peer_online(&peer.node_id) {
            return Ok(());
        }
        let (mgen, cluster_id, owner_pubkey, gen_cancel) = self.auth_context();
        let Some(owner) = owner_pubkey else {
            return Ok(());
        };
        let addr =
            EndpointAddr::new(mygo_trust::crypto::node_key(&peer.node_id).map_err(|_| "dial")?);
        let conn = tokio::select! {
            _ = gen_cancel.cancelled() => return Ok(()),
            res = tokio::time::timeout(DIAL_TIMEOUT, endpoint.connect(addr, CLUSTER_ALPN)) => {
                res.map_err(|_| "timeout")?.map_err(|_| "dial")?
            }
        };
        let res = tokio::select! {
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return Ok(());
            }
            res = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_outbound(&conn, &cluster_id, &owner, &peer.node_id, mgen),
            ) => res,
        };
        let remote_peer = match res {
            Ok(Ok(info)) => info,
            Ok(Err(e)) => {
                close_auth_failure(&conn, &e);
                return Err("auth");
            }
            Err(_) => {
                conn.close(1u32.into(), b"auth timeout");
                return Err("timeout");
            }
        };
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

    pub(crate) fn evict_exec_conn(&self, node_id: &str, conn: &Connection) {
        self.evict_aux_conn(AuxKind::Exec, node_id, conn);
    }

    // Reacquisition is confined to CAP stream opening: no application bytes
    // have been sent. Once these halves are returned the caller owns delivery.
    pub(crate) async fn open_aux_stream(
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
        let (mgen, cluster_id, owner_pubkey, gen_cancel) = self.auth_context();
        let Some(owner) = owner_pubkey else {
            return Err("node is not in a cluster".into());
        };
        if let Some(found) = self.pick_aux_conn(kind, &peer.node_id, mgen) {
            return Ok(found);
        }
        let endpoint = self.endpoint().ok_or("cluster endpoint is offline")?;
        let addr = EndpointAddr::new(
            mygo_trust::crypto::node_key(&peer.node_id).map_err(|e| e.to_string())?,
        );
        let conn = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("cancelled".into()),
            _ = gen_cancel.cancelled() => return Err(format!("membership changed during {tag} dial")),
            res = tokio::time::timeout(DIAL_TIMEOUT, endpoint.connect(addr, kind.alpn())) => {
                match res {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(e)) => {
                        return Err(format!("{tag} dial to {} failed: {e}", peer.node_id));
                    }
                    Err(_) => {
                        return Err(format!("{tag} dial to {} timed out", peer.node_id));
                    }
                }
            }
        };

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
                    &cluster_id,
                    &owner,
                    &peer.node_id,
                    mgen,
                ),
            ) => r,
        };
        match auth {
            Ok(Ok(_)) => {}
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
        let registered = self.db.register_connected_peer(mgen, remote_peer).await;
        if let Err(err) = registered {
            if err.1 == "inactive device" {
                conn.close(3u32.into(), b"inactive device");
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
        let (old, publish) = {
            if self.membership_gen() != mgen || gen_cancel.is_cancelled() {
                conn.close(2u32.into(), b"cluster changed");
                return;
            }
            let mut peers = self.peers.lock().unwrap();
            if let Some(prev) = peers.get(&remote_id)
                && prev.membership_gen == mgen
                && prev.conn.close_reason().is_none()
            {
                let upgrades_to_direct = !prev.conn.paths().iter().any(|p| p.is_ip())
                    && conn.paths().iter().any(|p| p.is_ip());
                if !upgrades_to_direct && prev.is_outbound != is_outbound {
                    let keep_prev = (self.local.node_id < remote_id) == prev.is_outbound;
                    if keep_prev {
                        conn.close(4u32.into(), b"duplicate connection");
                        return;
                    }
                }
            }
            // A reconnect may beat the closed connection's reader to this lock.
            // A live transport upgrade, in contrast, retains the same exec pool.
            let publish = peers
                .get(&remote_id)
                .filter(|prev| prev.conn.close_reason().is_some())
                .map(|_| self.clear_peer_locked(&remote_id));
            let old = peers.insert(
                remote_id.clone(),
                PeerEntry {
                    conn_id,
                    membership_gen: mgen,
                    conn: conn.clone(),
                    is_outbound,
                    connected_since: mygo_base::utc::now_ms(),
                },
            );
            (old, publish)
        };
        if let Some(publish) = publish {
            publish();
        }
        if let Some(prev) = old {
            prev.conn.close(4u32.into(), b"superseded connection");
        }
        self.connected_peers
            .lock()
            .unwrap()
            .insert(remote_id.clone());
        self.connect_notify.notify_one();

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
                }
            }
            let mut peers = net.peers.lock().unwrap();
            if peers.get(&reader_remote).is_some_and(|e| e.conn_id == conn_id) {
                peers.remove(&reader_remote);
                let publish = net.clear_peer_locked(&reader_remote);
                drop(peers);
                publish();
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
