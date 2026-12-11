use super::auth::close_auth_failure;
use super::report::{conn_direct_rtt_ms, conn_ip_remote_addr, conn_selected_rtt_ms};
use super::{CLUSTER_ALPN, ClusterNet, HANDSHAKE_TIMEOUT};
use crate::{
    Error, Result,
    cluster::{
        identity::{is_global_ip, list_peers},
        portmap::PortMapLease,
        punch::{PunchAnswer, PunchOffer},
        stun::{
            PrivateWitness, WitnessBindMode, WitnessEchoReq, WitnessEchoResp, WitnessKind,
            WitnessOpenReq, WitnessOpenResp, send_cross_ip_witness_echo, serve_dual_port_witness,
        },
    },
};
use iroh::{Endpoint, EndpointAddr, EndpointId, TransportAddr};
use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};

impl ClusterNet {
    pub(super) async fn punch_upgrade_loop(self: Arc<Self>, endpoint: Endpoint) {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = tick.tick() => {}
            }
            let current_gen = self.membership_gen();
            let now_ms = crate::utc::now_ms();
            let candidates: Vec<(String, EndpointId, f64, u16)> = {
                let peers = self.peers.lock().unwrap();
                let mut out = Vec::new();
                for (node_id, entry) in peers.iter() {
                    if entry.membership_gen != current_gen
                        || entry.conn.close_reason().is_some()
                        || self.local.node_id >= *node_id
                        || now_ms.saturating_sub(entry.connected_since) < 5_000
                    {
                        continue;
                    }
                    if conn_direct_rtt_ms(&entry.conn).is_some() {
                        continue;
                    }
                    let peer_ep = entry.conn.remote_id();
                    if let Some(round) = self.punch_hub.can_attempt_peer(node_id, peer_ep) {
                        out.push((
                            node_id.clone(),
                            peer_ep,
                            conn_selected_rtt_ms(&entry.conn),
                            round,
                        ));
                    }
                }
                out
            };
            for (peer_node_id, peer_ep, rtt_ms, round) in candidates {
                let net = self.clone();
                let ep = endpoint.clone();
                self.tasks.spawn(async move {
                    net.initiate_nat4_punch(&ep, peer_node_id, peer_ep, rtt_ms, round)
                        .await;
                });
            }
        }
    }

    async fn initiate_nat4_punch(
        self: &Arc<Self>,
        endpoint: &Endpoint,
        peer_node_id: String,
        peer_ep: EndpointId,
        current_rtt_ms: f64,
        round: u16,
    ) {
        let (_, _, _, gen_cancel) = self.auth_context();
        let private_witnesses = self
            .gather_private_witnesses(Some(&peer_node_id), false)
            .await;
        let Some((own_sock, mut own_profile, sampled_at)) = self
            .punch_hub
            .sample_fresh_for_punch(peer_ep, round, &private_witnesses)
            .await
        else {
            self.punch_hub
                .record_attempt_result(&peer_node_id, false, None);
            return;
        };

        let mut rand_buf = [0u8; 28];
        if getrandom::fill(&mut rand_buf).is_err() {
            self.punch_hub
                .record_attempt_result(&peer_node_id, false, None);
            return;
        }
        let mut session_id = u64::from_be_bytes(rand_buf[0..8].try_into().unwrap());
        if session_id == 0 {
            session_id = 1;
        }
        let punch_token: [u8; 16] = rand_buf[8..24].try_into().unwrap();
        let seed = u32::from_be_bytes(rand_buf[24..28].try_into().unwrap());

        let half_rtt_ms = ((current_rtt_ms / 2.0).round() as u64).clamp(15, 350);
        let lead_ms = 60u64;
        let start_delay_ms = (half_rtt_ms + lead_ms) as u16;
        own_profile.sample_age_ms =
            sampled_at.elapsed().as_millis().min(u128::from(u16::MAX)) as u16;
        own_profile.cgnat_wan = self.local_cgnat_wan();

        let offer = PunchOffer {
            session_id,
            punch_token,
            round,
            seed,
            start_delay_ms,
            profile: own_profile.clone(),
        };

        let ans = match self.send_punch_offer_rpc(&peer_node_id, offer).await {
            Ok(a) => a,
            Err(err) => {
                tracing::debug!(peer = %peer_node_id, error = %err, "NAT4 PunchOffer RPC failed");
                self.punch_hub
                    .record_attempt_result(&peer_node_id, false, None);
                return;
            }
        };
        if !ans.accepted {
            tracing::debug!(
                peer = %peer_node_id,
                reason = ans.reject_reason.as_deref().unwrap_or("rejected"),
                "NAT4 PunchOffer declined by peer"
            );
            self.punch_hub
                .record_attempt_result(&peer_node_id, false, None);
            return;
        }
        let Some(mut peer_profile) = ans.profile.filter(|p| p.validate()) else {
            self.punch_hub
                .record_attempt_result(&peer_node_id, false, None);
            return;
        };
        peer_profile.sample_age_ms = peer_profile
            .sample_age_ms
            .saturating_add(half_rtt_ms as u16);

        let peer_learned_at = std::time::Instant::now();
        let start_at = tokio::time::Instant::now() + Duration::from_millis(lead_ms);
        let sidecar_target = if own_profile.cgnat_wan.is_some() {
            peer_profile.cgnat_wan_addr()
        } else {
            None
        };
        tracing::info!(
            peer = %peer_node_id,
            own = %own_profile.label(),
            remote = %peer_profile.label(),
            cgnat_sidecar = ?sidecar_target,
            round,
            "starting coordinated NAT4 UDP hole punch"
        );

        let race_cancel = gen_cancel.child_token();
        let punch_cancel = race_cancel.clone();
        let punch_fut = async {
            let outcome = self
                .punch_hub
                .clone()
                .run_punch(
                    peer_ep,
                    session_id,
                    punch_token,
                    true,
                    round,
                    seed,
                    start_at,
                    own_sock,
                    own_profile,
                    peer_profile,
                    peer_learned_at,
                    punch_cancel,
                    &self.tasks,
                )
                .await?;
            tracing::info!(
                peer = %peer_node_id,
                remote = %outcome.remote,
                local = %outcome.local,
                strategy = outcome.strategy,
                "NAT4 UDP hole punched; upgrading QUIC connection"
            );
            match self
                .upgrade_peer_to_addr(
                    endpoint,
                    &peer_node_id,
                    peer_ep,
                    TransportAddr::Custom(outcome.nat4_addr),
                    "NAT4",
                )
                .await
            {
                Ok(()) => Some(outcome.strategy),
                Err(err) => {
                    tracing::debug!(
                        peer = %peer_node_id,
                        strategy = outcome.strategy,
                        error = %err,
                        "NAT4 QUIC upgrade dial failed; keeping existing relay connection"
                    );
                    None
                }
            }
        };

        // Same-CGNAT-pool 100.64.0.0/10 sidecar race: deliberately delayed +50ms after punch start
        // so it never perturbs public +1 port prediction; if the ISP permits intra-pool traffic,
        // whoever connects first wins and cancels the other branch immediately.
        let sidecar_fut = async {
            let Some(cgnat_sa) = sidecar_target else {
                std::future::pending::<()>().await;
                return false;
            };
            tokio::select! {
                _ = race_cancel.cancelled() => return false,
                _ = tokio::time::sleep_until(start_at + Duration::from_millis(50)) => {}
            }
            match self
                .upgrade_peer_to_addr(
                    endpoint,
                    &peer_node_id,
                    peer_ep,
                    TransportAddr::Ip(SocketAddr::V4(cgnat_sa)),
                    "CGNAT sidecar",
                )
                .await
            {
                Ok(()) => {
                    tracing::info!(
                        peer = %peer_node_id,
                        cgnat = %cgnat_sa,
                        "CGNAT 100.64.0.0/10 intra-pool sidecar direct connection succeeded"
                    );
                    true
                }
                Err(err) => {
                    tracing::debug!(
                        peer = %peer_node_id,
                        cgnat = %cgnat_sa,
                        error = %err,
                        "CGNAT 100.64.0.0/10 sidecar did not connect; continuing public NAT4 punch"
                    );
                    // Yield forever so the public NAT4 punch branch completes without interruption.
                    std::future::pending::<()>().await;
                    false
                }
            }
        };

        tokio::pin!(punch_fut);
        tokio::pin!(sidecar_fut);
        let winner = tokio::select! {
            biased;
            ok = &mut sidecar_fut => {
                if ok {
                    race_cancel.cancel();
                    Some("cgnat_sidecar")
                } else {
                    None
                }
            }
            res = &mut punch_fut => {
                race_cancel.cancel();
                res
            }
        };

        match winner {
            Some(strat) => {
                self.punch_hub
                    .record_attempt_result(&peer_node_id, true, Some(strat));
            }
            None => {
                tracing::debug!(peer = %peer_node_id, round, "NAT4 UDP hole punch round did not lock");
                self.punch_hub
                    .record_attempt_result(&peer_node_id, false, None);
            }
        }
    }

    pub(crate) async fn handle_punch_offer(
        self: &Arc<Self>,
        from_peer: &str,
        offer: PunchOffer,
    ) -> PunchAnswer {
        let reject = |reason: &str| PunchAnswer {
            accepted: false,
            profile: None,
            reject_reason: Some(reason.to_owned()),
        };
        if self.config.local_only {
            return reject("local_only");
        }
        if offer.session_id == 0 || offer.start_delay_ms > 2000 || !offer.profile.validate() {
            return reject("invalid_offer");
        }
        let offer_rx_at = std::time::Instant::now();
        let (_, _, _, gen_cancel) = self.auth_context();
        let Some((peer_ep, already_direct)) = self.with_active_peer(from_peer, |e| {
            (e.conn.remote_id(), conn_direct_rtt_ms(&e.conn).is_some())
        }) else {
            return reject("peer_not_active");
        };
        if already_direct {
            return reject("already_direct");
        }
        let private_witnesses = self.gather_private_witnesses(Some(from_peer), false).await;
        let Some((own_sock, mut own_profile, sampled_at)) = self
            .punch_hub
            .sample_fresh_for_punch(peer_ep, offer.round, &private_witnesses)
            .await
        else {
            return reject("stun_unavailable");
        };
        own_profile.sample_age_ms =
            sampled_at.elapsed().as_millis().min(u128::from(u16::MAX)) as u16;
        own_profile.cgnat_wan = self.local_cgnat_wan();
        let reply_profile = own_profile.clone();

        let start_at =
            tokio::time::Instant::now() + Duration::from_millis(u64::from(offer.start_delay_ms));
        let hub = self.punch_hub.clone();
        let tasks = self.tasks.clone();
        let peer_label = from_peer.to_owned();
        self.tasks.spawn(async move {
            if let Some(outcome) = hub
                .run_punch(
                    peer_ep,
                    offer.session_id,
                    offer.punch_token,
                    false,
                    offer.round,
                    offer.seed,
                    start_at,
                    own_sock,
                    own_profile,
                    offer.profile,
                    offer_rx_at,
                    gen_cancel,
                    &tasks,
                )
                .await
            {
                tracing::info!(
                    peer = %peer_label,
                    remote = %outcome.remote,
                    local = %outcome.local,
                    strategy = outcome.strategy,
                    "NAT4 UDP hole punched (responder ready for QUIC upgrade)"
                );
            }
        });

        PunchAnswer {
            accepted: true,
            profile: Some(reply_profile),
            reject_reason: None,
        }
    }

    fn local_cgnat_wan(&self) -> Option<([u8; 4], u16)> {
        self.portmap_lease
            .lock()
            .unwrap()
            .as_ref()
            .and_then(PortMapLease::cgnat_v4_addr)
            .map(|a| (a.ip().octets(), a.port()))
    }

    async fn upgrade_peer_to_addr(
        self: &Arc<Self>,
        endpoint: &Endpoint,
        peer_node_id: &str,
        peer_ep: EndpointId,
        target_addr: TransportAddr,
        label: &str,
    ) -> Result<()> {
        let (mgen, cluster_id, root_pubkey, gen_cancel) = self.auth_context();
        let Some(root_pk) = root_pubkey else {
            return Err(Error::bad("node not in cluster"));
        };
        let addr = EndpointAddr::new(peer_ep).with_addrs([target_addr]);
        let conn = tokio::select! {
            _ = gen_cancel.cancelled() => return Err(Error::conflict(format!("membership changed during {label} upgrade"))),
            res = tokio::time::timeout(Duration::from_secs(5), endpoint.connect(addr, CLUSTER_ALPN)) => {
                match res {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(e)) => return Err(Error::internal(format!("{label} connect failed: {e}"))),
                    Err(_) => return Err(Error::internal(format!("{label} connect timed out"))),
                }
            }
        };
        if conn.remote_id() != peer_ep {
            conn.close(1u32.into(), b"endpoint id mismatch");
            return Err(Error::bad("peer transport identity mismatch"));
        }
        let res = tokio::select! {
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return Err(Error::conflict(format!("membership changed during {label} handshake")));
            }
            r = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_outbound(
                    &conn,
                    CLUSTER_ALPN,
                    &cluster_id,
                    &root_pk,
                    Some(peer_node_id),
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
                return Err(Error::internal(format!("{label} auth timed out")));
            }
        };
        self.record_observed_addr(observed.as_deref()).await;
        self.register_peer_conn(conn, remote_peer, true, mgen, gen_cancel)
            .await;
        Ok(())
    }
}

impl ClusterNet {
    pub(super) fn witness_capability(&self) -> Option<WitnessBindMode> {
        if self.config.local_only {
            return None;
        }
        let preferred_ports = self
            .bound_p2p_port()
            .and_then(|p| Some((p.checked_add(1)?, p.checked_add(2)?)));

        // 1. Explicit --cluster-public-addr global IPv4 (ideal for cloud VPSes with 1:1 EIP).
        for sa in &self.config.public_addrs {
            if let SocketAddr::V4(v4) = sa
                && is_global_ip(IpAddr::V4(*v4.ip()))
            {
                return Some(WitnessBindMode::PublicDirect {
                    ip: *v4.ip(),
                    preferred_ports,
                });
            }
        }
        // 2. Host NIC directly carries a global IPv4 (no NAT layer; dynamically refreshed every 60s).
        if let Some(ip) = *self.direct_public_v4.lock().unwrap()
            && is_global_ip(IpAddr::V4(ip))
        {
            return Some(WitnessBindMode::PublicDirect {
                ip,
                preferred_ports,
            });
        }
        // 3. Home/office router with genuine global IPv4 and mapped dual witness ports (PCP/NAT-PMP/UPnP).
        if let Some((ip, mapped)) = self
            .portmap_lease
            .lock()
            .unwrap()
            .as_ref()
            .and_then(PortMapLease::global_witness_v4)
        {
            return Some(WitnessBindMode::PortMapped {
                ip,
                local_ports: mapped.local,
                external_ports: mapped.external,
            });
        }
        // 4. Verified NAT1 (Full Cone: EIM + cross-IP EIF proven via cluster witnesses).
        //    Works even when iroh net_report is unavailable by falling back to verified_nat1_ip / peer_v4.
        if self.punch_hub.is_verified_nat1() {
            let mut nat1_ip = *self.verified_nat1_ip.lock().unwrap();
            if nat1_ip.is_none()
                && let Some(ep) = self.endpoint()
            {
                use iroh::Watcher as _;
                if let Some(rep) = ep.net_report().get()
                    && let Some(v4) = rep.global_v4
                    && is_global_ip(IpAddr::V4(*v4.ip()))
                {
                    nat1_ip = Some(*v4.ip());
                }
            }
            if nat1_ip.is_none()
                && let Some(SocketAddr::V4(v4)) = self.external_addrs.lock().unwrap().peer_v4
                && is_global_ip(IpAddr::V4(*v4.ip()))
            {
                nat1_ip = Some(*v4.ip());
            }
            if let Some(ip) = nat1_ip {
                return Some(WitnessBindMode::Nat1FullCone {
                    ip,
                    preferred_ports,
                });
            }
        }
        None
    }

    /// Ask up to 1 known `PublicIp` cluster peer for a short-lived witness socket so a verified
    /// `Nat1FullCone` node can open its own Full Cone mappings even when all public STUN servers are down.
    /// Strictly 1-hop DAG (`Nat1FullCone -> PublicIp`), so recursion is impossible.
    async fn gather_public_witness_helpers(
        &self,
        exclude_peer: Option<&str>,
    ) -> Vec<PrivateWitness> {
        let pub_peers: Vec<String> = {
            let known = self.known_public_witness_peers.lock().unwrap();
            let peers = self.peers.lock().unwrap();
            let current_gen = self.membership_gen();
            let mut list: Vec<(String, f64)> = known
                .iter()
                .filter(|nid| exclude_peer != Some(nid.as_str()))
                .filter_map(|nid| {
                    let e = peers.get(nid)?;
                    if e.membership_gen != current_gen || e.conn.close_reason().is_some() {
                        return None;
                    }
                    Some((nid.clone(), conn_selected_rtt_ms(&e.conn)))
                })
                .collect();
            list.sort_by(|a, b| a.1.total_cmp(&b.1));
            list.into_iter().take(2).map(|(nid, _)| nid).collect()
        };
        if pub_peers.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for pid in pub_peers {
            let mut token = [0u8; 16];
            if getrandom::fill(&mut token).is_err() {
                continue;
            }
            let req = WitnessOpenReq {
                token,
                ttl_ms: 2000,
                want_port_change_probe: false,
            };
            let Ok(Ok(resp)) = tokio::time::timeout(
                Duration::from_millis(650),
                self.send_witness_open_rpc(&pid, req),
            )
            .await
            else {
                continue;
            };
            if resp.accepted
                && resp.witness_kind == WitnessKind::PublicIp
                && resp.port1 != 0
                && resp.port2 != 0
            {
                let ip = Ipv4Addr::from(resp.public_ip);
                if is_global_ip(IpAddr::V4(ip)) {
                    out.push(PrivateWitness {
                        peer_node_id: pid,
                        public_ip: ip,
                        port1: resp.port1,
                        port2: resp.port2,
                        token,
                        kind: WitnessKind::PublicIp,
                    });
                    break;
                }
            }
        }
        out
    }

    pub(crate) async fn handle_witness_open(
        &self,
        from_peer: &str,
        req: WitnessOpenReq,
    ) -> WitnessOpenResp {
        let reject = || WitnessOpenResp {
            accepted: false,
            public_ip: [0; 4],
            port1: 0,
            port2: 0,
            witness_kind: WitnessKind::PublicIp,
        };
        if self.config.local_only || !self.is_peer_online(from_peer) {
            return reject();
        }
        let Some(mode) = self.witness_capability() else {
            return reject();
        };
        let Ok(permit) = self.witness_sem.clone().try_acquire_owned() else {
            return reject();
        };
        let nat1_helpers = if matches!(mode, WitnessBindMode::Nat1FullCone { .. }) {
            self.gather_public_witness_helpers(Some(from_peer)).await
        } else {
            Vec::new()
        };
        let (_, _, _, gen_cancel) = self.auth_context();
        serve_dual_port_witness(mode, &nat1_helpers, req, permit, gen_cancel, &self.tasks).await
    }

    pub(crate) async fn handle_witness_echo(
        &self,
        from_peer: &str,
        req: WitnessEchoReq,
    ) -> WitnessEchoResp {
        let target_ip = Ipv4Addr::from(req.target_ip);
        if self.config.local_only
            || req.target_port == 0
            || !is_global_ip(IpAddr::V4(target_ip))
            || self.witness_capability().is_none()
        {
            return WitnessEchoResp { sent: false };
        }
        // Verify caller is an online peer and check its live direct IPv4 first.
        let Some(live_ip) = self.with_active_peer(from_peer, |e| {
            conn_ip_remote_addr(&e.conn, true).and_then(|sa| match sa {
                SocketAddr::V4(v4) => Some(*v4.ip()),
                SocketAddr::V6(_) => None,
            })
        }) else {
            return WitnessEchoResp { sent: false };
        };

        // Per-peer rate limit (1 echo / 3s).
        {
            let now = std::time::Instant::now();
            let mut map = self.echo_rate.lock().unwrap();
            if map.len() > 256 {
                map.retain(|_, ts| now.saturating_duration_since(*ts) < Duration::from_secs(30));
            }
            if let Some(&prev) = map.get(from_peer)
                && now.saturating_duration_since(prev) < Duration::from_secs(3)
            {
                return WitnessEchoResp { sent: false };
            }
            map.insert(from_peer.to_owned(), now);
        }

        // Anti-spoofing / anti-DDoS guard: `target_ip` MUST belong to `from_peer`.
        let ip_verified = if live_ip == Some(target_ip) {
            true
        } else {
            let pid = from_peer.to_owned();
            self.db
                .call(move |s| {
                    let peers = list_peers(&s.conn)?;
                    Ok(peers.into_iter().any(|p| {
                        p.node_id == pid
                            && p.addrs.iter().any(|a| {
                                a.strip_prefix("ip:")
                                    .and_then(|raw| raw.parse::<SocketAddr>().ok())
                                    .is_some_and(|sa| sa.ip() == IpAddr::V4(target_ip))
                            })
                    }))
                })
                .await
                .unwrap_or(false)
        };
        if !ip_verified {
            return WitnessEchoResp { sent: false };
        }

        let sent = send_cross_ip_witness_echo(
            SocketAddrV4::new(target_ip, req.target_port),
            req.token,
            req.req_id,
        )
        .await;
        WitnessEchoResp { sent }
    }

    pub(super) async fn gather_private_witnesses(
        &self,
        exclude_peer: Option<&str>,
        want_port_change_probe: bool,
    ) -> Vec<PrivateWitness> {
        let current_gen = self.membership_gen();
        let mut candidates: Vec<(String, bool, f64)> = {
            let peers = self.peers.lock().unwrap();
            peers
                .iter()
                .filter(|(nid, e)| {
                    e.membership_gen == current_gen
                        && e.conn.close_reason().is_none()
                        && exclude_peer != Some(nid.as_str())
                })
                .map(|(nid, e)| {
                    let direct = conn_direct_rtt_ms(&e.conn).is_some();
                    let rtt = conn_selected_rtt_ms(&e.conn);
                    (nid.clone(), direct, rtt)
                })
                .collect()
        };
        if candidates.is_empty() {
            return Vec::new();
        }
        // Prefer direct lowest-RTT peers first (e.g. domestic Tencent Cloud VPS before overseas VPS).
        candidates.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.2.total_cmp(&b.2)));
        candidates.truncate(5);

        let futs = candidates.into_iter().map(|(pid, _, _)| async move {
            let mut token = [0u8; 16];
            if getrandom::fill(&mut token).is_err() {
                return None;
            }
            let req = WitnessOpenReq {
                token,
                ttl_ms: 5500,
                want_port_change_probe,
            };
            let resp = tokio::time::timeout(
                Duration::from_millis(1000),
                self.send_witness_open_rpc(&pid, req),
            )
            .await
            .ok()?
            .ok()?;
            if !resp.accepted || resp.port1 == 0 || resp.port2 == 0 || resp.port1 == resp.port2 {
                return None;
            }
            let pub_ip = Ipv4Addr::from(resp.public_ip);
            if !is_global_ip(IpAddr::V4(pub_ip)) {
                return None;
            }
            Some(PrivateWitness {
                peer_node_id: pid,
                public_ip: pub_ip,
                port1: resp.port1,
                port2: resp.port2,
                token,
                kind: resp.witness_kind,
            })
        });

        let results = futures_util::future::join_all(futs).await;
        let mut seen_ips = HashSet::new();
        let mut out = Vec::new();
        {
            let mut known_pub = self.known_public_witness_peers.lock().unwrap();
            for w in results.into_iter().flatten() {
                if w.kind == WitnessKind::PublicIp {
                    known_pub.insert(w.peer_node_id.clone());
                } else {
                    known_pub.remove(&w.peer_node_id);
                }
                if seen_ips.insert(w.public_ip) {
                    out.push(w);
                }
            }
        }
        // Prefer direct PublicIp peers ahead of Nat1FullCone peers, preserving RTT ordering within each tier.
        out.sort_by_key(|w| u8::from(w.kind != WitnessKind::PublicIp));
        out.truncate(3);
        out
    }
}
