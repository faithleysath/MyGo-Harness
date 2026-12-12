use super::ClusterNet;
use super::report::{endpoint_udp_ports, summarize_net_report};
use crate::cluster::identity::{encode_endpoint_addrs, sanitize_addrs, save_local_public_addrs};
use iroh::{Endpoint, EndpointAddr, unstable_net_report::NetReport};
use mygo_netpath::{
    is_global_ip,
    portmap::{acquire_port_mapping, renew_port_mapping},
    punch::NatFilterLevel,
    stun::{
        WitnessBindMode, WitnessEchoReq, await_cross_ip_witness_echo, probe_filter_port_change_v4,
        probe_public_ips, probe_single_private_witness_v4,
    },
};
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};

impl ClusterNet {
    async fn persist_public_addr_if_matching_port(&self, endpoint: &Endpoint, sa: SocketAddr) {
        if !is_global_ip(sa.ip()) || sa.port() == 0 {
            return;
        }
        let (v4_port, v6_port) = endpoint_udp_ports(endpoint);
        let matches_bound = match sa {
            SocketAddr::V4(_) => v4_port == Some(sa.port()),
            SocketAddr::V6(_) => v6_port == Some(sa.port()),
        };
        if !matches_bound {
            return;
        }
        let next_list = {
            let mut st = self.external_addrs.lock().unwrap();
            st.persisted.retain(|old| old.is_ipv4() != sa.is_ipv4());
            st.persisted.push(sa);
            st.persisted.clone()
        };
        let _ = self
            .db
            .call(move |s| save_local_public_addrs(&s.conn, &next_list))
            .await;
    }

    async fn clear_stun_addr(&self, endpoint: &Endpoint, is_v4: bool) {
        let prev = {
            let mut st = self.external_addrs.lock().unwrap();
            if is_v4 {
                st.stun_v4.take()
            } else {
                st.stun_v6.take()
            }
        };
        if let Some(old) = prev {
            let _ = endpoint.remove_external_addr(&old).await;
        }
    }

    pub async fn record_observed_addr(&self, raw: Option<&str>) {
        let Some(raw) = raw else {
            return;
        };
        let Ok(sa) = raw.parse::<SocketAddr>() else {
            return;
        };
        if sa.port() == 0 || !is_global_ip(sa.ip()) {
            return;
        }
        let Some(endpoint) = self.endpoint().cloned() else {
            return;
        };
        let (prev_peer, prev_stun, unchanged) = {
            let mut st = self.external_addrs.lock().unwrap();
            if sa.is_ipv4() {
                if st.peer_v4 == Some(sa) {
                    (None, None, true)
                } else {
                    let old_p = st.peer_v4.replace(sa);
                    let old_s = st.stun_v4.take();
                    (old_p, old_s, false)
                }
            } else if st.peer_v6 == Some(sa) {
                (None, None, true)
            } else {
                let old_p = st.peer_v6.replace(sa);
                let old_s = st.stun_v6.take();
                (old_p, old_s, false)
            }
        };
        if unchanged {
            return;
        }
        if let Some(old) = prev_stun
            && old != sa
        {
            let _ = endpoint.remove_external_addr(&old).await;
        }
        if let Some(old) = prev_peer
            && old != sa
        {
            let _ = endpoint.remove_external_addr(&old).await;
        }
        endpoint.add_external_addr(sa).await;
        self.persist_public_addr_if_matching_port(&endpoint, sa)
            .await;
    }

    async fn apply_stun_addr(&self, endpoint: &Endpoint, sa: SocketAddr) {
        let is_v4 = sa.is_ipv4();
        let prev = {
            let mut st = self.external_addrs.lock().unwrap();
            let has_peer = if is_v4 {
                st.peer_v4.is_some()
            } else {
                st.peer_v6.is_some()
            };
            let stun_slot = if is_v4 {
                &mut st.stun_v4
            } else {
                &mut st.stun_v6
            };
            if has_peer || *stun_slot == Some(sa) {
                None
            } else {
                Some(stun_slot.replace(sa))
            }
        };
        if let Some(old_opt) = prev {
            if let Some(old) = old_opt {
                let _ = endpoint.remove_external_addr(&old).await;
            }
            endpoint.add_external_addr(sa).await;
            let has_persisted = self
                .external_addrs
                .lock()
                .unwrap()
                .persisted
                .iter()
                .any(|a| a.is_ipv4() == is_v4);
            if !has_persisted {
                self.persist_public_addr_if_matching_port(endpoint, sa)
                    .await;
            }
        }
    }

    pub(super) async fn stun_fallback_loop(self: Arc<Self>, endpoint: Endpoint) {
        // Give iroh's built-in QAD/net_report a short head start before hitting public STUN.
        let mut delay = Duration::from_secs(5);
        loop {
            tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            delay = Duration::from_secs(300);

            let (v4_port, v6_port) = endpoint_udp_ports(&endpoint);
            let cur_addr = endpoint.addr();
            let has_global = |want_v4: bool| {
                cur_addr
                    .ip_addrs()
                    .any(|sa| sa.is_ipv4() == want_v4 && is_global_ip(sa.ip()))
            };
            let need_v4 = v4_port.is_some() && !has_global(true);
            let need_v6 = v6_port.is_some() && !has_global(false);
            if !need_v4 && !need_v6 {
                continue;
            }

            let (found_v4, found_v6) = tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                res = probe_public_ips(need_v4, need_v6) => res,
            };

            if let (Some(ip), Some(port)) = (found_v4, v4_port) {
                self.apply_stun_addr(&endpoint, SocketAddr::new(ip.into(), port))
                    .await;
            }
            if let (Some(ip), Some(port)) = (found_v6, v6_port) {
                self.apply_stun_addr(&endpoint, SocketAddr::new(ip.into(), port))
                    .await;
            }
        }
    }

    pub(super) async fn net_report_watch_loop(self: Arc<Self>, endpoint: Endpoint) {
        use iroh::Watcher as _;
        let mut watcher = endpoint.net_report();
        let mut last_v4 = None;
        let mut last_varies = None;
        if let Some(ref rep) = watcher.get() {
            last_v4 = rep.global_v4.map(|a| *a.ip());
            last_varies = rep.mapping_varies_by_dest_ipv4;
            self.presence.set_local_net(Some(summarize_net_report(rep)));
            self.on_net_report_addrs(&endpoint, rep).await;
        }
        loop {
            let next = tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                res = watcher.updated() => match res {
                    Ok(rep) => rep,
                    Err(_) => return,
                },
            };
            self.presence
                .set_local_net(next.as_ref().map(summarize_net_report));
            if let Some(ref rep) = next {
                let cur_v4 = rep.global_v4.map(|a| *a.ip());
                let cur_varies = rep.mapping_varies_by_dest_ipv4;
                if cur_v4 != last_v4 || cur_varies != last_varies {
                    last_v4 = cur_v4;
                    last_varies = cur_varies;
                    *self.verified_nat1_ip.lock().unwrap() = None;
                    self.punch_hub.on_network_change();
                    self.portmap_wake.notify_one();
                    self.nat1_probe_wake.notify_one();
                }
                self.on_net_report_addrs(&endpoint, rep).await;
            }
        }
    }

    async fn on_net_report_addrs(&self, endpoint: &Endpoint, rep: &NetReport) {
        if let Some(v4) = rep.global_v4 {
            let sa = SocketAddr::V4(v4);
            self.clear_stun_addr(endpoint, true).await;
            self.persist_public_addr_if_matching_port(endpoint, sa)
                .await;
        }
        if let Some(v6) = rep.global_v6 {
            let sa = SocketAddr::V6(v6);
            self.clear_stun_addr(endpoint, false).await;
            self.persist_public_addr_if_matching_port(endpoint, sa)
                .await;
        }
    }
}

impl ClusterNet {
    pub(super) async fn addr_watch_loop(self: Arc<Self>, endpoint: Endpoint) {
        use iroh::Watcher as _;
        fn norm_addrs(addr: &EndpointAddr) -> Vec<String> {
            let mut addrs = sanitize_addrs(&encode_endpoint_addrs(addr));
            addrs.sort();
            addrs
        }
        let mut watcher = endpoint.watch_addr();
        let mut last_addrs = norm_addrs(&watcher.get());
        loop {
            let next_addr = tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                res = watcher.updated() => match res {
                    Ok(addr) => addr,
                    Err(_) => return,
                },
            };
            let mut latest = norm_addrs(&next_addr);
            if latest == last_addrs || latest.is_empty() {
                continue;
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                tokio::select! {
                    biased;
                    _ = self.stopping.cancelled() => return,
                    _ = endpoint.closed() => return,
                    _ = tokio::time::sleep_until(deadline) => break,
                    res = watcher.updated() => match res {
                        Ok(addr) => {
                            let cand = norm_addrs(&addr);
                            if !cand.is_empty() {
                                latest = cand;
                            }
                        }
                        Err(_) => return,
                    },
                }
            }
            if latest != last_addrs && !latest.is_empty() {
                last_addrs = latest;
                self.wake_dialer();
                if !self.online_peer_ids().is_empty() {
                    self.signal.notify_self_meta();
                }
            }
        }
    }
}

impl ClusterNet {
    async fn apply_portmap_addr(&self, endpoint: &Endpoint, sa: Option<SocketAddr>) {
        let prev = {
            let mut st = self.external_addrs.lock().unwrap();
            if st.portmap_v4 == sa {
                return;
            }
            let old = st.portmap_v4;
            st.portmap_v4 = sa;
            old
        };
        if let Some(old) = prev {
            let _ = endpoint.remove_external_addr(&old).await;
        }
        if let Some(new_sa) = sa {
            endpoint.add_external_addr(new_sa).await;
            self.persist_public_addr_if_matching_port(endpoint, new_sa)
                .await;
        }
    }

    pub(super) async fn portmap_loop(self: Arc<Self>, endpoint: Endpoint) {
        // Brief settle so bound_sockets() and initial NIC routes are ready.
        tokio::select! {
            biased;
            _ = self.stopping.cancelled() => return,
            _ = endpoint.closed() => return,
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
        }

        loop {
            let (v4_port, v6_port) = endpoint_udp_ports(&endpoint);
            let current = self.portmap_lease.lock().unwrap().clone();
            let next = match current {
                Some(ref lease)
                    if lease.internal_v4_port == v4_port && lease.internal_v6_port == v6_port =>
                {
                    tokio::select! {
                        biased;
                        _ = self.stopping.cancelled() => return,
                        _ = endpoint.closed() => return,
                        res = renew_port_mapping(lease) => res,
                    }
                }
                _ => {
                    tokio::select! {
                        biased;
                        _ = self.stopping.cancelled() => return,
                        _ = endpoint.closed() => return,
                        res = acquire_port_mapping(v4_port, v6_port) => res,
                    }
                }
            };

            let wait = if let Some(lease) = next {
                let changed = self
                    .portmap_lease
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_none_or(|old| old.view() != lease.view());
                if changed {
                    tracing::info!(
                        protocol = lease.protocol,
                        external_v4 = ?lease.external_v4,
                        v4_global = lease.global_v4_addr().is_some(),
                        ipv6_pinhole = lease.ipv6_pinhole,
                        "router port mapping updated"
                    );
                }
                let global_v4 = lease.global_v4_addr();
                let wait = lease.renew_after;
                *self.portmap_lease.lock().unwrap() = Some(lease);
                self.apply_portmap_addr(&endpoint, global_v4).await;
                wait
            } else {
                *self.portmap_lease.lock().unwrap() = None;
                self.apply_portmap_addr(&endpoint, None).await;
                Duration::from_secs(300)
            };

            tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = self.portmap_wake.notified() => {
                    // Network changed: clear stale lease and re-acquire immediately.
                    *self.portmap_lease.lock().unwrap() = None;
                }
                _ = tokio::time::sleep(wait) => {}
            }
        }
    }

    async fn detect_direct_public_v4() -> Option<Ipv4Addr> {
        let sock = tokio::net::UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
            .await
            .ok()?;
        if sock
            .connect(SocketAddrV4::new(Ipv4Addr::new(223, 5, 5, 5), 53))
            .await
            .is_err()
            && sock
                .connect(SocketAddrV4::new(Ipv4Addr::new(1, 1, 1, 1), 53))
                .await
                .is_err()
        {
            return None;
        }
        match sock.local_addr().ok()?.ip() {
            IpAddr::V4(ip) if is_global_ip(IpAddr::V4(ip)) => Some(ip),
            _ => None,
        }
    }
}

impl ClusterNet {
    pub(super) async fn nat1_self_probe_loop(self: Arc<Self>, endpoint: Endpoint) {
        use iroh::Watcher as _;
        // Immediately detect if the host NIC itself holds a global IPv4 (zero packets sent).
        let direct = Self::detect_direct_public_v4().await;
        *self.direct_public_v4.lock().unwrap() = direct;

        let mut initial_delay = Duration::from_secs(6);
        loop {
            let woken_by_net_change = tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = self.nat1_probe_wake.notified() => true,
                _ = tokio::time::sleep(initial_delay) => false,
            };

            // Always refresh direct NIC public IPv4 on every wake cycle so dynamic public IPs
            // stay accurate even when iroh net_report is completely offline.
            let fresh_direct = Self::detect_direct_public_v4().await;
            let direct_changed = {
                let mut cur = self.direct_public_v4.lock().unwrap();
                let changed = *cur != fresh_direct;
                *cur = fresh_direct;
                changed
            };
            if direct_changed {
                *self.verified_nat1_ip.lock().unwrap() = None;
                self.punch_hub.on_network_change();
                self.portmap_wake.notify_one();
            }
            if woken_by_net_change {
                initial_delay = Duration::from_secs(3);
                continue;
            }

            // Direct public IP / router-mapped global IPv4 nodes already have WitnessKind::PublicIp.
            // Recheck local NIC IP every 60s in case of dynamic public IP redial while offline from iroh.
            if matches!(
                self.witness_capability(),
                Some(WitnessBindMode::PublicDirect { .. } | WitnessBindMode::PortMapped { .. })
            ) {
                initial_delay = Duration::from_secs(60);
                continue;
            }
            // Already classified on the current network; recheck NIC IP every 60s.
            if self.punch_hub.filter_level().is_some() {
                initial_delay = Duration::from_secs(60);
                continue;
            }
            // Skip NAT1 probe only when iroh explicitly proved symmetric mapping; if iroh net_report
            // is unavailable (`None`), still probe via private cluster witnesses (zero external infra!).
            let known_symmetric = endpoint
                .net_report()
                .get()
                .is_some_and(|r| r.mapping_varies_by_dest_ipv4 == Some(true));
            let iroh_confirmed_cone = endpoint
                .net_report()
                .get()
                .is_some_and(|r| r.mapping_varies_by_dest_ipv4 == Some(false));
            if known_symmetric || self.online_peer_ids().is_empty() {
                initial_delay = Duration::from_secs(20);
                continue;
            }

            let witnesses = self.gather_private_witnesses(None, true).await;
            if witnesses.is_empty() {
                initial_delay = Duration::from_secs(60);
                continue;
            }

            let w1 = &witnesses[0];
            let Some((virgin_sock, mapped, saw_alt)) =
                probe_filter_port_change_v4(w1, Duration::from_millis(850)).await
            else {
                initial_delay = Duration::from_secs(60);
                continue;
            };

            let level = if !saw_alt {
                NatFilterLevel::PortRestricted
            } else if let Some(w2) = witnesses.iter().find(|w| w.public_ip != w1.public_ip) {
                let mut token = [0u8; 16];
                let mut req_id = [0u8; 4];
                if getrandom::fill(&mut token).is_ok() && getrandom::fill(&mut req_id).is_ok() {
                    let echo_req = WitnessEchoReq {
                        target_ip: mapped.ip().octets(),
                        target_port: mapped.port(),
                        token,
                        req_id,
                    };
                    let echo_ok = tokio::time::timeout(
                        Duration::from_millis(900),
                        self.send_witness_echo_rpc(&w2.peer_node_id, echo_req),
                    )
                    .await
                    .ok()
                    .and_then(|r| r.ok())
                    .is_some_and(|r| r.sent);
                    if echo_ok
                        && await_cross_ip_witness_echo(
                            &virgin_sock,
                            token,
                            req_id,
                            w1.public_ip,
                            Duration::from_millis(750),
                        )
                        .await
                    {
                        // Also confirm Endpoint-Independent Mapping (EIM) across w1 & w2 when iroh
                        // net_report hasn't confirmed Cone, so zero-iroh Full Cone proof is airtight.
                        let eim_ok = if iroh_confirmed_cone {
                            true
                        } else {
                            probe_single_private_witness_v4(
                                &virgin_sock,
                                w2,
                                Duration::from_millis(700),
                            )
                            .await
                            .is_some_and(|m2| m2 == mapped)
                        };
                        if eim_ok {
                            NatFilterLevel::FullCone
                        } else {
                            NatFilterLevel::AddrRestricted
                        }
                    } else {
                        NatFilterLevel::AddrRestricted
                    }
                } else {
                    NatFilterLevel::AddrRestricted
                }
            } else {
                NatFilterLevel::AddrRestricted
            };
            drop(virgin_sock);

            if level == NatFilterLevel::FullCone {
                *self.verified_nat1_ip.lock().unwrap() = Some(*mapped.ip());
            }
            self.punch_hub.set_filter_level(Some(level));
            tracing::info!(
                nat_filter = level.as_str(),
                witness_capable = self.witness_capability().is_some(),
                witnesses = witnesses.len(),
                "NAT filtering behavior classified via private cluster witnesses"
            );
            initial_delay = Duration::from_secs(60);
        }
    }
}
