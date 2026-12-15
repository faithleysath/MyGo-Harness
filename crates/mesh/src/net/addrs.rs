use super::ClusterNet;
use super::report::{endpoint_udp_ports, summarize_net_report};
use iroh::{Endpoint, EndpointAddr, unstable_net_report::NetReport};
use mygo_base::net_addr::is_global_ip;
use mygo_state::cluster::identity::{encode_endpoint_addrs, sanitize_addrs};
use std::{net::SocketAddr, sync::Arc, time::Duration};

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
        let _ = self.db.save_public_addrs(next_list).await;
    }

    pub(super) async fn net_report_watch_loop(self: Arc<Self>, endpoint: Endpoint) {
        use iroh::Watcher as _;
        let mut watcher = endpoint.net_report();
        if let Some(ref rep) = watcher.get() {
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
                self.on_net_report_addrs(&endpoint, rep).await;
            }
        }
    }

    async fn on_net_report_addrs(&self, endpoint: &Endpoint, rep: &NetReport) {
        if let Some(v4) = rep.global_v4 {
            let sa = SocketAddr::V4(v4);
            self.persist_public_addr_if_matching_port(endpoint, sa)
                .await;
        }
        if let Some(v6) = rep.global_v6 {
            let sa = SocketAddr::V6(v6);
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
