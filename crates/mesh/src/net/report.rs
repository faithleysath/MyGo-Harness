use super::{ClusterNet, MAX_GLOBAL_INFLIGHT_RPC};
use iroh::{
    Endpoint, TransportAddr,
    endpoint::{Connection, LocalTransportAddr},
    unstable_net_report::NetReport,
};
use mygo_base::net_addr::is_global_ip;
use mygo_netpath::{
    portmap::{PortMapLease, PortMapView},
    punch::{Nat4DirectHub, NatFilterLevel, is_nat4_addr},
    relay::format_peer_relay_addr,
};
use mygo_state::cluster::presence::PeerNetSummary;
use serde::Serialize;
use std::{collections::BTreeMap, net::SocketAddr, sync::Weak, time::Duration};

#[derive(Clone, Debug, Serialize)]
pub struct RelayLatencyView {
    pub url: String,
    pub rtt_ms: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct SelfNetReport {
    pub udp_v4: bool,
    pub udp_v6: bool,
    pub nat_v4: &'static str,
    pub nat_v6: &'static str,
    pub mapping_varies_by_dest_ipv4: Option<bool>,
    pub mapping_varies_by_dest_ipv6: Option<bool>,
    pub global_v4: Option<String>,
    pub global_v6: Option<String>,
    pub preferred_relay: Option<String>,
    pub relay_latencies: Vec<RelayLatencyView>,
    pub captive_portal: Option<bool>,
    pub nat4_profile: Option<String>,
    pub nat_filter: Option<&'static str>,
    pub witness_capable: bool,
    pub port_map: Option<PortMapView>,
}

#[derive(Clone, Debug, Serialize)]
pub struct IrohMetricsSnapshot {
    pub holepunch_attempts: u64,
    pub num_conns_opened: u64,
    pub num_conns_closed: u64,
    pub num_conns_direct: u64,
    pub send_ipv4: u64,
    pub send_ipv6: u64,
    pub send_relay: u64,
    pub recv_data_ipv4: u64,
    pub recv_data_ipv6: u64,
    pub recv_data_relay: u64,
    pub recv_datagrams: u64,
    pub recv_gro_datagrams: u64,
    pub relay_home_change: u64,
    pub relay_conns_success: u64,
    pub relay_conns_failed: u64,
    pub relay_conns_ratelimited: u64,
    pub actor_link_change: u64,
    pub actor_tick_portmap_changed: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct PeerPathView {
    pub kind: &'static str,
    pub addr: String,
    pub local_addr: Option<String>,
    pub selected: bool,
    pub rtt_ms: f64,
    pub cwnd_bytes: u64,
    pub mtu: u16,
    pub bandwidth_bps: Option<u64>,
    pub sent_packets: u64,
    pub lost_packets: u64,
    pub tx_bytes: u64,
    pub rx_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct PeerConnectionInfo {
    pub path_type: &'static str,
    pub selected_addr: Option<String>,
    pub selected_local_addr: Option<String>,
    pub rtt_ms: Option<f64>,
    pub bandwidth_bps: Option<u64>,
    pub cwnd_bytes: Option<u64>,
    pub mtu: Option<u16>,
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub sent_packets: u64,
    pub lost_packets: u64,
    pub loss_rate: f64,
    pub congestion_events: u64,
    pub spurious_congestion_events: u64,
    pub connected_since: i64,
    pub nat4_strategy: Option<String>,
    pub paths: Vec<PeerPathView>,
}

fn nat_label(varies: Option<bool>) -> &'static str {
    match varies {
        Some(true) => "symmetric",
        Some(false) => "cone",
        None => "unknown",
    }
}

fn round2(ms: f64) -> f64 {
    (ms * 100.0).round() / 100.0
}

fn path_is_nat4(addr: &TransportAddr) -> bool {
    matches!(addr, TransportAddr::Custom(c) if is_nat4_addr(c))
}

fn format_transport_addr(
    addr: &TransportAddr,
    punch_hub: &Nat4DirectHub,
) -> (&'static str, String) {
    match addr {
        TransportAddr::Ip(sa) => ("direct", sa.to_string()),
        TransportAddr::Relay(url) => ("relay", url.to_string()),
        TransportAddr::Custom(c) => {
            if let Some(via) = format_peer_relay_addr(c) {
                ("peer_relay", via)
            } else if is_nat4_addr(c) {
                (
                    "direct_nat4",
                    punch_hub
                        .format_addr(c)
                        .unwrap_or_else(|| format!("nat4:{c:?}")),
                )
            } else {
                ("custom", format!("{c:?}"))
            }
        }
        _ => ("other", format!("{addr:?}")),
    }
}

pub(super) fn conn_ip_remote_addr(conn: &Connection, global_only: bool) -> Option<SocketAddr> {
    let mut fallback = None;
    for p in conn.paths().iter() {
        if let TransportAddr::Ip(sa) = p.remote_addr()
            && (!global_only || is_global_ip(sa.ip()))
        {
            if p.is_selected() {
                return Some(*sa);
            }
            fallback.get_or_insert(*sa);
        }
    }
    fallback
}

pub(super) fn conn_direct_remote_addr(conn: &Connection) -> Option<SocketAddr> {
    conn_ip_remote_addr(conn, false)
}

pub(super) fn conn_global_remote_addr(conn: &Connection) -> Option<SocketAddr> {
    conn_ip_remote_addr(conn, true)
}

pub(super) fn conn_direct_rtt_ms(conn: &Connection) -> Option<f64> {
    let mut best: Option<f64> = None;
    for p in conn.paths().iter() {
        if p.is_ip() || path_is_nat4(p.remote_addr()) {
            let ms = round2(p.stats().rtt.as_secs_f64() * 1000.0);
            if p.is_selected() {
                return Some(ms);
            }
            best = Some(best.map_or(ms, |cur| cur.min(ms)));
        }
    }
    best
}

pub(super) fn conn_selected_rtt_ms(conn: &Connection) -> f64 {
    for p in conn.paths().iter() {
        if p.is_selected() {
            return p.stats().rtt.as_secs_f64() * 1000.0;
        }
    }
    let min_ms = conn
        .paths()
        .iter()
        .map(|p| p.stats().rtt.as_secs_f64() * 1000.0)
        .fold(f64::INFINITY, f64::min);
    if min_ms.is_finite() { min_ms } else { 150.0 }
}

pub(super) fn endpoint_udp_ports(endpoint: &Endpoint) -> (Option<u16>, Option<u16>) {
    let mut v4 = None;
    let mut v6 = None;
    for sa in endpoint.bound_sockets() {
        if sa.is_ipv4() && v4.is_none() {
            v4 = Some(sa.port());
        } else if sa.is_ipv6() && v6.is_none() {
            v6 = Some(sa.port());
        }
    }
    (v4, v6)
}

fn format_local_addr(addr: &LocalTransportAddr) -> Option<String> {
    match addr {
        LocalTransportAddr::Ip(ip) => ip.map(|i| i.to_string()),
        LocalTransportAddr::Relay(url) => Some(url.to_string()),
        LocalTransportAddr::Custom(c) => c.as_ref().map(|v| format!("{v:?}")),
        _ => None,
    }
}

pub(super) fn summarize_net_report(r: &NetReport) -> PeerNetSummary {
    PeerNetSummary {
        udp_v4: r.udp_v4,
        udp_v6: r.udp_v6,
        nat_v4: nat_label(r.mapping_varies_by_dest_ipv4).to_owned(),
        nat_v6: nat_label(r.mapping_varies_by_dest_ipv6).to_owned(),
        preferred_relay: r.preferred_relay.as_ref().map(ToString::to_string),
        captive_portal: r.captive_portal,
    }
}

fn format_self_net_report(
    r: &NetReport,
    nat4_profile: Option<String>,
    nat_filter: Option<&'static str>,
    witness_capable: bool,
    port_map: Option<PortMapView>,
) -> SelfNetReport {
    let mut best: BTreeMap<String, Duration> = BTreeMap::new();
    for (_, url, lat) in r.relay_latency.iter() {
        let key = url.to_string();
        best.entry(key)
            .and_modify(|cur| {
                if lat < *cur {
                    *cur = lat;
                }
            })
            .or_insert(lat);
    }
    let mut relay_latencies: Vec<RelayLatencyView> = best
        .into_iter()
        .map(|(url, d)| RelayLatencyView {
            url,
            rtt_ms: round2(d.as_secs_f64() * 1000.0),
        })
        .collect();
    relay_latencies.sort_by(|a, b| a.rtt_ms.total_cmp(&b.rtt_ms));
    SelfNetReport {
        udp_v4: r.udp_v4,
        udp_v6: r.udp_v6,
        nat_v4: nat_label(r.mapping_varies_by_dest_ipv4),
        nat_v6: nat_label(r.mapping_varies_by_dest_ipv6),
        mapping_varies_by_dest_ipv4: r.mapping_varies_by_dest_ipv4,
        mapping_varies_by_dest_ipv6: r.mapping_varies_by_dest_ipv6,
        global_v4: r.global_v4.map(|a| a.to_string()),
        global_v6: r.global_v6.map(|a| a.to_string()),
        preferred_relay: r.preferred_relay.as_ref().map(ToString::to_string),
        relay_latencies,
        captive_portal: r.captive_portal,
        nat4_profile,
        nat_filter,
        witness_capable,
        port_map,
    }
}

impl ClusterNet {
    pub fn self_net_report(&self) -> Option<SelfNetReport> {
        use iroh::Watcher as _;
        let ep = self.endpoint.get().and_then(|e| e.as_ref())?;
        let rep = ep.net_report().get()?;
        let port_map = self
            .portmap_lease
            .lock()
            .unwrap()
            .as_ref()
            .map(PortMapLease::view);
        Some(format_self_net_report(
            &rep,
            self.punch_hub.cached_profile_label(),
            self.punch_hub.filter_level().map(NatFilterLevel::as_str),
            self.witness_capability().is_some(),
            port_map,
        ))
    }

    pub fn iroh_metrics(&self) -> Option<IrohMetricsSnapshot> {
        let ep = self.endpoint.get().and_then(|e| e.as_ref())?;
        let s = &ep.metrics().socket;
        Some(IrohMetricsSnapshot {
            holepunch_attempts: s.holepunch_attempts.get(),
            num_conns_opened: s.num_conns_opened.get(),
            num_conns_closed: s.num_conns_closed.get(),
            num_conns_direct: s.num_conns_direct.get(),
            send_ipv4: s.send_ipv4.get(),
            send_ipv6: s.send_ipv6.get(),
            send_relay: s.send_relay.get(),
            recv_data_ipv4: s.recv_data_ipv4.get(),
            recv_data_ipv6: s.recv_data_ipv6.get(),
            recv_data_relay: s.recv_data_relay.get(),
            recv_datagrams: s.recv_datagrams.get(),
            recv_gro_datagrams: s.recv_gro_datagrams.get(),
            relay_home_change: s.relay_home_change.get(),
            relay_conns_success: s.relay_conns_success.get(),
            relay_conns_failed: s.relay_conns_failed.get(),
            relay_conns_ratelimited: s.relay_conns_ratelimited.get(),
            actor_link_change: s.actor_link_change.get(),
            actor_tick_portmap_changed: s.actor_tick_portmap_changed.get(),
        })
    }

    pub fn peer_connection_info(&self, node_id: &str) -> Option<PeerConnectionInfo> {
        let current_gen = self.membership_gen();
        let entry = {
            let peers = self.peers.lock().unwrap();
            peers
                .get(node_id)
                .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
                .cloned()
        }?;
        let path_list = entry.conn.paths();
        let mut paths = Vec::new();
        let mut selected_kind: Option<&'static str> = None;
        let mut selected_addr: Option<String> = None;
        let mut selected_local_addr: Option<String> = None;
        let mut rtt_ms: Option<f64> = None;
        let mut bandwidth_bps: Option<u64> = None;
        let mut cwnd_bytes: Option<u64> = None;
        let mut mtu: Option<u16> = None;
        let mut has_direct = false;
        let mut has_nat4 = false;
        let mut has_relay = false;
        let mut has_peer_relay = false;
        let mut tx_bytes = 0u64;
        let mut rx_bytes = 0u64;
        let mut sent_packets = 0u64;
        let mut lost_packets = 0u64;
        let mut congestion_events = 0u64;
        let mut spurious_congestion_events = 0u64;
        for p in path_list.iter() {
            let st = p.stats();
            let (kind, addr) = format_transport_addr(p.remote_addr(), &self.punch_hub);
            let local_addr = format_local_addr(p.local_addr()).or_else(|| match p.remote_addr() {
                TransportAddr::Custom(c) if is_nat4_addr(c) => self.punch_hub.local_addr_for(c),
                _ => None,
            });
            let p_rtt = round2(st.rtt.as_secs_f64() * 1000.0);
            let p_tx = st.udp_tx.bytes;
            let p_rx = st.udp_rx.bytes;
            tx_bytes = tx_bytes.saturating_add(p_tx);
            rx_bytes = rx_bytes.saturating_add(p_rx);
            sent_packets = sent_packets.saturating_add(st.sent_packets);
            lost_packets = lost_packets.saturating_add(st.lost_packets);
            congestion_events = congestion_events.saturating_add(st.congestion_events);
            spurious_congestion_events =
                spurious_congestion_events.saturating_add(st.spurious_congestion_events);
            if kind == "direct" {
                has_direct = true;
            } else if kind == "direct_nat4" {
                has_nat4 = true;
            } else if kind == "relay" {
                has_relay = true;
            } else if kind == "peer_relay" {
                has_peer_relay = true;
            }
            let selected = p.is_selected();
            if selected {
                selected_kind = Some(kind);
                selected_addr = Some(addr.clone());
                selected_local_addr = local_addr.clone();
                rtt_ms = Some(p_rtt);
                bandwidth_bps = st.bandwidth_estimate;
                cwnd_bytes = Some(st.cwnd);
                mtu = Some(st.current_mtu);
            }
            paths.push(PeerPathView {
                kind,
                addr,
                local_addr,
                selected,
                rtt_ms: p_rtt,
                cwnd_bytes: st.cwnd,
                mtu: st.current_mtu,
                bandwidth_bps: st.bandwidth_estimate,
                sent_packets: st.sent_packets,
                lost_packets: st.lost_packets,
                tx_bytes: p_tx,
                rx_bytes: p_rx,
            });
        }
        let path_type = match selected_kind {
            Some("direct") => "direct",
            Some("direct_nat4") => "direct_nat4",
            Some("relay") => "relay",
            Some("peer_relay") => "peer_relay",
            _ if (has_direct || has_nat4) && (has_relay || has_peer_relay) => "mixed",
            _ if has_direct => "direct",
            _ if has_nat4 => "direct_nat4",
            _ if has_relay => "relay",
            _ if has_peer_relay => "peer_relay",
            _ => "unknown",
        };
        let nat4_strategy = if has_nat4 {
            self.punch_hub
                .peer_strategy(entry.conn.remote_id())
                .map(ToOwned::to_owned)
        } else {
            None
        };
        let loss_rate = if sent_packets > 0 {
            ((lost_packets as f64 / sent_packets as f64) * 10000.0).round() / 10000.0
        } else {
            0.0
        };
        Some(PeerConnectionInfo {
            path_type,
            selected_addr,
            selected_local_addr,
            rtt_ms,
            bandwidth_bps,
            cwnd_bytes,
            mtu,
            tx_bytes,
            rx_bytes,
            sent_packets,
            lost_packets,
            loss_rate,
            congestion_events,
            spurious_congestion_events,
            connected_since: entry.connected_since,
            nat4_strategy,
            paths,
        })
    }

    pub fn rpc_outbound_used(&self) -> usize {
        MAX_GLOBAL_INFLIGHT_RPC.saturating_sub(self.global_rpc_sem.available_permits())
    }

    pub fn cap_inbound_used(&self) -> usize {
        self.cap_handler
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
            .map_or(0, |h| h.inbound_used())
    }

    pub fn exec_inbound_used(&self) -> usize {
        self.exec_handler
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
            .map_or(0, |h| h.inbound_used())
    }

    pub fn remote_sse_used(&self) -> usize {
        self.exec_handler
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
            .map_or(0, |h| h.remote_sse_used())
    }
}
