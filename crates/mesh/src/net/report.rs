use super::{ClusterNet, MAX_GLOBAL_INFLIGHT_RPC};
use iroh::{
    Endpoint, TransportAddr,
    endpoint::{Connection, LocalTransportAddr},
    unstable_net_report::NetReport,
};
use mygo_base::net_addr::is_global_ip;
use mygo_state::cluster::presence::PeerNetSummary;
use serde::Serialize;
use std::{net::SocketAddr, sync::Weak};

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
    pub preferred_relay_rtt_ms: Option<f64>,
    pub captive_portal: Option<bool>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PeerConnectionInfo {
    pub path_type: &'static str,
    pub selected_addr: Option<String>,
    pub selected_local_addr: Option<String>,
    pub rtt_ms: Option<f64>,
    pub bandwidth_bps: Option<u64>,
    pub mtu: Option<u16>,
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub sent_packets: u64,
    pub lost_packets: u64,
    pub loss_rate: f64,
    pub connected_since: i64,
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

fn format_transport_addr(addr: &TransportAddr) -> (&'static str, String) {
    match addr {
        TransportAddr::Ip(sa) => ("direct", sa.to_string()),
        TransportAddr::Relay(url) => ("relay", url.to_string()),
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

fn format_self_net_report(r: &NetReport) -> SelfNetReport {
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
        preferred_relay_rtt_ms: r
            .preferred_relay
            .as_ref()
            .and_then(|relay| {
                r.relay_latency
                    .iter()
                    .filter(|(_, url, _)| *url == relay)
                    .map(|(_, _, d)| d)
                    .min()
            })
            .map(|d| round2(d.as_secs_f64() * 1000.0)),
        captive_portal: r.captive_portal,
    }
}

impl ClusterNet {
    pub fn self_net_report(&self) -> Option<SelfNetReport> {
        use iroh::Watcher as _;
        let ep = self.endpoint.get().and_then(|e| e.as_ref())?;
        let rep = ep.net_report().get()?;
        Some(format_self_net_report(&rep))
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
        let mut selected_kind: Option<&'static str> = None;
        let mut selected_addr: Option<String> = None;
        let mut selected_local_addr: Option<String> = None;
        let mut rtt_ms: Option<f64> = None;
        let mut bandwidth_bps: Option<u64> = None;
        let mut mtu: Option<u16> = None;
        let mut tx_bytes = 0u64;
        let mut rx_bytes = 0u64;
        let mut sent_packets = 0u64;
        let mut lost_packets = 0u64;
        for p in path_list.iter() {
            let st = p.stats();
            tx_bytes = tx_bytes.saturating_add(st.udp_tx.bytes);
            rx_bytes = rx_bytes.saturating_add(st.udp_rx.bytes);
            sent_packets = sent_packets.saturating_add(st.sent_packets);
            lost_packets = lost_packets.saturating_add(st.lost_packets);
            if p.is_selected() {
                let (kind, addr) = format_transport_addr(p.remote_addr());
                selected_kind = Some(kind);
                selected_addr = Some(addr);
                selected_local_addr = format_local_addr(p.local_addr());
                rtt_ms = Some(round2(st.rtt.as_secs_f64() * 1000.0));
                bandwidth_bps = st.bandwidth_estimate;
                mtu = Some(st.current_mtu);
            }
        }
        let path_type = selected_kind.unwrap_or("unknown");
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
            mtu,
            tx_bytes,
            rx_bytes,
            sent_packets,
            lost_packets,
            loss_rate,
            connected_since: entry.connected_since,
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
