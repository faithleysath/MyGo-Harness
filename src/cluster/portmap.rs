// Zero-dependency router port mapping & IPv6 firewall pinhole client:
// PCP (RFC 6887) -> NAT-PMP (RFC 6886) -> UPnP IGD (v2/v1, including WANIPv6FirewallControl).
//
// Runs lazily only when the node is clustered and non-`local_only`. All router HTTP URLs are
// pinned to the literal LAN gateway IPv4 address with strict response-size and timeout bounds.

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4},
    time::Duration,
};

use serde::Serialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, UdpSocket},
};

use crate::cluster::identity::is_global_ip;

const PMP_PCP_PORT: u16 = 5351;
const SSDP_MULTICAST: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(239, 255, 255, 250), 1900);
const DEFAULT_LEASE_SECS: u32 = 600;
const MIN_RENEW_SECS: u64 = 60;
const MAX_RENEW_SECS: u64 = 300;
const UDP_PROBE_TIMEOUT: Duration = Duration::from_millis(450);
const SSDP_DISCOVER_WINDOW: Duration = Duration::from_millis(1000);
const HTTP_IO_TIMEOUT: Duration = Duration::from_millis(1500);
const MAX_DESC_XML_BYTES: usize = 64 * 1024;
const MAX_SOAP_RESP_BYTES: usize = 32 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PortMapView {
    pub protocol: &'static str,
    pub external_v4: Option<String>,
    pub v4_is_global: bool,
    pub ipv6_pinhole: bool,
    pub witness_ports_mapped: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MappedWitnessPorts {
    pub local: (u16, u16),
    pub external: (u16, u16),
}

#[derive(Clone, Debug)]
pub struct PortMapLease {
    pub protocol: &'static str,
    pub gateway: Ipv4Addr,
    pub local_v4: Option<Ipv4Addr>,
    pub local_v6: Option<Ipv6Addr>,
    pub internal_v4_port: Option<u16>,
    pub internal_v6_port: Option<u16>,
    pub external_v4: Option<SocketAddrV4>,
    pub witness_v4_ports: Option<MappedWitnessPorts>,
    pub ipv6_pinhole: bool,
    pub renew_after: Duration,
    backend: LeaseBackend,
}

impl PortMapLease {
    pub fn view(&self) -> PortMapView {
        PortMapView {
            protocol: self.protocol,
            external_v4: self.external_v4.map(|a| a.to_string()),
            v4_is_global: self
                .external_v4
                .is_some_and(|a| is_global_ip(IpAddr::V4(*a.ip()))),
            ipv6_pinhole: self.ipv6_pinhole,
            witness_ports_mapped: self.global_witness_v4().is_some(),
        }
    }

    pub fn global_v4_addr(&self) -> Option<SocketAddr> {
        self.external_v4
            .filter(|a| a.port() != 0 && is_global_ip(IpAddr::V4(*a.ip())))
            .map(SocketAddr::V4)
    }

    /// Return the router-mapped `100.64.0.0/10` CGNAT WAN address when the gateway sits inside
    /// an ISP carrier-grade NAT pool (used for intra-pool sidecar direct racing).
    pub fn cgnat_v4_addr(&self) -> Option<SocketAddrV4> {
        self.external_v4
            .filter(|a| a.port() != 0 && is_cgnat_v4(*a.ip()))
    }

    pub fn global_witness_v4(&self) -> Option<(Ipv4Addr, MappedWitnessPorts)> {
        let ext = self.external_v4?;
        if !is_global_ip(IpAddr::V4(*ext.ip())) {
            return None;
        }
        Some((*ext.ip(), self.witness_v4_ports?))
    }
}

#[derive(Clone, Debug)]
enum LeaseBackend {
    Pcp {
        nonce_v4: [u8; 12],
        nonce_v6: [u8; 12],
        nonce_w1: [u8; 12],
        nonce_w2: [u8; 12],
        mapped_v4_port: Option<u16>,
    },
    NatPmp {
        mapped_v4_port: u16,
    },
    Upnp {
        v4_control: Option<RouterEndpoint>,
        v4_service: Option<String>,
        v4_external_port: Option<u16>,
        v4_permanent: bool,
        v6_control: Option<RouterEndpoint>,
        v6_pinhole_id: Option<String>,
    },
}

#[derive(Clone, Debug)]
struct RouterEndpoint {
    ip: Ipv4Addr,
    port: u16,
    path: String,
}

/// RFC 6598 Shared Address Space (`100.64.0.0/10`), commonly used on carrier CGNAT WAN links.
pub fn is_cgnat_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    o[0] == 100 && (o[1] & 0xC0) == 64
}

/// Only allow RFC 1918 private, RFC 6598 CGNAT, or link-local IPv4 router addresses.
pub(crate) fn is_lan_gateway_v4(ip: Ipv4Addr) -> bool {
    if ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() || ip.is_broadcast() {
        return false;
    }
    ip.is_private() || ip.is_link_local() || is_cgnat_v4(ip)
}

/// Discover primary outbound local IPv4 and global IPv6 addresses without transmitting packets.
async fn local_outbound_ips() -> (Option<Ipv4Addr>, Option<Ipv6Addr>) {
    let v4 = match UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).await {
        Ok(s) => {
            if s.connect(SocketAddrV4::new(Ipv4Addr::new(223, 5, 5, 5), 53))
                .await
                .is_ok()
                || s.connect(SocketAddrV4::new(Ipv4Addr::new(1, 1, 1, 1), 53))
                    .await
                    .is_ok()
            {
                match s.local_addr().ok().map(|a| a.ip()) {
                    Some(IpAddr::V4(ip)) if !ip.is_unspecified() && !ip.is_loopback() => Some(ip),
                    _ => None,
                }
            } else {
                None
            }
        }
        Err(_) => None,
    };

    let v6 = match UdpSocket::bind((Ipv6Addr::UNSPECIFIED, 0)).await {
        Ok(s) => {
            let probe = SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0x2400, 0x3200, 0, 0, 0, 0, 0, 1)),
                53,
            );
            if s.connect(probe).await.is_ok() {
                match s.local_addr().ok().map(|a| a.ip()) {
                    Some(IpAddr::V6(ip)) if is_global_ip(IpAddr::V6(ip)) => Some(ip),
                    _ => None,
                }
            } else {
                None
            }
        }
        Err(_) => None,
    };

    (v4, v6)
}

#[cfg(target_os = "linux")]
async fn default_gateway_v4() -> Option<Ipv4Addr> {
    let text = tokio::fs::read_to_string("/proc/net/route").await.ok()?;
    for line in text.lines().skip(1) {
        let mut cols = line.split_whitespace();
        let _iface = cols.next()?;
        let dest = cols.next()?;
        let gw_hex = cols.next()?;
        if dest != "00000000" {
            continue;
        }
        if let Ok(raw) = u32::from_str_radix(gw_hex, 16) {
            let ip = Ipv4Addr::from(raw.to_ne_bytes());
            if is_lan_gateway_v4(ip) {
                return Some(ip);
            }
        }
    }
    None
}

#[cfg(target_os = "windows")]
async fn default_gateway_v4() -> Option<Ipv4Addr> {
    use windows_sys::Win32::NetworkManagement::IpHelper::{GetBestRoute, MIB_IPFORWARDROW};
    // SAFETY: `MIB_IPFORWARDROW` is a plain C POD struct valid for all-zero initialization.
    let mut row: MIB_IPFORWARDROW = unsafe { std::mem::zeroed() };
    // SAFETY: `&mut row` is a valid writable `MIB_IPFORWARDROW` out-parameter for `GetBestRoute`.
    let rc = unsafe { GetBestRoute(u32::from_ne_bytes([1, 1, 1, 1]), 0, &mut row) };
    if rc == 0 {
        let ip = Ipv4Addr::from(row.dwForwardNextHop.to_ne_bytes());
        if is_lan_gateway_v4(ip) {
            return Some(ip);
        }
    }
    None
}

#[cfg(all(unix, not(target_os = "linux")))]
async fn default_gateway_v4() -> Option<Ipv4Addr> {
    let out = tokio::time::timeout(
        Duration::from_secs(1),
        tokio::process::Command::new("route")
            .args(["-n", "get", "default"])
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("gateway:")
            && let Ok(ip) = rest.trim().parse::<Ipv4Addr>()
            && is_lan_gateway_v4(ip)
        {
            return Some(ip);
        }
    }
    None
}

fn renew_interval(granted_secs: u32) -> Duration {
    let half = u64::from(granted_secs) / 2;
    Duration::from_secs(half.clamp(MIN_RENEW_SECS, MAX_RENEW_SECS))
}

/// Attempt to acquire a UDP port mapping (and IPv6 pinhole when available) on the local gateway.
/// Returns `None` silently if the host is already on a public IP or no router responds.
pub async fn acquire_port_mapping(
    v4_port: Option<u16>,
    v6_port: Option<u16>,
) -> Option<PortMapLease> {
    if v4_port.is_none() && v6_port.is_none() {
        return None;
    }
    let (local_v4, local_v6) = local_outbound_ips().await;
    // Skip IPv4 NAT mapping if the host's local IPv4 is already a global public IP (e.g. VPS).
    let need_v4_map = v4_port.filter(|&p| p != 0 && local_v4.is_some_and(is_lan_gateway_v4));
    let need_v6_pinhole = v6_port.filter(|&p| p != 0 && local_v6.is_some());
    if need_v4_map.is_none() && need_v6_pinhole.is_none() {
        return None;
    }

    let mut gateway = default_gateway_v4().await;

    // 1. Try PCP (RFC 6887) first: supports both IPv4 NAT mapping and IPv6 firewall pinhole.
    if let Some(gw) = gateway {
        let mut nonces = [0u8; 48];
        if getrandom::fill(&mut nonces).is_ok() {
            let nonce_v4: [u8; 12] = nonces[0..12].try_into().unwrap();
            let nonce_v6: [u8; 12] = nonces[12..24].try_into().unwrap();
            let nonce_w1: [u8; 12] = nonces[24..36].try_into().unwrap();
            let nonce_w2: [u8; 12] = nonces[36..48].try_into().unwrap();
            match try_pcp_map(
                gw,
                local_v4,
                local_v6,
                need_v4_map,
                need_v6_pinhole,
                [nonce_v4, nonce_v6, nonce_w1, nonce_w2],
                DEFAULT_LEASE_SECS,
            )
            .await
            {
                PcpOutcome::Ok(lease) => return Some(*lease),
                PcpOutcome::TryNatPmp | PcpOutcome::Unsupported => {}
            }
        }

        // 2. Try NAT-PMP (RFC 6886) for IPv4 mapping.
        if let Some(port) = need_v4_map
            && let Some(lease) =
                try_natpmp_map(gw, local_v4, port, port, None, DEFAULT_LEASE_SECS).await
        {
            return Some(lease);
        }
    }

    // 3. Fallback to UPnP IGD (v2/v1) via SSDP discovery.
    let bind_ip = local_v4.unwrap_or(Ipv4Addr::UNSPECIFIED);
    let ssdp = ssdp_discover_igd(bind_ip, gateway).await?;
    if gateway.is_none() {
        gateway = Some(ssdp.ip);
    }
    let gw = gateway?;
    // If OS gateway lookup failed earlier, try PCP/NAT-PMP quickly against SSDP's router IP too.
    let desc = fetch_router_xml(&ssdp).await?;
    try_upnp_map(
        gw,
        &ssdp,
        &desc,
        local_v4,
        local_v6,
        need_v4_map,
        need_v6_pinhole,
    )
    .await
}

/// Renew an existing port mapping lease; falls back to full re-acquisition if renewal fails.
pub async fn renew_port_mapping(lease: &PortMapLease) -> Option<PortMapLease> {
    match &lease.backend {
        LeaseBackend::Pcp {
            nonce_v4,
            nonce_v6,
            nonce_w1,
            nonce_w2,
            ..
        } => {
            if let PcpOutcome::Ok(next) = try_pcp_map(
                lease.gateway,
                lease.local_v4,
                lease.local_v6,
                lease.internal_v4_port,
                lease.internal_v6_port,
                [*nonce_v4, *nonce_v6, *nonce_w1, *nonce_w2],
                DEFAULT_LEASE_SECS,
            )
            .await
            {
                return Some(*next);
            }
        }
        LeaseBackend::NatPmp { mapped_v4_port } => {
            if let Some(internal) = lease.internal_v4_port
                && let Some(next) = try_natpmp_map(
                    lease.gateway,
                    lease.local_v4,
                    internal,
                    *mapped_v4_port,
                    lease.witness_v4_ports.map(|w| w.external),
                    DEFAULT_LEASE_SECS,
                )
                .await
            {
                return Some(next);
            }
        }
        LeaseBackend::Upnp {
            v4_control,
            v4_service,
            v4_external_port,
            v4_permanent,
            v6_control,
            v6_pinhole_id,
        } => {
            let mut next = lease.clone();
            let mut any_ok = false;
            if let (Some(ctrl), Some(svc), Some(local_v4), Some(internal), Some(ext)) = (
                v4_control.as_ref(),
                v4_service.as_deref(),
                lease.local_v4,
                lease.internal_v4_port,
                *v4_external_port,
            ) {
                let dur = if *v4_permanent { 0 } else { DEFAULT_LEASE_SECS };
                if upnp_add_port_mapping(ctrl, svc, local_v4, internal, ext, dur)
                    .await
                    .is_ok()
                {
                    if let Some(ext_ip) = upnp_get_external_ip(ctrl, svc).await {
                        next.external_v4 = Some(SocketAddrV4::new(ext_ip, ext));
                        if is_global_ip(IpAddr::V4(ext_ip)) {
                            next.witness_v4_ports = upnp_map_witness_pair(
                                ctrl,
                                svc,
                                local_v4,
                                internal,
                                ext,
                                dur,
                                lease.witness_v4_ports.map(|w| w.external),
                            )
                            .await;
                        } else {
                            next.witness_v4_ports = None;
                        }
                    }
                    any_ok = true;
                }
            }
            if let (Some(ctrl), Some(local_v6), Some(v6_port)) =
                (v6_control.as_ref(), lease.local_v6, lease.internal_v6_port)
            {
                let renewed_id = if let Some(uid) = v6_pinhole_id.as_deref() {
                    if upnp_update_pinhole(ctrl, uid, DEFAULT_LEASE_SECS).await {
                        Some(uid.to_owned())
                    } else {
                        upnp_add_pinhole(ctrl, local_v6, v6_port, DEFAULT_LEASE_SECS).await
                    }
                } else {
                    upnp_add_pinhole(ctrl, local_v6, v6_port, DEFAULT_LEASE_SECS).await
                };
                if let Some(uid) = renewed_id {
                    next.ipv6_pinhole = true;
                    if let LeaseBackend::Upnp { v6_pinhole_id, .. } = &mut next.backend {
                        *v6_pinhole_id = Some(uid);
                    }
                    any_ok = true;
                }
            }
            if any_ok {
                next.renew_after = renew_interval(DEFAULT_LEASE_SECS);
                return Some(next);
            }
        }
    }
    acquire_port_mapping(lease.internal_v4_port, lease.internal_v6_port).await
}

/// Best-effort teardown of an active mapping / pinhole on daemon shutdown.
pub async fn release_port_mapping(lease: &PortMapLease) {
    let _ = tokio::time::timeout(Duration::from_millis(600), async {
        match &lease.backend {
            LeaseBackend::Pcp {
                nonce_v4,
                nonce_v6,
                nonce_w1,
                nonce_w2,
                mapped_v4_port,
            } => {
                let Ok(sock) = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).await
                else {
                    return;
                };
                let dst = SocketAddrV4::new(lease.gateway, PMP_PCP_PORT);
                if let (Some(lv4), Some(int_p)) = (lease.local_v4, lease.internal_v4_port) {
                    let pkt = build_pcp_map_req(
                        IpAddr::V4(lv4),
                        *nonce_v4,
                        int_p,
                        mapped_v4_port.unwrap_or(int_p),
                        0,
                    );
                    let _ = sock.send_to(&pkt, dst).await;
                    if let Some(w) = lease.witness_v4_ports {
                        let p1 = build_pcp_map_req(
                            IpAddr::V4(lv4),
                            *nonce_w1,
                            w.local.0,
                            w.external.0,
                            0,
                        );
                        let p2 = build_pcp_map_req(
                            IpAddr::V4(lv4),
                            *nonce_w2,
                            w.local.1,
                            w.external.1,
                            0,
                        );
                        let _ = sock.send_to(&p1, dst).await;
                        let _ = sock.send_to(&p2, dst).await;
                    }
                }
                if lease.ipv6_pinhole
                    && let (Some(lv6), Some(int_p)) = (lease.local_v6, lease.internal_v6_port)
                {
                    let pkt = build_pcp_map_req(IpAddr::V6(lv6), *nonce_v6, int_p, int_p, 0);
                    let _ = sock.send_to(&pkt, dst).await;
                }
            }
            LeaseBackend::NatPmp { mapped_v4_port } => {
                if let Some(int_p) = lease.internal_v4_port
                    && let Ok(sock) =
                        UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).await
                {
                    let dst = SocketAddrV4::new(lease.gateway, PMP_PCP_PORT);
                    let pkt = build_natpmp_map_req(int_p, *mapped_v4_port, 0);
                    let _ = sock.send_to(&pkt, dst).await;
                    if let Some(w) = lease.witness_v4_ports {
                        let p1 = build_natpmp_map_req(w.local.0, w.external.0, 0);
                        let p2 = build_natpmp_map_req(w.local.1, w.external.1, 0);
                        let _ = sock.send_to(&p1, dst).await;
                        let _ = sock.send_to(&p2, dst).await;
                    }
                }
            }
            LeaseBackend::Upnp {
                v4_control,
                v4_service,
                v4_external_port,
                v6_control,
                v6_pinhole_id,
                ..
            } => {
                if let (Some(ctrl), Some(svc), Some(ext)) = (
                    v4_control.as_ref(),
                    v4_service.as_deref(),
                    *v4_external_port,
                ) {
                    let _ = upnp_delete_port_mapping(ctrl, svc, ext).await;
                    if let Some(w) = lease.witness_v4_ports {
                        let _ = upnp_delete_port_mapping(ctrl, svc, w.external.0).await;
                        let _ = upnp_delete_port_mapping(ctrl, svc, w.external.1).await;
                    }
                }
                if let (Some(ctrl), Some(uid)) = (v6_control.as_ref(), v6_pinhole_id.as_deref()) {
                    let _ = upnp_delete_pinhole(ctrl, uid).await;
                }
            }
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// PCP (RFC 6887)
// ---------------------------------------------------------------------------

enum PcpOutcome {
    Ok(Box<PortMapLease>),
    TryNatPmp,
    Unsupported,
}

fn ip_to_pcp_bytes(ip: IpAddr) -> [u8; 16] {
    match ip {
        IpAddr::V4(v4) => v4.to_ipv6_mapped().octets(),
        IpAddr::V6(v6) => v6.octets(),
    }
}

fn pcp_bytes_to_ip(raw: &[u8; 16]) -> IpAddr {
    let v6 = Ipv6Addr::from(*raw);
    if let Some(v4) = v6.to_ipv4_mapped() {
        IpAddr::V4(v4)
    } else {
        IpAddr::V6(v6)
    }
}

fn build_pcp_map_req(
    client_ip: IpAddr,
    nonce: [u8; 12],
    internal_port: u16,
    suggested_port: u16,
    lifetime_secs: u32,
) -> [u8; 60] {
    let mut pkt = [0u8; 60];
    pkt[0] = 2; // PCP version 2
    pkt[1] = 1; // MAP opcode, R=0 (request)
    pkt[4..8].copy_from_slice(&lifetime_secs.to_be_bytes());
    pkt[8..24].copy_from_slice(&ip_to_pcp_bytes(client_ip));
    pkt[24..36].copy_from_slice(&nonce);
    pkt[36] = 17; // UDP
    pkt[40..42].copy_from_slice(&internal_port.to_be_bytes());
    pkt[42..44].copy_from_slice(&suggested_port.to_be_bytes());
    let suggested_ip = match client_ip {
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        IpAddr::V6(v6) => IpAddr::V6(v6),
    };
    pkt[44..60].copy_from_slice(&ip_to_pcp_bytes(suggested_ip));
    pkt
}

#[derive(Clone, Copy, Debug)]
struct PcpReply {
    result_code: u8,
    lifetime: u32,
    external_port: u16,
    external_ip: IpAddr,
}

fn parse_pcp_map_reply(
    buf: &[u8],
    expected_nonce: &[u8; 12],
    internal_port: u16,
) -> Option<PcpReply> {
    if buf.len() < 60 {
        return None;
    }
    let version = buf[0];
    if version != 2 {
        return None;
    }
    let opcode = buf[1];
    if opcode != (0x80 | 1) {
        return None;
    }
    let result_code = buf[3];
    if result_code != 0 {
        return Some(PcpReply {
            result_code,
            lifetime: 0,
            external_port: 0,
            external_ip: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        });
    }
    if &buf[24..36] != expected_nonce || buf[36] != 17 {
        return None;
    }
    let resp_internal = u16::from_be_bytes([buf[40], buf[41]]);
    if resp_internal != internal_port {
        return None;
    }
    let lifetime = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    let external_port = u16::from_be_bytes([buf[42], buf[43]]);
    let raw_ip: [u8; 16] = buf[44..60].try_into().ok()?;
    Some(PcpReply {
        result_code: 0,
        lifetime,
        external_port,
        external_ip: pcp_bytes_to_ip(&raw_ip),
    })
}

async fn send_pcp_single(
    sock: &UdpSocket,
    gw: SocketAddrV4,
    client_ip: IpAddr,
    nonce: [u8; 12],
    internal_port: u16,
    lifetime_secs: u32,
) -> Option<PcpReply> {
    let req = build_pcp_map_req(
        client_ip,
        nonce,
        internal_port,
        internal_port,
        lifetime_secs,
    );
    let mut buf = [0u8; 128];
    for attempt in 0..2 {
        if sock.send_to(&req, gw).await.is_err() {
            return None;
        }
        let wait = if attempt == 0 {
            UDP_PROBE_TIMEOUT
        } else {
            Duration::from_millis(650)
        };
        let deadline = tokio::time::Instant::now() + wait;
        while let Ok(Ok((n, from))) =
            tokio::time::timeout_at(deadline, sock.recv_from(&mut buf)).await
        {
            if from != SocketAddr::V4(gw) {
                continue;
            }
            if let Some(reply) = parse_pcp_map_reply(&buf[..n], &nonce, internal_port) {
                return Some(reply);
            }
            // RFC 6887 §9: a NAT-PMP-only server answers PCP v2 with version=0, opcode=129/128, rc=1.
            if n >= 4 && buf[0] == 0 && buf[3] == 1 {
                return Some(PcpReply {
                    result_code: 1,
                    lifetime: 0,
                    external_port: 0,
                    external_ip: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                });
            }
        }
    }
    None
}

#[allow(
    clippy::too_many_arguments,
    reason = "PCP mapping request takes gateway, local addresses, protocol ports, nonce, and lifetime explicitly"
)]
async fn try_pcp_map(
    gateway: Ipv4Addr,
    local_v4: Option<Ipv4Addr>,
    local_v6: Option<Ipv6Addr>,
    v4_port: Option<u16>,
    v6_port: Option<u16>,
    nonces: [[u8; 12]; 4],
    lifetime_secs: u32,
) -> PcpOutcome {
    let [nonce_v4, nonce_v6, nonce_w1, nonce_w2] = nonces;
    let Ok(sock) = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).await else {
        return PcpOutcome::Unsupported;
    };
    let gw = SocketAddrV4::new(gateway, PMP_PCP_PORT);
    let mut external_v4 = None;
    let mut mapped_v4_port = None;
    let mut witness_v4_ports = None;
    let mut ipv6_pinhole = false;
    let mut min_life = lifetime_secs;

    if let (Some(lv4), Some(port)) = (local_v4, v4_port) {
        let Some(rep) =
            send_pcp_single(&sock, gw, IpAddr::V4(lv4), nonce_v4, port, lifetime_secs).await
        else {
            return PcpOutcome::Unsupported;
        };
        if rep.result_code == 1 {
            return PcpOutcome::TryNatPmp;
        }
        if rep.result_code == 0
            && rep.external_port != 0
            && let IpAddr::V4(ext_ip) = rep.external_ip
        {
            external_v4 = Some(SocketAddrV4::new(ext_ip, rep.external_port));
            mapped_v4_port = Some(rep.external_port);
            if rep.lifetime > 0 {
                min_life = min_life.min(rep.lifetime);
            }
            // When the gateway holds a genuine global public IPv4, also map the dual witness ports
            // (p2p+1, p2p+2) so this host can serve as a zero-infra private dual-port STUN witness.
            if is_global_ip(IpAddr::V4(ext_ip))
                && let (Some(lp1), Some(lp2)) = (port.checked_add(1), port.checked_add(2))
                && let Some(r1) =
                    send_pcp_single(&sock, gw, IpAddr::V4(lv4), nonce_w1, lp1, lifetime_secs).await
                && r1.result_code == 0
                && r1.external_port != 0
                && r1.external_port != rep.external_port
                && let Some(r2) =
                    send_pcp_single(&sock, gw, IpAddr::V4(lv4), nonce_w2, lp2, lifetime_secs).await
                && r2.result_code == 0
                && r2.external_port != 0
                && r2.external_port != rep.external_port
                && r2.external_port != r1.external_port
            {
                witness_v4_ports = Some(MappedWitnessPorts {
                    local: (lp1, lp2),
                    external: (r1.external_port, r2.external_port),
                });
                if r1.lifetime > 0 {
                    min_life = min_life.min(r1.lifetime);
                }
                if r2.lifetime > 0 {
                    min_life = min_life.min(r2.lifetime);
                }
            }
        }
    }

    if let (Some(lv6), Some(port)) = (local_v6, v6_port)
        && let Some(rep) =
            send_pcp_single(&sock, gw, IpAddr::V6(lv6), nonce_v6, port, lifetime_secs).await
        && rep.result_code == 0
        && rep.external_port != 0
    {
        ipv6_pinhole = true;
        if rep.lifetime > 0 {
            min_life = min_life.min(rep.lifetime);
        }
    }

    if external_v4.is_none() && !ipv6_pinhole {
        return PcpOutcome::Unsupported;
    }

    PcpOutcome::Ok(Box::new(PortMapLease {
        protocol: "pcp",
        gateway,
        local_v4,
        local_v6,
        internal_v4_port: v4_port,
        internal_v6_port: v6_port,
        external_v4,
        witness_v4_ports,
        ipv6_pinhole,
        renew_after: renew_interval(min_life),
        backend: LeaseBackend::Pcp {
            nonce_v4,
            nonce_v6,
            nonce_w1,
            nonce_w2,
            mapped_v4_port,
        },
    }))
}

// ---------------------------------------------------------------------------
// NAT-PMP (RFC 6886)
// ---------------------------------------------------------------------------

fn build_natpmp_map_req(internal_port: u16, suggested_port: u16, lifetime_secs: u32) -> [u8; 12] {
    let mut pkt = [0u8; 12];
    pkt[0] = 0; // version 0
    pkt[1] = 1; // UDP map
    pkt[4..6].copy_from_slice(&internal_port.to_be_bytes());
    pkt[6..8].copy_from_slice(&suggested_port.to_be_bytes());
    pkt[8..12].copy_from_slice(&lifetime_secs.to_be_bytes());
    pkt
}

fn parse_natpmp_ext_ip(buf: &[u8]) -> Option<Ipv4Addr> {
    if buf.len() < 12 || buf[0] != 0 || buf[1] != 128 {
        return None;
    }
    if u16::from_be_bytes([buf[2], buf[3]]) != 0 {
        return None;
    }
    Some(Ipv4Addr::new(buf[8], buf[9], buf[10], buf[11]))
}

fn parse_natpmp_map_reply(buf: &[u8], expected_internal: u16) -> Option<(u16, u32)> {
    if buf.len() < 16 || buf[0] != 0 || buf[1] != 129 {
        return None;
    }
    if u16::from_be_bytes([buf[2], buf[3]]) != 0 {
        return None;
    }
    let internal = u16::from_be_bytes([buf[8], buf[9]]);
    if internal != expected_internal {
        return None;
    }
    let external = u16::from_be_bytes([buf[10], buf[11]]);
    let lifetime = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
    if external == 0 {
        return None;
    }
    Some((external, lifetime))
}

async fn natpmp_map_one(
    sock: &UdpSocket,
    gw: SocketAddrV4,
    internal_port: u16,
    suggested_port: u16,
    lifetime_secs: u32,
) -> Option<(u16, u32)> {
    let req = build_natpmp_map_req(internal_port, suggested_port, lifetime_secs);
    let mut buf = [0u8; 64];
    for _ in 0..2 {
        if sock.send_to(&req, gw).await.is_err() {
            return None;
        }
        let deadline = tokio::time::Instant::now() + UDP_PROBE_TIMEOUT;
        while let Ok(Ok((n, from))) =
            tokio::time::timeout_at(deadline, sock.recv_from(&mut buf)).await
        {
            if from == SocketAddr::V4(gw)
                && let Some(m) = parse_natpmp_map_reply(&buf[..n], internal_port)
            {
                return Some(m);
            }
        }
    }
    None
}

async fn try_natpmp_map(
    gateway: Ipv4Addr,
    local_v4: Option<Ipv4Addr>,
    internal_port: u16,
    suggested_port: u16,
    suggested_witness: Option<(u16, u16)>,
    lifetime_secs: u32,
) -> Option<PortMapLease> {
    let sock = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
        .await
        .ok()?;
    let gw = SocketAddrV4::new(gateway, PMP_PCP_PORT);
    let mut buf = [0u8; 64];

    // 1. Query external IPv4.
    let mut ext_ip = None;
    for _ in 0..2 {
        if sock.send_to(&[0u8, 0u8], gw).await.is_err() {
            return None;
        }
        let deadline = tokio::time::Instant::now() + UDP_PROBE_TIMEOUT;
        while let Ok(Ok((n, from))) =
            tokio::time::timeout_at(deadline, sock.recv_from(&mut buf)).await
        {
            if from == SocketAddr::V4(gw)
                && let Some(ip) = parse_natpmp_ext_ip(&buf[..n])
            {
                ext_ip = Some(ip);
                break;
            }
        }
        if ext_ip.is_some() {
            break;
        }
    }
    let ext_ip = ext_ip?;

    // 2. Request primary UDP port mapping.
    let (ext_port, mut min_life) =
        natpmp_map_one(&sock, gw, internal_port, suggested_port, lifetime_secs).await?;
    if min_life == 0 {
        min_life = lifetime_secs;
    }

    // 3. When gateway has a global public IPv4, also map dual witness ports (p2p+1, p2p+2).
    let mut witness_v4_ports = None;
    if is_global_ip(IpAddr::V4(ext_ip))
        && let (Some(lp1), Some(lp2)) = (internal_port.checked_add(1), internal_port.checked_add(2))
    {
        let (sp1, sp2) = suggested_witness.unwrap_or((lp1, lp2));
        if let Some((ep1, l1)) = natpmp_map_one(&sock, gw, lp1, sp1, lifetime_secs).await
            && ep1 != ext_port
            && let Some((ep2, l2)) = natpmp_map_one(&sock, gw, lp2, sp2, lifetime_secs).await
            && ep2 != ext_port
            && ep2 != ep1
        {
            witness_v4_ports = Some(MappedWitnessPorts {
                local: (lp1, lp2),
                external: (ep1, ep2),
            });
            if l1 > 0 {
                min_life = min_life.min(l1);
            }
            if l2 > 0 {
                min_life = min_life.min(l2);
            }
        }
    }

    Some(PortMapLease {
        protocol: "natpmp",
        gateway,
        local_v4,
        local_v6: None,
        internal_v4_port: Some(internal_port),
        internal_v6_port: None,
        external_v4: Some(SocketAddrV4::new(ext_ip, ext_port)),
        witness_v4_ports,
        ipv6_pinhole: false,
        renew_after: renew_interval(min_life),
        backend: LeaseBackend::NatPmp {
            mapped_v4_port: ext_port,
        },
    })
}

// ---------------------------------------------------------------------------
// UPnP IGD (v2/v1) SSDP + minimal zero-dep SOAP
// ---------------------------------------------------------------------------

fn parse_validated_router_url(url: &str, expected_ip: Ipv4Addr) -> Option<RouterEndpoint> {
    let trimmed = url.trim();
    if trimmed.len() > 512 || trimmed.bytes().any(|b| b <= 0x20 || b == b'@') {
        return None;
    }
    let rest = if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("http://") {
        &trimmed[7..]
    } else {
        return None;
    };
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (h, p.parse::<u16>().ok()?),
        None => (authority, 80),
    };
    if port == 0 {
        return None;
    }
    let ip: Ipv4Addr = host.parse().ok()?;
    if ip != expected_ip || !is_lan_gateway_v4(ip) {
        return None;
    }
    Some(RouterEndpoint {
        ip,
        port,
        path: path.to_owned(),
    })
}

fn resolve_control_url(base: &RouterEndpoint, raw_control: &str) -> Option<RouterEndpoint> {
    let c = raw_control.trim();
    if c.is_empty() || c.bytes().any(|b| b <= 0x20 || b == b'@') {
        return None;
    }
    if c.len() >= 7 && c[..7].eq_ignore_ascii_case("http://") {
        return parse_validated_router_url(c, base.ip);
    }
    let path = if c.starts_with('/') {
        c.to_owned()
    } else {
        let dir = match base.path.rfind('/') {
            Some(i) => &base.path[..=i],
            None => "/",
        };
        format!("{dir}{c}")
    };
    Some(RouterEndpoint {
        ip: base.ip,
        port: base.port,
        path,
    })
}

async fn ssdp_discover_igd(
    bind_ip: Ipv4Addr,
    preferred_gw: Option<Ipv4Addr>,
) -> Option<RouterEndpoint> {
    let sock = UdpSocket::bind(SocketAddrV4::new(bind_ip, 0)).await.ok()?;
    const TARGETS: &[&str] = &[
        "urn:schemas-upnp-org:device:InternetGatewayDevice:2",
        "urn:schemas-upnp-org:device:InternetGatewayDevice:1",
    ];
    for st in TARGETS {
        let msg = format!(
            "M-SEARCH * HTTP/1.1\r\n\
             HOST: 239.255.255.250:1900\r\n\
             MAN: \"ssdp:discover\"\r\n\
             MX: 1\r\n\
             ST: {st}\r\n\r\n"
        );
        let _ = sock.send_to(msg.as_bytes(), SSDP_MULTICAST).await;
    }

    let mut best: Option<(u8, RouterEndpoint)> = None;
    let mut buf = [0u8; 2048];
    let mut deadline = tokio::time::Instant::now() + SSDP_DISCOVER_WINDOW;
    while let Ok(Ok((n, from))) = tokio::time::timeout_at(deadline, sock.recv_from(&mut buf)).await
    {
        let SocketAddr::V4(src_v4) = from else {
            continue;
        };
        let src_ip = *src_v4.ip();
        if !is_lan_gateway_v4(src_ip) {
            continue;
        }
        if let Some(gw) = preferred_gw
            && src_ip != gw
        {
            continue;
        }
        let text = String::from_utf8_lossy(&buf[..n]);
        let mut loc = None;
        let mut is_v2 = false;
        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed.len() > 9 && trimmed[..9].eq_ignore_ascii_case("location:") {
                loc = Some(trimmed[9..].trim());
            } else if trimmed.contains("InternetGatewayDevice:2") {
                is_v2 = true;
            }
        }
        let Some(loc) = loc else {
            continue;
        };
        let Some(ep) = parse_validated_router_url(loc, src_ip) else {
            continue;
        };
        let rank = if is_v2 { 2 } else { 1 };
        if best.as_ref().is_none_or(|(r, _)| rank > *r) {
            best = Some((rank, ep));
            if is_v2 {
                break;
            }
            // Wait briefly for an IGDv2 reply after seeing IGDv1.
            deadline = deadline.min(tokio::time::Instant::now() + Duration::from_millis(250));
        }
    }
    best.map(|(_, ep)| ep)
}

async fn router_http_exchange(
    ep: &RouterEndpoint,
    request: &[u8],
    max_bytes: usize,
) -> Option<(u16, String)> {
    tokio::time::timeout(HTTP_IO_TIMEOUT, async {
        let mut stream = TcpStream::connect((ep.ip, ep.port)).await.ok()?;
        stream.write_all(request).await.ok()?;
        let mut resp = Vec::with_capacity(4096);
        let mut chunk = [0u8; 2048];
        loop {
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                break;
            }
            let take = n.min(max_bytes.saturating_sub(resp.len()));
            resp.extend_from_slice(&chunk[..take]);
            if resp.len() >= max_bytes {
                break;
            }
        }
        let text = String::from_utf8_lossy(&resp).into_owned();
        let status_line = text.lines().next()?;
        let code = status_line.split_whitespace().nth(1)?.parse::<u16>().ok()?;
        let body = text
            .split_once("\r\n\r\n")
            .map(|(_, b)| b.to_owned())
            .or_else(|| text.split_once("\n\n").map(|(_, b)| b.to_owned()))
            .unwrap_or_default();
        Some((code, body))
    })
    .await
    .ok()
    .flatten()
}

async fn fetch_router_xml(ep: &RouterEndpoint) -> Option<String> {
    let req = format!(
        "GET {} HTTP/1.0\r\nHost: {}:{}\r\nConnection: close\r\n\r\n",
        ep.path, ep.ip, ep.port
    );
    let (code, body) = router_http_exchange(ep, req.as_bytes(), MAX_DESC_XML_BYTES).await?;
    (code == 200).then_some(body)
}

fn find_ascii_ci(haystack: &str, needle: &str) -> Option<usize> {
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    if n.is_empty() || n.len() > h.len() {
        return None;
    }
    h.windows(n.len()).position(|w| w.eq_ignore_ascii_case(n))
}

fn extract_xml_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}");
    let close = format!("</{tag}>");
    let start_idx = find_ascii_ci(xml, &open)?;
    let after_open = &xml[start_idx + open.len()..];
    let gt = after_open.find('>')?;
    let content = &after_open[gt + 1..];
    let end_idx = find_ascii_ci(content, &close)?;
    Some(content[..end_idx].trim())
}

struct UpnpServices {
    v4: Option<(String, RouterEndpoint)>,
    v6_fw: Option<RouterEndpoint>,
}

fn parse_igd_services(xml: &str, base: &RouterEndpoint) -> UpnpServices {
    let mut v4_best: Option<(u8, String, RouterEndpoint)> = None;
    let mut v6_fw: Option<RouterEndpoint> = None;

    let mut cursor = xml;
    while let Some(s_start) = find_ascii_ci(cursor, "<service>") {
        let rest = &cursor[s_start + 9..];
        let Some(s_end) = find_ascii_ci(rest, "</service>") else {
            break;
        };
        let block = &rest[..s_end];
        cursor = &rest[s_end + 10..];

        let Some(st) = extract_xml_tag(block, "serviceType") else {
            continue;
        };
        let Some(cu) = extract_xml_tag(block, "controlURL") else {
            continue;
        };
        let Some(ep) = resolve_control_url(base, cu) else {
            continue;
        };
        let v4_rank = if st.eq_ignore_ascii_case("urn:schemas-upnp-org:service:WANIPConnection:2") {
            3
        } else if st.eq_ignore_ascii_case("urn:schemas-upnp-org:service:WANIPConnection:1") {
            2
        } else if st.eq_ignore_ascii_case("urn:schemas-upnp-org:service:WANPPPConnection:1") {
            1
        } else {
            0
        };
        if v4_rank > 0 && v4_best.as_ref().is_none_or(|(r, _, _)| v4_rank > *r) {
            v4_best = Some((v4_rank, st.to_owned(), ep));
        } else if v6_fw.is_none()
            && st.eq_ignore_ascii_case("urn:schemas-upnp-org:service:WANIPv6FirewallControl:1")
        {
            v6_fw = Some(ep);
        }
    }

    UpnpServices {
        v4: v4_best.map(|(_, st, ep)| (st, ep)),
        v6_fw,
    }
}

async fn upnp_soap(
    ep: &RouterEndpoint,
    service: &str,
    action: &str,
    args_xml: &str,
) -> Option<(u16, String)> {
    let body = format!(
        "<?xml version=\"1.0\"?>\
         <s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" \
         s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\">\
         <s:Body><u:{action} xmlns:u=\"{service}\">{args_xml}</u:{action}></s:Body>\
         </s:Envelope>"
    );
    let req = format!(
        "POST {} HTTP/1.0\r\n\
         Host: {}:{}\r\n\
         Content-Type: text/xml; charset=\"utf-8\"\r\n\
         Content-Length: {}\r\n\
         SOAPACTION: \"{service}#{action}\"\r\n\
         Connection: close\r\n\r\n\
         {body}",
        ep.path,
        ep.ip,
        ep.port,
        body.len()
    );
    router_http_exchange(ep, req.as_bytes(), MAX_SOAP_RESP_BYTES).await
}

async fn upnp_get_external_ip(ep: &RouterEndpoint, service: &str) -> Option<Ipv4Addr> {
    let (code, body) = upnp_soap(ep, service, "GetExternalIPAddress", "").await?;
    if code != 200 {
        return None;
    }
    extract_xml_tag(&body, "NewExternalIPAddress")?.parse().ok()
}

async fn upnp_add_port_mapping(
    ep: &RouterEndpoint,
    service: &str,
    local_v4: Ipv4Addr,
    internal_port: u16,
    external_port: u16,
    lease_secs: u32,
) -> Result<(), u16> {
    let args = format!(
        "<NewRemoteHost></NewRemoteHost>\
         <NewExternalPort>{external_port}</NewExternalPort>\
         <NewProtocol>UDP</NewProtocol>\
         <NewInternalPort>{internal_port}</NewInternalPort>\
         <NewInternalClient>{local_v4}</NewInternalClient>\
         <NewEnabled>1</NewEnabled>\
         <NewPortMappingDescription>mygo</NewPortMappingDescription>\
         <NewLeaseDuration>{lease_secs}</NewLeaseDuration>"
    );
    let Some((code, body)) = upnp_soap(ep, service, "AddPortMapping", &args).await else {
        return Err(0);
    };
    if code == 200 {
        return Ok(());
    }
    let upnp_err = extract_xml_tag(&body, "errorCode")
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(code);
    Err(upnp_err)
}

async fn upnp_delete_port_mapping(ep: &RouterEndpoint, service: &str, external_port: u16) -> bool {
    let args = format!(
        "<NewRemoteHost></NewRemoteHost>\
         <NewExternalPort>{external_port}</NewExternalPort>\
         <NewProtocol>UDP</NewProtocol>"
    );
    upnp_soap(ep, service, "DeletePortMapping", &args)
        .await
        .is_some_and(|(code, _)| code == 200)
}

const UPNP_V6_FW_SERVICE: &str = "urn:schemas-upnp-org:service:WANIPv6FirewallControl:1";

async fn upnp_add_pinhole(
    ep: &RouterEndpoint,
    local_v6: Ipv6Addr,
    port: u16,
    lease_secs: u32,
) -> Option<String> {
    let args = format!(
        "<RemoteHost></RemoteHost>\
         <RemotePort>0</RemotePort>\
         <InternalClient>{local_v6}</InternalClient>\
         <InternalPort>{port}</InternalPort>\
         <Protocol>17</Protocol>\
         <LeaseTime>{lease_secs}</LeaseTime>"
    );
    let (code, body) = upnp_soap(ep, UPNP_V6_FW_SERVICE, "AddPinhole", &args).await?;
    if code != 200 {
        return None;
    }
    extract_xml_tag(&body, "UniqueID")
        .filter(|s| !s.is_empty() && s.len() <= 32)
        .map(ToOwned::to_owned)
}

async fn upnp_update_pinhole(ep: &RouterEndpoint, uid: &str, lease_secs: u32) -> bool {
    let args = format!("<UniqueID>{uid}</UniqueID><NewLeaseTime>{lease_secs}</NewLeaseTime>");
    upnp_soap(ep, UPNP_V6_FW_SERVICE, "UpdatePinhole", &args)
        .await
        .is_some_and(|(code, _)| code == 200)
}

async fn upnp_delete_pinhole(ep: &RouterEndpoint, uid: &str) -> bool {
    let args = format!("<UniqueID>{uid}</UniqueID>");
    upnp_soap(ep, UPNP_V6_FW_SERVICE, "DeletePinhole", &args)
        .await
        .is_some_and(|(code, _)| code == 200)
}

async fn upnp_map_witness_pair(
    ctrl: &RouterEndpoint,
    svc: &str,
    local_v4: Ipv4Addr,
    internal_main_port: u16,
    ext_main_port: u16,
    lease_secs: u32,
    prev_ext: Option<(u16, u16)>,
) -> Option<MappedWitnessPorts> {
    let lp1 = internal_main_port.checked_add(1)?;
    let lp2 = internal_main_port.checked_add(2)?;
    let (ep1, ep2) = prev_ext.unwrap_or((lp1, lp2));
    if ep1 == ext_main_port || ep2 == ext_main_port || ep1 == ep2 {
        return None;
    }
    if upnp_add_port_mapping(ctrl, svc, local_v4, lp1, ep1, lease_secs)
        .await
        .is_err()
    {
        return None;
    }
    if upnp_add_port_mapping(ctrl, svc, local_v4, lp2, ep2, lease_secs)
        .await
        .is_err()
    {
        let _ = upnp_delete_port_mapping(ctrl, svc, ep1).await;
        return None;
    }
    Some(MappedWitnessPorts {
        local: (lp1, lp2),
        external: (ep1, ep2),
    })
}

async fn try_upnp_map(
    gateway: Ipv4Addr,
    base: &RouterEndpoint,
    xml: &str,
    local_v4: Option<Ipv4Addr>,
    local_v6: Option<Ipv6Addr>,
    v4_port: Option<u16>,
    v6_port: Option<u16>,
) -> Option<PortMapLease> {
    let services = parse_igd_services(xml, base);
    let mut external_v4 = None;
    let mut witness_v4_ports = None;
    let mut v4_control = None;
    let mut v4_service = None;
    let mut v4_external_port = None;
    let mut v4_permanent = false;

    if let (Some((svc, ctrl)), Some(lv4), Some(int_p)) = (services.v4, local_v4, v4_port) {
        let mut ext_p = int_p;
        let mut ok = false;
        match upnp_add_port_mapping(&ctrl, &svc, lv4, int_p, ext_p, DEFAULT_LEASE_SECS).await {
            Ok(()) => ok = true,
            Err(725) => {
                // OnlyPermanentLeasesSupported
                if upnp_add_port_mapping(&ctrl, &svc, lv4, int_p, ext_p, 0)
                    .await
                    .is_ok()
                {
                    v4_permanent = true;
                    ok = true;
                }
            }
            Err(718) => {
                // ConflictInMappingEntry: retry with shifted external port.
                ext_p = if int_p <= 64000 {
                    int_p + 1000
                } else {
                    int_p - 1000
                };
                if upnp_add_port_mapping(&ctrl, &svc, lv4, int_p, ext_p, DEFAULT_LEASE_SECS)
                    .await
                    .is_ok()
                {
                    ok = true;
                }
            }
            Err(_) => {}
        }
        if ok {
            let ext_ip = upnp_get_external_ip(&ctrl, &svc)
                .await
                .unwrap_or(Ipv4Addr::UNSPECIFIED);
            if !ext_ip.is_unspecified() {
                external_v4 = Some(SocketAddrV4::new(ext_ip, ext_p));
                if is_global_ip(IpAddr::V4(ext_ip)) {
                    let dur = if v4_permanent { 0 } else { DEFAULT_LEASE_SECS };
                    witness_v4_ports =
                        upnp_map_witness_pair(&ctrl, &svc, lv4, int_p, ext_p, dur, None).await;
                }
            }
            v4_control = Some(ctrl);
            v4_service = Some(svc);
            v4_external_port = Some(ext_p);
        }
    }

    let mut v6_control = None;
    let mut v6_pinhole_id = None;
    if let (Some(ctrl), Some(lv6), Some(port)) = (services.v6_fw, local_v6, v6_port)
        && let Some(uid) = upnp_add_pinhole(&ctrl, lv6, port, DEFAULT_LEASE_SECS).await
    {
        v6_control = Some(ctrl);
        v6_pinhole_id = Some(uid);
    }

    if v4_external_port.is_none() && v6_pinhole_id.is_none() {
        return None;
    }

    Some(PortMapLease {
        protocol: "upnp",
        gateway,
        local_v4,
        local_v6,
        internal_v4_port: v4_port,
        internal_v6_port: v6_port,
        external_v4,
        witness_v4_ports,
        ipv6_pinhole: v6_pinhole_id.is_some(),
        renew_after: renew_interval(DEFAULT_LEASE_SECS),
        backend: LeaseBackend::Upnp {
            v4_control,
            v4_service,
            v4_external_port,
            v4_permanent,
            v6_control,
            v6_pinhole_id,
        },
    })
}
