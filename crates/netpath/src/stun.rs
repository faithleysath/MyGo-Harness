use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4},
    time::{Duration, Instant},
};

use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use tokio::{
    net::{UdpSocket, lookup_host},
    sync::OwnedSemaphorePermit,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::is_global_ip;

const STUN_MAGIC_COOKIE: u32 = 0x2112_A442;
const STUN_BINDING_REQUEST: u16 = 0x0001;
const STUN_BINDING_SUCCESS: u16 = 0x0101;
const ATTR_MAPPED_ADDRESS: u16 = 0x0001;
const ATTR_CHANGED_ADDRESS: u16 = 0x0005;
const ATTR_XOR_MAPPED_ADDRESS: u16 = 0x0020;
const ATTR_OTHER_ADDRESS: u16 = 0x802C;
const STUN_TIMEOUT: Duration = Duration::from_secs(2);
const RESOLVE_TIMEOUT: Duration = Duration::from_millis(700);

/// Private authenticated dual-port witness UDP frame (30 bytes both ways -> 1.0x zero amplification).
/// First byte 0x19 has top bits `00` (RFC 9443 non-QUIC multiplexing).
const WITNESS_MAGIC: [u8; 3] = [0x19, 0x4E, 0x57]; // "\x19NW"
const WITNESS_OP_REQ: u8 = 0;
const WITNESS_OP_REPLY_SAME: u8 = 1;
const WITNESS_OP_REPLY_ALT: u8 = 2;
const WITNESS_OP_ECHO_CROSS_IP: u8 = 3;
const WITNESS_FLAG_ALT_PORT_REPLY: u8 = 0x01;
const WITNESS_FRAME_LEN: usize = 30;
const MAX_WITNESS_REPLIES: u32 = 32;
const WITNESS_MIN_TTL_MS: u16 = 1500;
const WITNESS_MAX_TTL_MS: u16 = 8000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WitnessKind {
    PublicIp,
    Nat1FullCone,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WitnessOpenReq {
    pub token: [u8; 16],
    pub ttl_ms: u16,
    pub want_port_change_probe: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WitnessOpenResp {
    pub accepted: bool,
    pub public_ip: [u8; 4],
    pub port1: u16,
    pub port2: u16,
    pub witness_kind: WitnessKind,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WitnessEchoReq {
    pub target_ip: [u8; 4],
    pub target_port: u16,
    pub token: [u8; 16],
    pub req_id: [u8; 4],
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WitnessEchoResp {
    pub sent: bool,
}

#[derive(Clone, Debug)]
pub struct PrivateWitness {
    pub peer_node_id: String,
    pub public_ip: Ipv4Addr,
    pub port1: u16,
    pub port2: u16,
    pub token: [u8; 16],
    pub kind: WitnessKind,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ProbeBatchResult {
    pub samples: Vec<StunSample>,
    /// Index in the caller's `private_witnesses` slice of the fastest responsive private witness.
    pub fastest_private_idx: Option<usize>,
}

const PUBLIC_STUN_SERVERS: &[(&str, u16)] = &[
    ("stun.cloudflare.com", 3478),
    ("stun.l.google.com", 19302),
    ("stun.miwifi.com", 3478),
];

/// Curated CN + global IPv4 STUN witnesses used for carrier CGNAT profiling.
/// Includes dual-port servers (same IP, different port) so ADM vs APDM can be
/// distinguished without requiring a private gateway.
const NAT4_WITNESS_SERVERS: &[(&str, u16, Option<u16>)] = &[
    ("stun.miwifi.com", 3478, None),
    ("stun.qq.com", 3478, None),
    ("stun.chat.bilibili.com", 3478, None),
    ("stun.cloudflare.com", 3478, Some(53)),
    ("stun.l.google.com", 19302, Some(19305)),
    ("stun1.l.google.com", 19302, Some(19305)),
    ("stun2.l.google.com", 19302, None),
    ("stun3.l.google.com", 19302, None),
    ("stun.syncthing.net", 3478, None),
    ("stun.nextcloud.com", 443, None),
];

#[derive(Clone, Copy, Debug)]
struct StunReply {
    pub mapped: SocketAddr,
    pub other: Option<SocketAddr>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct StunSample {
    pub target: SocketAddrV4,
    pub mapped: SocketAddrV4,
    pub at: Instant,
}

#[derive(Clone, Debug)]
pub(crate) struct WitnessSet {
    pub primary: Vec<SocketAddrV4>,
    pub alt_ports: Vec<SocketAddrV4>,
}

/// Probe public STUN servers (RFC 5389) for the host's external IPv4 and/or IPv6 address.
/// Used only as a cold-start fallback when iroh's own net_report has not discovered a global IP.
pub async fn probe_public_ips(
    need_v4: bool,
    need_v6: bool,
) -> (Option<Ipv4Addr>, Option<Ipv6Addr>) {
    let mut found_v4 = None;
    let mut found_v6 = None;
    if !need_v4 && !need_v6 {
        return (None, None);
    }

    for &(host, port) in PUBLIC_STUN_SERVERS {
        let Ok(Ok(resolved)) = tokio::time::timeout(STUN_TIMEOUT, lookup_host((host, port))).await
        else {
            continue;
        };
        let addrs: Vec<SocketAddr> = resolved.collect();
        if need_v4
            && found_v4.is_none()
            && let Some(&target) = addrs.iter().find(|a| a.is_ipv4())
            && let Some(IpAddr::V4(ip)) = stun_probe_once(target).await.map(|r| r.mapped.ip())
        {
            found_v4 = Some(ip);
        }
        if need_v6
            && found_v6.is_none()
            && let Some(&target) = addrs.iter().find(|a| a.is_ipv6())
            && let Some(IpAddr::V6(ip)) = stun_probe_once(target).await.map(|r| r.mapped.ip())
        {
            found_v6 = Some(ip);
        }
        if (!need_v4 || found_v4.is_some()) && (!need_v6 || found_v6.is_some()) {
            break;
        }
    }
    (found_v4, found_v6)
}

/// Resolve the curated CN + global IPv4 STUN witness list concurrently.
pub(crate) async fn resolve_nat4_witnesses() -> WitnessSet {
    let futs = NAT4_WITNESS_SERVERS
        .iter()
        .map(|&(host, port, alt)| async move {
            let Ok(Ok(resolved)) =
                tokio::time::timeout(RESOLVE_TIMEOUT, lookup_host((host, port))).await
            else {
                return None;
            };
            let v4 = resolved.filter_map(|sa| match sa {
                SocketAddr::V4(v4) if is_global_ip(IpAddr::V4(*v4.ip())) => Some(v4),
                _ => None,
            });
            let first = v4.into_iter().next()?;
            Some((first, alt))
        });

    let results = join_all(futs).await;
    let mut seen_ips = HashSet::new();
    let mut primary = Vec::new();
    let mut alt_ports = Vec::new();
    for item in results.into_iter().flatten() {
        let (sa, alt) = item;
        if seen_ips.insert(*sa.ip()) {
            primary.push(sa);
            if let Some(alt_p) = alt
                && alt_p != sa.port()
            {
                alt_ports.push(SocketAddrV4::new(*sa.ip(), alt_p));
            }
        }
    }
    WitnessSet { primary, alt_ports }
}

/// Send concurrent RFC 5389 STUN binding requests from `sock` to all `targets` and collect replies.
/// If `follow_other_port` is true, automatically sends one follow-up probe to any RFC 5780
/// `OTHER-ADDRESS` (or same-IP alternate port) to help distinguish ADM from APDM.
pub(crate) async fn probe_batch_v4(
    sock: &UdpSocket,
    targets: &[SocketAddrV4],
    budget: Duration,
    follow_other_port: bool,
) -> Vec<StunSample> {
    if targets.is_empty() {
        return Vec::new();
    }
    let mut pending: HashMap<[u8; 12], (usize, SocketAddrV4)> =
        HashMap::with_capacity(targets.len());
    let mut results: Vec<Option<StunSample>> = vec![None; targets.len()];
    let mut seen_target: HashSet<SocketAddrV4> = HashSet::with_capacity(targets.len());

    for (idx, &target) in targets.iter().enumerate() {
        seen_target.insert(target);
        let mut txid = [0u8; 12];
        if getrandom::fill(&mut txid).is_err() {
            continue;
        }
        let req = build_binding_request(&txid);
        if sock.send_to(&req, SocketAddr::V4(target)).await.is_ok() {
            pending.insert(txid, (idx, target));
        }
    }
    if pending.is_empty() {
        return Vec::new();
    }

    let deadline = tokio::time::Instant::now() + budget;
    let mut buf = [0u8; 512];
    let mut followed_alt = false;
    while !pending.is_empty() {
        let recv = tokio::time::timeout_at(deadline, sock.recv_from(&mut buf)).await;
        let Ok(Ok((n, _from))) = recv else {
            break;
        };
        let now = Instant::now();
        if n < 20 {
            continue;
        }
        let Ok(txid): Result<[u8; 12], _> = buf[8..20].try_into() else {
            continue;
        };
        let Some((idx, target)) = pending.remove(&txid) else {
            continue;
        };
        let Some(reply) = parse_stun_reply(&buf[..n], &txid) else {
            continue;
        };
        let SocketAddr::V4(mapped) = reply.mapped else {
            continue;
        };
        if mapped.port() == 0 || !is_global_ip(IpAddr::V4(*mapped.ip())) {
            continue;
        }
        let other = match reply.other {
            Some(SocketAddr::V4(o)) if o.port() != 0 && is_global_ip(IpAddr::V4(*o.ip())) => {
                Some(o)
            }
            _ => None,
        };
        if idx < results.len() {
            results[idx] = Some(StunSample {
                target,
                mapped,
                at: now,
            });
        }
        if follow_other_port
            && !followed_alt
            && let Some(o) = other
            && o.port() != target.port()
        {
            let same_ip_alt = SocketAddrV4::new(*target.ip(), o.port());
            if seen_target.insert(same_ip_alt) {
                let mut tx2 = [0u8; 12];
                if getrandom::fill(&mut tx2).is_ok() {
                    let req2 = build_binding_request(&tx2);
                    if sock
                        .send_to(&req2, SocketAddr::V4(same_ip_alt))
                        .await
                        .is_ok()
                    {
                        let next_idx = results.len();
                        results.push(None);
                        pending.insert(tx2, (next_idx, same_ip_alt));
                        followed_alt = true;
                    }
                }
            }
        }
    }

    results.into_iter().flatten().collect()
}

/// Probe the same `target` sequentially from `count` fresh ephemeral UDPv4 sockets to measure
/// the NAT allocator's step and background drift rate. All sockets remain open during the batch
/// so the NAT cannot recycle ports mid-measurement.
pub(crate) async fn probe_alloc_sequence_v4(
    target: SocketAddrV4,
    count: usize,
    gap: Duration,
    per_probe_timeout: Duration,
) -> Vec<StunSample> {
    let mut held = Vec::with_capacity(count);
    let mut samples = Vec::with_capacity(count);
    for i in 0..count {
        if i > 0 && !gap.is_zero() {
            tokio::time::sleep(gap).await;
        }
        let Ok(sock) = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).await else {
            break;
        };
        let mut txid = [0u8; 12];
        if getrandom::fill(&mut txid).is_err() {
            break;
        }
        let req = build_binding_request(&txid);
        if sock.send_to(&req, SocketAddr::V4(target)).await.is_err() {
            continue;
        }
        let mut buf = [0u8; 512];
        if let Ok(Ok((n, _))) =
            tokio::time::timeout(per_probe_timeout, sock.recv_from(&mut buf)).await
            && let Some(reply) = parse_stun_reply(&buf[..n], &txid)
            && let SocketAddr::V4(mapped) = reply.mapped
            && mapped.port() != 0
            && is_global_ip(IpAddr::V4(*mapped.ip()))
        {
            samples.push(StunSample {
                target,
                mapped,
                at: Instant::now(),
            });
        }
        held.push(sock);
    }
    drop(held);
    samples
}

fn build_binding_request(txid: &[u8; 12]) -> [u8; 20] {
    let mut req = [0u8; 20];
    req[0..2].copy_from_slice(&STUN_BINDING_REQUEST.to_be_bytes());
    req[2..4].copy_from_slice(&0u16.to_be_bytes());
    req[4..8].copy_from_slice(&STUN_MAGIC_COOKIE.to_be_bytes());
    req[8..20].copy_from_slice(txid);
    req
}

async fn stun_probe_once(server: SocketAddr) -> Option<StunReply> {
    let bind_addr: SocketAddr = if server.is_ipv6() {
        SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
    } else {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
    };
    let sock = UdpSocket::bind(bind_addr).await.ok()?;
    sock.connect(server).await.ok()?;

    let mut txid = [0u8; 12];
    getrandom::fill(&mut txid).ok()?;
    let req = build_binding_request(&txid);

    tokio::time::timeout(STUN_TIMEOUT, sock.send(&req))
        .await
        .ok()?
        .ok()?;

    let mut buf = [0u8; 512];
    let n = tokio::time::timeout(STUN_TIMEOUT, sock.recv(&mut buf))
        .await
        .ok()?
        .ok()?;
    parse_stun_reply(&buf[..n], &txid).filter(|r| is_global_ip(r.mapped.ip()))
}

fn decode_stun_addr(val: &[u8], xored: bool, txid: &[u8; 12]) -> Option<SocketAddr> {
    if val.len() < 8 {
        return None;
    }
    let cookie_bytes = STUN_MAGIC_COOKIE.to_be_bytes();
    let raw_port = u16::from_be_bytes([val[2], val[3]]);
    let port = if xored {
        raw_port ^ (STUN_MAGIC_COOKIE >> 16) as u16
    } else {
        raw_port
    };
    match val[1] {
        0x01 if val.len() >= 8 => {
            let ip = if xored {
                Ipv4Addr::new(
                    val[4] ^ cookie_bytes[0],
                    val[5] ^ cookie_bytes[1],
                    val[6] ^ cookie_bytes[2],
                    val[7] ^ cookie_bytes[3],
                )
            } else {
                Ipv4Addr::new(val[4], val[5], val[6], val[7])
            };
            Some(SocketAddr::new(IpAddr::V4(ip), port))
        }
        0x02 if val.len() >= 20 => {
            let mut octets = [0u8; 16];
            if xored {
                for i in 0..4 {
                    octets[i] = val[4 + i] ^ cookie_bytes[i];
                }
                for i in 0..12 {
                    octets[4 + i] = val[8 + i] ^ txid[i];
                }
            } else {
                octets.copy_from_slice(&val[4..20]);
            }
            Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(octets)), port))
        }
        _ => None,
    }
}

fn parse_stun_reply(buf: &[u8], expected_txid: &[u8; 12]) -> Option<StunReply> {
    if buf.len() < 20 {
        return None;
    }
    let msg_type = u16::from_be_bytes([buf[0], buf[1]]);
    let msg_len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
    let magic = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if msg_type != STUN_BINDING_SUCCESS
        || magic != STUN_MAGIC_COOKIE
        || &buf[8..20] != expected_txid
        || 20 + msg_len > buf.len()
    {
        return None;
    }

    let end = 20 + msg_len;
    let mut pos = 20usize;
    let mut xor_mapped = None;
    let mut plain_mapped = None;
    let mut other = None;

    while pos + 4 <= end {
        let attr_type = u16::from_be_bytes([buf[pos], buf[pos + 1]]);
        let attr_len = u16::from_be_bytes([buf[pos + 2], buf[pos + 3]]) as usize;
        pos += 4;
        if pos + attr_len > end {
            break;
        }
        let val = &buf[pos..pos + attr_len];
        match attr_type {
            ATTR_XOR_MAPPED_ADDRESS if xor_mapped.is_none() => {
                xor_mapped = decode_stun_addr(val, true, expected_txid);
            }
            ATTR_MAPPED_ADDRESS if plain_mapped.is_none() => {
                plain_mapped = decode_stun_addr(val, false, expected_txid);
            }
            ATTR_OTHER_ADDRESS | ATTR_CHANGED_ADDRESS if other.is_none() => {
                other = decode_stun_addr(val, false, expected_txid);
            }
            _ => {}
        }
        // STUN attributes are padded to 4-byte boundaries.
        let padded = (attr_len + 3) & !3;
        pos = pos.saturating_add(padded);
    }
    let mapped = xor_mapped.or(plain_mapped)?;
    Some(StunReply { mapped, other })
}

// ---------------------------------------------------------------------------
// Authenticated zero-amplification private dual-port STUN witness (Public IP & NAT1)
// ---------------------------------------------------------------------------

fn encode_witness_frame(
    op: u8,
    token: &[u8; 16],
    req_id: &[u8; 4],
    mapped_ip: [u8; 4],
    mapped_port: u16,
) -> [u8; WITNESS_FRAME_LEN] {
    let mut buf = [0u8; WITNESS_FRAME_LEN];
    buf[0..3].copy_from_slice(&WITNESS_MAGIC);
    buf[3] = op;
    buf[4..20].copy_from_slice(token);
    buf[20..24].copy_from_slice(req_id);
    buf[24..28].copy_from_slice(&mapped_ip);
    buf[28..30].copy_from_slice(&mapped_port.to_be_bytes());
    buf
}

struct WitnessFrame {
    op: u8,
    token: [u8; 16],
    req_id: [u8; 4],
    ip: [u8; 4],
    port: u16,
}

fn decode_witness_frame(buf: &[u8]) -> Option<WitnessFrame> {
    if buf.len() != WITNESS_FRAME_LEN || buf[0..3] != WITNESS_MAGIC {
        return None;
    }
    let op = buf[3];
    if op > WITNESS_OP_ECHO_CROSS_IP {
        return None;
    }
    let token: [u8; 16] = buf[4..20].try_into().ok()?;
    let req_id: [u8; 4] = buf[20..24].try_into().ok()?;
    let ip: [u8; 4] = buf[24..28].try_into().ok()?;
    let port = u16::from_be_bytes([buf[28], buf[29]]);
    Some(WitnessFrame {
        op,
        token,
        req_id,
        ip,
        port,
    })
}

async fn bind_witness_pair_public(
    preferred_p1: Option<u16>,
    preferred_p2: Option<u16>,
) -> Option<(UdpSocket, UdpSocket)> {
    let s1 = match preferred_p1.filter(|&p| p >= 1024) {
        Some(p) => match UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, p)).await {
            Ok(s) => s,
            Err(_) => UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
                .await
                .ok()?,
        },
        None => UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
            .await
            .ok()?,
    };
    let p1 = s1.local_addr().ok()?.port();
    let s2 = match preferred_p2.filter(|&p| p >= 1024 && p != p1) {
        Some(p) => match UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, p)).await {
            Ok(s) => s,
            Err(_) => UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
                .await
                .ok()?,
        },
        None => UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
            .await
            .ok()?,
    };
    if s2.local_addr().ok()?.port() == p1 {
        return None;
    }
    Some((s1, s2))
}

#[derive(Clone, Copy, Debug)]
pub enum WitnessBindMode {
    /// Direct public IPv4 (prefers `(p2p+1, p2p+2)` with ephemeral fallback).
    PublicDirect {
        ip: Ipv4Addr,
        preferred_ports: Option<(u16, u16)>,
    },
    /// Router-forwarded global IPv4 (strictly binds `local_ports` and advertises `external_ports`).
    PortMapped {
        ip: Ipv4Addr,
        local_ports: (u16, u16),
        external_ports: (u16, u16),
    },
    /// Verified NAT1 (Full Cone): opens two sockets and discovers external ports via private
    /// cluster helpers and/or public STUN (works even if all public STUN servers are unreachable).
    Nat1FullCone {
        ip: Ipv4Addr,
        preferred_ports: Option<(u16, u16)>,
    },
}

impl WitnessBindMode {
    fn kind(self) -> WitnessKind {
        match self {
            Self::PublicDirect { .. } | Self::PortMapped { .. } => WitnessKind::PublicIp,
            Self::Nat1FullCone { .. } => WitnessKind::Nat1FullCone,
        }
    }

    fn ip(self) -> Ipv4Addr {
        match self {
            Self::PublicDirect { ip, .. }
            | Self::PortMapped { ip, .. }
            | Self::Nat1FullCone { ip, .. } => ip,
        }
    }
}

/// Probe private cluster helpers and/or public STUN from `sock` so a verified NAT1 (Full Cone)
/// node learns the exact external port of `sock` AND simultaneously opens its Full Cone mapping.
async fn open_nat1_socket_mapping(
    sock: &UdpSocket,
    private_helpers: &[PrivateWitness],
    stun_targets: &[SocketAddrV4],
) -> Option<SocketAddrV4> {
    let res = probe_batch_v4_with_private(
        sock,
        private_helpers,
        stun_targets,
        Duration::from_millis(450),
        false,
    )
    .await;
    res.samples.into_iter().next().map(|s| s.mapped)
}

/// Open a temporary authenticated dual-port UDP witness reflector on this node (Public IP,
/// router-mapped global IPv4, or verified NAT1 Full Cone). Runs for at most `ttl_ms` (clamped
/// 1.5s..=8s) and drops both sockets immediately afterwards.
#[allow(
    clippy::too_many_arguments,
    reason = "dual-port STUN witness handler takes bind mode, helpers, request, and deadlines explicitly"
)]
pub async fn serve_dual_port_witness(
    mode: WitnessBindMode,
    nat1_helpers: &[PrivateWitness],
    req: WitnessOpenReq,
    permit: OwnedSemaphorePermit,
    cancel: CancellationToken,
    tasks: &TaskTracker,
) -> WitnessOpenResp {
    let kind = mode.kind();
    let reject = || WitnessOpenResp {
        accepted: false,
        public_ip: [0; 4],
        port1: 0,
        port2: 0,
        witness_kind: kind,
    };
    if !is_global_ip(IpAddr::V4(mode.ip())) {
        return reject();
    }

    let (s1, s2, pub_ip, port1, port2) = match mode {
        WitnessBindMode::PublicDirect {
            ip,
            preferred_ports,
        } => {
            let (pref1, pref2) = preferred_ports.map_or((None, None), |(a, b)| (Some(a), Some(b)));
            let Some((s1, s2)) = bind_witness_pair_public(pref1, pref2).await else {
                return reject();
            };
            let Ok(SocketAddr::V4(a1)) = s1.local_addr() else {
                return reject();
            };
            let Ok(SocketAddr::V4(a2)) = s2.local_addr() else {
                return reject();
            };
            (s1, s2, ip, a1.port(), a2.port())
        }
        WitnessBindMode::PortMapped {
            ip,
            local_ports: (lp1, lp2),
            external_ports: (ep1, ep2),
        } => {
            if lp1 == 0 || lp2 == 0 || lp1 == lp2 || ep1 == 0 || ep2 == 0 || ep1 == ep2 {
                return reject();
            }
            // Strictly bind the router-forwarded local ports (ephemeral ports are not forwarded).
            let Ok(s1) = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, lp1)).await
            else {
                return reject();
            };
            let Ok(s2) = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, lp2)).await
            else {
                return reject();
            };
            (s1, s2, ip, ep1, ep2)
        }
        WitnessBindMode::Nat1FullCone {
            preferred_ports, ..
        } => {
            // Prefer (p2p+1, p2p+2) when available so 1:1 EIP cloud VPSes with narrow Security Groups
            // (e.g. UDP 26947-26949) work out of the box, falling back to ephemeral ports if busy.
            let (pref1, pref2) = preferred_ports.map_or((None, None), |(a, b)| (Some(a), Some(b)));
            let Some((s1, s2)) = bind_witness_pair_public(pref1, pref2).await else {
                return reject();
            };
            // Only fall back to public STUN if no private PublicIp cluster helper was supplied.
            let stun_targets: Vec<SocketAddrV4> = if nat1_helpers.is_empty() {
                resolve_nat4_witnesses()
                    .await
                    .primary
                    .into_iter()
                    .take(3)
                    .collect()
            } else {
                Vec::new()
            };
            if nat1_helpers.is_empty() && stun_targets.is_empty() {
                return reject();
            }
            let (m1, m2) = tokio::join!(
                open_nat1_socket_mapping(&s1, nat1_helpers, &stun_targets),
                open_nat1_socket_mapping(&s2, nat1_helpers, &stun_targets),
            );
            let (Some(m1), Some(m2)) = (m1, m2) else {
                return reject();
            };
            if *m1.ip() != *m2.ip()
                || !is_global_ip(IpAddr::V4(*m1.ip()))
                || m1.port() == 0
                || m2.port() == 0
                || m1.port() == m2.port()
            {
                return reject();
            }
            (s1, s2, *m1.ip(), m1.port(), m2.port())
        }
    };

    let ttl = Duration::from_millis(u64::from(
        req.ttl_ms.clamp(WITNESS_MIN_TTL_MS, WITNESS_MAX_TTL_MS),
    ));
    let token = req.token;
    let allow_alt_reply = req.want_port_change_probe;

    tasks.spawn(async move {
        let _permit = permit;
        let deadline = tokio::time::Instant::now() + ttl;
        let mut buf1 = [0u8; 64];
        let mut buf2 = [0u8; 64];
        let mut replies = 0u32;

        loop {
            if replies >= MAX_WITNESS_REPLIES {
                break;
            }
            enum Evt {
                S1(usize, SocketAddr),
                S2(usize, SocketAddr),
                Done,
            }
            let evt = tokio::select! {
                biased;
                _ = cancel.cancelled() => Evt::Done,
                _ = tokio::time::sleep_until(deadline) => Evt::Done,
                r1 = s1.recv_from(&mut buf1) => match r1 {
                    Ok((n, src)) => Evt::S1(n, src),
                    Err(_) => Evt::Done,
                },
                r2 = s2.recv_from(&mut buf2) => match r2 {
                    Ok((n, src)) => Evt::S2(n, src),
                    Err(_) => Evt::Done,
                },
            };
            match evt {
                Evt::Done => break,
                Evt::S1(n, SocketAddr::V4(src)) => {
                    if let Some(f) = decode_witness_frame(&buf1[..n])
                        && f.op == WITNESS_OP_REQ
                        && f.token == token
                    {
                        let rep = encode_witness_frame(
                            WITNESS_OP_REPLY_SAME,
                            &token,
                            &f.req_id,
                            src.ip().octets(),
                            src.port(),
                        );
                        let _ = s1.send_to(&rep, SocketAddr::V4(src)).await;
                        replies += 1;
                        if allow_alt_reply
                            && (f.ip[0] & WITNESS_FLAG_ALT_PORT_REPLY) != 0
                            && replies < MAX_WITNESS_REPLIES
                        {
                            let alt = encode_witness_frame(
                                WITNESS_OP_REPLY_ALT,
                                &token,
                                &f.req_id,
                                src.ip().octets(),
                                src.port(),
                            );
                            let _ = s2.send_to(&alt, SocketAddr::V4(src)).await;
                            replies += 1;
                        }
                    }
                }
                Evt::S2(n, SocketAddr::V4(src)) => {
                    if let Some(f) = decode_witness_frame(&buf2[..n])
                        && f.op == WITNESS_OP_REQ
                        && f.token == token
                    {
                        let rep = encode_witness_frame(
                            WITNESS_OP_REPLY_SAME,
                            &token,
                            &f.req_id,
                            src.ip().octets(),
                            src.port(),
                        );
                        let _ = s2.send_to(&rep, SocketAddr::V4(src)).await;
                        replies += 1;
                    }
                }
                Evt::S1(_, SocketAddr::V6(_)) | Evt::S2(_, SocketAddr::V6(_)) => {}
            }
        }
    });

    WitnessOpenResp {
        accepted: true,
        public_ip: pub_ip.octets(),
        port1,
        port2,
        witness_kind: kind,
    }
}

/// Send a single 30-byte cross-IP authenticated echo packet to test whether a peer's NAT is
/// genuine NAT1 (Full Cone). Caller MUST validate `target` belongs to the requesting cluster peer.
pub async fn send_cross_ip_witness_echo(
    target: SocketAddrV4,
    token: [u8; 16],
    req_id: [u8; 4],
) -> bool {
    if target.port() == 0 || !is_global_ip(IpAddr::V4(*target.ip())) {
        return false;
    }
    let Ok(sock) = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).await else {
        return false;
    };
    let pkt = encode_witness_frame(
        WITNESS_OP_ECHO_CROSS_IP,
        &token,
        &req_id,
        target.ip().octets(),
        target.port(),
    );
    sock.send_to(&pkt, SocketAddr::V4(target)).await.is_ok()
}

/// Probe a single private cluster witness from an already-bound `sock` (e.g. to verify
/// Endpoint-Independent Mapping across two distinct witness IPs without iroh net_report or public STUN).
pub async fn probe_single_private_witness_v4(
    sock: &UdpSocket,
    witness: &PrivateWitness,
    timeout: Duration,
) -> Option<SocketAddrV4> {
    if witness.port1 == 0 {
        return None;
    }
    let mut req_id = [0u8; 4];
    getrandom::fill(&mut req_id).ok()?;
    let dst = SocketAddrV4::new(witness.public_ip, witness.port1);
    let pkt = encode_witness_frame(WITNESS_OP_REQ, &witness.token, &req_id, [0; 4], 0);
    sock.send_to(&pkt, SocketAddr::V4(dst)).await.ok()?;

    let deadline = tokio::time::Instant::now() + timeout;
    let mut buf = [0u8; 128];
    while let Ok(Ok((n, _))) = tokio::time::timeout_at(deadline, sock.recv_from(&mut buf)).await {
        if let Some(f) = decode_witness_frame(&buf[..n])
            && f.op == WITNESS_OP_REPLY_SAME
            && f.token == witness.token
            && f.req_id == req_id
            && f.port != 0
        {
            let ip = Ipv4Addr::from(f.ip);
            if is_global_ip(IpAddr::V4(ip)) {
                return Some(SocketAddrV4::new(ip, f.port));
            }
        }
    }
    None
}

/// Wait briefly on `sock` for a cross-IP `WITNESS_OP_ECHO_CROSS_IP` packet from an IP other than
/// `excluded_ip` carrying `token` and `req_id`. Receiving it proves true NAT1 (Full Cone).
pub async fn await_cross_ip_witness_echo(
    sock: &UdpSocket,
    token: [u8; 16],
    req_id: [u8; 4],
    excluded_ip: Ipv4Addr,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut buf = [0u8; 128];
    while let Ok(Ok((n, from))) = tokio::time::timeout_at(deadline, sock.recv_from(&mut buf)).await
    {
        let SocketAddr::V4(src) = from else {
            continue;
        };
        if *src.ip() == excluded_ip {
            continue;
        }
        if let Some(f) = decode_witness_frame(&buf[..n])
            && f.op == WITNESS_OP_ECHO_CROSS_IP
            && f.token == token
            && f.req_id == req_id
        {
            return true;
        }
    }
    false
}

/// Pure RFC 5780-style port-filtering probe on a virgin UDP socket that ONLY ever transmits to
/// `witness.public_ip:witness.port1` (never `port2`, never any other IP).
/// Returns `(virgin_socket, mapped_addr, saw_alt_port_reply)` so the caller can immediately follow
/// up with a cross-IP `WitnessEcho` on the exact same virgin socket to distinguish NAT1 vs NAT2.
pub async fn probe_filter_port_change_v4(
    witness: &PrivateWitness,
    timeout: Duration,
) -> Option<(UdpSocket, SocketAddrV4, bool)> {
    if witness.port1 == 0 || witness.port2 == 0 || witness.port1 == witness.port2 {
        return None;
    }
    let sock = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
        .await
        .ok()?;
    let mut req_id = [0u8; 4];
    getrandom::fill(&mut req_id).ok()?;
    let dst = SocketAddrV4::new(witness.public_ip, witness.port1);
    let pkt = encode_witness_frame(
        WITNESS_OP_REQ,
        &witness.token,
        &req_id,
        [WITNESS_FLAG_ALT_PORT_REPLY, 0, 0, 0],
        0,
    );
    sock.send_to(&pkt, SocketAddr::V4(dst)).await.ok()?;

    let mut mapped: Option<SocketAddrV4> = None;
    let mut saw_alt = false;
    let mut deadline = tokio::time::Instant::now() + timeout;
    let mut buf = [0u8; 128];
    while let Ok(Ok((n, from))) = tokio::time::timeout_at(deadline, sock.recv_from(&mut buf)).await
    {
        let SocketAddr::V4(src) = from else {
            continue;
        };
        if *src.ip() != witness.public_ip {
            continue;
        }
        let Some(f) = decode_witness_frame(&buf[..n]) else {
            continue;
        };
        if f.token != witness.token || f.req_id != req_id || f.port == 0 {
            continue;
        }
        let mapped_ip = Ipv4Addr::from(f.ip);
        if !is_global_ip(IpAddr::V4(mapped_ip)) {
            continue;
        }
        match f.op {
            WITNESS_OP_REPLY_SAME if src.port() == witness.port1 => {
                if mapped.is_none() {
                    mapped = Some(SocketAddrV4::new(mapped_ip, f.port));
                    if saw_alt {
                        break;
                    }
                    // Give alt-port reply 220ms to arrive before classifying as port-restricted.
                    deadline =
                        deadline.min(tokio::time::Instant::now() + Duration::from_millis(220));
                }
            }
            WITNESS_OP_REPLY_ALT if src.port() == witness.port2 => {
                saw_alt = true;
                if mapped.is_none() {
                    mapped = Some(SocketAddrV4::new(mapped_ip, f.port));
                }
                break;
            }
            _ => {}
        }
    }
    let mapped = mapped?;
    Some((sock, mapped, saw_alt))
}

/// Concurrent IPv4 probe combining authenticated private cluster dual-port witnesses AND public
/// RFC 5389 STUN witnesses on the exact same UDP socket.
pub(crate) async fn probe_batch_v4_with_private(
    sock: &UdpSocket,
    private_witnesses: &[PrivateWitness],
    public_targets: &[SocketAddrV4],
    budget: Duration,
    follow_other_port: bool,
) -> ProbeBatchResult {
    let mut out = ProbeBatchResult::default();
    if private_witnesses.is_empty() && public_targets.is_empty() {
        return out;
    }

    // Track private witness probes keyed by `(token, req_id)`.
    struct PrivPending {
        slot: usize,
        witness_idx: usize,
        target: SocketAddrV4,
    }
    let mut priv_pending: HashMap<([u8; 16], [u8; 4]), PrivPending> =
        HashMap::with_capacity(private_witnesses.len() * 2);
    let mut priv_results: Vec<Option<StunSample>> = vec![None; private_witnesses.len() * 2];

    for (wi, w) in private_witnesses.iter().enumerate() {
        let targets = [
            SocketAddrV4::new(w.public_ip, w.port1),
            SocketAddrV4::new(w.public_ip, w.port2),
        ];
        for (sub_i, dst) in targets.into_iter().enumerate() {
            if dst.port() == 0 {
                continue;
            }
            let mut req_id = [0u8; 4];
            if getrandom::fill(&mut req_id).is_err() {
                continue;
            }
            let pkt = encode_witness_frame(WITNESS_OP_REQ, &w.token, &req_id, [0; 4], 0);
            if sock.send_to(&pkt, SocketAddr::V4(dst)).await.is_ok() {
                priv_pending.insert(
                    (w.token, req_id),
                    PrivPending {
                        slot: wi * 2 + sub_i,
                        witness_idx: wi,
                        target: dst,
                    },
                );
            }
        }
    }

    // Track public STUN targets.
    let mut stun_pending: HashMap<[u8; 12], (usize, SocketAddrV4)> =
        HashMap::with_capacity(public_targets.len());
    let mut stun_results: Vec<Option<StunSample>> = vec![None; public_targets.len()];
    let mut seen_target: HashSet<SocketAddrV4> = HashSet::with_capacity(public_targets.len());
    for (idx, &target) in public_targets.iter().enumerate() {
        seen_target.insert(target);
        let mut txid = [0u8; 12];
        if getrandom::fill(&mut txid).is_err() {
            continue;
        }
        let req = build_binding_request(&txid);
        if sock.send_to(&req, SocketAddr::V4(target)).await.is_ok() {
            stun_pending.insert(txid, (idx, target));
        }
    }

    let mut followed_alt = false;
    let mut buf = [0u8; 512];
    let hard_deadline = tokio::time::Instant::now() + budget;

    while !priv_pending.is_empty() || !stun_pending.is_empty() {
        let recv = tokio::time::timeout_at(hard_deadline, sock.recv_from(&mut buf)).await;
        let Ok(Ok((n, _from))) = recv else {
            break;
        };
        let now = Instant::now();

        if let Some(f) = decode_witness_frame(&buf[..n])
            && f.op == WITNESS_OP_REPLY_SAME
        {
            let mapped_ip = Ipv4Addr::from(f.ip);
            if f.port == 0 || !is_global_ip(IpAddr::V4(mapped_ip)) {
                continue;
            }
            if let Some(entry) = priv_pending.remove(&(f.token, f.req_id)) {
                let mapped = SocketAddrV4::new(mapped_ip, f.port);
                if entry.slot < priv_results.len() {
                    priv_results[entry.slot] = Some(StunSample {
                        target: entry.target,
                        mapped,
                        at: now,
                    });
                }
                if out.fastest_private_idx.is_none() {
                    out.fastest_private_idx = Some(entry.witness_idx);
                }
            }
            continue;
        }

        if n < 20 {
            continue;
        }
        let Ok(txid): Result<[u8; 12], _> = buf[8..20].try_into() else {
            continue;
        };
        let Some((idx, target)) = stun_pending.remove(&txid) else {
            continue;
        };
        let Some(reply) = parse_stun_reply(&buf[..n], &txid) else {
            continue;
        };
        let SocketAddr::V4(mapped) = reply.mapped else {
            continue;
        };
        if mapped.port() == 0 || !is_global_ip(IpAddr::V4(*mapped.ip())) {
            continue;
        }
        let other = match reply.other {
            Some(SocketAddr::V4(o)) if o.port() != 0 && is_global_ip(IpAddr::V4(*o.ip())) => {
                Some(o)
            }
            _ => None,
        };
        if idx < stun_results.len() {
            stun_results[idx] = Some(StunSample {
                target,
                mapped,
                at: now,
            });
        }
        if follow_other_port
            && !followed_alt
            && private_witnesses.is_empty()
            && let Some(o) = other
            && o.port() != target.port()
        {
            let same_ip_alt = SocketAddrV4::new(*target.ip(), o.port());
            if seen_target.insert(same_ip_alt) {
                let mut tx2 = [0u8; 12];
                if getrandom::fill(&mut tx2).is_ok() {
                    let req2 = build_binding_request(&tx2);
                    if sock
                        .send_to(&req2, SocketAddr::V4(same_ip_alt))
                        .await
                        .is_ok()
                    {
                        let next_idx = stun_results.len();
                        stun_results.push(None);
                        stun_pending.insert(tx2, (next_idx, same_ip_alt));
                        followed_alt = true;
                    }
                }
            }
        }
    }

    // Private witnesses go first (lowest RTT & guaranteed dual-port ADM/APDM accuracy), followed by public STUN.
    out.samples.extend(priv_results.into_iter().flatten());
    out.samples.extend(stun_results.into_iter().flatten());
    out
}

/// Sequential allocation probe using an authenticated private cluster witness (much lower RTT and
/// immune to overseas STUN drops).
pub(crate) async fn probe_alloc_sequence_private_v4(
    witness: &PrivateWitness,
    count: usize,
    gap: Duration,
    per_probe_timeout: Duration,
) -> Vec<StunSample> {
    let target = SocketAddrV4::new(witness.public_ip, witness.port1);
    let mut held = Vec::with_capacity(count);
    let mut samples = Vec::with_capacity(count);
    for i in 0..count {
        if i > 0 && !gap.is_zero() {
            tokio::time::sleep(gap).await;
        }
        let Ok(sock) = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).await else {
            break;
        };
        let mut req_id = [0u8; 4];
        if getrandom::fill(&mut req_id).is_err() {
            break;
        }
        let pkt = encode_witness_frame(WITNESS_OP_REQ, &witness.token, &req_id, [0; 4], 0);
        if sock.send_to(&pkt, SocketAddr::V4(target)).await.is_err() {
            continue;
        }
        let mut buf = [0u8; 128];
        if let Ok(Ok((n, _))) =
            tokio::time::timeout(per_probe_timeout, sock.recv_from(&mut buf)).await
            && let Some(f) = decode_witness_frame(&buf[..n])
            && f.op == WITNESS_OP_REPLY_SAME
            && f.token == witness.token
            && f.req_id == req_id
            && f.port != 0
        {
            let ip = Ipv4Addr::from(f.ip);
            if is_global_ip(IpAddr::V4(ip)) {
                samples.push(StunSample {
                    target,
                    mapped: SocketAddrV4::new(ip, f.port),
                    at: Instant::now(),
                });
            }
        }
        held.push(sock);
    }
    drop(held);
    samples
}
