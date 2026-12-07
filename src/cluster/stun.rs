use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4},
    time::{Duration, Instant},
};

use futures_util::future::join_all;
use tokio::net::{UdpSocket, lookup_host};

use crate::cluster::identity::is_global_ip;

const STUN_MAGIC_COOKIE: u32 = 0x2112_A442;
const STUN_BINDING_REQUEST: u16 = 0x0001;
const STUN_BINDING_SUCCESS: u16 = 0x0101;
const ATTR_MAPPED_ADDRESS: u16 = 0x0001;
const ATTR_CHANGED_ADDRESS: u16 = 0x0005;
const ATTR_XOR_MAPPED_ADDRESS: u16 = 0x0020;
const ATTR_OTHER_ADDRESS: u16 = 0x802C;
const STUN_TIMEOUT: Duration = Duration::from_secs(2);
const RESOLVE_TIMEOUT: Duration = Duration::from_millis(700);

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
pub struct StunReply {
    pub mapped: SocketAddr,
    pub other: Option<SocketAddr>,
}

#[derive(Clone, Copy, Debug)]
pub struct StunSample {
    pub target: SocketAddrV4,
    pub mapped: SocketAddrV4,
    pub at: Instant,
}

#[derive(Clone, Debug)]
pub struct WitnessSet {
    pub primary: Vec<SocketAddrV4>,
    pub alt_ports: Vec<SocketAddrV4>,
}

/// Probe public STUN servers (RFC 5389) for the host's external IPv4 and/or IPv6 address.
/// Used only as a cold-start fallback when iroh's own net_report has not discovered a global IP.
pub async fn probe_public_ips(need_v4: bool, need_v6: bool) -> (Option<Ipv4Addr>, Option<Ipv6Addr>) {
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
pub async fn resolve_nat4_witnesses() -> WitnessSet {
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
pub async fn probe_batch_v4(
    sock: &UdpSocket,
    targets: &[SocketAddrV4],
    budget: Duration,
    follow_other_port: bool,
) -> Vec<StunSample> {
    if targets.is_empty() {
        return Vec::new();
    }
    let mut pending: HashMap<[u8; 12], (usize, SocketAddrV4)> = HashMap::with_capacity(targets.len());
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
                    if sock.send_to(&req2, SocketAddr::V4(same_ip_alt)).await.is_ok() {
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
pub async fn probe_alloc_sequence_v4(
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
