use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use tokio::net::{UdpSocket, lookup_host};

use crate::cluster::identity::is_global_ip;

const STUN_MAGIC_COOKIE: u32 = 0x2112_A442;
const STUN_BINDING_REQUEST: u16 = 0x0001;
const STUN_BINDING_SUCCESS: u16 = 0x0101;
const ATTR_MAPPED_ADDRESS: u16 = 0x0001;
const ATTR_XOR_MAPPED_ADDRESS: u16 = 0x0020;
const STUN_TIMEOUT: Duration = Duration::from_secs(2);

const PUBLIC_STUN_SERVERS: &[(&str, u16)] = &[
    ("stun.cloudflare.com", 3478),
    ("stun.l.google.com", 19302),
    ("stun.miwifi.com", 3478),
];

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
            && let Some(IpAddr::V4(ip)) = stun_probe_once(target).await
        {
            found_v4 = Some(ip);
        }
        if need_v6
            && found_v6.is_none()
            && let Some(&target) = addrs.iter().find(|a| a.is_ipv6())
            && let Some(IpAddr::V6(ip)) = stun_probe_once(target).await
        {
            found_v6 = Some(ip);
        }
        if (!need_v4 || found_v4.is_some()) && (!need_v6 || found_v6.is_some()) {
            break;
        }
    }
    (found_v4, found_v6)
}

async fn stun_probe_once(server: SocketAddr) -> Option<IpAddr> {
    let bind_addr: SocketAddr = if server.is_ipv6() {
        SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
    } else {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
    };
    let sock = UdpSocket::bind(bind_addr).await.ok()?;
    sock.connect(server).await.ok()?;

    let mut txid = [0u8; 12];
    getrandom::fill(&mut txid).ok()?;

    let mut req = [0u8; 20];
    req[0..2].copy_from_slice(&STUN_BINDING_REQUEST.to_be_bytes());
    req[2..4].copy_from_slice(&0u16.to_be_bytes());
    req[4..8].copy_from_slice(&STUN_MAGIC_COOKIE.to_be_bytes());
    req[8..20].copy_from_slice(&txid);

    tokio::time::timeout(STUN_TIMEOUT, sock.send(&req))
        .await
        .ok()?
        .ok()?;

    let mut buf = [0u8; 512];
    let n = tokio::time::timeout(STUN_TIMEOUT, sock.recv(&mut buf))
        .await
        .ok()?
        .ok()?;
    parse_stun_response(&buf[..n], &txid).filter(|&ip| is_global_ip(ip))
}

fn parse_stun_response(buf: &[u8], expected_txid: &[u8; 12]) -> Option<IpAddr> {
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
    let mut mapped_fallback = None;
    let cookie_bytes = STUN_MAGIC_COOKIE.to_be_bytes();

    while pos + 4 <= end {
        let attr_type = u16::from_be_bytes([buf[pos], buf[pos + 1]]);
        let attr_len = u16::from_be_bytes([buf[pos + 2], buf[pos + 3]]) as usize;
        pos += 4;
        if pos + attr_len > end {
            break;
        }
        let val = &buf[pos..pos + attr_len];
        match attr_type {
            ATTR_XOR_MAPPED_ADDRESS if val.len() >= 8 => {
                match val[1] {
                    0x01 if val.len() >= 8 => {
                        let ip = Ipv4Addr::new(
                            val[4] ^ cookie_bytes[0],
                            val[5] ^ cookie_bytes[1],
                            val[6] ^ cookie_bytes[2],
                            val[7] ^ cookie_bytes[3],
                        );
                        return Some(IpAddr::V4(ip));
                    }
                    0x02 if val.len() >= 20 => {
                        let mut octets = [0u8; 16];
                        for i in 0..4 {
                            octets[i] = val[4 + i] ^ cookie_bytes[i];
                        }
                        for i in 0..12 {
                            octets[4 + i] = val[8 + i] ^ expected_txid[i];
                        }
                        return Some(IpAddr::V6(Ipv6Addr::from(octets)));
                    }
                    _ => {}
                }
            }
            ATTR_MAPPED_ADDRESS if mapped_fallback.is_none() && val.len() >= 8 => {
                match val[1] {
                    0x01 if val.len() >= 8 => {
                        mapped_fallback = Some(IpAddr::V4(Ipv4Addr::new(
                            val[4], val[5], val[6], val[7],
                        )));
                    }
                    0x02 if val.len() >= 20 => {
                        let mut octets = [0u8; 16];
                        octets.copy_from_slice(&val[4..20]);
                        mapped_fallback = Some(IpAddr::V6(Ipv6Addr::from(octets)));
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        // STUN attributes are padded to 4-byte boundaries.
        let padded = (attr_len + 3) & !3;
        pos = pos.saturating_add(padded);
    }
    mapped_fallback
}
