use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Mutex,
    time::{Duration, Instant},
};

use tokio::net::{UdpSocket, lookup_host};

const DNS_TIMEOUT: Duration = Duration::from_secs(2);
const CACHE_TTL: Duration = Duration::from_secs(60);
const NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(15);
const MAX_CACHE_ENTRIES: usize = 256;
const MAX_DNS_PACKET: usize = 1500;
const MAX_NAME_JUMPS: usize = 16;
const MAX_SRV_TARGETS: usize = 4;
const MAX_RESOLVED_ADDRS: usize = 8;

const TYPE_SRV: u16 = 33;
const CLASS_IN: u16 = 1;

#[derive(Clone)]
struct CacheEntry {
    addrs: Vec<SocketAddr>,
    expires_at: Instant,
}

#[derive(Default)]
pub struct DomainResolver {
    cache: Mutex<HashMap<(String, Vec<u16>), CacheEntry>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SrvRecord {
    priority: u16,
    weight: u16,
    port: u16,
    target: String,
}

impl DomainResolver {
    pub fn invalidate(&self, domain: &str) {
        if domain.is_empty() {
            return;
        }
        let mut cache = self.cache.lock().unwrap();
        cache.retain(|(d, _), _| d != domain);
    }

    pub async fn resolve(
        &self,
        domain: &str,
        fallback_ports: &[u16],
        default_port: u16,
        local_only: bool,
    ) -> Vec<SocketAddr> {
        let domain = domain.trim().trim_end_matches('.');
        if domain.is_empty() {
            return Vec::new();
        }
        let mut ports = Vec::with_capacity(2);
        for &p in fallback_ports {
            if p > 0 && !ports.contains(&p) {
                ports.push(p);
                if ports.len() >= 2 {
                    break;
                }
            }
        }
        if default_port > 0 && ports.len() < 2 && !ports.contains(&default_port) {
            ports.push(default_port);
        }

        let key = (domain.to_owned(), ports.clone());
        let now = Instant::now();
        {
            let cache = self.cache.lock().unwrap();
            if let Some(entry) = cache.get(&key)
                && entry.expires_at > now
            {
                return entry.addrs.clone();
            }
        }

        let addrs = resolve_domain_uncached(domain, &ports, local_only).await;
        let ttl = if addrs.is_empty() {
            NEGATIVE_CACHE_TTL
        } else {
            CACHE_TTL
        };
        let mut cache = self.cache.lock().unwrap();
        if cache.len() >= MAX_CACHE_ENTRIES {
            let now_inner = Instant::now();
            cache.retain(|_, v| v.expires_at > now_inner);
            if cache.len() >= MAX_CACHE_ENTRIES {
                cache.clear();
            }
        }
        cache.insert(
            key,
            CacheEntry {
                addrs: addrs.clone(),
                expires_at: Instant::now() + ttl,
            },
        );
        addrs
    }
}

async fn resolve_domain_uncached(
    domain: &str,
    fallback_ports: &[u16],
    local_only: bool,
) -> Vec<SocketAddr> {
    let srv_name = if domain.starts_with('_') {
        domain.to_owned()
    } else {
        format!("_mygo._udp.{domain}")
    };

    let mut out = Vec::new();
    let srv_records = query_srv_records(&srv_name, local_only).await;
    if !srv_records.is_empty() {
        for rec in srv_records.into_iter().take(MAX_SRV_TARGETS) {
            for sa in lookup_host_ips(&rec.target, rec.port).await {
                if !out.contains(&sa) {
                    out.push(sa);
                    if out.len() >= MAX_RESOLVED_ADDRS {
                        return out;
                    }
                }
            }
        }
        if !out.is_empty() {
            return out;
        }
    }

    // No SRV records (or SRV targets failed to resolve): resolve A/AAAA for the domain
    // using previously known peer ports (falling back to the default P2P port).
    if !domain.starts_with('_') {
        for &port in fallback_ports {
            for sa in lookup_host_ips(domain, port).await {
                if !out.contains(&sa) {
                    out.push(sa);
                    if out.len() >= MAX_RESOLVED_ADDRS {
                        return out;
                    }
                }
            }
        }
    }
    out
}

async fn lookup_host_ips(host: &str, port: u16) -> Vec<SocketAddr> {
    if port == 0 {
        return Vec::new();
    }
    let Ok(Ok(iter)) = tokio::time::timeout(DNS_TIMEOUT, lookup_host((host, port))).await else {
        return Vec::new();
    };
    let mut v6 = Vec::new();
    let mut v4 = Vec::new();
    for sa in iter {
        if sa.is_ipv6() {
            if !v6.contains(&sa) {
                v6.push(sa);
            }
        } else if !v4.contains(&sa) {
            v4.push(sa);
        }
    }
    v6.extend(v4);
    v6.truncate(MAX_RESOLVED_ADDRS);
    v6
}

async fn system_nameservers(local_only: bool) -> Vec<SocketAddr> {
    let mut servers = Vec::new();
    #[cfg(unix)]
    if let Ok(content) = tokio::fs::read_to_string("/etc/resolv.conf").await {
        for line in content.lines() {
            let line = line.split('#').next().unwrap_or("").trim();
            let mut parts = line.split_whitespace();
            if parts.next() == Some("nameserver")
                && let Some(raw) = parts.next()
                && let Ok(ip) = raw.parse::<IpAddr>()
            {
                let sa = SocketAddr::new(ip, 53);
                if !servers.contains(&sa) {
                    servers.push(sa);
                }
            }
        }
    }
    #[cfg(windows)]
    {
        for sa in windows_nameservers() {
            if !servers.contains(&sa) {
                servers.push(sa);
            }
        }
    }
    if servers.is_empty() && !local_only {
        servers.push(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)), 53));
        servers.push(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(223, 5, 5, 5)), 53));
        servers.push(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)), 53));
    }
    servers.truncate(4);
    servers
}

#[cfg(windows)]
fn windows_nameservers() -> Vec<SocketAddr> {
    use windows_sys::Win32::{
        Foundation::{ERROR_BUFFER_OVERFLOW, ERROR_SUCCESS},
        NetworkManagement::IpHelper::{FIXED_INFO_W2KSP1, GetNetworkParams},
    };
    let mut len = 0u32;
    // SAFETY: Passing null with `&mut len` queries the required buffer size from `GetNetworkParams`.
    let first = unsafe { GetNetworkParams(std::ptr::null_mut(), &mut len) };
    if first != ERROR_BUFFER_OVERFLOW || len == 0 || len > 1024 * 1024 {
        return Vec::new();
    }
    let words = (len as usize).div_ceil(std::mem::size_of::<usize>());
    let mut buf = vec![0usize; words];
    // SAFETY: `buf` is `usize`-aligned and at least `len` bytes long as requested by `GetNetworkParams`.
    let rc = unsafe { GetNetworkParams(buf.as_mut_ptr().cast::<FIXED_INFO_W2KSP1>(), &mut len) };
    if rc != ERROR_SUCCESS {
        return Vec::new();
    }
    let mut out = Vec::new();
    // SAFETY: `GetNetworkParams` succeeded and initialized `FIXED_INFO_W2KSP1` at the start of `buf`.
    let info = unsafe { &*buf.as_ptr().cast::<FIXED_INFO_W2KSP1>() };
    let mut cur = std::ptr::from_ref(&info.DnsServerList);
    let mut guard = 0usize;
    while !cur.is_null() && guard < 16 {
        guard += 1;
        // SAFETY: `cur` is a non-null node inside the linked list initialized by `GetNetworkParams` in `buf`.
        let node = unsafe { &*cur };
        let mut raw = [0u8; 16];
        let mut end = 0usize;
        for &b in &node.IpAddress.String {
            if b == 0 || end == raw.len() {
                break;
            }
            raw[end] = b as u8;
            end += 1;
        }
        if let Ok(text) = std::str::from_utf8(&raw[..end])
            && let Ok(ip) = text.trim().parse::<IpAddr>()
            && !ip.is_unspecified()
        {
            out.push(SocketAddr::new(ip, 53));
        }
        cur = node.Next;
    }
    out
}

async fn query_srv_records(name: &str, local_only: bool) -> Vec<SrvRecord> {
    let servers = system_nameservers(local_only).await;
    if servers.is_empty() {
        return Vec::new();
    }
    let mut txid_bytes = [0u8; 2];
    if getrandom::fill(&mut txid_bytes).is_err() {
        return Vec::new();
    }
    let txid = u16::from_be_bytes(txid_bytes);
    let Some(query) = encode_srv_query(txid, name) else {
        return Vec::new();
    };

    for server in servers {
        let bind_addr: SocketAddr = if server.is_ipv6() {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
        } else {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
        };
        let Ok(sock) = UdpSocket::bind(bind_addr).await else {
            continue;
        };
        if sock.connect(server).await.is_err() {
            continue;
        }
        if tokio::time::timeout(DNS_TIMEOUT, sock.send(&query))
            .await
            .ok()
            .and_then(|r| r.ok())
            .is_none()
        {
            continue;
        }
        let mut resp = [0u8; MAX_DNS_PACKET];
        let Ok(Ok(n)) = tokio::time::timeout(DNS_TIMEOUT, sock.recv(&mut resp)).await else {
            continue;
        };
        if let Some(mut records) = decode_srv_response(txid, &resp[..n]) {
            records.sort_by(|a, b| {
                a.priority
                    .cmp(&b.priority)
                    .then_with(|| b.weight.cmp(&a.weight))
            });
            return records;
        }
    }
    Vec::new()
}

fn encode_srv_query(txid: u16, name: &str) -> Option<Vec<u8>> {
    let trimmed = name.trim().trim_end_matches('.');
    if trimmed.is_empty() || trimmed.len() > 253 {
        return None;
    }
    let mut pkt = Vec::with_capacity(12 + trimmed.len() + 6);
    pkt.extend_from_slice(&txid.to_be_bytes());
    pkt.extend_from_slice(&0x0100u16.to_be_bytes()); // standard query, recursion desired
    pkt.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT = 1
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ANCOUNT
    pkt.extend_from_slice(&0u16.to_be_bytes()); // NSCOUNT
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ARCOUNT
    for label in trimmed.split('.') {
        if label.is_empty() || label.len() > 63 || !label.is_ascii() {
            return None;
        }
        pkt.push(label.len() as u8);
        pkt.extend_from_slice(label.as_bytes());
    }
    pkt.push(0);
    pkt.extend_from_slice(&TYPE_SRV.to_be_bytes());
    pkt.extend_from_slice(&CLASS_IN.to_be_bytes());
    Some(pkt)
}

fn decode_srv_response(expected_txid: u16, pkt: &[u8]) -> Option<Vec<SrvRecord>> {
    if pkt.len() < 12 {
        return None;
    }
    let txid = u16::from_be_bytes([pkt[0], pkt[1]]);
    if txid != expected_txid {
        return None;
    }
    let flags = u16::from_be_bytes([pkt[2], pkt[3]]);
    let is_response = (flags & 0x8000) != 0;
    let rcode = flags & 0x000f;
    if !is_response {
        return None;
    }
    // RCODE 3 = NXDOMAIN (definitive empty result; no need to retry other servers).
    if rcode == 3 {
        return Some(Vec::new());
    }
    if rcode != 0 {
        return None;
    }
    let qdcount = u16::from_be_bytes([pkt[4], pkt[5]]) as usize;
    let ancount = u16::from_be_bytes([pkt[6], pkt[7]]) as usize;
    let mut pos = 12usize;
    for _ in 0..qdcount {
        pos = skip_dns_name(pkt, pos)?;
        if pos + 4 > pkt.len() {
            return None;
        }
        pos += 4; // QTYPE + QCLASS
    }
    let mut records = Vec::new();
    for _ in 0..ancount {
        pos = skip_dns_name(pkt, pos)?;
        if pos + 10 > pkt.len() {
            return None;
        }
        let rtype = u16::from_be_bytes([pkt[pos], pkt[pos + 1]]);
        let rclass = u16::from_be_bytes([pkt[pos + 2], pkt[pos + 3]]);
        let rdlen = u16::from_be_bytes([pkt[pos + 8], pkt[pos + 9]]) as usize;
        pos += 10;
        if pos + rdlen > pkt.len() {
            return None;
        }
        let rdata_start = pos;
        pos += rdlen;
        if rtype == TYPE_SRV && rclass == CLASS_IN && rdlen >= 7 {
            let priority = u16::from_be_bytes([pkt[rdata_start], pkt[rdata_start + 1]]);
            let weight = u16::from_be_bytes([pkt[rdata_start + 2], pkt[rdata_start + 3]]);
            let port = u16::from_be_bytes([pkt[rdata_start + 4], pkt[rdata_start + 5]]);
            if port == 0 {
                continue;
            }
            if let Some((target, _)) = read_dns_name(pkt, rdata_start + 6) {
                let target = target.trim_end_matches('.').to_ascii_lowercase();
                if !target.is_empty() && target != "." {
                    records.push(SrvRecord {
                        priority,
                        weight,
                        port,
                        target,
                    });
                }
            }
        }
    }
    Some(records)
}

fn skip_dns_name(pkt: &[u8], mut pos: usize) -> Option<usize> {
    let mut steps = 0usize;
    loop {
        if pos >= pkt.len() || steps > 128 {
            return None;
        }
        steps += 1;
        let len = pkt[pos];
        if len == 0 {
            return Some(pos + 1);
        }
        if (len & 0xc0) == 0xc0 {
            if pos + 2 > pkt.len() {
                return None;
            }
            return Some(pos + 2);
        }
        if (len & 0xc0) != 0 {
            return None;
        }
        pos += 1 + (len as usize);
    }
}

fn read_dns_name(pkt: &[u8], start: usize) -> Option<(String, usize)> {
    let mut labels = Vec::new();
    let mut pos = start;
    let mut end_pos = None;
    let mut jumps = 0usize;
    let mut total_len = 0usize;

    loop {
        if pos >= pkt.len() {
            return None;
        }
        let len = pkt[pos];
        if len == 0 {
            let consumed = end_pos.unwrap_or(pos + 1);
            return Some((labels.join("."), consumed));
        }
        if (len & 0xc0) == 0xc0 {
            if pos + 2 > pkt.len() {
                return None;
            }
            jumps += 1;
            if jumps > MAX_NAME_JUMPS {
                return None;
            }
            if end_pos.is_none() {
                end_pos = Some(pos + 2);
            }
            let ptr = (((len & 0x3f) as usize) << 8) | (pkt[pos + 1] as usize);
            if ptr >= pkt.len() {
                return None;
            }
            pos = ptr;
            continue;
        }
        if (len & 0xc0) != 0 {
            return None;
        }
        let label_len = len as usize;
        pos += 1;
        if pos + label_len > pkt.len() {
            return None;
        }
        let label = std::str::from_utf8(&pkt[pos..pos + label_len]).ok()?;
        total_len += label_len + 1;
        if total_len > 255 {
            return None;
        }
        labels.push(label.to_owned());
        pos += label_len;
    }
}
