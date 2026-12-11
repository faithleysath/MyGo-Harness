use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
/// RFC 6598 Shared Address Space (`100.64.0.0/10`), commonly used on carrier CGNAT WAN links.
pub fn is_cgnat_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    o[0] == 100 && (o[1] & 0xC0) == 64
}
pub fn is_global_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    if a == 0 // 0.0.0.0/8 "this network"
        || a == 10 // 10.0.0.0/8 RFC1918
        || is_cgnat_v4(ip) // 100.64.0.0/10 CGNAT
        || a == 127 // 127.0.0.0/8 loopback
        || (a == 169 && b == 254) // 169.254.0.0/16 link-local
        || (a == 172 && (16..=31).contains(&b)) // 172.16.0.0/12 RFC1918
        || (a == 192 && b == 0 && (c == 0 || c == 2)) // IETF / TEST-NET-1
        || (a == 192 && b == 168) // 192.168.0.0/16 RFC1918
        || (a == 198 && (18..=19).contains(&b)) // benchmarking
        || (a == 198 && b == 51 && c == 100) // TEST-NET-2
        || (a == 203 && b == 0 && c == 113) // TEST-NET-3
        || a >= 224
    // multicast + reserved + broadcast
    {
        return false;
    }
    true
}

pub fn is_global_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_global_v4(v4);
    }
    let segs = ip.segments();
    if ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_multicast()
        || (segs[0] & 0xffc0) == 0xfe80 // link-local fe80::/10
        || (segs[0] & 0xfe00) == 0xfc00 // ULA fc00::/7
        || (segs[0] == 0x2001 && segs[1] == 0x0db8) // documentation 2001:db8::/32
        || (segs[0] == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0)
    // discard-only 100::/64
    {
        return false;
    }
    // Global unicast (2000::/3) or other routable unicast space.
    (segs[0] & 0xe000) == 0x2000
}

pub fn is_global_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_global_v4(v4),
        IpAddr::V6(v6) => is_global_v6(v6),
    }
}
