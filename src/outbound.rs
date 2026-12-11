use reqwest::Url;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

const CLOUD_METADATA_HOSTS: &[&str] = &[
    "metadata",
    "metadata.google.internal",
    "metadata.azure.internal",
];
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AddressClass {
    Public,
    Loopback,
    Private,
    Blocked,
}

impl AddressClass {
    fn embedded_ipv4(addr: Ipv6Addr) -> Option<Ipv4Addr> {
        let [a, b, c, d, e, f, g, h] = addr.segments();
        let low = Ipv4Addr::from((u32::from(g) << 16) | u32::from(h));
        match [a, b, c, d, e, f] {
            [0, 0, 0, 0, 0, 0xffff] | [0x64, 0xff9b, 0, 0, 0, 0] => Some(low),
            [0, 0, 0, 0, 0, 0] if !addr.is_loopback() && !addr.is_unspecified() => Some(low),
            [0x2002, ..] => Some(Ipv4Addr::from((u32::from(b) << 16) | u32::from(c))),
            _ => None,
        }
    }

    pub(crate) fn of(addr: IpAddr) -> Self {
        let addr = match addr {
            IpAddr::V6(v6) => Self::embedded_ipv4(v6).map_or(IpAddr::V6(v6), IpAddr::V4),
            v4 => v4,
        };
        match addr {
            IpAddr::V4(v4) => {
                let o = v4.octets();
                if v4.is_loopback() {
                    Self::Loopback
                } else if v4.is_private() || (o[0] == 100 && (64..=127).contains(&o[1])) {
                    Self::Private
                } else if v4.is_link_local()
                    || v4.is_broadcast()
                    || v4.is_unspecified()
                    || v4.is_multicast()
                    || v4.is_documentation()
                    || o[0] >= 240
                    || o == [168, 63, 129, 16]
                    || o[..3] == [192, 0, 0]
                    || o[0] == 0
                    || (o[0] == 198 && matches!(o[1], 18 | 19))
                {
                    Self::Blocked
                } else {
                    Self::Public
                }
            }
            IpAddr::V6(v6) => {
                let s = v6.segments();
                if v6.is_loopback() {
                    Self::Loopback
                } else if (s[0] & 0xfe00) == 0xfc00 {
                    Self::Private
                } else if v6.is_unspecified()
                    || v6.is_multicast()
                    || (s[0] & 0xe000) != 0x2000
                    || s[..2] == [0x2001, 0xdb8]
                    || s[..2] == [0x2001, 0]
                    || s[..3] == [0x64, 0xff9b, 1]
                {
                    Self::Blocked
                } else {
                    Self::Public
                }
            }
        }
    }
}

pub(crate) fn normalize_host(host: &str) -> String {
    host.trim_end_matches('.').to_ascii_lowercase()
}

pub(crate) fn literal_ip(url: &Url) -> Option<IpAddr> {
    url.host_str()?
        .trim_matches(['[', ']'])
        .parse::<IpAddr>()
        .ok()
}

pub(crate) fn is_loopback_host(url: &Url) -> bool {
    match literal_ip(url) {
        Some(ip) => ip.is_loopback(),
        None => url.host_str().is_some_and(|h| {
            let h = normalize_host(h);
            h == "localhost" || h.ends_with(".localhost")
        }),
    }
}

pub(crate) fn is_disallowed_hostname(host: &str) -> bool {
    let h = normalize_host(host);
    h == "localhost" || h.ends_with(".localhost") || CLOUD_METADATA_HOSTS.contains(&h.as_str())
}
