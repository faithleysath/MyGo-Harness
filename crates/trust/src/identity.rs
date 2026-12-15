use crate::{
    Error, Result,
    crypto::{ED25519, is_valid_node_id},
};
use serde::{Deserialize, Serialize};
use std::net::IpAddr;

pub const MAX_ADDRS_PER_PEER: usize = 16;

#[derive(Clone, Debug)]
pub struct WorkerTarget {
    pub node_id: String,
    pub name: String,
    pub addr: std::net::SocketAddr,
}

#[derive(Clone, Copy)]
pub enum RemoteTarget<'a> {
    Repository(&'a PeerInfo),
    Worker(&'a WorkerTarget),
}

impl<'a> RemoteTarget<'a> {
    pub fn name(self) -> &'a str {
        match self {
            Self::Repository(p) => &p.name,
            Self::Worker(w) => &w.name,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PeerInfo {
    pub access: crate::acl::RemoteAccess,
    pub node_id: String,
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub domain: String,
    pub os: String,
    pub arch: String,
    pub meta_seq: i64,
    pub addrs: Vec<String>,
    #[serde(default)]
    pub addrs_ts: i64,
    #[serde(default)]
    pub last_seen_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeIdentityExport {
    pub node_id: String,
    pub alg: u8,
    pub name: String,
}

pub fn validate_node_name(name: &str) -> Result<String> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed != name || trimmed.len() > 128 || trimmed.contains('\0') {
        return Err(Error::bad(
            "node name must be 1..=128 bytes without leading/trailing spaces or NUL",
        ));
    }
    Ok(trimmed.to_owned())
}

pub fn validate_node_description(description: &str) -> Result<String> {
    if description.len() > 1024 || description.contains('\0') {
        return Err(Error::bad(
            "node description must be at most 1024 bytes without NUL",
        ));
    }
    Ok(description.to_owned())
}

pub fn validate_node_domain(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('.');
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if trimmed.len() > 253 || !trimmed.is_ascii() || trimmed.contains('\0') {
        return Err(Error::bad(
            "node domain must be a valid ASCII hostname up to 253 bytes",
        ));
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.parse::<IpAddr>().is_ok()
        || lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.contains("://")
        || lower.contains('/')
        || lower.contains(':')
    {
        return Err(Error::bad(
            "node domain must be a DNS hostname without scheme, port, or IP literal",
        ));
    }
    let labels: Vec<&str> = lower.split('.').collect();
    if labels.len() < 2 {
        return Err(Error::bad("node domain must contain at least two labels"));
    }
    for (idx, label) in labels.iter().enumerate() {
        if label.is_empty() || label.len() > 63 {
            return Err(Error::bad("invalid DNS label length in node domain"));
        }
        let body = if idx < labels.len() - 1 {
            label.strip_prefix('_').unwrap_or(label)
        } else {
            label
        };
        if body.is_empty()
            || body.starts_with('-')
            || body.ends_with('-')
            || !body
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(Error::bad("invalid character in node domain"));
        }
    }
    Ok(lower)
}

pub fn validate_peer_fields(peer: &PeerInfo) -> Result<()> {
    validate_node_name(&peer.name)?;
    validate_node_description(&peer.description)?;
    if !peer.domain.is_empty() {
        let normalized = validate_node_domain(&peer.domain)?;
        if normalized != peer.domain {
            return Err(Error::bad("peer domain must be normalized lowercase"));
        }
    }
    if !is_valid_node_id(&peer.node_id) {
        return Err(Error::bad("invalid peer node_id"));
    }

    if peer.os.len() > 64
        || peer.os.contains('\0')
        || peer.arch.len() > 64
        || peer.arch.contains('\0')
    {
        return Err(Error::bad("invalid peer os/arch metadata"));
    }
    if peer.meta_seq < 0 || peer.addrs.len() > MAX_ADDRS_PER_PEER * 4 {
        return Err(Error::bad("invalid peer metadata sequence or address list"));
    }
    Ok(())
}

impl NodeIdentityExport {
    pub fn validate(&self) -> Result<()> {
        if self.alg != ED25519 || !is_valid_node_id(&self.node_id) {
            return Err(Error::bad("unsupported node identity"));
        }
        validate_node_name(&self.name)?;
        Ok(())
    }
}
