use crate::{
    Error, Result,
    crypto::{TaggedPubKey, derive_admin_key_id, derive_node_id, is_valid_node_id},
    gov::MAX_LABEL_BYTES,
};
use serde::{Deserialize, Serialize};
use std::{net::IpAddr, str::FromStr};

pub const MAX_ADDRS_PER_PEER: usize = 16;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PeerInfo {
    pub node_id: String,
    #[serde(default)]
    pub iroh_endpoint_id: String,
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
    pub node_pq_pubkey: TaggedPubKey,
    pub iroh_endpoint_id: String,
    pub name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminRequestExport {
    pub node_id: String,
    pub node_pq_pubkey: TaggedPubKey,
    pub iroh_endpoint_id: String,
    pub name: String,
    pub admin_key_id: String,
    pub admin_pubkey: TaggedPubKey,
    pub label: String,
}

pub fn validate_admin_label(label: Option<String>, fallback: &str) -> Result<String> {
    let resolved = label
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| fallback.to_owned());
    if resolved.len() > MAX_LABEL_BYTES || resolved.contains('\0') {
        return Err(Error::bad("invalid admin label"));
    }
    Ok(resolved)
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

pub fn validate_peer_fields<EndpointId: FromStr>(peer: &PeerInfo) -> Result<()> {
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
    if !peer.iroh_endpoint_id.is_empty() && peer.iroh_endpoint_id.parse::<EndpointId>().is_err() {
        return Err(Error::bad("invalid peer iroh_endpoint_id"));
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
    pub fn validate<EndpointId: FromStr>(&self) -> Result<()> {
        self.node_pq_pubkey.validate_ml_dsa()?;
        if derive_node_id(&self.node_pq_pubkey)? != self.node_id {
            return Err(Error::bad("identity node_id does not match node_pq_pubkey"));
        }
        self.iroh_endpoint_id
            .parse::<EndpointId>()
            .map_err(|_| Error::bad("invalid iroh_endpoint_id in node identity"))?;
        Ok(())
    }
}

impl AdminRequestExport {
    pub fn validate<EndpointId: FromStr>(&self) -> Result<()> {
        self.node_pq_pubkey.validate_ml_dsa()?;
        self.admin_pubkey.validate_ml_dsa()?;
        if derive_node_id(&self.node_pq_pubkey)? != self.node_id {
            return Err(Error::bad(
                "admin request node_id does not match node_pq_pubkey",
            ));
        }
        if derive_admin_key_id(&self.admin_pubkey)? != self.admin_key_id {
            return Err(Error::bad(
                "admin request admin_key_id does not match admin_pubkey",
            ));
        }
        self.iroh_endpoint_id
            .parse::<EndpointId>()
            .map_err(|_| Error::bad("invalid iroh_endpoint_id in admin request"))?;
        if self.label.len() > MAX_LABEL_BYTES || self.label.contains('\0') {
            return Err(Error::bad("invalid admin request label"));
        }
        Ok(())
    }
}
