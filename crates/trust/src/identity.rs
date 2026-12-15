use crate::{
    Error, Result,
    crypto::{ED25519, is_valid_node_id},
};
use serde::{Deserialize, Serialize};

pub use crate::gov::Worker as WorkerTarget;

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
    pub node_id: String,
    pub name: String,
    pub description: String,
    pub os: String,
    pub arch: String,
    pub meta_seq: i64,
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

pub fn validate_peer_fields(peer: &PeerInfo) -> Result<()> {
    validate_node_name(&peer.name)?;
    validate_node_description(&peer.description)?;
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
    if peer.meta_seq < 0 {
        return Err(Error::bad("invalid peer metadata sequence"));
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
