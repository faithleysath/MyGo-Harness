use crate::{
    Error, Result,
    crypto::{TaggedPubKey, is_valid_node_id},
};
use iroh_base::{SecretKey, Signature};
use serde::{Deserialize, Serialize};

pub const MAX_MEMBERS: usize = 257;
const FORMAT: u8 = 3;
const MAX_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct Member {
    pub node_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub node_id: String,
    pub name: String,
    pub addrs: Vec<std::net::SocketAddr>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Membership {
    pub format: u8,
    pub owner_pubkey: TaggedPubKey,
    pub version: i64,
    pub owner_node_id: String,
    pub members: Vec<Member>,
    pub workers: Vec<Worker>,
    pub owner_sig: Signature,
}

// Only this module can construct a verified list. The owner, algorithm, format,
// version and every member are bound by the same canonical transcript.
pub struct Verified(Membership);
impl Verified {
    pub fn list(&self) -> &Membership {
        &self.0
    }
}

fn transcript(
    format: u8,
    owner: TaggedPubKey,
    version: i64,
    members: &[Member],
    owner_node_id: &str,
    workers: &[Worker],
) -> Result<[u8; 32]> {
    if format != FORMAT || version < 1 || members.is_empty() || members.len() > MAX_MEMBERS {
        return Err(Error::bad("invalid membership format, version or size"));
    }
    if members
        .binary_search_by(|m| m.node_id.as_str().cmp(owner_node_id))
        .is_err()
        || workers.len() > MAX_MEMBERS
    {
        return Err(Error::bad("invalid Owner node or worker count"));
    }
    let mut prior = "";
    for worker in workers {
        crate::identity::validate_node_name(&worker.name)?;
        if worker.node_id.as_str() <= prior
            || !is_valid_node_id(&worker.node_id)
            || members.iter().any(|m| m.node_id == worker.node_id)
            || worker.addrs.is_empty()
            || worker.addrs.len() > 16
            || worker.addrs.iter().any(|addr| {
                addr.port() == 0 || addr.ip().is_unspecified() || addr.ip().is_multicast()
            })
        {
            return Err(Error::bad("invalid, duplicate or overlapping Worker"));
        }
        prior = &worker.node_id;
    }
    let bytes = postcard::to_allocvec(&(format, owner, version, owner_node_id, members, workers))
        .map_err(|_| Error::bad("invalid membership"))?;
    if bytes.len() > MAX_BYTES {
        return Err(Error::bad("membership exceeds size limit"));
    }
    let mut prev = "";
    for member in members {
        if member.node_id.as_str() <= prev || !is_valid_node_id(&member.node_id) {
            return Err(Error::bad("invalid or unordered member id"));
        }
        prev = &member.node_id;
    }
    Ok(blake3::derive_key("mygo/cluster/membership/v1", &bytes))
}
impl Membership {
    pub fn sign(
        key: &SecretKey,
        version: i64,
        mut members: Vec<Member>,
        owner_node_id: String,
        mut workers: Vec<Worker>,
    ) -> Result<Verified> {
        members.sort_unstable_by(|a, b| a.node_id.cmp(&b.node_id));
        let owner_pubkey = TaggedPubKey::new(key.public());
        workers.sort_unstable_by(|a, b| a.node_id.cmp(&b.node_id));
        let digest = transcript(
            FORMAT,
            owner_pubkey,
            version,
            &members,
            &owner_node_id,
            &workers,
        )?;
        Ok(Verified(Self {
            format: FORMAT,
            owner_pubkey,
            version,
            members,
            owner_node_id,
            workers,
            owner_sig: key.sign(&digest),
        }))
    }
    pub fn digest(&self) -> Result<[u8; 32]> {
        transcript(
            self.format,
            self.owner_pubkey,
            self.version,
            &self.members,
            &self.owner_node_id,
            &self.workers,
        )
    }
    pub fn verify(self, expected: TaggedPubKey) -> Result<Verified> {
        if self.owner_pubkey != expected {
            return Err(Error::forbidden("membership Owner mismatch"));
        }
        let digest = self.digest()?;
        expected
            .key()?
            .verify(&digest, &self.owner_sig)
            .map_err(|_| Error::forbidden("invalid Owner signature"))?;
        Ok(Verified(self))
    }
    pub fn member(&self, id: &str) -> Option<&Member> {
        self.members
            .binary_search_by(|m| m.node_id.as_str().cmp(id))
            .ok()
            .map(|i| &self.members[i])
    }
}
