use crate::{
    Error, Result,
    acl::{AclPreset, NodeAcl},
    crypto::{TaggedPubKey, is_valid_node_id},
};
use iroh_base::{SecretKey, Signature};
use serde::{Deserialize, Serialize};

pub const MAX_MEMBERS: usize = 257;
const FORMAT: u8 = 1;
const MAX_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Member {
    pub node_id: String,
    pub preset: AclPreset,
    pub acl: NodeAcl,
    pub expires_at: Option<i64>,
}

impl Member {
    pub fn is_active(&self) -> bool {
        self.expires_at.is_none_or(|t| t > mygo_base::utc::now_ms())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Membership {
    pub format: u8,
    pub owner_pubkey: TaggedPubKey,
    pub version: i64,
    pub members: Vec<Member>,
    pub owner_sig: Signature,
}

// Only this module can construct a verified list. The owner, algorithm, format,
// version and every permission are bound by the same canonical transcript.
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
) -> Result<[u8; 32]> {
    if format != FORMAT || version < 1 || members.is_empty() || members.len() > MAX_MEMBERS {
        return Err(Error::bad("invalid membership format, version or size"));
    }
    let bytes = postcard::to_allocvec(&(format, owner, version, members))
        .map_err(|_| Error::bad("invalid membership"))?;
    if bytes.len() > MAX_BYTES {
        return Err(Error::bad("membership exceeds size limit"));
    }
    let mut prev = "";
    for member in members {
        if member.node_id.as_str() <= prev || !is_valid_node_id(&member.node_id) {
            return Err(Error::bad("invalid or unordered member id"));
        }
        member.preset.validate_acl(&member.acl)?;
        prev = &member.node_id;
    }
    Ok(blake3::derive_key("mygo/cluster/membership/v1", &bytes))
}
impl Membership {
    pub fn sign(key: &SecretKey, version: i64, mut members: Vec<Member>) -> Result<Verified> {
        members.sort_unstable_by(|a, b| a.node_id.cmp(&b.node_id));
        let owner_pubkey = TaggedPubKey::new(key.public());
        let digest = transcript(FORMAT, owner_pubkey, version, &members)?;
        Ok(Verified(Self {
            format: FORMAT,
            owner_pubkey,
            version,
            members,
            owner_sig: key.sign(&digest),
        }))
    }
    pub fn verify(self, expected: TaggedPubKey) -> Result<Verified> {
        if self.owner_pubkey != expected {
            return Err(Error::forbidden("membership Owner mismatch"));
        }
        let digest = transcript(self.format, self.owner_pubkey, self.version, &self.members)?;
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
