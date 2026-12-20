use super::{Error, Result};
use iroh_base::EndpointId;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

pub const ED25519: u8 = 3;
const CROCKFORD: &[u8; 32] = b"0123456789abcdefghjkmnpqrstvwxyz";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaggedPubKey {
    pub alg: u8,
    pub bytes: [u8; 32],
}
impl TaggedPubKey {
    pub fn new(key: EndpointId) -> Self {
        Self {
            alg: ED25519,
            bytes: *key.as_bytes(),
        }
    }
    pub fn key(&self) -> Result<EndpointId> {
        if self.alg != ED25519 {
            return Err(Error::bad("unsupported signing algorithm"));
        }
        EndpointId::from_bytes(&self.bytes).map_err(|_| Error::bad("invalid Ed25519 public key"))
    }
}

pub fn node_key(id: &str) -> Result<EndpointId> {
    id.parse::<EndpointId>()
        .ok()
        .filter(|key| key.to_string() == id)
        .ok_or_else(|| Error::bad("invalid Ed25519 endpoint id"))
}
pub fn is_valid_node_id(id: &str) -> bool {
    node_key(id).is_ok()
}

fn encode_base32_bits(bytes: &[u8]) -> String {
    let mut out = String::with_capacity((bytes.len() * 8).div_ceil(5));
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    for &b in bytes {
        acc = (acc << 8) | u32::from(b);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(CROCKFORD[((acc >> bits) & 0x1f) as usize] as char);
        }
    }
    if bits > 0 {
        out.push(CROCKFORD[((acc << (5 - bits)) & 0x1f) as usize] as char);
    }
    out
}

fn derive_prefixed_key_id(context: &str, prefix: &str, pk: &TaggedPubKey) -> Result<String> {
    pk.key()?;
    let mut hasher = blake3::Hasher::new_derive_key(context);
    hasher.update(&[pk.alg]);
    hasher.update(&pk.bytes);
    let hash = hasher.finalize();
    Ok(format!("{prefix}_{}", encode_base32_bits(hash.as_bytes())))
}

pub fn derive_cluster_id(owner: &TaggedPubKey) -> Result<String> {
    derive_prefixed_key_id("mygo/id/cluster/v1", "clu", owner)
}

pub fn generate_random_32() -> Result<Zeroizing<[u8; 32]>> {
    let mut buf = Zeroizing::new([0u8; 32]);
    getrandom::fill(&mut *buf).map_err(|_| Error::internal("entropy unavailable"))?;
    Ok(buf)
}
