use crate::{Error, Result};
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use iroh_base::{EndpointId, SecretKey};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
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

const OWNER_PREFIX: &str = "mygo-owner-ed25519-v1:";
pub fn export_owner(key: &SecretKey) -> String {
    let seed = Zeroizing::new(key.to_bytes());
    format!(
        "{OWNER_PREFIX}{}",
        BASE64_URL_SAFE_NO_PAD.encode(seed.as_slice())
    )
}
pub fn import_owner(input: &str) -> Result<SecretKey> {
    let invalid = || Error::bad("invalid Owner key");
    let raw = input
        .trim()
        .strip_prefix(OWNER_PREFIX)
        .ok_or_else(invalid)?;
    let mut seed = Zeroizing::new([0u8; 32]);
    if BASE64_URL_SAFE_NO_PAD
        .decode_slice(raw, seed.as_mut_slice())
        .map_err(|_| invalid())?
        != 32
    {
        return Err(invalid());
    }
    Ok(SecretKey::from_bytes(&seed))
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

fn is_valid_prefixed_hash_id(id: &str, prefix: &str, suffix_len: usize) -> bool {
    let Some(rest) = id.strip_prefix(prefix) else {
        return false;
    };
    rest.len() == suffix_len && rest.bytes().all(|b| CROCKFORD.contains(&b))
}

pub fn is_valid_ticket_id(id: &str) -> bool {
    is_valid_prefixed_hash_id(id, "tkt_", 26)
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

pub fn generate_ticket_id() -> Result<String> {
    let mut raw = [0u8; 16];
    getrandom::fill(&mut raw).map_err(|_| Error::internal("entropy unavailable"))?;
    Ok(format!("tkt_{}", encode_base32_bits(&raw)))
}

pub fn generate_random_32() -> Result<Zeroizing<[u8; 32]>> {
    let mut buf = Zeroizing::new([0u8; 32]);
    getrandom::fill(&mut *buf).map_err(|_| Error::internal("entropy unavailable"))?;
    Ok(buf)
}

pub fn pairing_digest(raw: &[u8]) -> [u8; 32] {
    blake3::derive_key("mygo/pairing/v2", raw)
}
pub fn ticket_mac(ticket_secret: &[u8; 32], ticket_id: &str, transcript: &[u8; 32]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(ticket_secret);
    hasher.update(b"mygo/join-ticket/v1\0");
    hasher.update(ticket_id.as_bytes());
    hasher.update(&[0]);
    hasher.update(transcript);
    *hasher.finalize().as_bytes()
}

pub fn verify_ticket_mac(
    ticket_secret: &[u8; 32],
    ticket_id: &str,
    transcript: &[u8; 32],
    mac: &[u8; 32],
) -> bool {
    let expected = ticket_mac(ticket_secret, ticket_id, transcript);
    bool::from(expected.ct_eq(mac))
}
