use crate::{
    Error, Result,
    acl::{NodeSelector, NodeSelectorMode},
    crypto,
    delegation::DelegationContext,
};
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use iroh_base::{EndpointId, SecretKey, Signature};
use serde_json::Value;

const DOMAIN: &[u8] = b"mygo/canonical-origin/ed25519/v2";

pub fn transcript(cluster: &str, table: &str, fields: &str) -> blake3::Hasher {
    let mut hash = blake3::Hasher::new_derive_key("mygo/record-fields/v1");
    for field in [cluster, table, fields] {
        hash.update(&(field.len() as u64).to_le_bytes());
        hash.update(field.as_bytes());
    }
    hash
}

pub enum Field<'a> {
    Null,
    Integer(i64),
    Text(&'a [u8]),
}

pub fn add_field(hash: &mut blake3::Hasher, value: Field<'_>) {
    match value {
        Field::Null => {
            hash.update(&[0]);
        }
        Field::Integer(n) => {
            hash.update(&[1]);
            hash.update(&n.to_le_bytes());
        }
        Field::Text(s) => {
            hash.update(&[2]);
            hash.update(&(s.len() as u64).to_le_bytes());
            hash.update(s);
        }
    }
}

fn origin_digest(digest: blake3::Hash) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(DOMAIN);
    hash.update(digest.as_bytes());
    *hash.finalize().as_bytes()
}

pub fn sign_envelope(key: &SecretKey, cluster: &str, digest: blake3::Hash) -> Result<String> {
    let sig = key.sign(&origin_digest(digest));
    Ok(format!(
        "{cluster}.{}.{}",
        crypto::ED25519,
        BASE64_URL_SAFE_NO_PAD.encode(sig.to_bytes())
    ))
}

pub fn verify_envelope(
    key: &EndpointId,
    cluster: &str,
    envelope: &str,
    digest: blake3::Hash,
) -> Result<()> {
    let (bound, sig) = envelope
        .split_once('.')
        .ok_or_else(|| Error::forbidden("missing origin signature"))?;
    let invalid = || Error::forbidden("invalid origin signature");
    let (alg, sig) = sig.split_once('.').ok_or_else(invalid)?;
    if bound != cluster || alg != crypto::ED25519.to_string() {
        return Err(invalid());
    }
    let mut bytes = [0u8; 64];
    if BASE64_URL_SAFE_NO_PAD
        .decode_slice(sig, &mut bytes)
        .map_err(|_| invalid())?
        != 64
    {
        return Err(invalid());
    }
    key.verify(&origin_digest(digest), &Signature::from_bytes(&bytes))
        .map_err(|_| invalid())
}

pub fn parse_delegation(
    metadata: &Value,
    author: &str,
) -> Result<(DelegationContext, NodeSelector)> {
    let ctx: DelegationContext = serde_json::from_value(metadata["context"].clone())
        .map_err(|_| Error::forbidden("invalid signed delegation"))?;
    let targets: NodeSelector = serde_json::from_value(metadata["targets"].clone())
        .map_err(|_| Error::forbidden("invalid signed execution targets"))?;
    targets.validate()?;
    if ctx.target_node_id != author
        || metadata["principal"]
            .as_str()
            .is_none_or(|s| s.is_empty() || s.len() > 1024)
        || (ctx.require_local_admin().is_err()
            && (targets.mode != NodeSelectorMode::Nodes || targets.nodes.as_slice() != [author]))
    {
        return Err(Error::forbidden(
            "delegation differs from its signing node or fixed target",
        ));
    }
    Ok((ctx, targets))
}
