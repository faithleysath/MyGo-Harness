use crate::{
    Error, Result,
    acl::{NodeSelector, NodeSelectorMode},
    crypto,
    delegation::DelegationContext,
};
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use serde_json::Value;

const DOMAIN: &[u8] = b"mygo/canonical-origin/v1";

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

pub fn sign_envelope(
    key: &crypto::MlDsaKeyPair,
    cluster: &str,
    digest: blake3::Hash,
) -> Result<String> {
    let sig = key.sign(DOMAIN, digest.as_bytes())?;
    Ok(format!(
        "{cluster}.{}",
        BASE64_URL_SAFE_NO_PAD.encode(sig.bytes)
    ))
}

pub fn verify_envelope(
    key: &crypto::TaggedPubKey,
    cluster: &str,
    envelope: &str,
    digest: blake3::Hash,
) -> Result<()> {
    let (bound, sig) = envelope
        .split_once('.')
        .ok_or_else(|| Error::forbidden("missing origin signature"))?;
    if bound != cluster || sig.len() != crypto::ML_DSA_65_SIG_LEN * 4 / 3 {
        return Err(Error::forbidden(
            "invalid origin signature or cluster binding",
        ));
    }
    let bytes = BASE64_URL_SAFE_NO_PAD
        .decode(sig)
        .map_err(|_| Error::forbidden("invalid origin signature"))?;
    crypto::verify_tagged(
        key,
        DOMAIN,
        digest.as_bytes(),
        &crypto::TaggedSig {
            alg: crypto::ALG_ML_DSA_65,
            bytes,
        },
    )
    .map_err(|_| Error::forbidden("invalid origin signature"))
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
