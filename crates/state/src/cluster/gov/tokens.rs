use super::{GRANT_PREFIX, IDENTITY_PREFIX, MAX_WIRE_STR_BYTES, TICKET_PREFIX};
use crate::cluster::EndpointId;
use crate::{Error, Result, cluster::identity::validate_peer_fields};
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use mygo_trust::{
    crypto::{TaggedPubKey, derive_cluster_id, is_valid_node_id, is_valid_ticket_id},
    gov::Membership,
    identity::{NodeIdentityExport, PeerInfo},
};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct TicketWire {
    pub owner_pubkey: TaggedPubKey,
    pub issuer_node_id: String,
    pub issuer_name: String,
    pub ticket_id: String,
    pub ticket_secret: [u8; 32],
    pub ticket_expires_at: i64,
}

impl TicketWire {
    pub fn cluster_id(&self) -> Result<String> {
        Ok(derive_cluster_id(&self.owner_pubkey)?)
    }

    pub fn issuer_endpoint_id(&self) -> Result<EndpointId> {
        self.issuer_node_id
            .parse()
            .map_err(|_| Error::bad("invalid issuer iroh_endpoint_id in ticket"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OfflineGrantWire {
    pub issuer_peer: PeerInfo,
    pub membership: Membership,
    pub target: String,
    pub signature: iroh_base::Signature,
}

fn encoded_limit(prefix: &str) -> usize {
    if prefix == GRANT_PREFIX {
        // Base64url of the roster plus issuer, target and grant signature.
        (mygo_trust::gov::MAX_ROSTER_BYTES + 4096).div_ceil(3) * 4
    } else {
        MAX_WIRE_STR_BYTES
    }
}

fn encode_prefixed<T: Serialize>(prefix: &str, val: &T) -> Result<String> {
    let raw = postcard::to_allocvec(val)
        .map_err(|e| Error::internal(format!("failed to encode {prefix}: {e}")))?;
    let encoded = BASE64_URL_SAFE_NO_PAD.encode(raw);
    if encoded.len() > encoded_limit(prefix) {
        return Err(Error::bad("encoded cluster payload is too large"));
    }
    Ok(format!("{prefix}{encoded}"))
}

fn decode_prefixed<T: for<'de> Deserialize<'de>>(prefix: &str, input: &str) -> Result<T> {
    let body = input
        .trim()
        .strip_prefix(prefix)
        .ok_or_else(|| Error::bad(format!("expected token starting with {prefix}")))?;
    if body.len() > encoded_limit(prefix) {
        return Err(Error::bad("encoded cluster payload is too large"));
    }
    let raw = BASE64_URL_SAFE_NO_PAD
        .decode(body)
        .map_err(|_| Error::bad("invalid base64url cluster payload"))?;
    let (val, rest) = postcard::take_from_bytes(&raw)
        .map_err(|_| Error::bad("invalid binary cluster payload"))?;
    if !rest.is_empty() {
        return Err(Error::bad("trailing bytes in cluster payload"));
    }
    Ok(val)
}

pub fn encode_ticket(ticket: &TicketWire) -> Result<String> {
    encode_prefixed(TICKET_PREFIX, ticket)
}

pub fn decode_ticket(s: &str) -> Result<TicketWire> {
    let t: TicketWire = decode_prefixed(TICKET_PREFIX, s)?;
    let _ = derive_cluster_id(&t.owner_pubkey)?;
    if !is_valid_node_id(&t.issuer_node_id) || !is_valid_ticket_id(&t.ticket_id) {
        return Err(Error::bad("invalid ticket issuer or ticket_id"));
    }
    t.issuer_endpoint_id()?;
    Ok(t)
}

pub fn encode_offline_grant(grant: &OfflineGrantWire) -> Result<String> {
    encode_prefixed(GRANT_PREFIX, grant)
}

pub fn decode_offline_grant(s: &str) -> Result<OfflineGrantWire> {
    let g: OfflineGrantWire = decode_prefixed(GRANT_PREFIX, s)?;
    g.membership.owner_pubkey.key()?;
    validate_peer_fields(&g.issuer_peer)?;
    g.membership
        .owner_pubkey
        .key()?
        .verify(
            &g.membership
                .grant_digest(&g.issuer_peer.node_id, &g.target)?,
            &g.signature,
        )
        .map_err(|_| Error::forbidden("invalid grant signature"))?;
    if g.membership.member(&g.issuer_peer.node_id).is_none()
        || g.membership.member(&g.target).is_none()
    {
        return Err(Error::bad("invalid grant issuer"));
    }
    Ok(g)
}

pub fn encode_identity_export(id: &NodeIdentityExport) -> Result<String> {
    encode_prefixed(IDENTITY_PREFIX, id)
}

pub fn decode_identity_export(s: &str) -> Result<NodeIdentityExport> {
    let id: NodeIdentityExport = decode_prefixed(IDENTITY_PREFIX, s)?;
    id.validate()?;
    Ok(id)
}
