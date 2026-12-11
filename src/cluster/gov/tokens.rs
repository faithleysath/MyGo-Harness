use super::acl::{AclPreset, NodeAcl};
use super::{
    ADMIN_REQ_PREFIX, GRANT_PREFIX, IDENTITY_PREFIX, MAX_LABEL_BYTES, MAX_WIRE_STR_BYTES,
    SignedGovEvent, TICKET_PREFIX,
};
use crate::{
    Error, Result,
    cluster::{
        crypto::{
            TaggedPubKey, derive_admin_key_id, derive_cluster_id, derive_node_id, is_valid_node_id,
            is_valid_ticket_id,
        },
        identity::{PeerInfo, sanitize_addrs, validate_node_domain, validate_peer_fields},
    },
};
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub const MAX_TICKET_BOOTSTRAP_PEERS: usize = 3;
pub const MAX_GRANT_BOOTSTRAP_PEERS: usize = 6;
pub const MAX_TICKET_ADDRS_PER_PEER: usize = 4;

/// Compact reachable cluster anchor embedded inside an invite ticket (~55-75 bytes raw).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BootstrapPeer {
    pub iroh_id: [u8; 32],
    pub domain: String,
    pub addrs: Vec<String>,
}

impl BootstrapPeer {
    pub fn endpoint_id(&self) -> Result<EndpointId> {
        EndpointId::from_bytes(&self.iroh_id)
            .map_err(|_| Error::bad("invalid bootstrap iroh_endpoint_id in ticket"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TicketWire {
    pub root_pubkey: TaggedPubKey,
    pub issuer_node_id: String,
    pub issuer_iroh_id: [u8; 32],
    pub issuer_name: String,
    pub issuer_domain: String,
    pub issuer_addrs: Vec<String>,
    pub bootstrap_peers: Vec<BootstrapPeer>,
    pub ticket_id: String,
    pub ticket_secret: [u8; 32],
    pub preset: AclPreset,
    pub acl: NodeAcl,
    pub node_expires_at: Option<i64>,
    pub ticket_expires_at: i64,
}

impl TicketWire {
    pub fn cluster_id(&self) -> Result<String> {
        derive_cluster_id(&self.root_pubkey)
    }

    pub fn issuer_endpoint_id(&self) -> Result<EndpointId> {
        EndpointId::from_bytes(&self.issuer_iroh_id)
            .map_err(|_| Error::bad("invalid issuer iroh_endpoint_id in ticket"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OfflineGrantWire {
    pub cluster_id: String,
    pub root_pubkey: TaggedPubKey,
    pub issuer_peer: PeerInfo,
    pub bootstrap_peers: Vec<PeerInfo>,
    pub gov_events: Vec<SignedGovEvent>,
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

fn encode_prefixed<T: Serialize>(prefix: &str, val: &T) -> Result<String> {
    let raw = postcard::to_allocvec(val)
        .map_err(|e| Error::internal(format!("failed to encode {prefix}: {e}")))?;
    let encoded = BASE64_URL_SAFE_NO_PAD.encode(raw);
    if encoded.len() > MAX_WIRE_STR_BYTES {
        return Err(Error::bad("encoded cluster payload is too large"));
    }
    Ok(format!("{prefix}{encoded}"))
}

fn decode_prefixed<T: for<'de> Deserialize<'de>>(prefix: &str, input: &str) -> Result<T> {
    let body = input
        .trim()
        .strip_prefix(prefix)
        .ok_or_else(|| Error::bad(format!("expected token starting with {prefix}")))?;
    if body.len() > MAX_WIRE_STR_BYTES {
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
    let mut t: TicketWire = decode_prefixed(TICKET_PREFIX, s)?;
    t.root_pubkey.validate_root()?;
    let _ = derive_cluster_id(&t.root_pubkey)?;
    if !is_valid_node_id(&t.issuer_node_id) || !is_valid_ticket_id(&t.ticket_id) {
        return Err(Error::bad("invalid ticket issuer or ticket_id"));
    }
    let issuer_ep = t.issuer_endpoint_id()?;
    t.issuer_domain = validate_node_domain(&t.issuer_domain)?;
    t.issuer_addrs = sanitize_addrs(&t.issuer_addrs);
    t.issuer_addrs.truncate(MAX_TICKET_ADDRS_PER_PEER);
    if t.bootstrap_peers.len() > MAX_TICKET_BOOTSTRAP_PEERS {
        return Err(Error::bad("too many bootstrap peers in ticket"));
    }
    let mut seen_ep = HashSet::new();
    seen_ep.insert(issuer_ep);
    for bp in &mut t.bootstrap_peers {
        let ep = bp.endpoint_id()?;
        if !seen_ep.insert(ep) {
            return Err(Error::bad("duplicate bootstrap peer in ticket"));
        }
        bp.domain = validate_node_domain(&bp.domain)?;
        bp.addrs = sanitize_addrs(&bp.addrs);
        bp.addrs.truncate(MAX_TICKET_ADDRS_PER_PEER);
    }
    t.acl.validate()?;
    Ok(t)
}

pub fn encode_offline_grant(grant: &OfflineGrantWire) -> Result<String> {
    encode_prefixed(GRANT_PREFIX, grant)
}

pub fn decode_offline_grant(s: &str) -> Result<OfflineGrantWire> {
    let g: OfflineGrantWire = decode_prefixed(GRANT_PREFIX, s)?;
    g.root_pubkey.validate_root()?;
    if derive_cluster_id(&g.root_pubkey)? != g.cluster_id {
        return Err(Error::bad("grant cluster_id does not match root_pubkey"));
    }
    validate_peer_fields(&g.issuer_peer)?;
    if g.bootstrap_peers.len() > MAX_GRANT_BOOTSTRAP_PEERS {
        return Err(Error::bad("too many bootstrap peers in grant"));
    }
    for bp in &g.bootstrap_peers {
        validate_peer_fields(bp)?;
    }
    if g.gov_events.is_empty() || g.gov_events.len() > 2048 {
        return Err(Error::bad("invalid governance event count in grant"));
    }
    Ok(g)
}

pub fn encode_identity_export(id: &NodeIdentityExport) -> Result<String> {
    encode_prefixed(IDENTITY_PREFIX, id)
}

pub fn decode_identity_export(s: &str) -> Result<NodeIdentityExport> {
    let id: NodeIdentityExport = decode_prefixed(IDENTITY_PREFIX, s)?;
    id.node_pq_pubkey.validate_ml_dsa()?;
    if derive_node_id(&id.node_pq_pubkey)? != id.node_id {
        return Err(Error::bad("identity node_id does not match node_pq_pubkey"));
    }
    id.iroh_endpoint_id
        .parse::<EndpointId>()
        .map_err(|_| Error::bad("invalid iroh_endpoint_id in node identity"))?;
    Ok(id)
}

pub fn encode_admin_request(req: &AdminRequestExport) -> Result<String> {
    encode_prefixed(ADMIN_REQ_PREFIX, req)
}

pub fn decode_admin_request(s: &str) -> Result<AdminRequestExport> {
    let req: AdminRequestExport = decode_prefixed(ADMIN_REQ_PREFIX, s)?;
    req.node_pq_pubkey.validate_ml_dsa()?;
    req.admin_pubkey.validate_ml_dsa()?;
    if derive_node_id(&req.node_pq_pubkey)? != req.node_id {
        return Err(Error::bad(
            "admin request node_id does not match node_pq_pubkey",
        ));
    }
    if derive_admin_key_id(&req.admin_pubkey)? != req.admin_key_id {
        return Err(Error::bad(
            "admin request admin_key_id does not match admin_pubkey",
        ));
    }
    req.iroh_endpoint_id
        .parse::<EndpointId>()
        .map_err(|_| Error::bad("invalid iroh_endpoint_id in admin request"))?;
    if req.label.len() > MAX_LABEL_BYTES || req.label.contains('\0') {
        return Err(Error::bad("invalid admin request label"));
    }
    Ok(req)
}
