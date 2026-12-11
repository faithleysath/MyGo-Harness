pub use crate::native_ops::CapPrimitive;
mod acl;
pub use acl::{
    AclPreset, CapPrimitives, DataScopes, ExecScopes, LocalCapCeiling, NodeAcl, NodeSelector,
    NodeSelectorMode, effective_remote_capabilities,
};
mod tokens;
pub use tokens::{
    AdminRequestExport, BootstrapPeer, MAX_GRANT_BOOTSTRAP_PEERS, MAX_TICKET_ADDRS_PER_PEER,
    MAX_TICKET_BOOTSTRAP_PEERS, NodeIdentityExport, OfflineGrantWire, TicketWire,
    decode_admin_request, decode_identity_export, decode_offline_grant, decode_ticket,
    encode_admin_request, encode_identity_export, encode_offline_grant, encode_ticket,
};
mod verify;
pub use verify::{VerifiedEvents, insert_verified, verify_events};
mod queries;
pub(crate) use queries::active_peer;
mod replay;
pub use queries::{
    admission_proof, allocate_local_admin_seq, list_gov_admins, list_gov_nodes, load_gov_node,
    load_local_admin_vault, max_root_seq, read_gov_delta, self_effective_acl,
};

use serde::{Deserialize, Serialize};

use crate::{
    Error, Result,
    cluster::crypto::{MlDsaKeyPair, RootKeyPair, TaggedPubKey, TaggedSig, derive_gov_event_id},
};

pub const GOV_EVENT_DOMAIN: &[u8] = b"mygo/gov/event/v1";
pub const ENROLLMENT_AUTH_DOMAIN: &[u8] = b"mygo/gov/enrollment-auth/v1";
pub const TICKET_PREFIX: &str = "mygo-ticket-v1:";
pub const GRANT_PREFIX: &str = "mygo-grant-v1:";
pub const IDENTITY_PREFIX: &str = "mygo-identity-v1:";
pub const ADMIN_REQ_PREFIX: &str = "mygo-admin-req-v1:";

const MAX_SELECTOR_NODES: usize = 256;
const MAX_GOV_EVENTS_PER_PAGE: usize = 64;
const MAX_GOV_PAGE_BYTES: usize = 1_500_000;
const MAX_WIRE_STR_BYTES: usize = 512 * 1024;
const MAX_REASON_BYTES: usize = 256;
const MAX_LABEL_BYTES: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnrollmentAuthBody {
    pub cluster_id: String,
    pub ticket_id: String,
    pub issuer_admin_key_id: String,
    pub issuer_admin_seq: u64,
    pub base_root_epoch: u64,
    pub enroll_pubkey: TaggedPubKey,
    pub preset: AclPreset,
    pub acl: NodeAcl,
    pub node_expires_at: Option<i64>,
    pub ticket_expires_at: i64,
    pub hlc_ts: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SignerAuthority {
    Root {
        root_seq: u64,
    },
    Admin {
        admin_key_id: String,
        admin_seq: u64,
        base_root_epoch: u64,
    },
    EnrollmentTicket {
        auth_body_bytes: Vec<u8>,
        admin_sig: TaggedSig,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RootNodeOverride {
    SetAcl {
        preset: AclPreset,
        acl: NodeAcl,
        expires_at: Option<i64>,
    },
    Revoke {
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GovAction {
    ClusterGenesis {
        root_pubkey: TaggedPubKey,
        created_at: i64,
    },
    GrantAdmin {
        admin_key_id: String,
        admin_pubkey: TaggedPubKey,
        bound_node_id: String,
        label: String,
        expires_at: Option<i64>,
    },
    RevokeAdmin {
        admin_key_id: String,
        valid_through_seq: u64,
        reason: String,
    },
    RootOverrideNode {
        node_id: String,
        state: RootNodeOverride,
    },
    AdmitNode {
        node_id: String,
        node_pq_pubkey: TaggedPubKey,
        iroh_endpoint_id: String,
        preset: AclPreset,
        acl: NodeAcl,
        expires_at: Option<i64>,
        ticket_id: Option<String>,
    },
    UpdateNodeAcl {
        node_id: String,
        preset: AclPreset,
        acl: NodeAcl,
        expires_at: Option<i64>,
    },
    UpdateNodeTransport {
        node_id: String,
        iroh_endpoint_id: String,
    },
    RevokeNode {
        node_id: String,
        reason: String,
    },
    ExtApprove {
        ext_id: String,
        content_hash: String,
        permissions: Vec<String>,
    },
    ExtRevoke {
        ext_id: String,
        content_hash: Option<String>,
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovEventBody {
    pub cluster_id: String,
    pub signer: SignerAuthority,
    pub hlc_ts: String,
    pub action: GovAction,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedGovEvent {
    pub event_id: String,
    pub body_bytes: Vec<u8>,
    pub signature: TaggedSig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GovDelta {
    pub db_epoch: String,
    pub next_gov_rev: i64,
    pub has_more: bool,
    pub events: Vec<SignedGovEvent>,
}

#[derive(Clone, Debug, Serialize)]
pub struct GovAdminRecord {
    pub admin_key_id: String,
    pub bound_node_id: String,
    pub alg: u8,
    pub label: String,
    pub expires_at: Option<i64>,
    pub revoked: bool,
    pub valid_through_seq: Option<u64>,
    pub granted_root_seq: u64,
}

#[derive(Clone, Debug)]
pub struct GovNodeRecord {
    pub node_id: String,
    pub node_pq_pubkey: TaggedPubKey,
    pub iroh_endpoint_id: String,
    pub preset: AclPreset,
    pub acl: NodeAcl,
    pub expires_at: Option<i64>,
    pub revoked: bool,
    pub last_event_id: String,
}

impl GovNodeRecord {
    pub fn is_active_at(&self, now_ms: i64) -> bool {
        !self.revoked && self.expires_at.is_none_or(|exp| now_ms < exp)
    }

    pub fn is_active(&self) -> bool {
        self.is_active_at(crate::utc::now_ms())
    }
}

#[derive(Clone, Debug)]
pub struct LocalAdminVaultRecord {
    pub admin_key_id: String,
    pub cluster_id: String,
    pub public_key: TaggedPubKey,
    pub vault_envelope: Vec<u8>,
    pub next_admin_seq: u64,
    pub created_at: i64,
}

#[derive(Clone, Debug, Default)]
pub struct ReplayOutcome {
    pub self_revoked: bool,
    pub newly_revoked_peers: Vec<String>,
    pub newly_admitted_peers: Vec<String>,
    pub read_scopes_expanded: bool,
}

fn encode_postcard<T: Serialize>(label: &str, val: &T) -> Result<Vec<u8>> {
    postcard::to_allocvec(val)
        .map_err(|e| Error::internal(format!("failed to encode {label}: {e}")))
}

fn decode_postcard<T: for<'de> Deserialize<'de>>(label: &str, bytes: &[u8]) -> Result<T> {
    let (val, rest): (T, &[u8]) = postcard::take_from_bytes(bytes)
        .map_err(|e| Error::bad(format!("invalid {label}: {e}")))?;
    if !rest.is_empty() {
        return Err(Error::bad(format!("trailing bytes in {label}")));
    }
    Ok(val)
}

pub fn encode_gov_body(body: &GovEventBody) -> Result<Vec<u8>> {
    encode_postcard("governance body", body)
}

pub fn decode_gov_body(bytes: &[u8]) -> Result<GovEventBody> {
    decode_postcard("governance body", bytes)
}

pub fn encode_enrollment_auth_body(body: &EnrollmentAuthBody) -> Result<Vec<u8>> {
    encode_postcard("enrollment auth", body)
}

pub fn decode_enrollment_auth_body(bytes: &[u8]) -> Result<EnrollmentAuthBody> {
    decode_postcard("enrollment auth body", bytes)
}

fn sign_gov_event(
    cluster_id: String,
    signer: SignerAuthority,
    hlc_ts: String,
    action: GovAction,
    sign: impl FnOnce(&[u8]) -> Result<TaggedSig>,
) -> Result<SignedGovEvent> {
    let body_bytes = encode_gov_body(&GovEventBody {
        cluster_id,
        signer,
        hlc_ts,
        action,
    })?;
    let signature = sign(&body_bytes)?;
    let event_id = derive_gov_event_id(&body_bytes);
    Ok(SignedGovEvent {
        event_id,
        body_bytes,
        signature,
    })
}

pub fn sign_gov_event_root(
    root: &RootKeyPair,
    cluster_id: String,
    root_seq: u64,
    hlc_ts: String,
    action: GovAction,
) -> Result<SignedGovEvent> {
    sign_gov_event(
        cluster_id,
        SignerAuthority::Root { root_seq },
        hlc_ts,
        action,
        |b| root.sign(GOV_EVENT_DOMAIN, b),
    )
}

pub fn sign_gov_event_admin(
    admin: &MlDsaKeyPair,
    cluster_id: String,
    admin_key_id: String,
    admin_seq: u64,
    base_root_epoch: u64,
    hlc_ts: String,
    action: GovAction,
) -> Result<SignedGovEvent> {
    sign_gov_event(
        cluster_id,
        SignerAuthority::Admin {
            admin_key_id,
            admin_seq,
            base_root_epoch,
        },
        hlc_ts,
        action,
        |b| admin.sign(GOV_EVENT_DOMAIN, b),
    )
}

pub fn sign_enrollment_auth(
    admin: &MlDsaKeyPair,
    body: &EnrollmentAuthBody,
) -> Result<(Vec<u8>, TaggedSig)> {
    let bytes = encode_enrollment_auth_body(body)?;
    let sig = admin.sign(ENROLLMENT_AUTH_DOMAIN, &bytes)?;
    Ok((bytes, sig))
}

pub fn sign_gov_event_ticket(
    enroll_kp: &MlDsaKeyPair,
    auth_body_bytes: Vec<u8>,
    admin_sig: TaggedSig,
    cluster_id: String,
    hlc_ts: String,
    action: GovAction,
) -> Result<SignedGovEvent> {
    sign_gov_event(
        cluster_id,
        SignerAuthority::EnrollmentTicket {
            auth_body_bytes,
            admin_sig,
        },
        hlc_ts,
        action,
        |b| enroll_kp.sign(GOV_EVENT_DOMAIN, b),
    )
}
