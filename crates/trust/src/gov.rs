use crate::{
    Error, Result,
    acl::{AclPreset, NodeAcl},
    crypto::{MlDsaKeyPair, RootKeyPair, TaggedPubKey, TaggedSig, derive_gov_event_id},
};
use serde::{Deserialize, Serialize};

mod verify;
pub use verify::{ParsedEvent, verify_signatures};

const GOV_EVENT_DOMAIN: &[u8] = b"mygo/gov/event/v1";
const ENROLLMENT_AUTH_DOMAIN: &[u8] = b"mygo/gov/enrollment-auth/v1";
const MAX_REASON_BYTES: usize = 256;
pub(crate) const MAX_LABEL_BYTES: usize = 128;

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

fn encode_gov_body(body: &GovEventBody) -> Result<Vec<u8>> {
    encode_postcard("governance body", body)
}

pub fn decode_gov_body(bytes: &[u8]) -> Result<GovEventBody> {
    decode_postcard("governance body", bytes)
}

fn encode_enrollment_auth_body(body: &EnrollmentAuthBody) -> Result<Vec<u8>> {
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
