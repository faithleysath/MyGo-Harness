pub use acl::{
    AclPreset, CapPrimitives, DataScopes, ExecScopes, LocalCapCeiling, NodeAcl, NodeSelector,
    NodeSelectorMode, effective_remote_capabilities,
};
pub(crate) use mygo_tools::CapPrimitive;
use mygo_trust::acl;
pub use mygo_trust::gov::{
    EnrollmentAuthBody, GovAction, GovEventBody, RootNodeOverride, SignedGovEvent, SignerAuthority,
    decode_enrollment_auth_body, decode_gov_body, sign_enrollment_auth, sign_gov_event_admin,
    sign_gov_event_root, sign_gov_event_ticket,
};
mod root;
pub(crate) use root::{RootChange, RootPlan};
mod admin;
pub(crate) use admin::AdminEvent;
mod tokens;
pub use tokens::{
    AdminRequestExport, BootstrapPeer, MAX_GRANT_BOOTSTRAP_PEERS, MAX_TICKET_ADDRS_PER_PEER,
    MAX_TICKET_BOOTSTRAP_PEERS, NodeIdentityExport, OfflineGrantWire, TicketWire,
    decode_admin_request, decode_identity_export, decode_offline_grant, decode_ticket,
    encode_admin_request, encode_identity_export, encode_offline_grant, encode_ticket,
};
mod admission;
mod replication;
pub(crate) use admission::TicketAdmission;
mod verify;
pub(super) use verify::insert_verified;
pub(crate) use verify::{Verification, VerifiedEvents};
mod queries;
pub(crate) use queries::active_peer;
mod replay;
pub(crate) use queries::{
    admission_proof, allocate_local_admin_seq, list_gov_admins, list_gov_nodes, load_gov_node,
    max_root_seq, read_gov_delta, self_effective_acl,
};

use serde::{Deserialize, Serialize};

use super::crypto::TaggedPubKey;

pub const TICKET_PREFIX: &str = "mygo-ticket-v1:";
pub const GRANT_PREFIX: &str = "mygo-grant-v1:";
pub const IDENTITY_PREFIX: &str = "mygo-identity-v1:";
pub const ADMIN_REQ_PREFIX: &str = "mygo-admin-req-v1:";

const MAX_GOV_EVENTS_PER_PAGE: usize = 64;
const MAX_GOV_PAGE_BYTES: usize = 1_500_000;
const MAX_WIRE_STR_BYTES: usize = 512 * 1024;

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

pub(crate) struct LocalAdminVaultRecord {
    pub admin_key_id: String,
    pub cluster_id: String,
    pub public_key: TaggedPubKey,
    pub vault_envelope: Vec<u8>,
    pub created_at: i64,
}

#[derive(Clone, Debug, Default)]
pub struct ReplayOutcome {
    pub self_revoked: bool,
    pub newly_revoked_peers: Vec<String>,
    pub newly_admitted_peers: Vec<String>,
    pub read_scopes_expanded: bool,
}
