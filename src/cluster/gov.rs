use std::collections::{BTreeMap, HashMap, HashSet};

use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use iroh::EndpointId;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::{
    Error, Result,
    cluster::{
        crypto::{
            MlDsaKeyPair, RootKeyPair, TaggedPubKey, TaggedSig, derive_admin_key_id,
            derive_cluster_id, derive_gov_event_id, derive_node_id, is_valid_admin_key_id,
            is_valid_cluster_id, is_valid_gov_event_id, is_valid_node_id, is_valid_ticket_id,
            verify_tagged,
        },
        identity::{PeerInfo, sanitize_addrs, validate_node_domain, validate_peer_fields},
        ledger::hlc_wall_ms,
    },
    store::DbTx,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AclPreset {
    Admin,
    Member,
    Worker,
    Observer,
    Custom,
}

impl AclPreset {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Member => "member",
            Self::Worker => "worker",
            Self::Observer => "observer",
            Self::Custom => "custom",
        }
    }

    pub fn from_str_name(s: &str) -> Self {
        match s {
            "admin" => Self::Admin,
            "member" => Self::Member,
            "worker" => Self::Worker,
            "observer" => Self::Observer,
            _ => Self::Custom,
        }
    }

    pub fn default_acl(self) -> NodeAcl {
        match self {
            Self::Admin | Self::Member => NodeAcl::full_member(),
            Self::Worker => NodeAcl::worker(),
            Self::Observer => NodeAcl::observer(),
            Self::Custom => NodeAcl::worker(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataScopes {
    pub catalog_read: bool,
    pub catalog_write: bool,
    pub secrets_read: bool,
    pub secrets_write: bool,
    pub sessions_read: bool,
    pub sessions_write: bool,
}

impl DataScopes {
    pub fn intersect(&self, other: &Self) -> Self {
        Self {
            catalog_read: self.catalog_read && other.catalog_read,
            catalog_write: self.catalog_write && other.catalog_write,
            secrets_read: self.secrets_read && other.secrets_read,
            secrets_write: self.secrets_write && other.secrets_write,
            sessions_read: self.sessions_read && other.sessions_read,
            sessions_write: self.sessions_write && other.sessions_write,
        }
    }
    pub fn full() -> Self {
        Self {
            catalog_read: true,
            catalog_write: true,
            secrets_read: true,
            secrets_write: true,
            sessions_read: true,
            sessions_write: true,
        }
    }

    pub fn none() -> Self {
        Self::default()
    }

    pub fn observer() -> Self {
        Self {
            catalog_read: true,
            catalog_write: false,
            secrets_read: false,
            secrets_write: false,
            sessions_read: true,
            sessions_write: false,
        }
    }

    pub fn read_mask(&self) -> i64 {
        let mut mask = 0i64;
        if self.catalog_read {
            mask |= 1 << 0;
        }
        if self.secrets_read {
            mask |= 1 << 1;
        }
        if self.sessions_read {
            mask |= 1 << 2;
        }
        mask
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecScopes {
    pub control: bool,
    pub run: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapPrimitive {
    Fs,
    Http,
    Proc,
    Mcp,
    MygoApi,
    Ext,
}

impl CapPrimitive {
    pub fn from_method(method: &str) -> Option<Self> {
        if method.starts_with("fs.") {
            Some(Self::Fs)
        } else if method == "http.request" {
            Some(Self::Http)
        } else if method == "proc.exec" {
            Some(Self::Proc)
        } else if method.starts_with("mcp.") {
            Some(Self::Mcp)
        } else if method == "mygo.request" {
            Some(Self::MygoApi)
        } else if method.starts_with("ext.") {
            Some(Self::Ext)
        } else {
            None
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fs => "fs",
            Self::Http => "http",
            Self::Proc => "proc",
            Self::Mcp => "mcp",
            Self::MygoApi => "mygo_api",
            Self::Ext => "ext",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapPrimitives {
    pub fs: bool,
    pub http: bool,
    pub proc: bool,
    pub mcp: bool,
    pub mygo_api: bool,
    pub ext: bool,
}

impl CapPrimitives {
    pub fn all() -> Self {
        Self {
            fs: true,
            http: true,
            proc: true,
            mcp: true,
            mygo_api: true,
            ext: true,
        }
    }

    pub fn worker_default() -> Self {
        Self {
            fs: true,
            http: true,
            proc: true,
            mcp: true,
            mygo_api: false,
            ext: true,
        }
    }

    pub fn none() -> Self {
        Self::default()
    }

    pub fn allows(&self, prim: CapPrimitive) -> bool {
        match prim {
            CapPrimitive::Fs => self.fs,
            CapPrimitive::Http => self.http,
            CapPrimitive::Proc => self.proc,
            CapPrimitive::Mcp => self.mcp,
            CapPrimitive::MygoApi => self.mygo_api,
            CapPrimitive::Ext => self.ext,
        }
    }

    pub fn intersect(&self, other: &Self) -> Self {
        Self {
            fs: self.fs && other.fs,
            http: self.http && other.http,
            proc: self.proc && other.proc,
            mcp: self.mcp && other.mcp,
            mygo_api: self.mygo_api && other.mygo_api,
            ext: self.ext && other.ext,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeSelectorMode {
    None,
    Any,
    Nodes,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeSelector {
    pub mode: NodeSelectorMode,
    #[serde(default)]
    pub nodes: Vec<String>,
}

impl NodeSelector {
    pub fn none() -> Self {
        Self {
            mode: NodeSelectorMode::None,
            nodes: Vec::new(),
        }
    }

    pub fn any() -> Self {
        Self {
            mode: NodeSelectorMode::Any,
            nodes: Vec::new(),
        }
    }

    pub(crate) fn intersect(&self, other: &Self) -> Self {
        match (self.mode, other.mode) {
            (NodeSelectorMode::None, _) | (_, NodeSelectorMode::None) => Self::none(),
            (NodeSelectorMode::Any, _) => other.clone(),
            (_, NodeSelectorMode::Any) => self.clone(),
            (NodeSelectorMode::Nodes, NodeSelectorMode::Nodes) => Self {
                mode: NodeSelectorMode::Nodes,
                nodes: self
                    .nodes
                    .iter()
                    .filter(|n| other.matches(n))
                    .cloned()
                    .collect(),
            },
        }
    }
    pub fn matches(&self, node_id: &str) -> bool {
        match self.mode {
            NodeSelectorMode::None => false,
            NodeSelectorMode::Any => true,
            NodeSelectorMode::Nodes => self.nodes.iter().any(|n| n == node_id),
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self.mode {
            NodeSelectorMode::None | NodeSelectorMode::Any => {
                if !self.nodes.is_empty() {
                    return Err(Error::bad(
                        "node selector 'nodes' list is only valid when mode is 'nodes'",
                    ));
                }
            }
            NodeSelectorMode::Nodes => {
                if self.nodes.len() > MAX_SELECTOR_NODES {
                    return Err(Error::bad("node selector exceeds maximum entries"));
                }
                for id in &self.nodes {
                    if !is_valid_node_id(id) {
                        return Err(Error::bad(format!("invalid node_id in ACL selector: {id}")));
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapScopes {
    pub invoke_targets: NodeSelector,
    pub invoke_primitives: CapPrimitives,
    pub provide_callers: NodeSelector,
    pub provide_primitives: CapPrimitives,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeAcl {
    pub data: DataScopes,
    pub exec: ExecScopes,
    pub cap: CapScopes,
    pub allow_relay: bool,
}

impl NodeAcl {
    pub fn full_member() -> Self {
        Self {
            data: DataScopes::full(),
            exec: ExecScopes {
                control: true,
                run: true,
            },
            cap: CapScopes {
                invoke_targets: NodeSelector::any(),
                invoke_primitives: CapPrimitives::all(),
                provide_callers: NodeSelector::any(),
                provide_primitives: CapPrimitives::all(),
            },
            allow_relay: true,
        }
    }

    pub fn worker() -> Self {
        Self {
            data: DataScopes::none(),
            exec: ExecScopes {
                control: false,
                run: false,
            },
            cap: CapScopes {
                invoke_targets: NodeSelector::none(),
                invoke_primitives: CapPrimitives::none(),
                provide_callers: NodeSelector::any(),
                provide_primitives: CapPrimitives::worker_default(),
            },
            allow_relay: false,
        }
    }

    pub fn observer() -> Self {
        Self {
            data: DataScopes::observer(),
            exec: ExecScopes {
                control: false,
                run: false,
            },
            cap: CapScopes {
                invoke_targets: NodeSelector::none(),
                invoke_primitives: CapPrimitives::none(),
                provide_callers: NodeSelector::none(),
                provide_primitives: CapPrimitives::none(),
            },
            allow_relay: false,
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.cap.invoke_targets.validate()?;
        self.cap.provide_callers.validate()?;
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct LocalCapCeiling {
    pub worker_mode: bool,
    pub allowed_provide: CapPrimitives,
}

impl Default for LocalCapCeiling {
    fn default() -> Self {
        Self {
            worker_mode: false,
            allowed_provide: CapPrimitives::all(),
        }
    }
}

impl LocalCapCeiling {
    pub fn apply_to_self_acl(&self, acl: &NodeAcl) -> NodeAcl {
        let mut out = acl.clone();
        out.cap.provide_primitives = out.cap.provide_primitives.intersect(&self.allowed_provide);
        if self.worker_mode {
            out.data = DataScopes::none();
            out.exec = ExecScopes {
                control: false,
                run: false,
            };
            out.cap.invoke_targets = NodeSelector::none();
            out.cap.invoke_primitives = CapPrimitives::none();
            out.cap.provide_primitives.mygo_api = false;
            out.allow_relay = false;
        }
        out
    }

    pub fn parse_deny_list(spec: &str) -> Result<CapPrimitives> {
        let mut allowed = CapPrimitives::all();
        for raw in spec.split(',') {
            let item = raw.trim().to_ascii_lowercase();
            if item.is_empty() {
                continue;
            }
            match item.as_str() {
                "fs" => allowed.fs = false,
                "http" => allowed.http = false,
                "proc" => allowed.proc = false,
                "mcp" => allowed.mcp = false,
                "mygo_api" | "mygo" => allowed.mygo_api = false,
                "ext" | "extensions" => allowed.ext = false,
                other => {
                    return Err(Error::bad(format!(
                        "unknown capability in --cap-deny: {other} (expected fs,http,proc,mcp,mygo_api,ext)"
                    )));
                }
            }
        }
        Ok(allowed)
    }
}

pub fn effective_remote_capabilities(
    caller_acl: &NodeAcl,
    target_acl: &NodeAcl,
    caller_node_id: &str,
    target_node_id: &str,
    target_ceiling: &LocalCapCeiling,
) -> CapPrimitives {
    let eff_target = target_ceiling.apply_to_self_acl(target_acl);
    if !caller_acl.cap.invoke_targets.matches(target_node_id)
        || !eff_target.cap.provide_callers.matches(caller_node_id)
    {
        return CapPrimitives::none();
    }
    caller_acl
        .cap
        .invoke_primitives
        .intersect(&eff_target.cap.provide_primitives)
}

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

fn valid_reason(reason: &str) -> bool {
    reason.len() <= MAX_REASON_BYTES && !reason.contains('\0')
}

fn valid_ext_id_str(ext_id: &str) -> bool {
    !ext_id.is_empty()
        && ext_id.len() <= 64
        && ext_id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

fn valid_hex_64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn validate_action(action: &GovAction) -> Result<()> {
    match action {
        GovAction::ClusterGenesis { root_pubkey, .. } => root_pubkey.validate_root()?,
        GovAction::GrantAdmin {
            admin_key_id,
            admin_pubkey,
            bound_node_id,
            label,
            ..
        } => {
            admin_pubkey.validate_ml_dsa()?;
            if derive_admin_key_id(admin_pubkey)? != *admin_key_id {
                return Err(Error::bad("GrantAdmin admin_key_id mismatch"));
            }
            if !is_valid_node_id(bound_node_id) {
                return Err(Error::bad("GrantAdmin invalid bound_node_id"));
            }
            if label.len() > MAX_LABEL_BYTES || label.contains('\0') {
                return Err(Error::bad("GrantAdmin invalid label"));
            }
        }
        GovAction::RevokeAdmin {
            admin_key_id,
            reason,
            ..
        } => {
            if !is_valid_admin_key_id(admin_key_id) {
                return Err(Error::bad("RevokeAdmin invalid admin_key_id"));
            }
            if !valid_reason(reason) {
                return Err(Error::bad("RevokeAdmin invalid reason"));
            }
        }
        GovAction::RootOverrideNode { node_id, state } => {
            if !is_valid_node_id(node_id) {
                return Err(Error::bad("RootOverrideNode invalid node_id"));
            }
            match state {
                RootNodeOverride::SetAcl { acl, .. } => acl.validate()?,
                RootNodeOverride::Revoke { reason } if !valid_reason(reason) => {
                    return Err(Error::bad("RootOverrideNode invalid reason"));
                }
                RootNodeOverride::Revoke { .. } => {}
            }
        }
        GovAction::AdmitNode {
            node_id,
            node_pq_pubkey,
            iroh_endpoint_id,
            acl,
            ticket_id,
            ..
        } => {
            node_pq_pubkey.validate_ml_dsa()?;
            if derive_node_id(node_pq_pubkey)? != *node_id {
                return Err(Error::bad("AdmitNode node_id mismatch"));
            }
            iroh_endpoint_id
                .parse::<EndpointId>()
                .map_err(|_| Error::bad("AdmitNode invalid iroh_endpoint_id"))?;
            acl.validate()?;
            if ticket_id
                .as_deref()
                .is_some_and(|tid| !is_valid_ticket_id(tid))
            {
                return Err(Error::bad("AdmitNode invalid ticket_id"));
            }
        }
        GovAction::UpdateNodeAcl { node_id, acl, .. } => {
            if !is_valid_node_id(node_id) {
                return Err(Error::bad("UpdateNodeAcl invalid node_id"));
            }
            acl.validate()?;
        }
        GovAction::UpdateNodeTransport {
            node_id,
            iroh_endpoint_id,
        } => {
            if !is_valid_node_id(node_id) {
                return Err(Error::bad("UpdateNodeTransport invalid node_id"));
            }
            iroh_endpoint_id
                .parse::<EndpointId>()
                .map_err(|_| Error::bad("UpdateNodeTransport invalid iroh_endpoint_id"))?;
        }
        GovAction::RevokeNode { node_id, reason } => {
            if !is_valid_node_id(node_id) {
                return Err(Error::bad("RevokeNode invalid node_id"));
            }
            if !valid_reason(reason) {
                return Err(Error::bad("RevokeNode invalid reason"));
            }
        }
        GovAction::ExtApprove {
            ext_id,
            content_hash,
            permissions,
        } => {
            if !valid_ext_id_str(ext_id) {
                return Err(Error::bad("ExtApprove invalid ext_id"));
            }
            if !valid_hex_64(content_hash) {
                return Err(Error::bad("ExtApprove invalid content_hash"));
            }
            if permissions.len() > 64
                || permissions
                    .iter()
                    .any(|p| p.is_empty() || p.len() > 64 || p.contains('\0'))
            {
                return Err(Error::bad("ExtApprove invalid permissions"));
            }
        }
        GovAction::ExtRevoke {
            ext_id,
            content_hash,
            reason,
        } => {
            if !valid_ext_id_str(ext_id) {
                return Err(Error::bad("ExtRevoke invalid ext_id"));
            }
            if content_hash.as_deref().is_some_and(|h| !valid_hex_64(h)) {
                return Err(Error::bad("ExtRevoke invalid content_hash"));
            }
            if !valid_reason(reason) {
                return Err(Error::bad("ExtRevoke invalid reason"));
            }
        }
    }
    Ok(())
}

fn signer_meta(body: &GovEventBody) -> Result<(&'static str, String, i64)> {
    match &body.signer {
        SignerAuthority::Root { root_seq } => {
            if *root_seq == 0 {
                return Err(Error::bad("root_seq must be >= 1"));
            }
            Ok(("root", "root".to_owned(), *root_seq as i64))
        }
        SignerAuthority::Admin {
            admin_key_id,
            admin_seq,
            ..
        } => {
            if !is_valid_admin_key_id(admin_key_id) || *admin_seq == 0 {
                return Err(Error::bad("invalid admin signer metadata"));
            }
            Ok(("admin", admin_key_id.clone(), *admin_seq as i64))
        }
        SignerAuthority::EnrollmentTicket {
            auth_body_bytes, ..
        } => {
            let auth = decode_enrollment_auth_body(auth_body_bytes)?;
            if !is_valid_admin_key_id(&auth.issuer_admin_key_id)
                || auth.issuer_admin_seq == 0
                || !is_valid_ticket_id(&auth.ticket_id)
            {
                return Err(Error::bad("invalid enrollment ticket metadata"));
            }
            Ok((
                "ticket",
                auth.issuer_admin_key_id,
                auth.issuer_admin_seq as i64,
            ))
        }
    }
}

pub fn next_gov_rev(conn: &Connection) -> Result<i64> {
    conn.query_row(
        "UPDATE local_node SET gov_rev = gov_rev + 1 WHERE id = 1 RETURNING gov_rev",
        [],
        |r| r.get(0),
    )
    .map_err(Into::into)
}

pub fn max_root_seq(conn: &Connection, cluster_id: &str) -> Result<u64> {
    let seq: i64 = conn.query_row(
        "SELECT coalesce(max(signer_seq), 0) FROM gov_events WHERE cluster_id=?1 AND signer_kind='root' AND signer_id='root'",
        [cluster_id],
        |r| r.get(0),
    )?;
    Ok(seq.max(0) as u64)
}

pub fn load_local_admin_vault(
    conn: &Connection,
    cluster_id: &str,
) -> Result<Option<LocalAdminVaultRecord>> {
    conn.prepare_cached(
        "SELECT admin_key_id, cluster_id, alg, public_key, vault_envelope, next_admin_seq, created_at
         FROM local_admin_vault WHERE cluster_id=?1 LIMIT 1",
    )?
    .query_row([cluster_id], |r| {
        let alg: i64 = r.get(2)?;
        let pk_bytes: Vec<u8> = r.get(3)?;
        let next_seq: i64 = r.get(5)?;
        Ok(LocalAdminVaultRecord {
            admin_key_id: r.get(0)?,
            cluster_id: r.get(1)?,
            public_key: TaggedPubKey {
                alg: alg as u8,
                bytes: pk_bytes,
            },
            vault_envelope: r.get(4)?,
            next_admin_seq: next_seq.max(1) as u64,
            created_at: r.get(6)?,
        })
    })
    .optional()
    .map_err(Into::into)
}

pub fn allocate_local_admin_seq(conn: &Connection, admin_key_id: &str) -> Result<u64> {
    let seq: i64 = conn.query_row(
        "UPDATE local_admin_vault SET next_admin_seq = next_admin_seq + 1
         WHERE admin_key_id=?1 RETURNING next_admin_seq - 1",
        [admin_key_id],
        |r| r.get(0),
    )?;
    Ok(seq.max(1) as u64)
}

fn load_cluster_root_binding(
    conn: &Connection,
) -> Result<(String, Option<TaggedPubKey>, String, i64)> {
    conn.query_row(
        "SELECT cluster_id, root_pubkey_alg, root_pubkey, node_id, effective_read_mask
         FROM local_node WHERE id=1",
        [],
        |r| {
            let cid: String = r.get(0)?;
            let alg: i64 = r.get(1)?;
            let pk_bytes: Vec<u8> = r.get(2)?;
            let self_id: String = r.get(3)?;
            let read_mask: i64 = r.get(4)?;
            let pk = if cid.is_empty() {
                None
            } else {
                Some(TaggedPubKey {
                    alg: alg as u8,
                    bytes: pk_bytes,
                })
            };
            Ok((cid, pk, self_id, read_mask))
        },
    )
    .map_err(Into::into)
}

struct ParsedEvent {
    event: SignedGovEvent,
    body: GovEventBody,
    signer: (&'static str, String, i64),
}

// The writer accepts only batches constructed by the verifier.
pub struct VerifiedEvents {
    cluster_id: String,
    known: Vec<String>,
    rows: Vec<ParsedEvent>,
}

pub async fn verify_events(
    db: &crate::store::Db,
    cluster_id: &str,
    root: &TaggedPubKey,
    events: Vec<SignedGovEvent>,
) -> Result<VerifiedEvents> {
    let cid = cluster_id.to_owned();
    if !is_valid_cluster_id(&cid) || derive_cluster_id(root)? != cid {
        return Err(Error::bad("cluster_id does not match root_pubkey"));
    }
    if events.is_empty() {
        return Ok(VerifiedEvents {
            cluster_id: cid,
            known: Vec::new(),
            rows: Vec::new(),
        });
    }
    let root = root.clone();
    let (cid, parsed) = super::crypto::run_crypto(move || -> Result<_> {
        let mut parsed = Vec::with_capacity(events.len());
        for event in events {
            if !is_valid_gov_event_id(&event.event_id)
                || derive_gov_event_id(&event.body_bytes) != event.event_id
            {
                return Err(Error::bad("governance event_id hash mismatch"));
            }
            let body = decode_gov_body(&event.body_bytes)?;
            if body.cluster_id != cid {
                return Err(Error::bad("governance event cluster_id mismatch"));
            }
            validate_action(&body.action)?;
            hlc_wall_ms(&body.hlc_ts)?;
            let signer = signer_meta(&body)?;
            parsed.push(ParsedEvent {
                event,
                body,
                signer,
            });
        }
        Ok((cid, parsed))
    })
    .await?;

    let (mut batch, mut admin_keys) = db
        .call(move |s| {
            let mut batch = VerifiedEvents {
                cluster_id: cid,
                known: Vec::new(),
                rows: Vec::new(),
            };
            let mut keys = HashMap::new();
            let mut existing = s
                .conn
                .prepare_cached("SELECT 1 FROM gov_events WHERE event_id=? AND cluster_id=?")?;
            let mut admin = s.conn.prepare_cached(
                "SELECT alg,public_key FROM gov_admins WHERE admin_key_id=?
             AND (SELECT cluster_id FROM local_node WHERE id=1)=?",
            )?;
            for row in parsed {
                if existing.exists((&row.event.event_id, &batch.cluster_id))? {
                    batch.known.push(row.event.event_id);
                    continue;
                }
                let (kind, id, _) = &row.signer;
                if *kind != "root" && !keys.contains_key(id) {
                    let key = admin
                        .query_row((id, &batch.cluster_id), |r| {
                            Ok(TaggedPubKey {
                                alg: r.get(0)?,
                                bytes: r.get(1)?,
                            })
                        })
                        .optional()?;
                    if let Some(key) = key {
                        keys.insert(id.clone(), key);
                    }
                }
                batch.rows.push(row);
            }
            Ok((batch, keys))
        })
        .await?;
    if batch.rows.is_empty() {
        return Ok(batch);
    }
    super::crypto::run_crypto(move || {
        // Store Root grants before their dependents so paginated forwarding preserves that order.
        batch.rows.sort_by_key(|row| row.signer.0 != "root");
        for row in &batch.rows {
            let ev = &row.event;
            let body = &row.body;
            match &body.signer {
                SignerAuthority::Root { .. } => {
                    verify_tagged(&root, GOV_EVENT_DOMAIN, &ev.body_bytes, &ev.signature)?;
                    match &body.action {
                        GovAction::ClusterGenesis { root_pubkey, .. } if root_pubkey != &root => {
                            return Err(Error::bad("ClusterGenesis root_pubkey mismatch"));
                        }
                        GovAction::GrantAdmin {
                            admin_key_id,
                            admin_pubkey,
                            ..
                        } => {
                            admin_keys.insert(admin_key_id.clone(), admin_pubkey.clone());
                        }
                        _ => {}
                    }
                }
                signer => {
                    let admin = admin_keys
                        .get(&row.signer.1)
                        .ok_or_else(|| Error::bad("unknown governance admin"))?;
                    if let SignerAuthority::EnrollmentTicket {
                        auth_body_bytes,
                        admin_sig,
                    } = signer
                    {
                        let auth = decode_enrollment_auth_body(auth_body_bytes)?;
                        if auth.cluster_id != batch.cluster_id {
                            return Err(Error::bad("enrollment auth cluster_id mismatch"));
                        }
                        auth.enroll_pubkey.validate_ml_dsa()?;
                        auth.acl.validate()?;
                        verify_tagged(admin, ENROLLMENT_AUTH_DOMAIN, auth_body_bytes, admin_sig)?;
                        verify_tagged(
                            &auth.enroll_pubkey,
                            GOV_EVENT_DOMAIN,
                            &ev.body_bytes,
                            &ev.signature,
                        )?;
                    } else {
                        verify_tagged(admin, GOV_EVENT_DOMAIN, &ev.body_bytes, &ev.signature)?;
                    }
                }
            }
        }
        Ok(batch)
    })
    .await
}

pub fn insert_verified(tx: &mut DbTx<'_>, batch: VerifiedEvents) -> Result<(usize, ReplayOutcome)> {
    if !tx
        .prepare_cached("SELECT 1 FROM local_node WHERE id=1 AND cluster_id=?")?
        .exists([&batch.cluster_id])?
    {
        return Err(Error::conflict("membership changed during verification"));
    }
    let mut existing = tx
        .conn
        .prepare_cached("SELECT 1 FROM gov_events WHERE event_id=? AND cluster_id=?")?;
    for id in batch.known {
        if !existing.exists((&id, &batch.cluster_id))? {
            return Err(Error::conflict(
                "governance history changed during verification",
            ));
        }
    }
    let mut inserted = 0;
    for ParsedEvent {
        event: ev,
        body,
        signer: (kind, signer_id, signer_seq),
    } in batch.rows
    {
        if existing.exists((&ev.event_id, &batch.cluster_id))? {
            continue;
        }
        tx.observe_hlc(&body.hlc_ts)?;
        let rev = next_gov_rev(tx.conn)?;
        let changed = tx.conn.execute(
            "INSERT INTO gov_events(
                event_id, cluster_id, signer_kind, signer_id, signer_seq,
                hlc_ts, body_bytes, sig_alg, sig_bytes, sync_rev
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
             ON CONFLICT(event_id) DO NOTHING",
            params![
                ev.event_id,
                body.cluster_id,
                kind,
                signer_id,
                signer_seq,
                body.hlc_ts,
                ev.body_bytes,
                ev.signature.alg as i64,
                ev.signature.bytes,
                rev,
            ],
        )?;
        inserted += changed;
    }

    if inserted == 0 {
        return Ok((0, ReplayOutcome::default()));
    }
    let outcome = replay_governance(tx)?;
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok((inserted, outcome))
}

#[derive(Clone)]
struct ProjectedAdmin {
    admin_key_id: String,
    bound_node_id: String,
    public_key: TaggedPubKey,
    label: String,
    expires_at: Option<i64>,
    revoked: bool,
    valid_through_seq: Option<u64>,
    granted_root_seq: u64,
    revoked_root_seq: Option<u64>,
}

#[derive(Clone)]
struct ProjectedNode {
    node_id: String,
    node_pq_pubkey: TaggedPubKey,
    iroh_endpoint_id: String,
    preset: AclPreset,
    acl: NodeAcl,
    expires_at: Option<i64>,
    revoked: bool,
    root_epoch: u64,
    last_hlc_ts: String,
    last_event_id: String,
    last_is_revoke: bool,
    admit_event_id: String,
    acl_event_id: String,
    transport_event_id: String,
}

impl ProjectedNode {
    #[allow(
        clippy::too_many_arguments,
        reason = "internal constructor initializing all fields of an admitted governance node record"
    )]
    fn admitted(
        node_id: String,
        node_pq_pubkey: TaggedPubKey,
        iroh_endpoint_id: String,
        preset: AclPreset,
        acl: NodeAcl,
        expires_at: Option<i64>,
        root_epoch: u64,
        hlc_ts: String,
        event_id: String,
    ) -> Self {
        Self {
            node_id,
            node_pq_pubkey,
            iroh_endpoint_id,
            preset,
            acl,
            expires_at,
            revoked: false,
            root_epoch,
            last_hlc_ts: hlc_ts,
            admit_event_id: event_id.clone(),
            acl_event_id: event_id.clone(),
            transport_event_id: event_id.clone(),
            last_event_id: event_id,
            last_is_revoke: false,
        }
    }

    fn admin_can_update(
        &self,
        base_root_epoch: u64,
        hlc_ts: &str,
        is_revoke: bool,
        event_id: &str,
    ) -> bool {
        base_root_epoch >= self.root_epoch
            && lww_gov_event_wins(
                &self.last_hlc_ts,
                self.last_is_revoke,
                &self.last_event_id,
                hlc_ts,
                is_revoke,
                event_id,
            )
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "internal governance replay mutator updating all ACL fields atomically"
    )]
    fn set_acl(
        &mut self,
        preset: AclPreset,
        acl: NodeAcl,
        expires_at: Option<i64>,
        root_epoch: Option<u64>,
        hlc_ts: String,
        event_id: String,
        clear_revoked: bool,
    ) {
        self.acl_event_id = event_id.clone();
        self.preset = preset;
        self.acl = acl;
        self.expires_at = expires_at;
        if clear_revoked {
            self.revoked = false;
        }
        if let Some(ep) = root_epoch {
            self.root_epoch = ep;
        }
        self.last_hlc_ts = hlc_ts;
        self.last_event_id = event_id;
        self.last_is_revoke = false;
    }

    fn set_revoked(&mut self, root_epoch: Option<u64>, hlc_ts: String, event_id: String) {
        self.revoked = true;
        if let Some(ep) = root_epoch {
            self.root_epoch = ep;
        }
        self.last_hlc_ts = hlc_ts;
        self.last_event_id = event_id;
        self.last_is_revoke = true;
    }
}

fn lww_gov_event_wins(
    cur_hlc: &str,
    cur_is_revoke: bool,
    cur_event_id: &str,
    hlc_ts: &str,
    is_revoke: bool,
    event_id: &str,
) -> bool {
    match hlc_ts.cmp(cur_hlc) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Equal => match (is_revoke, cur_is_revoke) {
            (true, false) => true,
            (false, true) => false,
            _ => event_id > cur_event_id,
        },
    }
}

#[derive(Clone)]
struct ProjectedExtApproval {
    ext_id: String,
    content_hash: String,
    permissions: Vec<String>,
    revoked: bool,
    root_epoch: u64,
    last_hlc_ts: String,
    last_event_id: String,
    last_is_revoke: bool,
}

impl ProjectedExtApproval {
    fn admin_can_update(
        &self,
        base_root_epoch: u64,
        hlc_ts: &str,
        is_revoke: bool,
        event_id: &str,
    ) -> bool {
        base_root_epoch >= self.root_epoch
            && lww_gov_event_wins(
                &self.last_hlc_ts,
                self.last_is_revoke,
                &self.last_event_id,
                hlc_ts,
                is_revoke,
                event_id,
            )
    }
}

fn apply_ext_revoke(
    ext_approvals: &mut BTreeMap<String, ProjectedExtApproval>,
    ext_id: String,
    content_hash: Option<String>,
    root_epoch: Option<u64>,
    hlc_ts: String,
    event_id: String,
) {
    let prev = ext_approvals.get(&ext_id);
    let epoch = root_epoch.unwrap_or_else(|| prev.map_or(0, |e| e.root_epoch));
    let hash =
        content_hash.unwrap_or_else(|| prev.map(|e| e.content_hash.clone()).unwrap_or_default());
    ext_approvals.insert(
        ext_id.clone(),
        ProjectedExtApproval {
            ext_id,
            content_hash: hash,
            permissions: Vec::new(),
            revoked: true,
            root_epoch: epoch,
            last_hlc_ts: hlc_ts,
            last_event_id: event_id,
            last_is_revoke: true,
        },
    );
}

fn clear_gov_projections(conn: &Connection) -> Result<()> {
    for table in [
        "gov_admins",
        "gov_nodes",
        "gov_consumed_tickets",
        "gov_ext_approvals",
    ] {
        conn.execute(&format!("DELETE FROM {table}"), [])?;
    }
    Ok(())
}

fn signed_gov_event_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<SignedGovEvent> {
    let sig_alg: i64 = r.get(2)?;
    Ok(SignedGovEvent {
        event_id: r.get(0)?,
        body_bytes: r.get(1)?,
        signature: TaggedSig {
            alg: sig_alg as u8,
            bytes: r.get(3)?,
        },
    })
}

fn admin_is_valid_for_seq<'a>(
    admins: &'a BTreeMap<String, ProjectedAdmin>,
    admin_key_id: &str,
    seq: u64,
    event_wall_i64: i64,
) -> Option<&'a ProjectedAdmin> {
    let admin = admins.get(admin_key_id)?;
    if admin.revoked && seq > admin.valid_through_seq.unwrap_or(0) {
        return None;
    }
    if admin.expires_at.is_some_and(|exp| event_wall_i64 > exp) {
        return None;
    }
    Some(admin)
}

// Signatures were verified before insertion. Stream the two passes in index order.
fn stored_gov_body(row: &rusqlite::Row<'_>) -> Result<(String, GovEventBody)> {
    let bytes = row.get_ref(1)?.as_blob().map_err(rusqlite::Error::from)?;
    Ok((row.get(0)?, decode_gov_body(bytes)?))
}

fn replay_governance(tx: &mut DbTx<'_>) -> Result<ReplayOutcome> {
    let (cluster_id, root_pk_opt, self_node_id, old_read_mask) =
        load_cluster_root_binding(tx.conn)?;
    if cluster_id.is_empty() {
        clear_gov_projections(tx.conn)?;
        return Ok(ReplayOutcome::default());
    }
    let root_pk = root_pk_opt.ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;

    // Capture previous node revocation/admission states for transition callbacks.
    let mut prev_active: HashMap<String, bool> = HashMap::new();
    {
        let mut stmt = tx
            .conn
            .prepare_cached("SELECT node_id, revoked FROM gov_nodes")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let nid: String = r.get(0)?;
            let rev: i64 = r.get(1)?;
            prev_active.insert(nid, rev == 0);
        }
    }

    let mut admins: BTreeMap<String, ProjectedAdmin> = BTreeMap::new();
    let mut nodes: BTreeMap<String, ProjectedNode> = BTreeMap::new();
    let mut ext_approvals: BTreeMap<String, ProjectedExtApproval> = BTreeMap::new();
    let mut consumed_tickets: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut last_root_seq = 0;
    let mut genesis_ok = false;

    // Pass 1: Authoritative Root events in strict root_seq order.
    let mut roots = tx.conn.prepare_cached("SELECT event_id,body_bytes,signer_seq FROM gov_events WHERE cluster_id=? AND signer_kind='root' AND signer_id='root' ORDER BY signer_seq,event_id")?;
    let mut rows = roots.query([&cluster_id])?;
    while let Some(row) = rows.next()? {
        let root_seq = row.get::<_, i64>(2)? as u64;
        if last_root_seq == root_seq {
            continue;
        }
        last_root_seq = root_seq;
        let (event_id, body) = stored_gov_body(row)?;
        if let GovAction::ClusterGenesis { root_pubkey, .. } = body.action {
            if root_seq == 1 && root_pubkey == root_pk {
                genesis_ok = true;
            }
            continue;
        }
        if !genesis_ok {
            continue;
        }
        match body.action {
            GovAction::ClusterGenesis { .. } => unreachable!(),
            GovAction::GrantAdmin {
                admin_key_id,
                admin_pubkey,
                bound_node_id,
                label,
                expires_at,
            } => {
                admins.insert(
                    admin_key_id.clone(),
                    ProjectedAdmin {
                        admin_key_id,
                        bound_node_id,
                        public_key: admin_pubkey,
                        label,
                        expires_at,
                        revoked: false,
                        valid_through_seq: None,
                        granted_root_seq: root_seq,
                        revoked_root_seq: None,
                    },
                );
            }
            GovAction::RevokeAdmin {
                admin_key_id,
                valid_through_seq,
                ..
            } => {
                if let Some(a) = admins.get_mut(&admin_key_id) {
                    a.revoked = true;
                    if a.valid_through_seq
                        .is_none_or(|prev| valid_through_seq <= prev)
                    {
                        a.valid_through_seq = Some(valid_through_seq);
                        a.revoked_root_seq = Some(root_seq);
                    }
                }
            }
            GovAction::AdmitNode {
                node_id,
                node_pq_pubkey,
                iroh_endpoint_id,
                preset,
                acl,
                expires_at,
                ticket_id,
            } => {
                if let Some(tid) = ticket_id {
                    consumed_tickets
                        .entry(tid)
                        .or_insert_with(|| (node_id.clone(), event_id.clone()));
                }
                nodes.insert(
                    node_id.clone(),
                    ProjectedNode::admitted(
                        node_id,
                        node_pq_pubkey,
                        iroh_endpoint_id,
                        preset,
                        acl,
                        expires_at,
                        root_seq,
                        body.hlc_ts,
                        event_id,
                    ),
                );
            }
            GovAction::UpdateNodeAcl {
                node_id,
                preset,
                acl,
                expires_at,
            } => {
                if let Some(n) = nodes.get_mut(&node_id) {
                    n.set_acl(
                        preset,
                        acl,
                        expires_at,
                        Some(root_seq),
                        body.hlc_ts,
                        event_id,
                        false,
                    );
                }
            }
            GovAction::UpdateNodeTransport {
                node_id,
                iroh_endpoint_id,
            } => {
                if let Some(n) = nodes.get_mut(&node_id) {
                    n.transport_event_id = event_id.clone();
                    n.iroh_endpoint_id = iroh_endpoint_id;
                    n.root_epoch = root_seq;
                    n.last_hlc_ts = body.hlc_ts;
                    n.last_event_id = event_id;
                }
            }
            GovAction::RevokeNode { node_id, .. } => {
                if let Some(n) = nodes.get_mut(&node_id) {
                    n.set_revoked(Some(root_seq), body.hlc_ts, event_id);
                }
            }
            GovAction::RootOverrideNode { node_id, state } => {
                if let Some(n) = nodes.get_mut(&node_id) {
                    match state {
                        RootNodeOverride::SetAcl {
                            preset,
                            acl,
                            expires_at,
                        } => {
                            n.set_acl(
                                preset,
                                acl,
                                expires_at,
                                Some(root_seq),
                                body.hlc_ts,
                                event_id,
                                true,
                            );
                        }
                        RootNodeOverride::Revoke { .. } => {
                            n.set_revoked(Some(root_seq), body.hlc_ts, event_id);
                        }
                    }
                }
            }
            GovAction::ExtApprove {
                ext_id,
                content_hash,
                permissions,
            } => {
                ext_approvals.insert(
                    ext_id.clone(),
                    ProjectedExtApproval {
                        ext_id,
                        content_hash,
                        permissions,
                        revoked: false,
                        root_epoch: root_seq,
                        last_hlc_ts: body.hlc_ts,
                        last_event_id: event_id,
                        last_is_revoke: false,
                    },
                );
            }
            GovAction::ExtRevoke {
                ext_id,
                content_hash,
                ..
            } => {
                let hash_matches = content_hash.as_deref().is_none_or(|h| {
                    ext_approvals
                        .get(&ext_id)
                        .is_none_or(|cur| cur.content_hash == h)
                });
                if hash_matches {
                    apply_ext_revoke(
                        &mut ext_approvals,
                        ext_id,
                        content_hash,
                        Some(root_seq),
                        body.hlc_ts,
                        event_id,
                    );
                }
            }
        }
    }

    // Active admin bound nodes are protected against modification/revocation by peer Admins.
    let mut active_admin_nodes: HashMap<String, HashSet<String>> = HashMap::new();
    for a in admins.values().filter(|a| !a.revoked) {
        active_admin_nodes
            .entry(a.bound_node_id.clone())
            .or_default()
            .insert(a.admin_key_id.clone());
    }

    let root_admissions: HashMap<_, _> = nodes
        .values()
        .map(|n| (n.node_id.clone(), n.admit_event_id.clone()))
        .collect();

    // Pass 2: Admin & EnrollmentTicket events in deterministic (hlc_ts, event_id) order.
    if genesis_ok {
        let mut events = tx.conn.prepare_cached("SELECT event_id,body_bytes FROM gov_events WHERE cluster_id=? AND signer_kind<>'root' ORDER BY hlc_ts,event_id")?;
        let mut rows = events.query([&cluster_id])?;
        while let Some(row) = rows.next()? {
            let (event_id, body) = stored_gov_body(row)?;
            let Ok(event_wall_ms) = hlc_wall_ms(&body.hlc_ts) else {
                continue;
            };
            let event_wall_i64 = i64::try_from(event_wall_ms).unwrap_or(i64::MAX);

            match &body.signer {
                SignerAuthority::Admin {
                    admin_key_id,
                    admin_seq,
                    base_root_epoch,
                } => {
                    if admin_is_valid_for_seq(&admins, admin_key_id, *admin_seq, event_wall_i64)
                        .is_none()
                    {
                        continue;
                    }
                    let is_protected_other_admin = |target_node_id: &str| {
                        active_admin_nodes
                            .get(target_node_id)
                            .is_some_and(|keys| keys.iter().any(|k| k != admin_key_id))
                    };
                    match body.action {
                        GovAction::ClusterGenesis { .. }
                        | GovAction::GrantAdmin { .. }
                        | GovAction::RevokeAdmin { .. }
                        | GovAction::RootOverrideNode { .. } => continue,
                        GovAction::AdmitNode {
                            node_id,
                            node_pq_pubkey,
                            iroh_endpoint_id,
                            preset,
                            acl,
                            expires_at,
                            ticket_id,
                        } => {
                            if (nodes.contains_key(&node_id) && is_protected_other_admin(&node_id))
                                || ticket_id
                                    .as_ref()
                                    .is_some_and(|tid| consumed_tickets.contains_key(tid))
                                || nodes.get(&node_id).is_some_and(|cur| {
                                    !cur.admin_can_update(
                                        *base_root_epoch,
                                        &body.hlc_ts,
                                        false,
                                        &event_id,
                                    )
                                })
                            {
                                continue;
                            }
                            if let Some(tid) = ticket_id {
                                consumed_tickets.insert(tid, (node_id.clone(), event_id.clone()));
                            }
                            let root_epoch = nodes.get(&node_id).map_or(0, |n| n.root_epoch);
                            nodes.insert(
                                node_id.clone(),
                                ProjectedNode::admitted(
                                    node_id,
                                    node_pq_pubkey,
                                    iroh_endpoint_id,
                                    preset,
                                    acl,
                                    expires_at,
                                    root_epoch,
                                    body.hlc_ts,
                                    event_id,
                                ),
                            );
                        }
                        GovAction::UpdateNodeAcl {
                            node_id,
                            preset,
                            acl,
                            expires_at,
                        } => {
                            if !is_protected_other_admin(&node_id)
                                && let Some(n) = nodes.get_mut(&node_id)
                                && n.admin_can_update(
                                    *base_root_epoch,
                                    &body.hlc_ts,
                                    false,
                                    &event_id,
                                )
                            {
                                n.set_acl(
                                    preset,
                                    acl,
                                    expires_at,
                                    None,
                                    body.hlc_ts,
                                    event_id,
                                    false,
                                );
                            }
                        }
                        GovAction::UpdateNodeTransport {
                            node_id,
                            iroh_endpoint_id,
                        } => {
                            if !is_protected_other_admin(&node_id)
                                && let Some(n) = nodes.get_mut(&node_id)
                                && n.admin_can_update(
                                    *base_root_epoch,
                                    &body.hlc_ts,
                                    false,
                                    &event_id,
                                )
                            {
                                n.transport_event_id = event_id.clone();
                                n.iroh_endpoint_id = iroh_endpoint_id;
                                n.last_hlc_ts = body.hlc_ts;
                                n.last_event_id = event_id;
                            }
                        }
                        GovAction::RevokeNode { node_id, .. } => {
                            if !active_admin_nodes.contains_key(&node_id)
                                && let Some(n) = nodes.get_mut(&node_id)
                                && n.admin_can_update(
                                    *base_root_epoch,
                                    &body.hlc_ts,
                                    true,
                                    &event_id,
                                )
                            {
                                n.set_revoked(None, body.hlc_ts, event_id);
                            }
                        }
                        GovAction::ExtApprove {
                            ext_id,
                            content_hash,
                            permissions,
                        } => {
                            if ext_approvals.get(&ext_id).is_none_or(|cur| {
                                cur.admin_can_update(
                                    *base_root_epoch,
                                    &body.hlc_ts,
                                    false,
                                    &event_id,
                                )
                            }) {
                                let root_epoch =
                                    ext_approvals.get(&ext_id).map_or(0, |e| e.root_epoch);
                                ext_approvals.insert(
                                    ext_id.clone(),
                                    ProjectedExtApproval {
                                        ext_id,
                                        content_hash,
                                        permissions,
                                        revoked: false,
                                        root_epoch,
                                        last_hlc_ts: body.hlc_ts,
                                        last_event_id: event_id,
                                        last_is_revoke: false,
                                    },
                                );
                            }
                        }
                        GovAction::ExtRevoke {
                            ext_id,
                            content_hash,
                            ..
                        } => {
                            if ext_approvals.get(&ext_id).is_none_or(|cur| {
                                content_hash
                                    .as_deref()
                                    .is_none_or(|h| cur.content_hash == h)
                                    && cur.admin_can_update(
                                        *base_root_epoch,
                                        &body.hlc_ts,
                                        true,
                                        &event_id,
                                    )
                            }) {
                                apply_ext_revoke(
                                    &mut ext_approvals,
                                    ext_id,
                                    content_hash,
                                    None,
                                    body.hlc_ts,
                                    event_id,
                                );
                            }
                        }
                    }
                }
                SignerAuthority::EnrollmentTicket {
                    auth_body_bytes, ..
                } => {
                    let Ok(auth) = decode_enrollment_auth_body(auth_body_bytes) else {
                        continue;
                    };
                    if auth.cluster_id != cluster_id || event_wall_i64 > auth.ticket_expires_at {
                        continue;
                    }
                    if admin_is_valid_for_seq(
                        &admins,
                        &auth.issuer_admin_key_id,
                        auth.issuer_admin_seq,
                        event_wall_i64,
                    )
                    .is_none()
                    {
                        continue;
                    }
                    let GovAction::AdmitNode {
                        node_id,
                        node_pq_pubkey,
                        iroh_endpoint_id,
                        preset,
                        acl,
                        expires_at,
                        ticket_id: Some(tid),
                    } = body.action
                    else {
                        continue;
                    };
                    if tid != auth.ticket_id
                        || preset != auth.preset
                        || acl != auth.acl
                        || expires_at != auth.node_expires_at
                        || consumed_tickets.contains_key(&tid)
                        || (nodes.contains_key(&node_id)
                            && active_admin_nodes.contains_key(&node_id))
                        || nodes.get(&node_id).is_some_and(|cur| {
                            !cur.admin_can_update(
                                auth.base_root_epoch,
                                &body.hlc_ts,
                                false,
                                &event_id,
                            )
                        })
                    {
                        continue;
                    }
                    consumed_tickets.insert(tid, (node_id.clone(), event_id.clone()));
                    let root_epoch = nodes.get(&node_id).map_or(0, |n| n.root_epoch);
                    nodes.insert(
                        node_id.clone(),
                        ProjectedNode::admitted(
                            node_id,
                            node_pq_pubkey,
                            iroh_endpoint_id,
                            preset,
                            acl,
                            expires_at,
                            root_epoch,
                            body.hlc_ts,
                            event_id,
                        ),
                    );
                }
                SignerAuthority::Root { .. } => {}
            }
        }
    }

    // Rewrite projected tables atomically inside the caller's DB transaction.
    clear_gov_projections(tx.conn)?;
    {
        let mut stmt = tx.conn.prepare_cached(
            "INSERT INTO gov_admins(
                admin_key_id, bound_node_id, alg, public_key, label,
                expires_at, revoked, valid_through_seq, granted_root_seq, revoked_root_seq
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        )?;
        for a in admins.values() {
            stmt.execute(params![
                a.admin_key_id,
                a.bound_node_id,
                a.public_key.alg as i64,
                a.public_key.bytes,
                a.label,
                a.expires_at,
                i64::from(a.revoked),
                a.valid_through_seq.map(|v| v as i64),
                a.granted_root_seq as i64,
                a.revoked_root_seq.map(|seq| seq as i64),
            ])?;
        }
    }
    {
        let mut stmt = tx.conn.prepare_cached(
            "INSERT INTO gov_nodes(
                node_id, node_pq_alg, node_pq_pubkey, iroh_endpoint_id,
                preset, acl_json, expires_at, revoked, root_epoch,
                last_hlc_ts, last_event_id, admit_event_id, acl_event_id, transport_event_id, root_admit_event_id
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
        )?;
        for n in nodes.values() {
            let acl_json = serde_json::to_string(&n.acl)
                .map_err(|e| Error::internal(format!("serialize ACL failed: {e}")))?;
            stmt.execute(params![
                n.node_id,
                n.node_pq_pubkey.alg as i64,
                n.node_pq_pubkey.bytes,
                n.iroh_endpoint_id,
                n.preset.as_str(),
                acl_json,
                n.expires_at,
                i64::from(n.revoked),
                n.root_epoch as i64,
                n.last_hlc_ts,
                n.last_event_id,
                n.admit_event_id,
                n.acl_event_id,
                n.transport_event_id,
                root_admissions.get(&n.node_id),
            ])?;
        }
    }
    {
        let mut stmt = tx.conn.prepare_cached(
            "INSERT INTO gov_consumed_tickets(ticket_id, admitted_node_id, event_id) VALUES(?1,?2,?3)",
        )?;
        for (tid, (nid, eid)) in consumed_tickets {
            stmt.execute(params![tid, nid, eid])?;
        }
    }
    {
        let mut stmt = tx.conn.prepare_cached(
            "INSERT INTO gov_ext_approvals(
                ext_id, content_hash, permissions_json, revoked, last_hlc_ts, last_event_id
             ) VALUES(?1,?2,?3,?4,?5,?6)",
        )?;
        for ext in ext_approvals.values() {
            let perms_json = serde_json::to_string(&ext.permissions)
                .map_err(|e| Error::internal(format!("serialize ext permissions failed: {e}")))?;
            stmt.execute(params![
                ext.ext_id,
                ext.content_hash,
                perms_json,
                i64::from(ext.revoked),
                ext.last_hlc_ts,
                ext.last_event_id,
            ])?;
        }
    }

    let mut outcome = ReplayOutcome::default();
    let now_ms = crate::utc::now_ms();
    for n in nodes.values() {
        let active_now = !n.revoked && n.expires_at.is_none_or(|exp| now_ms < exp);
        if n.node_id == self_node_id {
            if !active_now {
                outcome.self_revoked = true;
            }
            let new_read_mask = if active_now {
                n.acl.data.read_mask()
            } else {
                0
            };
            if (new_read_mask & !old_read_mask) != 0 {
                outcome.read_scopes_expanded = true;
            }
            tx.conn.execute(
                "UPDATE local_node SET effective_read_mask=?1 WHERE id=1",
                [new_read_mask],
            )?;
            continue;
        }
        let was_active = prev_active.get(&n.node_id).copied().unwrap_or(false);
        if !active_now && was_active {
            outcome.newly_revoked_peers.push(n.node_id.clone());
        } else if active_now && !was_active {
            outcome.newly_admitted_peers.push(n.node_id.clone());
        }
    }

    Ok(outcome)
}

pub fn read_gov_delta(conn: &Connection, since_rev: i64) -> Result<GovDelta> {
    let (cluster_id, db_epoch): (String, String) = conn.query_row(
        "SELECT cluster_id, db_epoch FROM local_node WHERE id=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if cluster_id.is_empty() {
        return Ok(GovDelta {
            db_epoch,
            next_gov_rev: since_rev.max(0),
            has_more: false,
            events: Vec::new(),
        });
    }
    let mut stmt = conn.prepare_cached(
        "SELECT event_id, body_bytes, sig_alg, sig_bytes, sync_rev
         FROM gov_events
         WHERE cluster_id=?1 AND sync_rev > ?2
         ORDER BY sync_rev ASC, event_id ASC
         LIMIT ?3",
    )?;
    let mut rows = stmt.query(params![
        cluster_id,
        since_rev,
        (MAX_GOV_EVENTS_PER_PAGE + 1) as i64
    ])?;
    let mut events = Vec::new();
    let mut next_gov_rev = since_rev;
    let mut total_bytes = 0usize;
    let mut has_more = false;
    while let Some(r) = rows.next()? {
        let ev = signed_gov_event_from_row(r)?;
        let sync_rev: i64 = r.get(4)?;
        let est = ev.event_id.len() + ev.body_bytes.len() + ev.signature.bytes.len() + 32;
        if !events.is_empty()
            && (events.len() >= MAX_GOV_EVENTS_PER_PAGE || total_bytes + est > MAX_GOV_PAGE_BYTES)
        {
            has_more = true;
            break;
        }
        total_bytes += est;
        next_gov_rev = next_gov_rev.max(sync_rev);
        events.push(ev);
    }
    Ok(GovDelta {
        db_epoch,
        next_gov_rev,
        has_more,
        events,
    })
}

/// Fetch the winning inputs for each node field and their authority by indexed key.
/// Multiple changes to the same field cost one proof slot regardless of history length.
pub fn admission_proof(
    conn: &Connection,
    cluster_id: &str,
    nodes: &[&str],
) -> Result<Vec<SignedGovEvent>> {
    use std::collections::BTreeSet;
    if cluster_id.is_empty() {
        return Ok(Vec::new());
    }
    let mut ids = BTreeSet::<String>::new();
    let mut epochs = BTreeSet::from([1]);
    let mut subjects: BTreeSet<String> = nodes.iter().map(|id| (*id).to_owned()).collect();
    let (latest_id, latest) = {
        let mut stmt = conn.prepare_cached(
            "SELECT event_id,body_bytes FROM gov_events
            WHERE cluster_id=? AND signer_kind='root' AND signer_id='root'
            ORDER BY signer_seq DESC,event_id LIMIT 1",
        )?;
        let mut rows = stmt.query([cluster_id])?;
        stored_gov_body(
            rows.next()?
                .ok_or_else(|| Error::conflict("missing Root epoch"))?,
        )?
    };
    ids.insert(latest_id);
    // The epoch witness itself can introduce a node or an extension approval. Carry its
    // current state too, so an unrelated old admission or approval cannot revive on bootstrap.
    match latest.action {
        GovAction::AdmitNode { node_id, .. } => {
            subjects.insert(node_id);
        }
        GovAction::ExtApprove { ext_id, .. } | GovAction::ExtRevoke { ext_id, .. } => {
            ids.extend(
                conn.prepare_cached("SELECT last_event_id FROM gov_ext_approvals WHERE ext_id=?")?
                    .query_row([ext_id], |r| r.get::<_, String>(0))
                    .optional()?,
            );
        }
        _ => {}
    }
    let mut node = conn.prepare_cached("SELECT admit_event_id,acl_event_id,transport_event_id,last_event_id,root_admit_event_id,root_epoch,revoked,expires_at FROM gov_nodes WHERE node_id=?")?;
    for id in subjects {
        let mut rows = node.query([&id])?;
        let row = rows
            .next()?
            .ok_or_else(|| Error::conflict("missing admission proof subject"))?;
        if nodes.contains(&id.as_str())
            && (row.get::<_, bool>(6)?
                || row
                    .get::<_, Option<i64>>(7)?
                    .is_some_and(|t| t <= crate::utc::now_ms()))
        {
            return Err(Error::forbidden(
                "admission proof subject is revoked or expired",
            ));
        }
        for i in 0..5 {
            ids.extend(row.get::<_, Option<String>>(i)?);
        }
        epochs.insert(row.get(5)?);
    }
    let mut signer = conn.prepare_cached("SELECT a.granted_root_seq,a.revoked_root_seq FROM gov_events e JOIN gov_admins a ON a.admin_key_id=e.signer_id WHERE e.event_id=? AND e.signer_kind<>'root'")?;
    for id in &ids {
        if let Some((grant, revoke)) = signer
            .query_row([id], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?))
            })
            .optional()?
        {
            epochs.insert(grant);
            epochs.extend(revoke);
        }
    }
    let mut root = conn.prepare_cached("SELECT event_id FROM gov_events WHERE cluster_id=? AND signer_kind='root' AND signer_id='root' AND signer_seq=? ORDER BY event_id LIMIT 1")?;
    for epoch in epochs.into_iter().filter(|&seq| seq > 0) {
        ids.insert(root.query_row((cluster_id, epoch), |r| r.get(0))?);
    }
    let mut event = conn.prepare_cached("SELECT event_id,body_bytes,sig_alg,sig_bytes FROM gov_events WHERE event_id=? AND cluster_id=?")?;
    ids.into_iter()
        .map(|id| Ok(event.query_row((id, cluster_id), signed_gov_event_from_row)?))
        .collect()
}

fn row_to_gov_node(r: &rusqlite::Row<'_>) -> rusqlite::Result<GovNodeRecord> {
    let alg: i64 = r.get(1)?;
    let pk_bytes: Vec<u8> = r.get(2)?;
    let preset_str: String = r.get(4)?;
    let acl_json: String = r.get(5)?;
    let revoked: i64 = r.get(7)?;
    let acl: NodeAcl = serde_json::from_str(&acl_json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(5, rusqlite::types::Type::Text, Box::new(e))
    })?;
    Ok(GovNodeRecord {
        node_id: r.get(0)?,
        node_pq_pubkey: TaggedPubKey {
            alg: alg as u8,
            bytes: pk_bytes,
        },
        iroh_endpoint_id: r.get(3)?,
        preset: AclPreset::from_str_name(&preset_str),
        acl,
        expires_at: r.get(6)?,
        revoked: revoked != 0,
        last_event_id: r.get(8)?,
    })
}

pub fn load_gov_node(conn: &Connection, node_id: &str) -> Result<Option<GovNodeRecord>> {
    conn.prepare_cached(
        "SELECT node_id, node_pq_alg, node_pq_pubkey, iroh_endpoint_id,
                preset, acl_json, expires_at, revoked, last_event_id
         FROM gov_nodes WHERE node_id=?1",
    )?
    .query_row([node_id], row_to_gov_node)
    .optional()
    .map_err(Into::into)
}

pub fn list_gov_nodes(conn: &Connection) -> Result<Vec<GovNodeRecord>> {
    let mut stmt = conn.prepare_cached(
        "SELECT node_id, node_pq_alg, node_pq_pubkey, iroh_endpoint_id,
                preset, acl_json, expires_at, revoked, last_event_id
         FROM gov_nodes ORDER BY node_id ASC",
    )?;
    let rows = stmt.query_map([], row_to_gov_node)?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(Into::into)
}

pub fn list_gov_admins(conn: &Connection) -> Result<Vec<GovAdminRecord>> {
    let mut stmt = conn.prepare_cached(
        "SELECT admin_key_id, bound_node_id, alg, label,
                expires_at, revoked, valid_through_seq, granted_root_seq
         FROM gov_admins ORDER BY granted_root_seq ASC, admin_key_id ASC",
    )?;
    let rows = stmt.query_map([], |r| {
        let alg: i64 = r.get(2)?;
        let revoked: i64 = r.get(5)?;
        let vts: Option<i64> = r.get(6)?;
        let grs: i64 = r.get(7)?;
        Ok(GovAdminRecord {
            admin_key_id: r.get(0)?,
            bound_node_id: r.get(1)?,
            alg: alg as u8,
            label: r.get(3)?,
            expires_at: r.get(4)?,
            revoked: revoked != 0,
            valid_through_seq: vts.map(|v| v.max(0) as u64),
            granted_root_seq: grs.max(0) as u64,
        })
    })?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(Into::into)
}

pub fn self_effective_acl(conn: &Connection, ceiling: &LocalCapCeiling) -> Result<NodeAcl> {
    let (cluster_id, self_id): (String, String) = conn.query_row(
        "SELECT cluster_id, node_id FROM local_node WHERE id=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if cluster_id.is_empty() {
        return Ok(ceiling.apply_to_self_acl(&NodeAcl::full_member()));
    }
    match load_gov_node(conn, &self_id)? {
        Some(node) if node.is_active() => Ok(ceiling.apply_to_self_acl(&node.acl)),
        _ => Ok(NodeAcl {
            data: DataScopes::none(),
            exec: ExecScopes {
                control: false,
                run: false,
            },
            cap: CapScopes {
                invoke_targets: NodeSelector::none(),
                invoke_primitives: CapPrimitives::none(),
                provide_callers: NodeSelector::none(),
                provide_primitives: CapPrimitives::none(),
            },
            allow_relay: false,
        }),
    }
}
