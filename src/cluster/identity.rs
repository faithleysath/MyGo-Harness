mod peers;
pub use peers::{
    ResolvedNode, count_peers, get_peer, is_peer_active_in_gov, list_cluster_nodes, list_peers,
    purge_peer_local_records, resolve_node_target, sample_peers_for_pex, upsert_peer_if_gen,
    upsert_peer_if_gen_with_live,
};
mod membership;
pub use membership::{apply_init_cluster, apply_join_cluster, apply_leave, collect_occupied_names};

use std::{
    collections::HashSet,
    fs,
    net::{IpAddr, SocketAddr},
};

use iroh::{EndpointAddr, EndpointId, RelayUrl, SecretKey};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    Error, Result,
    cluster::{
        crypto::{
            ALG_ML_DSA_65, MlDsaKeyPair, TaggedPubKey, derive_node_id, generate_random_32,
            is_valid_node_id,
        },
        gov::{AclPreset, NodeAcl},
    },
};

pub const MAX_CLUSTER_PEERS: usize = 256;
pub const MAX_PEX_PEERS: usize = 64;
const MAX_ADDRS_PER_PEER: usize = 16;
const MAX_LOCAL_PUBLIC_ADDRS: usize = 4;
const MAX_ENTITY_NAME_BYTES: usize = 128;
const MAX_NODE_TAG_BYTES: usize = 48;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NamedEntry {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct OccupiedNames {
    #[serde(default)]
    pub nodes: Vec<String>,
    #[serde(default)]
    pub providers: Vec<NamedEntry>,
    #[serde(default)]
    pub mcp_servers: Vec<NamedEntry>,
}

#[derive(Clone, Debug, Serialize)]
pub struct NameRename {
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct EntryRename {
    pub id: String,
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct JoinRenames {
    pub node: Option<NameRename>,
    pub providers: Vec<EntryRename>,
    pub mcp_servers: Vec<EntryRename>,
}

pub struct JoinOutcome {
    pub cluster_id: String,
    pub peer: PeerInfo,
    pub preset: AclPreset,
    pub acl: NodeAcl,
    pub expires_at: Option<i64>,
    pub renamed: JoinRenames,
}

#[derive(Clone)]
pub struct LocalNode {
    pub iroh_secret_key: [u8; 32],
    pub iroh_endpoint_id: String,
    pub node_pq_pubkey: TaggedPubKey,
    pub node_id: String,
    pub cluster_id: String,
    pub root_pubkey: Option<TaggedPubKey>,
    pub name: String,
    pub description: String,
    pub domain: String,
    pub last_public_addrs: Vec<SocketAddr>,
    pub eager_seed: bool,
    pub db_epoch: String,
    pub meta_seq: i64,
    pub membership_gen: i64,
}

impl LocalNode {
    pub fn is_clustered(&self) -> bool {
        !self.cluster_id.is_empty() && self.root_pubkey.is_some()
    }

    pub fn iroh_secret_key_obj(&self) -> SecretKey {
        SecretKey::from_bytes(&self.iroh_secret_key)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PeerInfo {
    pub node_id: String,
    #[serde(default)]
    pub iroh_endpoint_id: String,
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub domain: String,
    pub os: String,
    pub arch: String,
    pub meta_seq: i64,
    pub addrs: Vec<String>,
    #[serde(default)]
    pub addrs_ts: i64,
    #[serde(default)]
    pub last_seen_at: i64,
}

pub fn current_os() -> &'static str {
    std::env::consts::OS
}

pub fn current_arch() -> &'static str {
    std::env::consts::ARCH
}

fn default_node_name() -> String {
    let raw = std::env::var("MYGO_NODE_NAME")
        .ok()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .or_else(|| std::env::var("COMPUTERNAME").ok())
        .or_else(|| fs::read_to_string("/etc/hostname").ok())
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .filter(|out| out.status.success())
                .and_then(|out| String::from_utf8(out.stdout).ok())
        });
    raw.map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty() && !s.contains('\0') && s.len() <= 128)
        .unwrap_or_else(|| "mygo-node".to_owned())
}

pub fn validate_node_name(name: &str) -> Result<String> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed != name || trimmed.len() > 128 || trimmed.contains('\0') {
        return Err(Error::bad(
            "node name must be 1..=128 bytes without leading/trailing spaces or NUL",
        ));
    }
    Ok(trimmed.to_owned())
}

pub fn validate_node_description(description: &str) -> Result<String> {
    if description.len() > 1024 || description.contains('\0') {
        return Err(Error::bad(
            "node description must be at most 1024 bytes without NUL",
        ));
    }
    Ok(description.to_owned())
}

pub fn validate_node_domain(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('.');
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if trimmed.len() > 253 || !trimmed.is_ascii() || trimmed.contains('\0') {
        return Err(Error::bad(
            "node domain must be a valid ASCII hostname up to 253 bytes",
        ));
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.parse::<IpAddr>().is_ok()
        || lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.contains("://")
        || lower.contains('/')
        || lower.contains(':')
    {
        return Err(Error::bad(
            "node domain must be a DNS hostname without scheme, port, or IP literal",
        ));
    }
    let labels: Vec<&str> = lower.split('.').collect();
    if labels.len() < 2 {
        return Err(Error::bad("node domain must contain at least two labels"));
    }
    for (idx, label) in labels.iter().enumerate() {
        if label.is_empty() || label.len() > 63 {
            return Err(Error::bad("invalid DNS label length in node domain"));
        }
        let body = if idx < labels.len() - 1 {
            label.strip_prefix('_').unwrap_or(label)
        } else {
            label
        };
        if body.is_empty()
            || body.starts_with('-')
            || body.ends_with('-')
            || !body
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(Error::bad("invalid character in node domain"));
        }
    }
    Ok(lower)
}

pub use super::net_addr::is_global_ip;
pub fn validate_peer_fields(peer: &PeerInfo) -> Result<()> {
    validate_node_name(&peer.name)?;
    validate_node_description(&peer.description)?;
    if !peer.domain.is_empty() {
        let normalized = validate_node_domain(&peer.domain)?;
        if normalized != peer.domain {
            return Err(Error::bad("peer domain must be normalized lowercase"));
        }
    }
    if !is_valid_node_id(&peer.node_id) {
        return Err(Error::bad("invalid peer node_id"));
    }
    if !peer.iroh_endpoint_id.is_empty() && peer.iroh_endpoint_id.parse::<EndpointId>().is_err() {
        return Err(Error::bad("invalid peer iroh_endpoint_id"));
    }
    if peer.os.len() > 64
        || peer.os.contains('\0')
        || peer.arch.len() > 64
        || peer.arch.contains('\0')
    {
        return Err(Error::bad("invalid peer os/arch metadata"));
    }
    if peer.meta_seq < 0 || peer.addrs.len() > MAX_ADDRS_PER_PEER * 4 {
        return Err(Error::bad("invalid peer metadata sequence or address list"));
    }
    Ok(())
}

pub fn ensure_local_node(conn: &Connection) -> Result<()> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM local_node WHERE id=1)",
        [],
        |r| r.get(0),
    )?;
    if exists {
        return Ok(());
    }
    let iroh_secret = generate_random_32()?;
    let iroh_endpoint_id = SecretKey::from_bytes(&iroh_secret).public().to_string();
    let pq_seed = generate_random_32()?;
    let pq_kp = MlDsaKeyPair::from_seed(&pq_seed)?;
    let pq_pk = pq_kp.public_key();
    let node_id = derive_node_id(&pq_pk)?;
    let mut epoch_bytes = [0u8; 16];
    getrandom::fill(&mut epoch_bytes).map_err(|_| Error::internal("entropy unavailable"))?;
    let mut db_epoch = String::with_capacity(32);
    for b in epoch_bytes {
        use std::fmt::Write;
        let _ = write!(db_epoch, "{b:02x}");
    }
    let name = default_node_name();
    conn.execute(
        "INSERT INTO local_node(
            id, iroh_secret_key, iroh_endpoint_id,
            node_pq_alg, node_pq_seed, node_pq_pubkey, node_id,
            cluster_id, root_pubkey_alg, root_pubkey,
            name, description, db_epoch, meta_seq, membership_gen, gov_rev
         ) VALUES(1,?1,?2,?3,?4,?5,?6,'',0,X'',?7,'',?8,1,1,0)",
        params![
            iroh_secret.as_slice(),
            iroh_endpoint_id,
            ALG_ML_DSA_65 as i64,
            pq_seed.as_slice(),
            pq_pk.bytes,
            node_id,
            name,
            db_epoch,
        ],
    )?;
    Ok(())
}

pub fn load_local_node(conn: &Connection) -> Result<LocalNode> {
    conn.query_row(
        "SELECT iroh_secret_key, iroh_endpoint_id, node_pq_alg, node_pq_pubkey,
                node_id, cluster_id, root_pubkey_alg, root_pubkey,
                name, description, domain, last_public_addrs, db_epoch, meta_seq, membership_gen, eager_seed
         FROM local_node WHERE id=1",
        [],
        |r| {
            let isk: Vec<u8> = r.get(0)?;
            let iroh_secret_key: [u8; 32] = isk.try_into().map_err(|_| {
                rusqlite::Error::InvalidColumnType(
                    0,
                    "iroh_secret_key".into(),
                    rusqlite::types::Type::Blob,
                )
            })?;
            let node_pq_alg: i64 = r.get(2)?;
            let node_pq_pubkey = TaggedPubKey {
                alg: node_pq_alg as u8,
                bytes: r.get(3)?,
            };
            let cluster_id: String = r.get(5)?;
            let root_alg: i64 = r.get(6)?;
            let root_bytes: Vec<u8> = r.get(7)?;
            let root_pubkey = if cluster_id.is_empty() {
                None
            } else {
                Some(TaggedPubKey {
                    alg: root_alg as u8,
                    bytes: root_bytes,
                })
            };
            let raw_public: String = r.get(11)?;
            let last_public_addrs = serde_json::from_str::<Vec<String>>(&raw_public)
                .unwrap_or_default()
                .into_iter()
                .filter_map(|s| {
                    s.strip_prefix("ip:")
                        .unwrap_or(&s)
                        .parse::<SocketAddr>()
                        .ok()
                })
                .filter(|sa| sa.port() > 0 && is_global_ip(sa.ip()))
                .take(MAX_LOCAL_PUBLIC_ADDRS)
                .collect();
            Ok(LocalNode {
                iroh_secret_key,
                iroh_endpoint_id: r.get(1)?,
                node_pq_pubkey,
                node_id: r.get(4)?,
                cluster_id,
                root_pubkey,
                name: r.get(8)?,
                description: r.get(9)?,
                domain: r.get(10)?,
                last_public_addrs,
                db_epoch: r.get(12)?,
                meta_seq: r.get(13)?,
                membership_gen: r.get(14)?,
                eager_seed: r.get(15)?,
            })
        },
    )
    .map_err(Into::into)
}

pub fn update_self_meta(
    conn: &Connection,
    name: Option<String>,
    description: Option<String>,
    domain: Option<String>,
) -> Result<LocalNode> {
    let current = load_local_node(conn)?;
    let next_name = match name {
        Some(n) => validate_node_name(&n)?,
        None => current.name,
    };
    let next_desc = match description {
        Some(d) => validate_node_description(&d)?,
        None => current.description,
    };
    let next_domain = match domain {
        Some(d) => validate_node_domain(&d)?,
        None => current.domain,
    };
    conn.execute(
        "UPDATE local_node SET name=?1, description=?2, domain=?3, meta_seq=meta_seq+1 WHERE id=1",
        params![next_name, next_desc, next_domain],
    )?;
    load_local_node(conn)
}

pub fn save_local_public_addrs(conn: &Connection, addrs: &[SocketAddr]) -> Result<bool> {
    let mut normalized: Vec<SocketAddr> = addrs
        .iter()
        .copied()
        .filter(|sa| sa.port() > 0 && is_global_ip(sa.ip()))
        .collect();
    normalized.sort();
    normalized.dedup();
    normalized.truncate(MAX_LOCAL_PUBLIC_ADDRS);
    if normalized.is_empty() {
        return Ok(false);
    }
    let encoded: Vec<String> = normalized
        .into_iter()
        .map(|sa| format!("ip:{sa}"))
        .collect();
    let json = serde_json::to_string(&encoded)
        .map_err(|e| Error::internal(format!("failed to encode local public addrs: {e}")))?;
    let current: String = conn.query_row(
        "SELECT last_public_addrs FROM local_node WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    if current == json {
        return Ok(false);
    }
    conn.execute(
        "UPDATE local_node SET last_public_addrs=?1 WHERE id=1",
        [&json],
    )?;
    Ok(true)
}

pub fn encode_endpoint_addrs(addr: &EndpointAddr) -> Vec<String> {
    let mut out = Vec::new();
    for relay in addr.relay_urls() {
        out.push(format!("relay:{relay}"));
    }
    for ip in addr.ip_addrs() {
        out.push(format!("ip:{ip}"));
    }
    out
}

pub fn decode_endpoint_addr(iroh_endpoint_id: &str, addrs: &[String]) -> Result<EndpointAddr> {
    let id: EndpointId = iroh_endpoint_id
        .parse()
        .map_err(|_| Error::bad("invalid peer iroh_endpoint_id"))?;
    let mut out = EndpointAddr::new(id);
    for entry in addrs {
        if let Some(raw) = entry.strip_prefix("relay:") {
            if let Ok(relay) = raw.parse::<RelayUrl>() {
                out = out.with_relay_url(relay);
            }
        } else if let Some(raw) = entry.strip_prefix("ip:")
            && let Ok(sock) = raw.parse::<SocketAddr>()
        {
            out = out.with_ip_addr(sock);
        }
    }
    Ok(out)
}

pub fn sanitize_addrs(addrs: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut relays = Vec::new();
    let mut global_ips = Vec::new();
    let mut local_ips = Vec::new();
    for a in addrs {
        if a.len() > 512 || !seen.insert(a.clone()) {
            continue;
        }
        if let Some(r) = a.strip_prefix("relay:") {
            if r.parse::<RelayUrl>().is_ok() {
                relays.push(a.clone());
            }
        } else if let Some(raw_ip) = a.strip_prefix("ip:")
            && let Ok(sock) = raw_ip.parse::<SocketAddr>()
            && sock.port() > 0
        {
            if is_global_ip(sock.ip()) {
                global_ips.push(a.clone());
            } else {
                local_ips.push(a.clone());
            }
        }
    }
    let mut out = Vec::with_capacity(MAX_ADDRS_PER_PEER);
    for bucket in [relays, global_ips, local_ips] {
        for entry in bucket {
            if out.len() >= MAX_ADDRS_PER_PEER {
                return out;
            }
            out.push(entry);
        }
    }
    out
}

pub fn has_direct_ip(addrs: &[String]) -> bool {
    addrs.iter().any(|a| {
        a.strip_prefix("ip:")
            .is_some_and(|ip| ip.parse::<SocketAddr>().is_ok())
    })
}

pub fn has_global_direct_ip(addrs: &[String]) -> bool {
    addrs.iter().any(|a| {
        a.strip_prefix("ip:")
            .and_then(|ip| ip.parse::<SocketAddr>().ok())
            .is_some_and(|sa| is_global_ip(sa.ip()))
    })
}

pub fn extract_known_ports(addrs: &[String]) -> Vec<u16> {
    let mut global_ports = Vec::new();
    let mut local_ports = Vec::new();
    for a in addrs {
        if let Some(raw) = a.strip_prefix("ip:")
            && let Ok(sa) = raw.parse::<SocketAddr>()
            && sa.port() > 0
        {
            if is_global_ip(sa.ip()) {
                if !global_ports.contains(&sa.port()) {
                    global_ports.push(sa.port());
                }
            } else if !local_ports.contains(&sa.port()) {
                local_ports.push(sa.port());
            }
        }
    }
    for p in local_ports {
        if !global_ports.contains(&p) {
            global_ports.push(p);
        }
    }
    global_ports.truncate(2);
    global_ports
}

pub fn self_peer_info(local: &LocalNode, addr: &EndpointAddr) -> PeerInfo {
    let now = crate::utc::now_ms();
    PeerInfo {
        node_id: local.node_id.clone(),
        iroh_endpoint_id: local.iroh_endpoint_id.clone(),
        name: local.name.clone(),
        description: local.description.clone(),
        domain: local.domain.clone(),
        os: current_os().to_owned(),
        arch: current_arch().to_owned(),
        meta_seq: local.meta_seq,
        addrs: sanitize_addrs(&encode_endpoint_addrs(addr)),
        addrs_ts: now,
        last_seen_at: now,
    }
}

pub fn assert_membership_gen(conn: &Connection, expected_gen: i64) -> Result<()> {
    let current_gen: i64 = conn.query_row(
        "SELECT membership_gen FROM local_node WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    if current_gen != expected_gen {
        return Err(Error::conflict(
            "cluster membership changed during synchronization",
        ));
    }
    Ok(())
}
