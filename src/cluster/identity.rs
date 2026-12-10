use std::{
    collections::{HashMap, HashSet},
    fs,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

use iroh::{EndpointAddr, EndpointId, RelayUrl, SecretKey};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::{
    Error, Result,
    cluster::{
        crypto::{
            ALG_ML_DSA_65, MlDsaKeyPair, TaggedPubKey, derive_node_id, generate_random_32,
            is_valid_node_id,
        },
        gov::{
            self, AclPreset, DataScopes, LocalAdminVaultRecord, LocalCapCeiling, NodeAcl,
            SignedGovEvent,
        },
    },
    store::DbTx,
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
    pub node_pq_seed: [u8; 32],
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

pub fn is_global_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    if a == 0 // 0.0.0.0/8 "this network"
        || a == 10 // 10.0.0.0/8 RFC1918
        || (a == 100 && (64..=127).contains(&b)) // 100.64.0.0/10 CGNAT
        || a == 127 // 127.0.0.0/8 loopback
        || (a == 169 && b == 254) // 169.254.0.0/16 link-local
        || (a == 172 && (16..=31).contains(&b)) // 172.16.0.0/12 RFC1918
        || (a == 192 && b == 0 && (c == 0 || c == 2)) // IETF / TEST-NET-1
        || (a == 192 && b == 168) // 192.168.0.0/16 RFC1918
        || (a == 198 && (18..=19).contains(&b)) // benchmarking
        || (a == 198 && b == 51 && c == 100) // TEST-NET-2
        || (a == 203 && b == 0 && c == 113) // TEST-NET-3
        || a >= 224
    // multicast + reserved + broadcast
    {
        return false;
    }
    true
}

pub fn is_global_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_global_v4(v4);
    }
    let segs = ip.segments();
    if ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_multicast()
        || (segs[0] & 0xffc0) == 0xfe80 // link-local fe80::/10
        || (segs[0] & 0xfe00) == 0xfc00 // ULA fc00::/7
        || (segs[0] == 0x2001 && segs[1] == 0x0db8) // documentation 2001:db8::/32
        || (segs[0] == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0)
    // discard-only 100::/64
    {
        return false;
    }
    // Global unicast (2000::/3) or other routable unicast space.
    (segs[0] & 0xe000) == 0x2000
}

pub fn is_global_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_global_v4(v4),
        IpAddr::V6(v6) => is_global_v6(v6),
    }
}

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
        "SELECT iroh_secret_key, iroh_endpoint_id, node_pq_alg, node_pq_seed, node_pq_pubkey,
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
            let pq_seed_vec: Vec<u8> = r.get(3)?;
            let node_pq_seed: [u8; 32] = pq_seed_vec.try_into().map_err(|_| {
                rusqlite::Error::InvalidColumnType(
                    3,
                    "node_pq_seed".into(),
                    rusqlite::types::Type::Blob,
                )
            })?;
            let node_pq_pubkey = TaggedPubKey {
                alg: node_pq_alg as u8,
                bytes: r.get(4)?,
            };
            let cluster_id: String = r.get(6)?;
            let root_alg: i64 = r.get(7)?;
            let root_bytes: Vec<u8> = r.get(8)?;
            let root_pubkey = if cluster_id.is_empty() {
                None
            } else {
                Some(TaggedPubKey {
                    alg: root_alg as u8,
                    bytes: root_bytes,
                })
            };
            let raw_public: String = r.get(12)?;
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
                node_pq_seed,
                node_pq_pubkey,
                node_id: r.get(5)?,
                cluster_id,
                root_pubkey,
                name: r.get(9)?,
                description: r.get(10)?,
                domain: r.get(11)?,
                last_public_addrs,
                db_epoch: r.get(13)?,
                meta_seq: r.get(14)?,
                membership_gen: r.get(15)?,
                eager_seed: r.get(16)?,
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

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].trim_end()
}

fn format_suffixed_name(base: &str, suffix: &str, max_bytes: usize) -> String {
    let budget = max_bytes.saturating_sub(suffix.len());
    let prefix = truncate_utf8_bytes(base, budget);
    if prefix.is_empty() {
        suffix.trim_start().to_owned()
    } else {
        format!("{prefix}{suffix}")
    }
}

fn unique_node_name(base: &str, occupied: &HashSet<&str>) -> String {
    let mut n = 2usize;
    loop {
        let suffix = format!("-{n}");
        let candidate = format_suffixed_name(base, &suffix, MAX_ENTITY_NAME_BYTES);
        if !occupied.contains(candidate.as_str()) {
            return candidate;
        }
        n += 1;
    }
}

fn unique_scoped_name(base: &str, node_name: &str, taken: &HashSet<String>) -> String {
    let tag = truncate_utf8_bytes(node_name, MAX_NODE_TAG_BYTES);
    let first_suffix = format!(" ({tag})");
    let first = format_suffixed_name(base, &first_suffix, MAX_ENTITY_NAME_BYTES);
    if !taken.contains(&first) {
        return first;
    }
    let mut n = 2usize;
    loop {
        let suffix = format!(" ({tag})-{n}");
        let candidate = format_suffixed_name(base, &suffix, MAX_ENTITY_NAME_BYTES);
        if !taken.contains(&candidate) {
            return candidate;
        }
        n += 1;
    }
}

pub fn collect_occupied_names(
    conn: &Connection,
    exclude_node_id: &str,
    include_catalog: bool,
    include_secrets: bool,
) -> Result<OccupiedNames> {
    let mut nodes =
        vec![conn.query_row("SELECT name FROM local_node WHERE id=1", [], |r| r.get(0))?];
    {
        let mut stmt = conn.prepare_cached("SELECT name FROM cluster_peers WHERE node_id != ?1")?;
        let rows = stmt.query_map([exclude_node_id], |r| r.get::<_, String>(0))?;
        for row in rows {
            nodes.push(row?);
        }
    }
    let mut providers = Vec::new();
    if include_catalog {
        let mut stmt = conn.prepare_cached(
            "SELECT p.id,p.name FROM llm_providers p WHERE p.archived_at IS NULL AND EXISTS (
                 SELECT 1 FROM sync_digests d WHERE d.scope='catalog'
                 AND d.item_key=json_array('llm_providers',p.id)) ORDER BY p.id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(NamedEntry {
                id: r.get(0)?,
                name: r.get(1)?,
            })
        })?;
        for row in rows {
            providers.push(row?);
        }
    }
    let mut mcp_servers = Vec::new();
    if include_secrets {
        let mut stmt = conn.prepare_cached(
            "SELECT m.id,m.name FROM mcp_servers m WHERE m.shared=1 AND m.deleted=0 AND EXISTS (
                 SELECT 1 FROM sync_digests d WHERE d.scope='secrets'
                 AND d.item_key=json_array('mcp_servers',m.id)) ORDER BY m.id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(NamedEntry {
                id: r.get(0)?,
                name: r.get(1)?,
            })
        })?;
        for row in rows {
            mcp_servers.push(row?);
        }
    }
    Ok(OccupiedNames {
        nodes,
        providers,
        mcp_servers,
    })
}

fn resolve_entity_collisions<T>(
    local_items: Vec<(String, String, T)>,
    remote_occupied: &[NamedEntry],
    node_name: &str,
    mut on_rename: impl FnMut(&str, &str, T) -> Result<()>,
) -> Result<Vec<EntryRename>> {
    if local_items.is_empty() || remote_occupied.is_empty() {
        return Ok(Vec::new());
    }
    let mut remote_by_name: HashMap<&str, HashSet<&str>> = HashMap::new();
    let mut taken: HashSet<String> = HashSet::new();
    for entry in remote_occupied {
        remote_by_name
            .entry(entry.name.as_str())
            .or_default()
            .insert(entry.id.as_str());
        taken.insert(entry.name.clone());
    }
    for (_, name, _) in &local_items {
        taken.insert(name.clone());
    }
    let mut renames = Vec::new();
    for (id, name, extra) in local_items {
        let collides = remote_by_name
            .get(name.as_str())
            .is_some_and(|ids| ids.iter().any(|rid| *rid != id.as_str()));
        if !collides {
            continue;
        }
        let new_name = unique_scoped_name(&name, node_name, &taken);
        taken.insert(new_name.clone());
        on_rename(&id, &new_name, extra)?;
        renames.push(EntryRename {
            id,
            from: name,
            to: new_name,
        });
    }
    Ok(renames)
}

fn resolve_join_collisions(
    tx: &mut DbTx<'_>,
    local: &mut LocalNode,
    occupied: &OccupiedNames,
) -> Result<JoinRenames> {
    let mut renamed = JoinRenames::default();

    // 1. Disambiguate newcomer node name first so catalog/MCP suffixes carry the final node name.
    let occupied_nodes: HashSet<&str> = occupied.nodes.iter().map(String::as_str).collect();
    if occupied_nodes.contains(local.name.as_str()) {
        let new_name = unique_node_name(&local.name, &occupied_nodes);
        let next_meta_seq = local.meta_seq + 1;
        tx.conn.execute(
            "UPDATE local_node SET name=?1, meta_seq=?2 WHERE id=1",
            params![new_name, next_meta_seq],
        )?;
        renamed.node = Some(NameRename {
            from: local.name.clone(),
            to: new_name.clone(),
        });
        local.name = new_name;
        local.meta_seq = next_meta_seq;
    }

    // 2. Disambiguate active LLM providers whose name collides with a different remote provider ID.
    let local_providers: Vec<(String, String, ())> = tx
        .conn
        .prepare_cached("SELECT id, name FROM llm_providers WHERE archived_at IS NULL ORDER BY id")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, ())))?
        .collect::<rusqlite::Result<_>>()?;
    renamed.providers = resolve_entity_collisions(
        local_providers,
        &occupied.providers,
        &local.name,
        |id, new_name, ()| {
            let ts = tx.tick_hlc()?;

            tx.conn.execute(
                "UPDATE llm_providers SET name=?2, name_ts=?3 WHERE id=?1",
                params![id, new_name, ts],
            )?;
            tx.stage_catalog();
            Ok(())
        },
    )?;

    // 3. Disambiguate non-deleted MCP servers (both shared and local-only) against incoming shared MCPs.
    let local_mcps: Vec<(String, String, bool)> = tx
        .conn
        .prepare_cached("SELECT id, name, shared FROM mcp_servers WHERE deleted = 0 ORDER BY id")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0)))?
        .collect::<rusqlite::Result<_>>()?;
    renamed.mcp_servers = resolve_entity_collisions(
        local_mcps,
        &occupied.mcp_servers,
        &local.name,
        |id, new_name, shared| {
            let ts = tx.tick_hlc()?;
            if shared {
                tx.conn.execute(
                    "UPDATE mcp_servers SET name=?2, name_ts=?3, revision=revision+1 WHERE id=?1",
                    params![id, new_name, ts],
                )?;
                tx.stage_catalog();
            } else {
                tx.conn.execute(
                    "UPDATE mcp_servers SET name=?2, name_ts=?3, revision=revision+1 WHERE id=?1",
                    params![id, new_name, ts],
                )?;
            }
            Ok(())
        },
    )?;

    Ok(renamed)
}

fn clear_cluster_state_tables(tx: &DbTx<'_>) -> Result<()> {
    // Capture any pending changes while their origin proofs still match this membership.
    super::records::flush(tx)?;
    let conn = tx.conn;
    for table in [
        "local_admin_vault",
        "gov_events",
        "gov_admins",
        "gov_nodes",
        "gov_consumed_tickets",
        "gov_ext_approvals",
        "cluster_peers",
        "peer_gov_cursors",
    ] {
        conn.execute(&format!("DELETE FROM {table}"), [])?;
    }
    crate::mcp::oauth::clear_all_pending_refreshes(conn)?;
    Ok(())
}

fn set_record_publication(
    tx: &DbTx<'_>,
    allowed: &DataScopes,
    import_existing: bool,
) -> Result<()> {
    // Include join-time renames and rebound proofs in the keys covered by this decision.
    super::records::flush(tx)?;
    let sessions = allowed.sessions_read && allowed.sessions_write;
    let scopes = [
        ("workspace", sessions),
        ("calls", sessions),
        ("catalog", allowed.catalog_read && allowed.catalog_write),
        ("secrets", allowed.secrets_read && allowed.secrets_write),
    ];
    for (scope, can_share) in scopes {
        if !can_share {
            super::records::clear_scope(tx, scope)?;
        }
    }
    if import_existing {
        for (scope, can_share) in scopes {
            if can_share {
                super::records::restore_scope(tx, scope)?;
            }
        }
    }
    Ok(())
}

pub fn apply_init_cluster(
    tx: &mut DbTx<'_>,
    cluster_id: String,
    root_pubkey: TaggedPubKey,
    admin_vault: LocalAdminVaultRecord,
    genesis_events: &[SignedGovEvent],
    ceiling: &LocalCapCeiling,
) -> Result<i64> {
    let local = load_local_node(tx.conn)?;
    if local.is_clustered() {
        return Err(Error::conflict(
            "node already belongs to a cluster; leave the current cluster first",
        ));
    }
    let next_gen = local.membership_gen + 1;
    clear_cluster_state_tables(tx)?;
    tx.conn.execute(
        "UPDATE local_node
         SET cluster_id=?1, root_pubkey_alg=?2, root_pubkey=?3,
             membership_gen=?4, gov_rev=0, effective_read_mask=0
         WHERE id=1",
        params![
            cluster_id,
            root_pubkey.alg as i64,
            root_pubkey.bytes,
            next_gen,
        ],
    )?;
    tx.conn.execute(
        "INSERT INTO local_admin_vault(
            admin_key_id, cluster_id, alg, public_key, vault_envelope, next_admin_seq, created_at
         ) VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            admin_vault.admin_key_id,
            admin_vault.cluster_id,
            admin_vault.public_key.alg as i64,
            admin_vault.public_key.bytes,
            admin_vault.vault_envelope,
            admin_vault.next_admin_seq as i64,
            admin_vault.created_at,
        ],
    )?;
    gov::verify_and_insert_gov_events(tx, &cluster_id, &root_pubkey, genesis_events)?;
    let self_gov = gov::load_gov_node(tx.conn, &local.node_id)?
        .filter(|n| n.is_active())
        .ok_or_else(|| Error::internal("genesis governance failed to admit local node"))?;
    tx.conn.execute(
        "UPDATE local_node SET effective_read_mask=?1 WHERE id=1",
        [self_gov.acl.data.read_mask()],
    )?;
    let allowed = ceiling.apply_to_self_acl(&self_gov.acl).data;
    if allowed.sessions_write {
        super::proofs::bind_local_records(tx)?;
    }
    set_record_publication(tx, &allowed, false)?;
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok(next_gen)
}

#[allow(
    clippy::too_many_arguments,
    reason = "atomic cluster join transaction writing identity, root trust, and initial governance state"
)]
pub fn apply_join_cluster(
    tx: &mut DbTx<'_>,
    cluster_id: String,
    root_pubkey: TaggedPubKey,
    issuer_peer: PeerInfo,
    bootstrap_peers: &[PeerInfo],
    gov_events: &[SignedGovEvent],
    occupied: Option<&OccupiedNames>,
    force: bool,
    import_existing: bool,
    ceiling: &LocalCapCeiling,
) -> Result<(bool, i64, JoinOutcome)> {
    let mut local = load_local_node(tx.conn)?;
    let cluster_changed =
        local.cluster_id != cluster_id || local.root_pubkey.as_ref() != Some(&root_pubkey);
    if cluster_changed && local.is_clustered() && !force {
        return Err(Error::conflict(
            "node already belongs to another cluster; pass force=true to switch clusters",
        ));
    }
    let old_scopes = if cluster_changed && import_existing {
        gov::self_effective_acl(tx, ceiling)?.data
    } else {
        DataScopes::none()
    };
    let next_gen = if cluster_changed {
        let next_gen = local.membership_gen + 1;
        clear_cluster_state_tables(tx)?;
        if local.is_clustered() && import_existing {
            // Force-switch imports must reproject records signed for the previous cluster.
            super::records::clear_scope(tx, "workspace")?;
            super::records::clear_scope(tx, "calls")?;
        }
        tx.conn.execute(
            "UPDATE local_node
             SET cluster_id=?1, root_pubkey_alg=?2, root_pubkey=?3,
                 membership_gen=?4, gov_rev=0, effective_read_mask=0
             WHERE id=1",
            params![
                cluster_id,
                root_pubkey.alg as i64,
                root_pubkey.bytes,
                next_gen,
            ],
        )?;
        local.cluster_id = cluster_id.clone();
        local.root_pubkey = Some(root_pubkey.clone());
        local.membership_gen = next_gen;
        next_gen
    } else {
        local.membership_gen
    };

    gov::verify_and_insert_gov_events(tx, &cluster_id, &root_pubkey, gov_events)?;
    let self_gov = gov::load_gov_node(tx.conn, &local.node_id)?
        .filter(|n| {
            n.is_active()
                && n.node_pq_pubkey == local.node_pq_pubkey
                && n.iroh_endpoint_id == local.iroh_endpoint_id
        })
        .ok_or_else(|| Error::forbidden("governance log does not admit this node identity"))?;

    let renamed = if cluster_changed {
        let effective = ceiling.apply_to_self_acl(&self_gov.acl).data;
        let renamed = if let Some(occ) = occupied {
            let scoped = OccupiedNames {
                nodes: occ.nodes.clone(),
                providers: if effective.catalog_read {
                    occ.providers.clone()
                } else {
                    Vec::new()
                },
                mcp_servers: if effective.secrets_read {
                    occ.mcp_servers.clone()
                } else {
                    Vec::new()
                },
            };
            resolve_join_collisions(tx, &mut local, &scoped)?
        } else {
            JoinRenames::default()
        };
        if effective.sessions_write {
            // Locally authored inputs can still be used on this node after a private join.
            super::proofs::bind_local_records(tx)?;
        }
        let allowed = effective.intersect(&old_scopes);
        set_record_publication(tx, &allowed, import_existing)?;
        renamed
    } else {
        JoinRenames::default()
    };

    let now = crate::utc::now_ms();
    upsert_peer(tx, &local.node_id, &issuer_peer, now, true)?;
    for bp in bootstrap_peers {
        if bp.node_id != local.node_id
            && bp.node_id != issuer_peer.node_id
            && validate_peer_fields(bp).is_ok()
        {
            let _ = upsert_peer(tx, &local.node_id, bp, now, true);
        }
    }
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok((
        cluster_changed,
        next_gen,
        JoinOutcome {
            cluster_id,
            peer: issuer_peer,
            preset: self_gov.preset,
            acl: self_gov.acl,
            expires_at: self_gov.expires_at,
            renamed,
        },
    ))
}

pub fn apply_leave(tx: &mut DbTx<'_>) -> Result<(i64, LocalNode)> {
    let local = load_local_node(tx.conn)?;
    let next_gen = local.membership_gen + 1;
    clear_cluster_state_tables(tx)?;
    tx.conn.execute(
        "UPDATE local_node
         SET cluster_id='', root_pubkey_alg=0, root_pubkey=X'',
             membership_gen=?1, gov_rev=0, effective_read_mask=0
         WHERE id=1",
        params![next_gen],
    )?;
    if local.is_clustered() {
        super::proofs::bind_local_records(tx)?;
        set_record_publication(tx, &DataScopes::none(), false)?;
    }
    tx.stage_peers_changed();
    let updated = load_local_node(tx.conn)?;
    Ok((next_gen, updated))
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

pub fn upsert_peer_if_gen(
    tx: &mut DbTx<'_>,
    self_node_id: &str,
    peer: &PeerInfo,
    now: i64,
    direct: bool,
    expected_gen: i64,
) -> Result<bool> {
    upsert_peer_if_gen_with_live(tx, self_node_id, peer, now, direct, None, expected_gen)
}

pub fn upsert_peer_if_gen_with_live(
    tx: &mut DbTx<'_>,
    self_node_id: &str,
    peer: &PeerInfo,
    now: i64,
    direct: bool,
    observed_direct: Option<SocketAddr>,
    expected_gen: i64,
) -> Result<bool> {
    let current_gen: i64 = tx.conn.query_row(
        "SELECT membership_gen FROM local_node WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    if current_gen != expected_gen {
        return Ok(false);
    }
    upsert_peer_with_live(tx, self_node_id, peer, now, direct, observed_direct)
}

pub fn upsert_peer(
    tx: &mut DbTx<'_>,
    self_node_id: &str,
    peer: &PeerInfo,
    now: i64,
    direct: bool,
) -> Result<bool> {
    upsert_peer_with_live(tx, self_node_id, peer, now, direct, None)
}

pub fn upsert_peer_with_live(
    tx: &mut DbTx<'_>,
    self_node_id: &str,
    peer: &PeerInfo,
    now: i64,
    direct: bool,
    observed_direct: Option<SocketAddr>,
) -> Result<bool> {
    let conn = tx.conn;
    if peer.node_id == self_node_id || !is_valid_node_id(&peer.node_id) {
        return Ok(false);
    }
    if !is_peer_active_in_gov(conn, &peer.node_id)? {
        return Ok(false);
    }
    if validate_peer_fields(peer).is_err() {
        return Ok(false);
    }
    let mut incoming_addrs = peer.addrs.clone();
    if let Some(sa) = observed_direct
        && sa.port() > 0
    {
        incoming_addrs.push(format!("ip:{sa}"));
    }
    let sanitized_addrs = sanitize_addrs(&incoming_addrs);

    let existing: Option<(i64, String, i64, String)> = conn
        .prepare_cached(
            "SELECT meta_seq, addrs_json, addrs_ts, domain FROM cluster_peers WHERE node_id=?",
        )?
        .query_row([&peer.node_id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .optional()?;

    let incoming_ts = if direct {
        now
    } else {
        peer.addrs_ts.max(0).min(now)
    };
    let direct_seen = if direct { now } else { 0 };

    match existing {
        None => {
            if !direct {
                let peer_count: i64 =
                    conn.query_row("SELECT count(*) FROM cluster_peers", [], |r| r.get(0))?;
                if peer_count >= MAX_CLUSTER_PEERS as i64 {
                    return Ok(false);
                }
            }
            let addrs_json = serde_json::to_string(&sanitized_addrs)
                .map_err(|e| Error::internal(format!("failed to encode peer addrs: {e}")))?;
            let ts = if sanitized_addrs.is_empty() {
                0
            } else {
                incoming_ts
            };
            conn.execute(
                "INSERT INTO cluster_peers(node_id,name,description,domain,os,arch,meta_seq,addrs_json,addrs_ts,last_seen_at)
                 VALUES(?,?,?,?,?,?,?,?,?,?)",
                params![
                    peer.node_id,
                    peer.name,
                    peer.description,
                    peer.domain,
                    peer.os,
                    peer.arch,
                    peer.meta_seq,
                    addrs_json,
                    ts,
                    direct_seen
                ],
            )?;
            tx.stage_peers_changed();
            Ok(true)
        }
        Some((old_seq, old_addrs, old_addrs_ts, old_domain)) => {
            let take_addrs = !sanitized_addrs.is_empty()
                && (direct
                    || old_addrs == "[]"
                    || peer.meta_seq > old_seq
                    || (peer.meta_seq == old_seq && incoming_ts > old_addrs_ts));
            let merged_addrs_json = if take_addrs {
                let mut merged = sanitized_addrs;
                // Preserve cached global direct IPs if the incoming snapshot has none
                // (e.g. a 1:1 NAT cloud VPS restarted while STUN/iroh was unreachable).
                if !has_global_direct_ip(&merged)
                    && let Ok(prev_list) = serde_json::from_str::<Vec<String>>(&old_addrs)
                {
                    let mut kept = 0usize;
                    for prev in prev_list {
                        if let Some(raw) = prev.strip_prefix("ip:")
                            && let Ok(sa) = raw.parse::<SocketAddr>()
                            && is_global_ip(sa.ip())
                        {
                            merged.push(prev);
                            kept += 1;
                            if kept >= 2 {
                                break;
                            }
                        }
                    }
                    merged = sanitize_addrs(&merged);
                }
                serde_json::to_string(&merged)
                    .map_err(|e| Error::internal(format!("failed to encode peer addrs: {e}")))?
            } else {
                old_addrs.clone()
            };
            let next_ts = if take_addrs {
                incoming_ts.max(old_addrs_ts)
            } else {
                old_addrs_ts
            };
            let domain_changed = peer.meta_seq > old_seq && peer.domain != old_domain;
            if peer.meta_seq > old_seq {
                conn.execute(
                    "UPDATE cluster_peers
                     SET name=?2, description=?3, domain=?4, os=?5, arch=?6, meta_seq=?7, addrs_json=?8, addrs_ts=?9,
                         last_seen_at=CASE WHEN ?10>0 THEN max(last_seen_at, ?10) ELSE last_seen_at END
                     WHERE node_id=?1",
                    params![
                        peer.node_id,
                        peer.name,
                        peer.description,
                        peer.domain,
                        peer.os,
                        peer.arch,
                        peer.meta_seq,
                        merged_addrs_json,
                        next_ts,
                        direct_seen
                    ],
                )?;
                Ok(merged_addrs_json != old_addrs || domain_changed)
            } else if take_addrs || direct {
                conn.execute(
                    "UPDATE cluster_peers
                     SET addrs_json=?2, addrs_ts=?3,
                         last_seen_at=CASE WHEN ?4>0 THEN max(last_seen_at, ?4) ELSE last_seen_at END
                     WHERE node_id=?1",
                    params![peer.node_id, merged_addrs_json, next_ts, direct_seen],
                )?;
                Ok(merged_addrs_json != old_addrs)
            } else {
                Ok(false)
            }
        }
    }
}

fn peer_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<PeerInfo> {
    let addrs_raw: String = r.get(7)?;
    let addrs: Vec<String> = serde_json::from_str(&addrs_raw).unwrap_or_default();
    Ok(PeerInfo {
        node_id: r.get(0)?,
        iroh_endpoint_id: r.get::<_, Option<String>>(10)?.unwrap_or_default(),
        name: r.get(1)?,
        description: r.get(2)?,
        domain: r.get(3)?,
        os: r.get(4)?,
        arch: r.get(5)?,
        meta_seq: r.get(6)?,
        addrs,
        addrs_ts: r.get(8)?,
        last_seen_at: r.get(9)?,
    })
}

pub fn get_peer(conn: &Connection, node_id: &str) -> Result<Option<PeerInfo>> {
    Ok(conn
        .prepare_cached(
            "SELECT p.node_id, p.name, p.description, p.domain, p.os, p.arch, p.meta_seq,
                    p.addrs_json, p.addrs_ts, p.last_seen_at, g.iroh_endpoint_id
             FROM cluster_peers p
             LEFT JOIN gov_nodes g ON g.node_id = p.node_id
             WHERE p.node_id=?1",
        )?
        .query_row([node_id], peer_from_row)
        .optional()?)
}

pub fn count_peers(conn: &Connection) -> Result<usize> {
    let count: i64 = conn
        .prepare_cached("SELECT count(*) FROM cluster_peers")?
        .query_row([], |r| r.get(0))?;
    Ok(usize::try_from(count).unwrap_or(0))
}

pub fn list_peers(conn: &Connection) -> Result<Vec<PeerInfo>> {
    let mut stmt = conn.prepare_cached(
        "SELECT p.node_id, p.name, p.description, p.domain, p.os, p.arch, p.meta_seq,
                p.addrs_json, p.addrs_ts, p.last_seen_at, g.iroh_endpoint_id
         FROM cluster_peers p
         LEFT JOIN gov_nodes g ON g.node_id = p.node_id
         ORDER BY p.name, p.node_id",
    )?;
    let rows = stmt
        .query_map([], peer_from_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

pub enum ResolvedNode {
    Local { name: String },
    Remote(PeerInfo),
}

pub fn resolve_node_target(
    conn: &Connection,
    target: &str,
) -> std::result::Result<ResolvedNode, (&'static str, String)> {
    let (local_id, local_name): (String, String) = conn
        .prepare_cached("SELECT node_id, name FROM local_node WHERE id=1")
        .and_then(|mut stmt| stmt.query_row([], |r| Ok((r.get(0)?, r.get(1)?))))
        .map_err(|e| ("EIO", e.to_string()))?;
    if target == local_id {
        return Ok(ResolvedNode::Local { name: local_name });
    }
    let by_id = |id: &str| get_peer(conn, id).map_err(|e| ("EIO", e.to_string()));
    if let Some(peer) = by_id(target)? {
        return Ok(ResolvedNode::Remote(peer));
    }
    let mut stmt = conn
        .prepare_cached("SELECT node_id FROM cluster_peers WHERE name=?1 COLLATE NOCASE LIMIT 2")
        .map_err(|e| ("EIO", e.to_string()))?;
    let mut ids = stmt
        .query_map([target], |r| r.get::<_, String>(0))
        .map_err(|e| ("EIO", e.to_string()))?;
    let first = ids.next().transpose().map_err(|e| ("EIO", e.to_string()))?;
    if let Some(id) = first {
        if target.eq_ignore_ascii_case(&local_name)
            || ids
                .next()
                .transpose()
                .map_err(|e| ("EIO", e.to_string()))?
                .is_some()
        {
            return Err((
                "ENODEAMBIGUOUS",
                format!("ambiguous node name '{target}'; specify node id"),
            ));
        }
        if let Some(peer) = by_id(&id)? {
            return Ok(ResolvedNode::Remote(peer));
        }
    } else if target.eq_ignore_ascii_case(&local_name) {
        return Ok(ResolvedNode::Local { name: local_name });
    }
    Err(("ENODENOTFOUND", format!("node not found: {target}")))
}

pub fn list_cluster_nodes(
    conn: &Connection,
    net: &crate::cluster::net::ClusterNet,
) -> Result<Vec<serde_json::Value>> {
    let local = load_local_node(conn)?;
    let ceiling = net.local_cap_ceiling();
    let self_acl = gov::self_effective_acl(conn, ceiling)?;
    let self_preset =
        gov::load_gov_node(conn, &local.node_id)?.map_or(AclPreset::Admin, |n| n.preset);
    let peers = list_peers(conn)?;
    let gov_map: HashMap<String, gov::GovNodeRecord> = gov::list_gov_nodes(conn)?
        .into_iter()
        .map(|g| (g.node_id.clone(), g))
        .collect();
    let mut nodes = Vec::with_capacity(1 + peers.len());
    nodes.push((
        local.name.clone(),
        local.node_id.clone(),
        serde_json::json!({
            "id": local.node_id,
            "name": local.name,
            "description": local.description,
            "os": current_os(),
            "arch": current_arch(),
            "online": true,
            "role": self_preset.as_str(),
            "exec_run": self_acl.exec.run,
            "capabilities": {
                "fs": ceiling.allowed_provide.fs,
                "http": ceiling.allowed_provide.http,
                "proc": ceiling.allowed_provide.proc,
                "mcp": ceiling.allowed_provide.mcp,
                "mygo_api": ceiling.allowed_provide.mygo_api,
                "ext": ceiling.allowed_provide.ext,
            },
        }),
    ));
    let no_ceiling = LocalCapCeiling::default();
    for peer in peers {
        let Some(g) = gov_map.get(&peer.node_id) else {
            continue;
        };
        if !g.is_active() {
            continue;
        }
        let online = net.is_peer_online(&peer.node_id);
        let caps = gov::effective_remote_capabilities(
            &self_acl,
            &g.acl,
            &local.node_id,
            &peer.node_id,
            &no_ceiling,
        );
        nodes.push((
            peer.name.clone(),
            peer.node_id.clone(),
            serde_json::json!({
                "id": peer.node_id,
                "name": peer.name,
                "description": peer.description,
                "os": peer.os,
                "arch": peer.arch,
                "online": online,
                "role": g.preset.as_str(),
                "exec_run": g.acl.exec.run,
                "capabilities": caps,
            }),
        ));
    }
    nodes.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok(nodes.into_iter().map(|(_, _, v)| v).collect())
}

pub fn sample_peers_for_pex(mut peers: Vec<PeerInfo>, limit: usize) -> Vec<PeerInfo> {
    if limit == 0 {
        peers.clear();
        return peers;
    }
    if peers.len() <= limit {
        return peers;
    }
    peers.sort_by(|a, b| {
        b.last_seen_at
            .cmp(&a.last_seen_at)
            .then_with(|| b.addrs_ts.cmp(&a.addrs_ts))
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
    let recent = limit / 2;
    let rest = &mut peers[recent..];
    let need = limit - recent;
    let mut rand_buf = [0u8; 8];
    for i in 0..need {
        let span = rest.len() - i;
        let offset = if getrandom::fill(&mut rand_buf).is_ok() {
            (u64::from_le_bytes(rand_buf) as usize) % span
        } else {
            0
        };
        rest.swap(i, i + offset);
    }
    peers.truncate(limit);
    peers
}

pub fn is_peer_active_in_gov(conn: &Connection, node_id: &str) -> Result<bool> {
    let Some(g) = gov::load_gov_node(conn, node_id)? else {
        return Ok(false);
    };
    Ok(g.is_active())
}

pub fn purge_peer_local_records(tx: &mut DbTx<'_>, node_id: &str) -> Result<bool> {
    let changed = tx
        .conn
        .execute("DELETE FROM cluster_peers WHERE node_id=?", [node_id])?;
    tx.conn.execute(
        "DELETE FROM peer_gov_cursors WHERE peer_node_id=?",
        [node_id],
    )?;
    crate::mcp::oauth::clear_pending_refreshes_for_coordinator(tx.conn, node_id)?;
    if changed > 0 {
        tx.stage_peers_changed();
    }
    Ok(changed > 0)
}
