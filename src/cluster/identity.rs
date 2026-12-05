use std::{
    collections::{HashMap, HashSet},
    fs,
    net::SocketAddr,
};

use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use iroh::{EndpointAddr, EndpointId, RelayUrl, SecretKey};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::{Error, Result, store::DbTx};

const INVITE_PREFIX: &str = "mygo-cluster-v1:";
pub const MAX_CLUSTER_PEERS: usize = 256;
pub const MAX_PEX_PEERS: usize = 64;
const MAX_ADDRS_PER_PEER: usize = 16;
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
    pub peer: PeerInfo,
    pub renamed: JoinRenames,
}

#[derive(Clone)]
pub struct LocalNode {
    pub secret_key: [u8; 32],
    pub node_id: String,
    pub cluster_secret: [u8; 32],
    pub name: String,
    pub description: String,
    pub db_epoch: String,
    pub meta_seq: i64,
    pub membership_gen: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PeerInfo {
    pub node_id: String,
    pub name: String,
    pub description: String,
    pub os: String,
    pub arch: String,
    pub meta_seq: i64,
    pub addrs: Vec<String>,
    #[serde(default)]
    pub addrs_ts: i64,
    #[serde(default)]
    pub last_seen_at: i64,
}

#[derive(Serialize, Deserialize)]
struct InvitePayload {
    cluster_secret: String,
    node: PeerInfo,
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

fn validate_peer_fields(peer: &PeerInfo) -> Result<()> {
    validate_node_name(&peer.name)?;
    validate_node_description(&peer.description)?;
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
    let mut secret_key = [0u8; 32];
    getrandom::fill(&mut secret_key).map_err(|_| Error::internal("entropy unavailable"))?;
    let key = SecretKey::from_bytes(&secret_key);
    let node_id = key.public().to_string();
    let mut cluster_secret = [0u8; 32];
    getrandom::fill(&mut cluster_secret).map_err(|_| Error::internal("entropy unavailable"))?;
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
            id,secret_key,node_id,cluster_secret,name,description,db_epoch,
            meta_seq,membership_gen,catalog_rev
         ) VALUES(1,?,?,?,?,?,?,1,1,0)",
        params![
            secret_key.as_slice(),
            node_id,
            cluster_secret.as_slice(),
            name,
            "",
            db_epoch,
        ],
    )?;
    Ok(())
}

pub fn load_local_node(conn: &Connection) -> Result<LocalNode> {
    conn.query_row(
        "SELECT secret_key,node_id,cluster_secret,name,description,db_epoch,meta_seq,membership_gen
         FROM local_node WHERE id=1",
        [],
        |r| {
            let sk: Vec<u8> = r.get(0)?;
            let cs: Vec<u8> = r.get(2)?;
            let secret_key: [u8; 32] = sk.try_into().map_err(|_| {
                rusqlite::Error::InvalidColumnType(0, "secret_key".into(), rusqlite::types::Type::Blob)
            })?;
            let cluster_secret: [u8; 32] = cs.try_into().map_err(|_| {
                rusqlite::Error::InvalidColumnType(
                    2,
                    "cluster_secret".into(),
                    rusqlite::types::Type::Blob,
                )
            })?;
            Ok(LocalNode {
                secret_key,
                node_id: r.get(1)?,
                cluster_secret,
                name: r.get(3)?,
                description: r.get(4)?,
                db_epoch: r.get(5)?,
                meta_seq: r.get(6)?,
                membership_gen: r.get(7)?,
            })
        },
    )
    .map_err(Into::into)
}

pub fn update_self_meta(
    conn: &Connection,
    name: Option<String>,
    description: Option<String>,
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
    conn.execute(
        "UPDATE local_node SET name=?1, description=?2, meta_seq=meta_seq+1 WHERE id=1",
        params![next_name, next_desc],
    )?;
    load_local_node(conn)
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

pub fn decode_endpoint_addr(node_id: &str, addrs: &[String]) -> Result<EndpointAddr> {
    let id: EndpointId = node_id
        .parse()
        .map_err(|_| Error::bad("invalid peer node_id"))?;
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
    let mut out = Vec::new();
    for a in addrs {
        if a.len() > 512 {
            continue;
        }
        let valid = a
            .strip_prefix("relay:")
            .is_some_and(|r| r.parse::<RelayUrl>().is_ok())
            || a.strip_prefix("ip:")
                .is_some_and(|ip| ip.parse::<SocketAddr>().is_ok());
        if valid && seen.insert(a.clone()) {
            out.push(a.clone());
            if out.len() >= MAX_ADDRS_PER_PEER {
                break;
            }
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

pub fn self_peer_info(local: &LocalNode, addr: &EndpointAddr) -> PeerInfo {
    let now = chrono::Utc::now().timestamp_millis();
    PeerInfo {
        node_id: local.node_id.clone(),
        name: local.name.clone(),
        description: local.description.clone(),
        os: current_os().to_owned(),
        arch: current_arch().to_owned(),
        meta_seq: local.meta_seq,
        addrs: sanitize_addrs(&encode_endpoint_addrs(addr)),
        addrs_ts: now,
        last_seen_at: now,
    }
}

pub fn encode_invite(local: &LocalNode, addr: &EndpointAddr) -> Result<String> {
    let payload = InvitePayload {
        cluster_secret: BASE64_URL_SAFE_NO_PAD.encode(local.cluster_secret),
        node: self_peer_info(local, addr),
    };
    let json = serde_json::to_vec(&payload)
        .map_err(|e| Error::internal(format!("failed to encode invite: {e}")))?;
    Ok(format!(
        "{INVITE_PREFIX}{}",
        BASE64_URL_SAFE_NO_PAD.encode(json)
    ))
}

pub fn decode_invite(invite: &str) -> Result<([u8; 32], PeerInfo)> {
    let encoded = invite
        .trim()
        .strip_prefix(INVITE_PREFIX)
        .ok_or_else(|| Error::bad("invalid cluster invite format"))?;
    if encoded.len() > 32 * 1024 {
        return Err(Error::bad("cluster invite is too large"));
    }
    let raw = BASE64_URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| Error::bad("invalid cluster invite encoding"))?;
    let mut payload: InvitePayload =
        serde_json::from_slice(&raw).map_err(|_| Error::bad("invalid cluster invite payload"))?;
    let secret_vec = BASE64_URL_SAFE_NO_PAD
        .decode(&payload.cluster_secret)
        .map_err(|_| Error::bad("invalid cluster secret in invite"))?;
    let secret: [u8; 32] = secret_vec
        .try_into()
        .map_err(|_| Error::bad("invalid cluster secret length"))?;
    payload
        .node
        .node_id
        .parse::<EndpointId>()
        .map_err(|_| Error::bad("invalid node_id in invite"))?;
    validate_peer_fields(&payload.node)?;
    payload.node.addrs = sanitize_addrs(&payload.node.addrs);
    if payload.node.addrs.is_empty() {
        return Err(Error::bad("cluster invite contains no valid endpoint address"));
    }
    Ok((secret, payload.node))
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

pub fn collect_occupied_names(conn: &Connection, exclude_node_id: &str) -> Result<OccupiedNames> {
    let local = load_local_node(conn)?;
    let mut nodes = vec![local.name];
    {
        let mut stmt = conn.prepare_cached("SELECT name FROM cluster_peers WHERE node_id != ?1")?;
        let rows = stmt.query_map([exclude_node_id], |r| r.get::<_, String>(0))?;
        for row in rows {
            nodes.push(row?);
        }
    }
    let mut providers = Vec::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT id, name FROM llm_providers WHERE archived_at IS NULL ORDER BY id",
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
    {
        let mut stmt = conn.prepare_cached(
            "SELECT id, name FROM mcp_servers WHERE shared = 1 AND deleted = 0 ORDER BY id",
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
    let local_providers: Vec<(String, String)> = {
        let mut stmt = tx.conn.prepare_cached(
            "SELECT id, name FROM llm_providers WHERE archived_at IS NULL ORDER BY id",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        out
    };
    if !local_providers.is_empty() && !occupied.providers.is_empty() {
        let mut remote_by_name: HashMap<&str, HashSet<&str>> = HashMap::new();
        let mut taken: HashSet<String> = HashSet::new();
        for entry in &occupied.providers {
            remote_by_name
                .entry(entry.name.as_str())
                .or_default()
                .insert(entry.id.as_str());
            taken.insert(entry.name.clone());
        }
        for (_, name) in &local_providers {
            taken.insert(name.clone());
        }
        for (id, name) in local_providers {
            let collides = remote_by_name
                .get(name.as_str())
                .is_some_and(|ids| ids.iter().any(|rid| *rid != id.as_str()));
            if !collides {
                continue;
            }
            let new_name = unique_scoped_name(&name, &local.name, &taken);
            taken.insert(new_name.clone());
            let ts = tx.tick_hlc()?;
            let rev = crate::cluster::ledger::next_catalog_rev(tx.conn)?;
            tx.conn.execute(
                "UPDATE llm_providers SET name=?2, name_ts=?3, sync_rev=?4 WHERE id=?1",
                params![id, new_name, ts, rev],
            )?;
            tx.stage_catalog();
            renamed.providers.push(EntryRename {
                id,
                from: name,
                to: new_name,
            });
        }
    }

    // 3. Disambiguate non-deleted MCP servers (both shared and local-only) against incoming shared MCPs.
    let local_mcps: Vec<(String, String, bool)> = {
        let mut stmt = tx
            .conn
            .prepare_cached("SELECT id, name, shared FROM mcp_servers WHERE deleted = 0 ORDER BY id")?;
        let rows = stmt.query_map([], |r| {
            let shared: i64 = r.get(2)?;
            Ok((r.get(0)?, r.get(1)?, shared != 0))
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        out
    };
    if !local_mcps.is_empty() && !occupied.mcp_servers.is_empty() {
        let mut remote_by_name: HashMap<&str, HashSet<&str>> = HashMap::new();
        let mut taken: HashSet<String> = HashSet::new();
        for entry in &occupied.mcp_servers {
            remote_by_name
                .entry(entry.name.as_str())
                .or_default()
                .insert(entry.id.as_str());
            taken.insert(entry.name.clone());
        }
        for (_, name, _) in &local_mcps {
            taken.insert(name.clone());
        }
        for (id, name, shared) in local_mcps {
            let collides = remote_by_name
                .get(name.as_str())
                .is_some_and(|ids| ids.iter().any(|rid| *rid != id.as_str()));
            if !collides {
                continue;
            }
            let new_name = unique_scoped_name(&name, &local.name, &taken);
            taken.insert(new_name.clone());
            let ts = tx.tick_hlc()?;
            if shared {
                let rev = crate::cluster::ledger::next_catalog_rev(tx.conn)?;
                tx.conn.execute(
                    "UPDATE mcp_servers SET name=?2, name_ts=?3, revision=revision+1, sync_rev=?4 WHERE id=?1",
                    params![id, new_name, ts, rev],
                )?;
                tx.stage_catalog();
            } else {
                tx.conn.execute(
                    "UPDATE mcp_servers SET name=?2, name_ts=?3, revision=revision+1 WHERE id=?1",
                    params![id, new_name, ts],
                )?;
            }
            renamed.mcp_servers.push(EntryRename {
                id,
                from: name,
                to: new_name,
            });
        }
    }

    Ok(renamed)
}

pub fn apply_join(
    tx: &mut DbTx<'_>,
    new_secret: [u8; 32],
    peer: PeerInfo,
    occupied: &OccupiedNames,
    force: bool,
) -> Result<(bool, i64, [u8; 32], JoinOutcome)> {
    let mut local = load_local_node(tx.conn)?;
    let secret_changed = local.cluster_secret != new_secret;
    let (next_gen, renamed) = if secret_changed {
        let has_peers: bool = tx.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM cluster_peers)",
            [],
            |r| r.get(0),
        )?;
        if has_peers && !force {
            return Err(Error::conflict(
                "node already belongs to another cluster; pass force=true to switch clusters",
            ));
        }
        let next_gen = local.membership_gen + 1;
        tx.conn.execute(
            "UPDATE local_node SET cluster_secret=?1, membership_gen=?2 WHERE id=1",
            params![new_secret.as_slice(), next_gen],
        )?;
        tx.conn.execute("DELETE FROM cluster_peers", [])?;
        tx.conn.execute("DELETE FROM cluster_peer_states", [])?;
        tx.conn.execute("DELETE FROM peer_catalog_cursors", [])?;
        crate::mcp::oauth::clear_all_pending_refreshes(tx.conn)?;
        let renamed = resolve_join_collisions(tx, &mut local, occupied)?;
        tx.stage_peers_changed();
        (next_gen, renamed)
    } else {
        (local.membership_gen, JoinRenames::default())
    };
    if is_peer_revoked(tx.conn, &peer.node_id)? {
        admit_peer_state(tx, &peer.node_id)?;
    }
    let now = chrono::Utc::now().timestamp_millis();
    upsert_peer(tx, &local.node_id, &peer, now, true)?;
    Ok((secret_changed, next_gen, new_secret, JoinOutcome { peer, renamed }))
}

pub fn apply_leave(tx: &mut DbTx<'_>) -> Result<(i64, [u8; 32], LocalNode)> {
    let local = load_local_node(tx.conn)?;
    let mut new_secret = [0u8; 32];
    getrandom::fill(&mut new_secret).map_err(|_| Error::internal("entropy unavailable"))?;
    let next_gen = local.membership_gen + 1;
    tx.conn.execute(
        "UPDATE local_node SET cluster_secret=?1, membership_gen=?2 WHERE id=1",
        params![new_secret.as_slice(), next_gen],
    )?;
    tx.conn.execute("DELETE FROM cluster_peers", [])?;
    tx.conn.execute("DELETE FROM cluster_peer_states", [])?;
    tx.conn.execute("DELETE FROM peer_catalog_cursors", [])?;
    crate::mcp::oauth::clear_all_pending_refreshes(tx.conn)?;
    tx.stage_peers_changed();
    let updated = load_local_node(tx.conn)?;
    Ok((next_gen, new_secret, updated))
}

pub fn assert_membership_gen(conn: &Connection, expected_gen: i64) -> Result<()> {
    let current_gen: i64 =
        conn.query_row("SELECT membership_gen FROM local_node WHERE id=1", [], |r| {
            r.get(0)
        })?;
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
    let current_gen: i64 =
        tx.conn
            .query_row("SELECT membership_gen FROM local_node WHERE id=1", [], |r| {
                r.get(0)
            })?;
    if current_gen != expected_gen {
        return Ok(false);
    }
    upsert_peer(tx, self_node_id, peer, now, direct)
}

pub fn upsert_peer(
    tx: &mut DbTx<'_>,
    self_node_id: &str,
    peer: &PeerInfo,
    now: i64,
    direct: bool,
) -> Result<bool> {
    let conn = tx.conn;
    if peer.node_id == self_node_id || peer.node_id.parse::<EndpointId>().is_err() {
        return Ok(false);
    }
    if is_peer_revoked(conn, &peer.node_id)? {
        return Ok(false);
    }
    if validate_peer_fields(peer).is_err() {
        return Ok(false);
    }
    let sanitized_addrs = sanitize_addrs(&peer.addrs);
    let addrs_json = serde_json::to_string(&sanitized_addrs)
        .map_err(|e| Error::internal(format!("failed to encode peer addrs: {e}")))?;

    let existing: Option<(i64, String, i64)> = conn
        .prepare_cached("SELECT meta_seq, addrs_json, addrs_ts FROM cluster_peers WHERE node_id=?")?
        .query_row([&peer.node_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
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
            let ts = if sanitized_addrs.is_empty() {
                0
            } else {
                incoming_ts
            };
            conn.execute(
                "INSERT INTO cluster_peers(node_id,name,description,os,arch,meta_seq,addrs_json,addrs_ts,last_seen_at)
                 VALUES(?,?,?,?,?,?,?,?,?)",
                params![
                    peer.node_id,
                    peer.name,
                    peer.description,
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
        Some((old_seq, old_addrs, old_addrs_ts)) => {
            let take_addrs = !sanitized_addrs.is_empty()
                && (direct
                    || old_addrs == "[]"
                    || peer.meta_seq > old_seq
                    || (peer.meta_seq == old_seq && incoming_ts > old_addrs_ts));
            let (next_addrs, next_ts) = if take_addrs {
                (addrs_json.as_str(), incoming_ts.max(old_addrs_ts))
            } else {
                (old_addrs.as_str(), old_addrs_ts)
            };
            if peer.meta_seq > old_seq {
                conn.execute(
                    "UPDATE cluster_peers
                     SET name=?2, description=?3, os=?4, arch=?5, meta_seq=?6, addrs_json=?7, addrs_ts=?8,
                         last_seen_at=CASE WHEN ?9>0 THEN max(last_seen_at, ?9) ELSE last_seen_at END
                     WHERE node_id=?1",
                    params![
                        peer.node_id,
                        peer.name,
                        peer.description,
                        peer.os,
                        peer.arch,
                        peer.meta_seq,
                        next_addrs,
                        next_ts,
                        direct_seen
                    ],
                )?;
                Ok(next_addrs != old_addrs)
            } else if take_addrs || direct {
                conn.execute(
                    "UPDATE cluster_peers
                     SET addrs_json=?2, addrs_ts=?3,
                         last_seen_at=CASE WHEN ?4>0 THEN max(last_seen_at, ?4) ELSE last_seen_at END
                     WHERE node_id=?1",
                    params![peer.node_id, next_addrs, next_ts, direct_seen],
                )?;
                Ok(next_addrs != old_addrs)
            } else {
                Ok(false)
            }
        }
    }
}

fn peer_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<PeerInfo> {
    let addrs_raw: String = r.get(6)?;
    let addrs: Vec<String> = serde_json::from_str(&addrs_raw).unwrap_or_default();
    Ok(PeerInfo {
        node_id: r.get(0)?,
        name: r.get(1)?,
        description: r.get(2)?,
        os: r.get(3)?,
        arch: r.get(4)?,
        meta_seq: r.get(5)?,
        addrs,
        addrs_ts: r.get(7)?,
        last_seen_at: r.get(8)?,
    })
}

pub fn get_peer(conn: &Connection, node_id: &str) -> Result<Option<PeerInfo>> {
    Ok(conn
        .prepare_cached(
            "SELECT node_id,name,description,os,arch,meta_seq,addrs_json,addrs_ts,last_seen_at
             FROM cluster_peers WHERE node_id=?1",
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
        "SELECT node_id,name,description,os,arch,meta_seq,addrs_json,addrs_ts,last_seen_at
         FROM cluster_peers ORDER BY name, node_id",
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
        .prepare_cached("SELECT node_id FROM cluster_peers WHERE name=?1 LIMIT 2")
        .map_err(|e| ("EIO", e.to_string()))?;
    let mut ids = stmt
        .query_map([target], |r| r.get::<_, String>(0))
        .map_err(|e| ("EIO", e.to_string()))?;
    let first = ids.next().transpose().map_err(|e| ("EIO", e.to_string()))?;
    if let Some(id) = first {
        if target == local_name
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
    } else if target == local_name {
        return Ok(ResolvedNode::Local { name: local_name });
    }
    Err(("ENODENOTFOUND", format!("node not found: {target}")))
}

pub fn list_cluster_nodes(
    conn: &Connection,
    net: &crate::cluster::net::ClusterNet,
) -> Result<Vec<serde_json::Value>> {
    let local = load_local_node(conn)?;
    let peers = list_peers(conn)?;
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
        }),
    ));
    for peer in peers {
        let online = net.is_peer_online(&peer.node_id);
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

pub fn is_peer_revoked(conn: &Connection, node_id: &str) -> Result<bool> {
    let row: Option<(String, String)> = conn
        .prepare_cached("SELECT revoked_ts, admitted_ts FROM cluster_peer_states WHERE node_id=?1")?
        .query_row([node_id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    Ok(row.is_some_and(|(revoked_ts, admitted_ts)| {
        !revoked_ts.is_empty() && revoked_ts.as_str() > admitted_ts.as_str()
    }))
}

pub fn admit_peer_state(tx: &mut DbTx<'_>, node_id: &str) -> Result<()> {
    let ts = tx.tick_hlc()?;
    let rev = crate::cluster::ledger::next_catalog_rev(tx.conn)?;
    tx.conn.prepare_cached(
        "INSERT INTO cluster_peer_states(node_id, revoked_ts, admitted_ts, sync_rev)
         VALUES(?1, '', ?2, ?3)
         ON CONFLICT(node_id) DO UPDATE SET
           admitted_ts = CASE WHEN excluded.admitted_ts > admitted_ts THEN excluded.admitted_ts ELSE admitted_ts END,
           sync_rev = excluded.sync_rev",
    )?
    .execute(params![node_id, ts, rev])?;
    tx.stage_catalog();
    Ok(())
}

pub fn purge_peer_local_records(tx: &mut DbTx<'_>, node_id: &str) -> Result<bool> {
    let changed = tx
        .conn
        .execute("DELETE FROM cluster_peers WHERE node_id=?", [node_id])?;
    tx.conn.execute(
        "DELETE FROM peer_catalog_cursors WHERE peer_node_id=?",
        [node_id],
    )?;
    crate::mcp::oauth::clear_pending_refreshes_for_coordinator(tx.conn, node_id)?;
    if changed > 0 {
        tx.stage_peers_changed();
    }
    Ok(changed > 0)
}

pub fn delete_peer(tx: &mut DbTx<'_>, node_id: &str) -> Result<bool> {
    let local = load_local_node(tx.conn)?;
    if node_id == local.node_id {
        return Err(Error::bad("cannot remove the local node from the cluster"));
    }
    let removed = purge_peer_local_records(tx, node_id)?;
    if removed {
        let ts = tx.tick_hlc()?;
        let rev = crate::cluster::ledger::next_catalog_rev(tx.conn)?;
        tx.conn.prepare_cached(
            "INSERT INTO cluster_peer_states(node_id, revoked_ts, admitted_ts, sync_rev)
             VALUES(?1, ?2, '', ?3)
             ON CONFLICT(node_id) DO UPDATE SET
               revoked_ts = CASE WHEN excluded.revoked_ts > revoked_ts THEN excluded.revoked_ts ELSE revoked_ts END,
               sync_rev = excluded.sync_rev",
        )?
        .execute(params![node_id, ts, rev])?;
        tx.stage_catalog();
    }
    Ok(removed)
}
