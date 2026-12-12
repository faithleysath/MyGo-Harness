use super::{
    MAX_CLUSTER_PEERS, current_arch, current_os, has_global_direct_ip, load_local_node,
    sanitize_addrs, validate_peer_fields,
};
use crate::{
    Error, Result,
    cluster::gov,
    store::{Db, DbTx},
};
use mygo_base::net_addr::is_global_ip;
use mygo_trust::{
    acl::{AclPreset, CapPrimitives, LocalCapCeiling, effective_remote_capabilities},
    crypto::is_valid_node_id,
    identity::PeerInfo,
};
use rusqlite::{Connection, OptionalExtension, params};
use std::{collections::HashMap, net::SocketAddr};

pub(crate) fn upsert_peer_if_gen(
    tx: &mut DbTx<'_>,
    self_node_id: &str,
    peer: &PeerInfo,
    now: i64,
    direct: bool,
    expected_gen: i64,
) -> Result<bool> {
    upsert_peer_if_gen_with_live(tx, self_node_id, peer, now, direct, None, expected_gen)
}

pub(crate) fn upsert_peer_if_gen_with_live(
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

pub(crate) fn upsert_peer(
    tx: &mut DbTx<'_>,
    self_node_id: &str,
    peer: &PeerInfo,
    now: i64,
    direct: bool,
) -> Result<bool> {
    upsert_peer_with_live(tx, self_node_id, peer, now, direct, None)
}

pub(crate) fn upsert_peer_with_live(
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

pub(crate) fn get_peer(conn: &Connection, node_id: &str) -> Result<Option<PeerInfo>> {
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

pub(crate) fn count_peers(conn: &Connection) -> Result<usize> {
    let count: i64 = conn
        .prepare_cached("SELECT count(*) FROM cluster_peers")?
        .query_row([], |r| r.get(0))?;
    Ok(usize::try_from(count).unwrap_or(0))
}

pub(crate) fn list_peers(conn: &Connection) -> Result<Vec<PeerInfo>> {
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

pub(crate) fn resolve_node_target(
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

#[derive(serde::Serialize)]
pub struct ClusterNode {
    pub id: String,
    name: String,
    description: String,
    os: String,
    arch: String,
    role: &'static str,
    exec_run: bool,
    capabilities: CapPrimitives,
}

impl Db {
    pub async fn resolve_node(
        &self,
        target: String,
    ) -> Result<std::result::Result<ResolvedNode, (&'static str, String)>> {
        self.call(move |s| Ok(resolve_node_target(&s.conn, &target)))
            .await
    }

    pub async fn list_cluster_nodes(&self) -> Result<Vec<ClusterNode>> {
        self.call(|s| {
            let conn = &s.conn;
            let ceiling = &s.ceiling;
            let local = load_local_node(conn)?;
            let self_acl = gov::self_effective_acl(conn, ceiling)?;
            let self_preset =
                gov::load_gov_node(conn, &local.node_id)?.map_or(AclPreset::Admin, |n| n.preset);
            let peers = list_peers(conn)?;
            let gov_map: HashMap<String, gov::GovNodeRecord> = gov::list_gov_nodes(conn)?
                .into_iter()
                .map(|g| (g.node_id.clone(), g))
                .collect();
            let mut nodes = Vec::with_capacity(1 + peers.len());

            nodes.push(ClusterNode {
                id: local.node_id.clone(),
                name: local.name,
                description: local.description,
                os: current_os().into(),
                arch: current_arch().into(),
                role: self_preset.as_str(),
                exec_run: self_acl.exec.run,
                capabilities: ceiling.allowed_provide.clone(),
            });
            let no_ceiling = LocalCapCeiling::default();
            for peer in peers {
                let Some(g) = gov_map.get(&peer.node_id) else {
                    continue;
                };
                if !g.is_active() {
                    continue;
                }

                let caps = effective_remote_capabilities(
                    &self_acl,
                    &g.acl,
                    &local.node_id,
                    &peer.node_id,
                    &no_ceiling,
                );

                nodes.push(ClusterNode {
                    id: peer.node_id,
                    name: peer.name,
                    description: peer.description,
                    os: peer.os,
                    arch: peer.arch,
                    role: g.preset.as_str(),
                    exec_run: g.acl.exec.run,
                    capabilities: caps,
                });
            }
            nodes.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
            Ok(nodes)
        })
        .await
    }
}

pub(crate) fn sample_peers_for_pex(mut peers: Vec<PeerInfo>, limit: usize) -> Vec<PeerInfo> {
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

pub(crate) fn is_peer_active_in_gov(conn: &Connection, node_id: &str) -> Result<bool> {
    let Some(g) = gov::load_gov_node(conn, node_id)? else {
        return Ok(false);
    };
    Ok(g.is_active())
}

pub(crate) fn purge_peer_local_records(tx: &mut DbTx<'_>, node_id: &str) -> Result<bool> {
    let changed = tx
        .conn
        .execute("DELETE FROM cluster_peers WHERE node_id=?", [node_id])?;
    tx.conn.execute(
        "DELETE FROM peer_gov_cursors WHERE peer_node_id=?",
        [node_id],
    )?;
    crate::store::mcp::oauth::clear_pending_refreshes_for_coordinator(tx.conn, node_id)?;
    if changed > 0 {
        tx.stage_peers_changed();
    }
    Ok(changed > 0)
}
