use super::{load_local_node, validate_peer_fields};
use crate::{
    Error, Result,
    cluster::gov,
    store::{Db, DbTx},
};
use mygo_trust::identity::PeerInfo;
use rusqlite::{Connection, OptionalExtension, params};

pub(crate) fn upsert_peer(
    tx: &mut DbTx<'_>,
    self_node_id: &str,
    peer: &PeerInfo,
    now: i64,
) -> Result<()> {
    if peer.node_id == self_node_id {
        return Err(Error::bad("invalid peer"));
    }
    validate_peer_fields(peer)?;
    gov::active_peer(tx, &peer.node_id)?;
    tx.execute(
        "INSERT INTO cluster_peers(node_id,name,description,os,arch,meta_seq,last_seen_at)
        VALUES(?,?,?,?,?,?,?) ON CONFLICT(node_id) DO UPDATE SET
        name=excluded.name,description=excluded.description,os=excluded.os,arch=excluded.arch,
        meta_seq=excluded.meta_seq,last_seen_at=max(last_seen_at,excluded.last_seen_at)
        WHERE excluded.meta_seq>=meta_seq",
        params![
            peer.node_id,
            peer.name,
            peer.description,
            peer.os,
            peer.arch,
            peer.meta_seq,
            now
        ],
    )?;
    Ok(())
}

fn peer_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<PeerInfo> {
    Ok(PeerInfo {
        node_id: r.get(0)?,
        name: r.get(1)?,
        description: r.get(2)?,
        os: r.get(3)?,
        arch: r.get(4)?,
        meta_seq: r.get(5)?,
        last_seen_at: r.get(6)?,
    })
}

pub(crate) fn get_peer(conn: &Connection, node_id: &str) -> Result<Option<PeerInfo>> {
    Ok(conn
        .prepare_cached(
            "SELECT p.node_id, p.name, p.description, p.os, p.arch, p.meta_seq,
                    p.last_seen_at
             FROM cluster_peers p
             WHERE p.node_id=?1",
        )?
        .query_row([node_id], peer_from_row)
        .optional()?)
}

pub(crate) fn count_peers(conn: &Connection) -> Result<usize> {
    let count: i64 = conn
        .prepare_cached("SELECT count(*) FROM cluster_membership m,json_each(m.member_ids) j WHERE j.value<>(SELECT node_id FROM local_node WHERE id=1)")?
        .query_row([], |r| r.get(0))?;
    Ok(usize::try_from(count).unwrap_or(0))
}

pub(crate) fn list_peers(conn: &Connection) -> Result<Vec<PeerInfo>> {
    let mut stmt = conn.prepare_cached(
        "SELECT p.node_id, p.name, p.description, p.os, p.arch, p.meta_seq,
                p.last_seen_at
         FROM cluster_peers p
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
            let local = load_local_node(conn)?;
            let peers = list_peers(conn)?;
            let mut nodes = Vec::with_capacity(1 + peers.len());

            nodes.push(ClusterNode {
                id: local.node_id.clone(),
                name: local.name,
                description: local.description,
                os: std::env::consts::OS.into(),
                arch: std::env::consts::ARCH.into(),
                role: "local",
                exec_run: true,
            });
            if gov::is_active(conn, &local.node_id)? {
                for peer in peers {
                    gov::active_peer(conn, &peer.node_id)?;
                    nodes.push(ClusterNode {
                        id: peer.node_id,
                        name: peer.name,
                        description: peer.description,
                        os: peer.os,
                        arch: peer.arch,
                        role: "member",
                        exec_run: true,
                    });
                }
            }
            nodes.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
            Ok(nodes)
        })
        .await
    }
}

pub(crate) fn purge_peer_local_records(tx: &mut DbTx<'_>, node_id: &str) -> Result<bool> {
    let changed = tx
        .conn
        .execute("DELETE FROM cluster_peers WHERE node_id=?", [node_id])?;

    if changed > 0 {
        tx.stage_peers_changed();
    }
    Ok(changed > 0)
}
