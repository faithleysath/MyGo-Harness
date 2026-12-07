use std::collections::{HashMap, HashSet};

use axum::http::StatusCode;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::{
    Error, Result,
    id::{ContextNodeId, ItemId, SessionId},
    store::{DbTx, SessionStatus, Store, session},
};
use super::{
    ActiveContextChange, BranchHead, collect_attachment_ids_from_value, next_catalog_rev,
    next_origin_seq, session_mut_scope, session_scope,
};

pub fn touch_hot_session(tx: &mut DbTx<'_>, sid: SessionId, now: i64) -> Result<()> {
    tx.prepare_cached(
        "INSERT INTO sync_hot_sessions(session_id,last_active_at) VALUES(?1,?2)
         ON CONFLICT(session_id) DO UPDATE SET last_active_at=max(last_active_at,excluded.last_active_at)",
    )?.execute(params![sid, now])?;
    tx.staged.hot_sessions_touched = true;
    Ok(())
}

pub fn mark_hot_session_dirty(conn: &Connection, sid: SessionId) -> Result<()> {
    conn.prepare_cached("UPDATE sync_hot_sessions SET dirty=1 WHERE session_id=?1")?
        .execute([sid])?;
    Ok(())
}

pub fn clear_hot_session_dirty(conn: &Connection, sid: SessionId) -> Result<()> {
    conn.prepare_cached("UPDATE sync_hot_sessions SET dirty=0 WHERE session_id=?1 AND dirty=1")?
        .execute([sid])?;
    Ok(())
}

pub fn is_hot_session(conn: &Connection, sid: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM sync_hot_sessions WHERE session_id=?1")?
        .exists([sid])?)
}

pub fn is_hot_session_clean(conn: &Connection, sid: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM sync_hot_sessions WHERE session_id=?1 AND dirty=0")?
        .exists([sid])?)
}

pub fn list_dirty_hot_sessions(conn: &Connection) -> Result<Vec<SessionId>> {
    Ok(conn
        .prepare_cached(
            "SELECT h.session_id FROM sync_hot_sessions h JOIN sessions s ON s.id=h.session_id
         WHERE s.deleted=0 AND h.dirty=1 ORDER BY h.session_id",
        )?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn list_hot_sessions(conn: &Connection) -> Result<Vec<SessionId>> {
    Ok(conn
        .prepare_cached(
            "SELECT h.session_id FROM sync_hot_sessions h JOIN sessions s ON s.id=h.session_id
         WHERE s.deleted=0 ORDER BY h.last_active_at DESC, h.session_id",
        )?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

const MAX_HOT_SYNC_SESSIONS: usize = 64;

pub fn evict_cold_sync_sessions(s: &Store) -> Result<()> {
    let count = s
        .conn
        .prepare_cached("SELECT count(*) FROM sync_hot_sessions")?
        .query_row([], |r| r.get::<_, i64>(0))? as usize;
    if count <= MAX_HOT_SYNC_SESSIONS {
        return Ok(());
    }
    let mut stmt = s.conn.prepare_cached(
        "SELECT h.session_id FROM sync_hot_sessions h
         WHERE NOT EXISTS(SELECT 1 FROM sessions s WHERE s.id=h.session_id AND s.local_status IN ('running','pausing'))
           AND NOT EXISTS(SELECT 1 FROM pending_inputs p WHERE p.session_id=h.session_id)
         ORDER BY h.last_active_at, h.session_id",
    )?;
    let mut evicted = Vec::new();
    for row in stmt.query_map([], |r| r.get(0))? {
        let sid = row?;
        if !s.is_local_busy(sid) && !s.streams.has_session_subscribers(sid) {
            evicted.push(sid);
            if evicted.len() == count - MAX_HOT_SYNC_SESSIONS {
                break;
            }
        }
    }
    if !evicted.is_empty() {
        s.conn.prepare_cached("DELETE FROM sync_hot_sessions WHERE session_id IN (SELECT value FROM json_each(?1))")?
            .execute([json!(evicted)])?;
    }
    Ok(())
}

pub fn touch_session_body(tx: &mut DbTx<'_>, sid: SessionId) -> Result<()> {
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached("UPDATE sessions SET sync_rev=?2 WHERE id=?1 AND deleted=0")?
        .execute(params![sid, rev])?;
    tx.stage_catalog();
    Ok(())
}

pub(crate) fn branch_head_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<BranchHead> {
    Ok(BranchHead {
        head_id: r.get(0)?,
        depth: r.get(1)?,
        last_item_id: r.get(2)?,
        origin_node_id: r.get(3)?,
    })
}

pub fn list_session_leaves(conn: &Connection, sid: SessionId) -> Result<Vec<BranchHead>> {
    // Sort full rows from the primary key to avoid fetching each leaf again by head_id.
    let mut stmt = conn.prepare_cached(
        "SELECT head_id, depth, last_item_id, origin_node_id
         FROM session_leaves
         WHERE session_id = ?1
         ORDER BY +depth DESC, head_id DESC",
    )?;
    let rows = stmt
        .query_map([sid], branch_head_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

pub fn has_pruned_context_nodes(conn: &Connection, sid: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM pruned_context_nodes WHERE session_id=?1)")?
        .query_row([sid], |r| r.get(0))?)
}

fn load_pruned_roots(conn: &Connection, sid: SessionId) -> Result<HashSet<ContextNodeId>> {
    let mut stmt =
        conn.prepare_cached("SELECT context_node_id FROM pruned_context_nodes WHERE session_id=?1")?;
    let rows = stmt
        .query_map([sid], |r| r.get(0))?
        .collect::<rusqlite::Result<HashSet<ContextNodeId>>>()?;
    Ok(rows)
}

fn is_node_pruned_in_map(
    start: ContextNodeId,
    pruned_roots: &HashSet<ContextNodeId>,
    parents_of: &HashMap<ContextNodeId, Vec<ContextNodeId>>,
    memo: &mut HashMap<ContextNodeId, bool>,
) -> bool {
    fn dfs(
        u: ContextNodeId,
        pruned_roots: &HashSet<ContextNodeId>,
        parents_of: &HashMap<ContextNodeId, Vec<ContextNodeId>>,
        memo: &mut HashMap<ContextNodeId, bool>,
        visiting: &mut HashSet<ContextNodeId>,
    ) -> bool {
        if let Some(&res) = memo.get(&u) {
            return res;
        }
        if pruned_roots.is_empty() {
            memo.insert(u, false);
            return false;
        }
        if pruned_roots.contains(&u) {
            memo.insert(u, true);
            return true;
        }
        if !visiting.insert(u) {
            return false;
        }
        let mut pruned = false;
        if let Some(ps) = parents_of.get(&u) {
            for &p in ps {
                if dfs(p, pruned_roots, parents_of, memo, visiting) {
                    pruned = true;
                    break;
                }
            }
        }
        visiting.remove(&u);
        memo.insert(u, pruned);
        pruned
    }
    let mut visiting = HashSet::new();
    dfs(start, pruned_roots, parents_of, memo, &mut visiting)
}

pub fn is_node_pruned(conn: &Connection, sid: SessionId, head_id: ContextNodeId) -> Result<bool> {
    if !has_pruned_context_nodes(conn, sid)? {
        return Ok(false);
    }
    let pruned_roots = load_pruned_roots(conn, sid)?;
    let mut edge_stmt = conn.prepare_cached(
        "SELECT parent_id FROM context_edges WHERE session_id=?1 AND child_id=?2 AND deleted=0",
    )?;
    let mut queue = std::collections::VecDeque::new();
    let mut visited = HashSet::new();
    queue.push_back(head_id);
    while let Some(nid) = queue.pop_front() {
        if pruned_roots.contains(&nid) {
            return Ok(true);
        }
        if !visited.insert(nid) {
            continue;
        }
        let parents: Vec<ContextNodeId> = edge_stmt
            .query_map(params![sid, nid], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for p in parents {
            if !visited.contains(&p) {
                queue.push_back(p);
            }
        }
    }
    Ok(false)
}

type LeafNode = (ContextNodeId, i64, Option<ItemId>, String);

struct SessionTopology {
    rows: Vec<LeafNode>,
    parents_of: HashMap<ContextNodeId, Vec<ContextNodeId>>,
}

impl SessionTopology {
    fn load(conn: &Connection, sid: SessionId) -> Result<Self> {
        let mut stmt = conn.prepare_cached(
            "SELECT id, depth, item_id, origin_node_id
         FROM context_nodes
         WHERE session_id=?1",
        )?;
        let rows: Vec<LeafNode> = stmt
            .query_map([sid], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let mut edges_map: HashMap<ContextNodeId, Vec<ContextNodeId>> = HashMap::new();
        {
            let mut estmt = conn.prepare_cached(
                "SELECT child_id, parent_id FROM context_edges
                 WHERE session_id=?1 AND deleted=0
                 ORDER BY child_id, ord ASC, parent_id ASC",
            )?;
            let mut erows = estmt.query([sid])?;
            while let Some(r) = erows.next()? {
                edges_map.entry(r.get(0)?).or_default().push(r.get(1)?);
            }
        }
        let mut parents_of = HashMap::with_capacity(rows.len());
        for (id, ..) in &rows {
            parents_of.insert(*id, edges_map.remove(id).unwrap_or_default());
        }
        Ok(Self { rows, parents_of })
    }
}

pub fn rebuild_session_leaves(conn: &Connection, sid: SessionId) -> Result<()> {
    rebuild_leaves_from(conn, sid, SessionTopology::load(conn, sid)?)
}

fn rebuild_leaves_from(conn: &Connection, sid: SessionId, topology: SessionTopology) -> Result<()> {
    let pruned_roots = load_pruned_roots(conn, sid)?;
    let SessionTopology { rows, parents_of } = topology;
    let mut memo: HashMap<ContextNodeId, bool> = HashMap::with_capacity(rows.len());
    let mut parents_with_unpruned_children: HashSet<ContextNodeId> = HashSet::new();

    for (id, ..) in &rows {
        let pruned = is_node_pruned_in_map(*id, &pruned_roots, &parents_of, &mut memo);
        if !pruned
            && let Some(ps) = parents_of.get(id)
        {
            for &pid in ps {
                parents_with_unpruned_children.insert(pid);
            }
        }
    }

    conn.prepare_cached("DELETE FROM session_leaves WHERE session_id=?")?
        .execute([sid])?;
    let mut ins = conn.prepare_cached(
        "INSERT INTO session_leaves(session_id, head_id, depth, last_item_id, origin_node_id)
         VALUES(?1, ?2, ?3, ?4, ?5)",
    )?;
    for (id, depth, item_id, origin_node_id) in rows {
        if memo.get(&id).copied() == Some(false)
            && !parents_with_unpruned_children.contains(&id)
        {
            ins.execute(params![sid, id, depth, item_id, origin_node_id])?;
        }
    }
    Ok(())
}

pub(super) fn ensure_active_head_not_pruned(tx: &mut DbTx<'_>, sid: SessionId) -> Result<bool> {
    if !has_pruned_context_nodes(tx, sid)? {
        return Ok(false);
    }
    let active_head: Option<ContextNodeId> = tx
        .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
        .query_row([sid], |r| r.get(0))
        .optional()?
        .flatten();
    let Some(cur_head) = active_head else {
        return Ok(false);
    };
    if !is_node_pruned(tx, sid, cur_head)? {
        return Ok(false);
    }
    let fallback: Option<ContextNodeId> = tx
        .prepare_cached(
            "SELECT head_id FROM session_leaves
             WHERE session_id=?1
             ORDER BY depth DESC, head_id DESC LIMIT 1",
        )?
        .query_row([sid], |r| r.get(0))
        .optional()?;
    // Advance active_head_ts with a strictly monotonic HLC and bump sync_rev so concurrent
    // fallback picks on different peers totally order and converge under LWW.
    let ts = tx.tick_hlc()?;
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(
        "UPDATE sessions SET active_head=?2, active_head_ts=?3, sync_rev=?4
         WHERE id=?1 AND deleted=0",
    )?
    .execute(params![sid, fallback, ts, rev])?;
    tx.stage_catalog();
    Ok(true)
}

pub fn prune_session_branch(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    target_head: ContextNodeId,
) -> Result<ContextNodeId> {
    let conn = tx.conn;
    let cur_sess = session(conn, sid)?;
    if matches!(
        cur_sess.status,
        SessionStatus::Running | SessionStatus::Pausing
    ) {
        return Err(Error::conflict("pause the session before deleting a branch"));
    }
    let exists: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM context_nodes WHERE id=?1 AND session_id=?2)")?
        .query_row(params![target_head, sid], |r| r.get(0))?;
    if !exists || is_node_pruned(conn, sid, target_head)? {
        return Err(Error(StatusCode::NOT_FOUND, "branch not found".into()));
    }
    let leaves = list_session_leaves(conn, sid)?;
    if !leaves.iter().any(|l| l.head_id == target_head) {
        return Err(Error::conflict("target node is not a branch leaf"));
    }
    if cur_sess.active_head == Some(target_head) {
        return Err(Error::conflict(
            "cannot delete the active branch; switch branches first or delete the session",
        ));
    }
    if leaves.len() <= 1 {
        return Err(Error::conflict(
            "cannot delete the only branch; delete the session instead",
        ));
    }

    let topology = SessionTopology::load(conn, sid)?;
    let parents_of = &topology.parents_of;

    let mut protected = HashSet::new();
    let mut queue: std::collections::VecDeque<ContextNodeId> = leaves
        .iter()
        .filter(|l| l.head_id != target_head)
        .map(|l| l.head_id)
        .collect();
    if let Some(ah) = cur_sess.active_head
        && ah != target_head
    {
        queue.push_back(ah);
    }
    while let Some(nid) = queue.pop_front() {
        if !protected.insert(nid) {
            continue;
        }
        if let Some(ps) = parents_of.get(&nid) {
            for &p in ps {
                if !protected.contains(&p) {
                    queue.push_back(p);
                }
            }
        }
    }

    let mut prune_root = target_head;
    let mut seen = HashSet::new();
    seen.insert(prune_root);
    while let Some(ps) = parents_of.get(&prune_root) {
        if ps.len() != 1 {
            break;
        }
        let parent = ps[0];
        if protected.contains(&parent) || !seen.insert(parent) {
            break;
        }
        prune_root = parent;
    }

    let origin_seq = next_origin_seq(conn, &session_scope(sid), tx.node_id)?;
    conn.prepare_cached(
        "INSERT INTO pruned_context_nodes(context_node_id, session_id, origin_node_id, origin_seq)
         VALUES(?1, ?2, ?3, ?4)
         ON CONFLICT(context_node_id, origin_node_id) DO NOTHING",
    )?
    .execute(params![prune_root, sid, tx.node_id, origin_seq])?;

    tx.invalidate_validation(sid);
    rebuild_leaves_from(conn, sid, topology)?;
    touch_session_body(tx, sid)?;
    tx.stage_session(sid);
    Ok(prune_root)
}

pub fn node_branch_complete(
    conn: &Connection,
    sid: SessionId,
    head_id: ContextNodeId,
) -> Result<bool> {
    Ok(crate::graph::project_branch(conn, sid, head_id)?.is_some())
}

pub fn session_branch_complete(conn: &Connection, sid: SessionId) -> Result<bool> {
    let row: Option<(bool, Option<ContextNodeId>)> = conn
        .prepare_cached("SELECT deleted, active_head FROM sessions WHERE id=?")?
        .query_row([sid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((deleted, active_head)) = row else {
        return Ok(true);
    };
    if deleted {
        return Ok(false);
    }
    let Some(head_id) = active_head else {
        return Ok(true);
    };
    node_branch_complete(conn, sid, head_id)
}

pub fn reconcile_active_context(tx: &mut DbTx<'_>, sid: SessionId) -> Result<ActiveContextChange> {
    let mut proof = tx.validation_cache.materialized_tip;
    let change = reconcile_active_context_inner(tx.conn, sid, &mut proof)?;
    match change {
        ActiveContextChange::Switched(Some(prefix)) | ActiveContextChange::Appended(Some(prefix)) => {
            tx.validation_cache.truncate_to(sid, prefix);
        }
        ActiveContextChange::Appended(None)
        | ActiveContextChange::Switched(None)
        | ActiveContextChange::Cleared
        | ActiveContextChange::Incomplete => tx.invalidate_validation(sid),
        ActiveContextChange::Unchanged => {}
    }
    if matches!(
        change,
        ActiveContextChange::Switched(_) | ActiveContextChange::Appended(_)
    ) {
        tx.validation_cache.materialized_tip = proof;
    }
    Ok(change)
}

fn reconcile_active_context_inner(
    conn: &Connection,
    sid: SessionId,
    proof: &mut Option<(SessionId, ContextNodeId)>,
) -> Result<ActiveContextChange> {
    let row: Option<(bool, Option<ContextNodeId>)> = conn
        .prepare_cached("SELECT deleted, active_head FROM sessions WHERE id=?")?
        .query_row([sid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let active_head = match row {
        Some((false, Some(head_id))) => head_id,
        _ => {
            let deleted = conn
                .prepare_cached("DELETE FROM active_context WHERE session_id=?")?
                .execute([sid])?;
            let sys_deleted = conn
                .prepare_cached("DELETE FROM active_system_blocks WHERE session_id=?")?
                .execute([sid])?;
            return Ok(if deleted > 0 || sys_deleted > 0 {
                ActiveContextChange::Cleared
            } else {
                ActiveContextChange::Unchanged
            });
        }
    };
    let change = crate::graph::materialize_projection(conn, sid, active_head)?;
    if matches!(
        change,
        ActiveContextChange::Appended(_)
            | ActiveContextChange::Switched(_)
            | ActiveContextChange::Unchanged
    ) {
        *proof = Some((sid, active_head));
    }
    Ok(change)
}

pub fn reconcile_idempotency_key(conn: &Connection, sid: SessionId, key: &str) -> Result<()> {
    for kind in ["user_message", "external_event"] {
        let settled_or_withdrawn: bool = conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM items i
                    WHERE i.session_id=?1 AND i.idempotency_key=?2 AND i.kind=?3
                      AND (EXISTS(SELECT 1 FROM context_nodes c WHERE c.session_id=?1 AND c.item_id=i.id)
                           OR (?3='user_message' AND EXISTS(SELECT 1 FROM items w INDEXED BY items_by_target WHERE w.session_id=?1 AND w.kind='withdrawal' AND w.target_id=i.id))
                           OR (?3='external_event' AND json_extract(i.payload,'$.notify') != 1))
                )",
            )?
            .query_row(params![sid, key, kind], |r| r.get(0))?;
        conn.prepare_cached(
            "DELETE FROM pending_inputs
             WHERE session_id=?1
               AND item_id IN (SELECT id FROM items WHERE session_id=?1 AND idempotency_key=?2 AND kind=?3)",
        )?
        .execute(params![sid, key, kind])?;
        if !settled_or_withdrawn {
            conn.prepare_cached(
                "INSERT INTO pending_inputs(session_id, item_id, kind)
                 SELECT ?1, id, ?3 FROM items
                 WHERE session_id=?1 AND idempotency_key=?2 AND kind=?3
                   AND (?3!='external_event' OR json_extract(payload,'$.notify')=1)
                 ORDER BY id ASC LIMIT 1
                 ON CONFLICT(session_id, item_id) DO NOTHING",
            )?
            .execute(params![sid, key, kind])?;
        }
    }
    Ok(())
}

pub(super) enum PendingKeys {
    Immediate,
    // One fixed-size ID per affected item in this bounded wire page, even for large stored keys.
    Page(HashSet<ItemId>),
}

impl PendingKeys {
    fn reconcile(&mut self, conn: &Connection, sid: SessionId, id: ItemId) -> Result<bool> {
        match self {
            Self::Immediate => {
                let key: Option<String> = conn
                    .prepare_cached(
                        "SELECT idempotency_key FROM items WHERE id=?1 AND session_id=?2",
                    )?
                    .query_row(params![id, sid], |r| r.get(0))
                    .optional()?
                    .flatten();
                if let Some(key) = key {
                    reconcile_idempotency_key(conn, sid, &key)?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            Self::Page(ids) => {
                let keyed = conn.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM items WHERE id=?1 AND session_id=?2 AND idempotency_key IS NOT NULL)",
                )?.query_row(params![id, sid], |r| r.get(0))?;
                if keyed {
                    ids.insert(id);
                }
                Ok(keyed)
            }
        }
    }

    pub(super) fn finish(self, conn: &Connection, sid: SessionId) -> Result<()> {
        if let Self::Page(ids) = self
            && !ids.is_empty()
        {
            let mut stmt = conn.prepare_cached(
                "SELECT DISTINCT i.idempotency_key FROM json_each(?1) j CROSS JOIN items i
                 WHERE i.id=j.value AND i.session_id=?2 AND i.idempotency_key IS NOT NULL",
            )?;
            let mut rows = stmt.query(params![
                serde_json::to_string(&ids).map_err(|e| Error::internal(e.to_string()))?,
                sid
            ])?;
            while let Some(row) = rows.next()? {
                reconcile_idempotency_key(conn, sid, &row.get::<_, String>(0)?)?;
            }
        }
        Ok(())
    }
}

pub fn on_item_inserted(
    conn: &Connection,
    sid: SessionId,
    id: ItemId,
    kind: &str,
    payload: &Value,
    target_id: Option<ItemId>,
) -> Result<()> {
    on_item_inserted_with_keys(
        conn,
        sid,
        id,
        kind,
        payload,
        target_id,
        &mut PendingKeys::Immediate,
    )
}

pub(super) fn on_item_inserted_with_keys(
    conn: &Connection,
    sid: SessionId,
    id: ItemId,
    kind: &str,
    payload: &Value,
    target_id: Option<ItemId>,
    keys: &mut PendingKeys,
) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO unattached_items(session_id, item_id) SELECT ?1, ?2
         WHERE NOT EXISTS(SELECT 1 FROM context_nodes WHERE session_id=?1 AND item_id=?2)",
    )?
    .execute(params![sid, id])?;
    let mut att_refs = HashSet::new();
    collect_attachment_ids_from_value(payload, &mut att_refs);
    if !att_refs.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO item_attachments(session_id, item_id, attachment_id)
             VALUES(?1, ?2, ?3)
             ON CONFLICT(attachment_id, session_id, item_id) DO NOTHING",
        )?;
        for aid in att_refs {
            stmt.execute(params![sid, id, aid])?;
        }
    }
    match kind {
        "user_message" => {
            if !keys.reconcile(conn, sid, id)? {
                conn.prepare_cached(
                    "INSERT INTO pending_inputs(session_id, item_id, kind)
                     SELECT ?1, ?2, 'user_message'
                     WHERE NOT EXISTS(SELECT 1 FROM items w INDEXED BY items_by_target WHERE w.session_id=?1 AND w.kind='withdrawal' AND w.target_id=?2)
                       AND NOT EXISTS(SELECT 1 FROM context_nodes c WHERE c.session_id=?1 AND c.item_id=?2)
                     ON CONFLICT(session_id, item_id) DO NOTHING",
                )?
                .execute(params![sid, id])?;
            }
        }
        "codemode_event" => {
            if payload.get("notify").and_then(Value::as_bool) == Some(true) {
                conn.prepare_cached(
                    "INSERT INTO pending_inputs(session_id, item_id, kind)
                     SELECT ?1, ?2, 'codemode_event'
                     WHERE NOT EXISTS(SELECT 1 FROM invalidated_warnings iw WHERE iw.item_id=?2)
                       AND NOT EXISTS(SELECT 1 FROM context_nodes c WHERE c.session_id=?1 AND c.item_id=?2)
                     ON CONFLICT(session_id, item_id) DO NOTHING",
                )?
                .execute(params![sid, id])?;
            }
        }
        "external_event" => {
            if payload.get("notify").and_then(Value::as_bool) == Some(true)
                && !keys.reconcile(conn, sid, id)?
            {
                conn.prepare_cached(
                    "INSERT INTO pending_inputs(session_id, item_id, kind)
                     SELECT ?1, ?2, 'external_event'
                     WHERE NOT EXISTS(SELECT 1 FROM context_nodes c WHERE c.session_id=?1 AND c.item_id=?2)
                     ON CONFLICT(session_id, item_id) DO NOTHING",
                )?
                .execute(params![sid, id])?;
            }
        }
        "withdrawal" => {
            if let Some(target) = target_id {
                if !keys.reconcile(conn, sid, target)? {
                    conn.prepare_cached(
                        "DELETE FROM pending_inputs WHERE session_id=?1 AND item_id=?2",
                    )?
                    .execute(params![sid, target])?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn on_context_node_inserted(
    conn: &Connection,
    sid: SessionId,
    item_id: Option<ItemId>,
    keys: &mut PendingKeys,
) -> Result<()> {
    if let Some(iid) = item_id {
        conn.prepare_cached("DELETE FROM unattached_items WHERE session_id=?1 AND item_id=?2")?
            .execute(params![sid, iid])?;
        if !keys.reconcile(conn, sid, iid)? {
            conn.prepare_cached("DELETE FROM pending_inputs WHERE session_id=?1 AND item_id=?2")?
                .execute(params![sid, iid])?;
        }
    }
    Ok(())
}

pub fn append_context_items(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    item_ids: &[ItemId],
    touch_updated_at: Option<i64>,
) -> Result<Vec<ContextNodeId>> {
    append_context_items_at(tx, sid, item_ids, None, touch_updated_at)
}

pub fn append_context_items_at(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    item_ids: &[ItemId],
    expected_head: Option<Option<ContextNodeId>>,
    touch_updated_at: Option<i64>,
) -> Result<Vec<ContextNodeId>> {
    let scope = session_scope(sid);
    let mut_scope = session_mut_scope(sid);
    let mut parent_id: Option<ContextNodeId> = tx
        .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
        .query_row([sid], |r| r.get(0))
        .optional()?
        .flatten();
    if let Some(expected) = expected_head
        && parent_id != expected
    {
        return Err(Error::conflict("session branch changed during execution"));
    }
    if item_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut depth: i64 = match parent_id {
        Some(hid) => tx
            .prepare_cached("SELECT depth FROM context_nodes WHERE id=?1 AND session_id=?2")?
            .query_row(params![hid, sid], |r| r.get(0))?,
        None => 0,
    };

    let mut created = Vec::with_capacity(item_ids.len());
    let edge_ts = tx.tick_hlc()?;
    for &item_id in item_ids {
        let cid = ContextNodeId::new()?;
        depth += 1;
        let origin_seq = next_origin_seq(tx, &scope, tx.node_id)?;
        let turn_group_id = crate::graph::resolve_turn_group_id(tx, sid, parent_id, cid)?;
        tx.prepare_cached(
            "INSERT INTO context_nodes(id, session_id, depth, kind, item_id, turn_group_id, payload, send_to_llm, payload_ts, origin_node_id, origin_seq)
             VALUES(?1, ?2, ?3, 'message_item', ?4, ?5, '{}', 1, '', ?6, ?7)",
        )?
        .execute(params![
            cid,
            sid,
            depth,
            item_id,
            turn_group_id,
            tx.node_id,
            origin_seq
        ])?;
        if let Some(pid) = parent_id {
            let eseq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
            tx.prepare_cached(
                "INSERT INTO context_edges(session_id, child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                 VALUES(?1, ?2, ?3, 0, 0, ?4, ?5, ?6)",
            )?
            .execute(params![sid, cid, pid, edge_ts, tx.node_id, eseq])?;
        }
        on_context_node_inserted(tx, sid, Some(item_id), &mut PendingKeys::Immediate)?;
        parent_id = Some(cid);
        created.push(cid);
    }

    let last_head = *created.last().unwrap();
    let ts = tx.tick_hlc()?;
    let rev = next_catalog_rev(tx)?;
    if let Some(now) = touch_updated_at {
        tx.prepare_cached(
            "UPDATE sessions
             SET active_head=?2, active_head_ts=?3, updated_at=max(updated_at, ?4), sync_rev=?5
             WHERE id=?1",
        )?
        .execute(params![sid, last_head, ts, now, rev])?;
    } else {
        tx.prepare_cached(
            "UPDATE sessions
             SET active_head=?2, active_head_ts=?3, sync_rev=?4
             WHERE id=?1",
        )?
        .execute(params![sid, last_head, ts, rev])?;
    }
    rebuild_session_leaves(tx, sid)?;
    reconcile_active_context(tx, sid)?;
    touch_hot_session(
        tx,
        sid,
        touch_updated_at.unwrap_or_else(|| crate::utc::now_ms()),
    )?;
    tx.stage_session(sid);
    tx.stage_catalog();
    Ok(created)
}

pub fn mark_turn_settled_node(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    expected_head: ContextNodeId,
) -> Result<bool> {
    let active_head: Option<ContextNodeId> = tx
        .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
        .query_row([sid], |r| r.get(0))
        .optional()?
        .flatten();
    if active_head != Some(expected_head) {
        return Err(Error::conflict("session branch changed before settling turn"));
    }
    let already: bool = tx
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE context_node_id=?)")?
        .query_row([expected_head], |r| r.get(0))?;
    if already {
        return Ok(false);
    }
    let origin_seq = next_origin_seq(tx, &session_scope(sid), tx.node_id)?;
    let changed = tx
        .prepare_cached(
            "INSERT INTO turn_settled(context_node_id, session_id, origin_node_id, origin_seq)
             VALUES(?1, ?2, ?3, ?4)
             ON CONFLICT(context_node_id, origin_node_id) DO NOTHING",
        )?
        .execute(params![expected_head, sid, tx.node_id, origin_seq])?;
    if changed > 0 {
        touch_session_body(tx, sid)?;
        tx.stage_session(sid);
    }
    Ok(changed > 0)
}

pub(super) fn upsert_tombstoned_session(tx: &mut DbTx<'_>, sid: SessionId) -> Result<()> {
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(
        "INSERT INTO sessions(
            id, title, title_ts, created_at, updated_at,
            status, last_error, status_ts, model_id, reasoning_effort, cache_ttl, selection_ts,
            profile_id, extensions_json, extensions_ts,
            active_head, active_head_ts, deleted, sync_rev
         ) VALUES(?1,'','',0,0,'idle','','','',NULL,NULL,'',NULL,'[]','',NULL,'',1,?2)
         ON CONFLICT(id) DO UPDATE SET
            deleted=1, title='', title_ts='', created_at=0, updated_at=0,
            status='idle', last_error='', status_ts='',
            local_status=NULL, local_error='',
            model_id='', reasoning_effort=NULL, cache_ttl=NULL, selection_ts='',
            profile_id=NULL, extensions_json='[]', extensions_ts='',
            active_head=NULL, active_head_ts='', sync_rev=excluded.sync_rev",
    )?
    .execute(params![sid, rev])?;
    cleanup_deleted_session_data(tx, sid)
}

pub fn tombstone_session(tx: &mut DbTx<'_>, sid: SessionId) -> Result<bool> {
    let Some(already_deleted) = tx
        .prepare_cached("SELECT deleted FROM sessions WHERE id=?")?
        .query_row([sid], |r| r.get::<_, bool>(0))
        .optional()?
    else {
        return Ok(false);
    };
    if !already_deleted {
        upsert_tombstoned_session(tx, sid)?;
        tx.stage_catalog();
        tx.stage_session(sid);
    } else {
        cleanup_deleted_session_data(tx, sid)?;
    }
    Ok(true)
}

pub(super) fn cleanup_deleted_session_data(tx: &mut DbTx<'_>, sid: SessionId) -> Result<()> {
    tx.invalidate_validation(sid);
    let conn = tx.conn;
    conn.prepare_cached("UPDATE llm_calls SET session_id=NULL WHERE session_id=?")?
        .execute([sid])?;
    for sql in [
        "DELETE FROM active_context WHERE session_id=?",
        "DELETE FROM active_system_blocks WHERE session_id=?",
        "DELETE FROM pending_inputs WHERE session_id=?",
        "DELETE FROM session_leaves WHERE session_id=?",
        "DELETE FROM turn_settled WHERE session_id=?",
        "DELETE FROM invalidated_warnings WHERE session_id=?",
        "DELETE FROM pruned_context_nodes WHERE session_id=?",
        "DELETE FROM context_edges WHERE session_id=?",
        "DELETE FROM node_layout WHERE session_id=?",
        "DELETE FROM context_nodes WHERE session_id=?",
        "DELETE FROM unattached_items WHERE session_id=?",
        "DELETE FROM items WHERE session_id=?",
        "DELETE FROM item_attachments WHERE session_id=?",
        "DELETE FROM sync_hot_sessions WHERE session_id=?",
    ] {
        conn.prepare_cached(sql)?.execute([sid])?;
    }
    conn.prepare_cached("DELETE FROM sync_vectors WHERE scope=?1 OR scope=?2")?
        .execute(params![session_scope(sid), session_mut_scope(sid)])?;
    Ok(())
}
