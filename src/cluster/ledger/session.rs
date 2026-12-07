use std::collections::{BTreeMap, HashMap, HashSet};

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::{
    Error, Result,
    id::{self, AttachmentId, ContextNodeId, ItemId, SessionId},
    store::DbTx,
};
use super::{
    ActiveContextChange, AttachmentRef, ContextEdgeWire, ContextNodeWire, DELTA_PAGE_LIMIT,
    InvalidatedWarningWire, ItemWire, MAX_DELTA_BYTES, MAX_INLINE_ITEM_PAYLOAD_BYTES,
    NodeLayoutWire, PendingKeys, PrunedContextNodeWire, SessionDelta,
    SessionMergeOutcome, TurnSettledWire,
    advance_vector, collect_bounded_metas, ensure_active_head_not_pruned, est_wire_bytes,
    has_pruned_context_nodes, legacy_byte_lengths, on_context_node_inserted,
    on_item_inserted_with_keys, page_rows, read_vector, rebuild_session_leaves,
    reconcile_active_context, session_mut_scope, session_scope, tombstone_session,
    touch_session_body, upsert_tombstoned_session,
};

pub fn merge_attachment_refs(conn: &Connection, refs: &[AttachmentRef]) -> Result<bool> {
    let mut has_missing = false;
    let now = crate::utc::now_ms();
    for r in refs {
        id::observe_id(r.id);
        if r.byte_len <= 0 || r.byte_len > crate::media::MAX_ATTACHMENT_BYTES as i64 {
            return Err(Error::bad("invalid attachment metadata byte_len"));
        }
        let present = crate::media::attachment_blob_present(conn, &r.content_hash, r.byte_len)?;
        let inserted = conn.prepare_cached(
            "INSERT INTO attachments(id, mime_type, content_hash, byte_len, created_at, local_present)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(id) DO NOTHING",
        )?.execute(params![r.id, &r.mime_type, &r.content_hash, r.byte_len, now, present])?;
        has_missing |= inserted > 0 && !present;
    }
    Ok(has_missing)
}

fn insert_session_fact<K: id::Prefix>(
    conn: &Connection,
    sid: SessionId,
    row_sid: SessionId,
    target_id: id::Id<K>,
    origin_node_id: &str,
    origin_seq: i64,
    label: &str,
    sql: &str,
) -> Result<bool> {
    id::observe_id(target_id);
    id::observe_id(row_sid);
    if row_sid != sid {
        return Err(Error::bad(format!("{label} session mismatch")));
    }
    let ins = conn
        .prepare_cached(sql)?
        .execute(params![target_id, sid, origin_node_id, origin_seq])?;
    Ok(ins > 0)
}

pub fn apply_session_delta(
    tx: &mut DbTx<'_>,
    delta: &SessionDelta,
    sender_scopes: &crate::cluster::gov::DataScopes,
) -> Result<SessionMergeOutcome> {
    if !sender_scopes.sessions_write {
        return Err(Error::forbidden("peer lacks sessions_write permission"));
    }
    let sid = delta.session_id;
    id::observe_id(sid);
    // Validate every origin_node_id in this session delta holds sessions_write permission.
    {
        let mut origin_cache: HashMap<&str, bool> = HashMap::new();
        let origins = delta
            .items
            .iter()
            .map(|i| i.origin_node_id.as_str())
            .chain(delta.context_nodes.iter().map(|n| n.origin_node_id.as_str()))
            .chain(
                delta
                    .context_nodes
                    .iter()
                    .filter(|n| !n.mut_node_id.is_empty())
                    .map(|n| n.mut_node_id.as_str()),
            )
            .chain(delta.context_edges.iter().map(|e| e.origin_node_id.as_str()))
            .chain(delta.node_layout.iter().map(|l| l.origin_node_id.as_str()))
            .chain(delta.turn_settled.iter().map(|t| t.origin_node_id.as_str()))
            .chain(
                delta
                    .invalidated_warnings
                    .iter()
                    .map(|w| w.origin_node_id.as_str()),
            )
            .chain(
                delta
                    .pruned_context_nodes
                    .iter()
                    .map(|p| p.origin_node_id.as_str()),
            )
            .chain(delta.advanced_vector.keys().map(String::as_str))
            .chain(delta.advanced_mut_vector.keys().map(String::as_str));
        for origin in origins {
            let allowed = if let Some(&v) = origin_cache.get(origin) {
                v
            } else {
                let v = crate::cluster::gov::node_can_write_data(tx.conn, origin, |d| {
                    d.sessions_write
                })?;
                origin_cache.insert(origin, v);
                v
            };
            if !allowed {
                return Err(Error::forbidden(format!(
                    "origin node {origin} lacks sessions_write permission"
                )));
            }
        }
    }
    tx.savepoint("merge_session_delta", |tx| {
        let conn = tx.conn;
        let mut out = SessionMergeOutcome::default();
        let local_deleted: bool = conn
            .prepare_cached("SELECT coalesce((SELECT deleted FROM sessions WHERE id=?), 0)")?
            .query_row([sid], |r| r.get(0))?;
        if local_deleted {
            return Ok(out);
        }
        if delta.deleted {
            let exists: bool = conn
                .prepare_cached("SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?)")?
                .query_row([sid], |r| r.get(0))?;
            if exists {
                tombstone_session(tx, sid)?;
            } else {
                upsert_tombstoned_session(tx, sid)?;
            }
            out.changed = true;
            out.catalog_changed = true;
            out.deleted = true;
            return Ok(out);
        }

        if !delta.attachments.is_empty() {
            out.has_null_attachments |= merge_attachment_refs(conn, &delta.attachments)?;
        }

        let scope = session_scope(sid);
        let mut_scope = session_mut_scope(sid);
        let mut content_touched = false;
        let mut edges_changed = false;
        let mut inserted_nodes = Vec::new();
        let mut pruned_inserted = false;
        let mut prev_max_visible: Option<ItemId> = None;
        let prev_active_pos: i64 = if !delta.items.is_empty()
            || !delta.context_nodes.is_empty()
            || !delta.context_edges.is_empty()
            || !delta.pruned_context_nodes.is_empty()
        {
            conn.prepare_cached("SELECT coalesce(max(position), -1) FROM active_context WHERE session_id=?1")?
                .query_row([sid], |r| r.get(0))?
        } else { -1 };
        let mut keys = PendingKeys::Page(HashSet::new());

        for iw in &delta.invalidated_warnings {
            if insert_session_fact(
                conn, sid, iw.session_id, iw.item_id, &iw.origin_node_id, iw.origin_seq,
                "invalidated_warning",
                "INSERT INTO invalidated_warnings(item_id, session_id, origin_node_id, origin_seq)
                 VALUES(?1, ?2, ?3, ?4) ON CONFLICT(item_id, origin_node_id) DO NOTHING",
            )? {
                conn.prepare_cached("DELETE FROM pending_inputs WHERE session_id=?1 AND item_id=?2")?
                    .execute(params![sid, iw.item_id])?;
                out.changed = true;
                content_touched = true;
            }
        }

        let mut newly_inserted_items = HashSet::new();
        for item in &delta.items {
            id::observe_id(item.id);
            id::observe_id(item.session_id);
            if let Some(t) = item.target_id {
                id::observe_id(t);
            }
            if let Some(c) = item.llm_call_id {
                id::observe_id(c);
            }
            if let Some(cm) = item.codemode_call_item_id {
                id::observe_id(cm);
            }
            if item.session_id != sid {
                return Err(Error::bad("item session mismatch"));
            }
            if (item.payload_len.is_some() || item.payload_hash.is_some()) && item.payload.is_empty() {
                return Err(Error::bad("unresolved oversized item payload"));
            }
            let payload_val: Value = serde_json::from_str(&item.payload)
                .map_err(|_| Error::bad("invalid item payload JSON"))?;
            let ins = conn
                .prepare_cached(
                    "INSERT INTO items(
                        id, session_id, kind, payload, target_id, llm_call_id,
                        idempotency_key, codemode_call_item_id, origin_node_id, origin_seq
                     ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                     ON CONFLICT(id) DO NOTHING",
                )?
                .execute(params![
                    item.id,
                    sid,
                    &item.kind,
                    &item.payload,
                    item.target_id,
                    item.llm_call_id,
                    &item.idempotency_key,
                    item.codemode_call_item_id,
                    &item.origin_node_id,
                    item.origin_seq
                ])?;
            if ins > 0 {
                // This is the first successful insert. Excluding it gives the pre-page maximum:
                // duplicate items and warning invalidations cannot change history visibility.
                if out.new_items.is_empty() {
                    let upper: Option<ItemId> = conn.prepare_cached(
                        "SELECT max(id) FROM items WHERE session_id=?1 AND id!=?2",
                    )?.query_row(params![sid, item.id], |r| r.get(0))?;
                    if upper.is_some_and(|max| delta.items.iter().any(|incoming| incoming.id < max)) {
                        prev_max_visible = conn.prepare_cached(
                            "SELECT max(id) FROM items WHERE session_id=?1 AND id<>?2
                             AND (EXISTS(SELECT 1 FROM active_context ac WHERE ac.session_id=?1 AND ac.item_id=items.id)
                               OR NOT EXISTS(SELECT 1 FROM context_nodes cn WHERE cn.session_id=?1 AND cn.item_id=items.id))",
                        )?.query_row(params![sid, item.id], |r| r.get(0))?;
                    }
                }
                on_item_inserted_with_keys(conn, sid, item.id, &item.kind, &payload_val, item.target_id, &mut keys)?;
                newly_inserted_items.insert(item.id);
                out.new_items.push(item.id);
                out.changed = true;
                content_touched = true;
            }
        }

        let had_pruned = has_pruned_context_nodes(conn, sid)?;
        let mut newly_branched_preexisting = HashSet::new();
        for node in &delta.context_nodes {
            id::observe_id(node.id);
            id::observe_id(node.session_id);
            if let Some(iid) = node.item_id {
                id::observe_id(iid);
            }
            if node.session_id != sid {
                return Err(Error::bad("context_node session mismatch"));
            }
            if !node.payload_ts.is_empty() {
                tx.observe_hlc(&node.payload_ts)?;
            }
            if let Some(iid) = node.item_id
                && !newly_inserted_items.contains(&iid)
            {
                let was_unbranched: bool = tx
                    .prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM items WHERE id=?1 AND session_id=?2)
                           AND NOT EXISTS(SELECT 1 FROM context_nodes WHERE session_id=?2 AND item_id=?1)",
                    )?
                    .query_row(params![iid, sid], |r| r.get(0))?;
                if was_unbranched {
                    newly_branched_preexisting.insert(iid);
                }
            }
            let existing_ts: Option<String> = tx
                .prepare_cached("SELECT payload_ts FROM context_nodes WHERE id=?1 AND session_id=?2")?
                .query_row(params![node.id, sid], |r| r.get(0))
                .optional()?;
            if existing_ts.is_none() {
                let ins = tx
                    .prepare_cached(
                        "INSERT INTO context_nodes(
                            id, session_id, depth, kind, item_id, turn_group_id,
                            payload, send_to_llm, payload_ts, mut_node_id, mut_seq, origin_node_id, origin_seq
                         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                         ON CONFLICT(id) DO NOTHING",
                    )?
                    .execute(params![
                        node.id,
                        sid,
                        node.depth,
                        &node.kind,
                        node.item_id,
                        &node.turn_group_id,
                        &node.payload,
                        i64::from(node.send_to_llm),
                        &node.payload_ts,
                        &node.mut_node_id,
                        node.mut_seq,
                        &node.origin_node_id,
                        node.origin_seq
                    ])?;
                if ins > 0 {
                    if node.kind == "content_block" {
                        index_content_block_attachments(tx.conn, sid, node.id, &node.payload, false)?;
                    }
                    on_context_node_inserted(tx.conn, sid, node.item_id, &mut keys)?;
                    out.changed = true;
                    content_touched = true;
                    inserted_nodes.push(node);
                }
            } else if let Some(cur_ts) = existing_ts
                && !node.payload_ts.is_empty()
                && node.payload_ts > cur_ts
            {
                tx.prepare_cached(
                    "UPDATE context_nodes
                     SET payload=?3, payload_ts=?4, mut_node_id=?5, mut_seq=?6
                     WHERE id=?1 AND session_id=?2",
                )?
                .execute(params![
                    node.id,
                    sid,
                    &node.payload,
                    &node.payload_ts,
                    &node.mut_node_id,
                    node.mut_seq
                ])?;
                if node.kind == "content_block" {
                    index_content_block_attachments(tx.conn, sid, node.id, &node.payload, true)?;
                }
                tx.invalidate_validation(sid);
                out.changed = true;
                content_touched = true;
            }
        }

        for edge in &delta.context_edges {
            id::observe_id(edge.session_id);
            id::observe_id(edge.child_id);
            id::observe_id(edge.parent_id);
            if edge.session_id != sid {
                return Err(Error::bad("context_edge session mismatch"));
            }
            if !edge.hlc_ts.is_empty() {
                tx.observe_hlc(&edge.hlc_ts)?;
            }
            let cur_ts: Option<String> = tx
                .prepare_cached(
                    "SELECT hlc_ts FROM context_edges WHERE session_id=?1 AND child_id=?2 AND parent_id=?3",
                )?
                .query_row(params![sid, edge.child_id, edge.parent_id], |r| r.get(0))
                .optional()?;
            if cur_ts.as_deref().is_none_or(|t| edge.hlc_ts.as_str() > t) {
                tx.prepare_cached(
                    "INSERT INTO context_edges(session_id, child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                     ON CONFLICT(session_id, child_id, parent_id) DO UPDATE SET
                        ord=excluded.ord,
                        deleted=excluded.deleted,
                        hlc_ts=excluded.hlc_ts,
                        origin_node_id=excluded.origin_node_id,
                        origin_seq=excluded.origin_seq",
                )?
                .execute(params![
                    sid,
                    edge.child_id,
                    edge.parent_id,
                    edge.ord,
                    i64::from(edge.deleted),
                    &edge.hlc_ts,
                    &edge.origin_node_id,
                    edge.origin_seq
                ])?;
                out.changed = true;
                content_touched = true;
                edges_changed = true;
            }
        }

        for layout in &delta.node_layout {
            id::observe_id(layout.session_id);
            if layout.session_id != sid {
                return Err(Error::bad("node_layout session mismatch"));
            }
            if !layout.hlc_ts.is_empty() {
                tx.observe_hlc(&layout.hlc_ts)?;
            }
            let cur_ts: Option<String> = tx
                .prepare_cached(
                    "SELECT hlc_ts FROM node_layout WHERE session_id=?1 AND node_id=?2",
                )?
                .query_row(params![sid, &layout.node_id], |r| r.get(0))
                .optional()?;
            if cur_ts.as_deref().is_none_or(|t| layout.hlc_ts.as_str() > t) {
                tx.prepare_cached(
                    "INSERT INTO node_layout(session_id, node_id, x, y, collapsed, color, hlc_ts, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                     ON CONFLICT(session_id, node_id) DO UPDATE SET
                        x=excluded.x,
                        y=excluded.y,
                        collapsed=excluded.collapsed,
                        color=excluded.color,
                        hlc_ts=excluded.hlc_ts,
                        origin_node_id=excluded.origin_node_id,
                        origin_seq=excluded.origin_seq",
                )?
                .execute(params![
                    sid,
                    &layout.node_id,
                    layout.x,
                    layout.y,
                    i64::from(layout.collapsed),
                    &layout.color,
                    &layout.hlc_ts,
                    &layout.origin_node_id,
                    layout.origin_seq
                ])?;
                out.changed = true;
            }
        }
        let conn = tx.conn;

        for ts in &delta.turn_settled {
            if insert_session_fact(
                conn, sid, ts.session_id, ts.context_node_id, &ts.origin_node_id, ts.origin_seq,
                "turn_settled",
                "INSERT INTO turn_settled(context_node_id, session_id, origin_node_id, origin_seq)
                 VALUES(?1, ?2, ?3, ?4) ON CONFLICT(context_node_id, origin_node_id) DO NOTHING",
            )? {
                out.changed = true;
            }
        }

        for pn in &delta.pruned_context_nodes {
            if insert_session_fact(
                conn, sid, pn.session_id, pn.context_node_id, &pn.origin_node_id, pn.origin_seq,
                "pruned_context_node",
                "INSERT INTO pruned_context_nodes(context_node_id, session_id, origin_node_id, origin_seq)
                 VALUES(?1, ?2, ?3, ?4) ON CONFLICT(context_node_id, origin_node_id) DO NOTHING",
            )? {
                out.changed = true;
                content_touched = true;
                pruned_inserted = true;
            }
        }

        keys.finish(conn, sid)?;

        for (origin_node_id, &claimed_seq) in &delta.advanced_vector {
            let cur_seq: i64 = conn
                .prepare_cached(
                    "SELECT coalesce((SELECT seq FROM sync_vectors WHERE scope=?1 AND node_id=?2), 0)",
                )?
                .query_row(params![&scope, origin_node_id], |r| r.get(0))?;
            if claimed_seq > cur_seq {
                let mut seq_stmt = conn.prepare_cached(
                    "SELECT origin_seq FROM items
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4
                     UNION ALL
                     SELECT origin_seq FROM context_nodes
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4
                     UNION ALL
                     SELECT origin_seq FROM turn_settled
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4
                     UNION ALL
                     SELECT origin_seq FROM invalidated_warnings
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4
                     UNION ALL
                     SELECT origin_seq FROM pruned_context_nodes
                     WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3 AND origin_seq<=?4",
                )?;
                let present: HashSet<i64> = seq_stmt
                    .query_map(params![sid, origin_node_id, cur_seq, claimed_seq], |r| r.get(0))?
                    .collect::<rusqlite::Result<HashSet<_>>>()?;
                for seq in (cur_seq + 1)..=claimed_seq {
                    if !present.contains(&seq) {
                        return Err(Error::bad(format!(
                            "incomplete session delta vector for origin {origin_node_id}: missing origin_seq {seq}"
                        )));
                    }
                }
                advance_vector(conn, &scope, origin_node_id, claimed_seq)?;
            }
        }

        for (origin_node_id, &claimed_seq) in &delta.advanced_mut_vector {
            advance_vector(conn, &mut_scope, origin_node_id, claimed_seq)?;
        }

        if pruned_inserted || edges_changed {
            tx.invalidate_validation(sid);
            rebuild_session_leaves(tx, sid)?;
        } else if !inserted_nodes.is_empty() {
            rebuild_session_leaves(tx, sid)?;
        }
        if (pruned_inserted || edges_changed || !inserted_nodes.is_empty())
            && (had_pruned || pruned_inserted)
            && ensure_active_head_not_pruned(tx, sid)?
        {
            out.reset_view = true;
            out.catalog_changed = true;
            content_touched = true;
        }

        if content_touched {
            let change = reconcile_active_context(tx, sid)?;
            match change {
                ActiveContextChange::Switched(_) | ActiveContextChange::Cleared => {
                    out.reset_view = true;
                }
                ActiveContextChange::Appended(_) => {
                    let mut appended_stmt = conn.prepare_cached(
                        "SELECT item_id FROM active_context
                         WHERE session_id=?1 AND position>?2 AND item_id IS NOT NULL
                         ORDER BY position ASC",
                    )?;
                    let appended_ids = appended_stmt
                        .query_map(params![sid, prev_active_pos], |r| r.get::<_, ItemId>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    for item_id in appended_ids {
                        if !newly_inserted_items.contains(&item_id)
                            && !newly_branched_preexisting.contains(&item_id)
                        {
                            out.reset_view = true;
                            break;
                        }
                    }
                }
                ActiveContextChange::Unchanged | ActiveContextChange::Incomplete => {}
            }
        }

        if !out.reset_view && !newly_branched_preexisting.is_empty() {
            let mut in_active = conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM active_context WHERE session_id=?1 AND item_id=?2)",
            )?;
            for &item_id in &newly_branched_preexisting {
                if !in_active.query_row(params![sid, item_id], |r| r.get::<_, bool>(0))? {
                    out.reset_view = true;
                    break;
                }
            }
        }

        if !out.reset_view && !out.new_items.is_empty() {
            let mut vis_stmt = conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM active_context WHERE session_id=?1 AND item_id=?2)
                 OR NOT EXISTS(SELECT 1 FROM context_nodes WHERE session_id=?1 AND item_id=?2)",
            )?;
            let mut visible = Vec::with_capacity(out.new_items.len());
            for item_id in out.new_items {
                if vis_stmt.query_row(params![sid, item_id], |r| r.get::<_, bool>(0))? {
                    if prev_max_visible.is_some_and(|prev_max| item_id < prev_max) {
                        out.out_of_order_view = true;
                    }
                    visible.push(item_id);
                }
            }
            out.new_items = visible;
        } else if out.reset_view {
            out.new_items.clear();
        }
        if out.changed {
            touch_session_body(tx, sid)?;
            out.catalog_changed = true;
        }
        Ok(out)
    })
}

fn context_node_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ContextNodeWire> {
    from_row_fields!(r, ContextNodeWire {
        id, session_id, depth, kind, item_id, turn_group_id, payload,
        send_to_llm: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, i64>(i)? != 0),
        payload_ts, mut_node_id, mut_seq, origin_node_id, origin_seq
    })
}

enum SessionEventKey {
    Item(ItemId),
    ContextNode(ContextNodeId),
    TurnSettled(ContextNodeId),
    InvalidatedWarning(ItemId),
    PrunedContextNode(ContextNodeId),
}

struct SessionEventMeta {
    origin_seq: i64,
    unpacked_bytes: usize,
    key: SessionEventKey,
}

pub(crate) fn collect_attachment_ids_from_value(val: &Value, out: &mut HashSet<AttachmentId>) {
    for field in ["content", "output", "summary"] {
        if let Some(arr) = val.get(field).and_then(Value::as_array) {
            for part in arr {
                if let Some(raw) = part.get("attachment_id").and_then(Value::as_str)
                    && let Ok(aid) = raw.parse::<AttachmentId>()
                {
                    out.insert(aid);
                }
            }
        }
    }
}

fn collect_attachment_refs_from_item(payload: &str, out: &mut HashSet<AttachmentId>) {
    let Ok(val) = serde_json::from_str::<Value>(payload) else {
        return;
    };
    collect_attachment_ids_from_value(&val, out);
}

pub(crate) fn index_content_block_attachments_value(
    conn: &Connection,
    sid: SessionId,
    node_id: ContextNodeId,
    payload: &Value,
    clear_first: bool,
) -> Result<()> {
    if clear_first {
        conn.prepare_cached("DELETE FROM item_attachments WHERE session_id=?1 AND item_id=?2")?
            .execute(params![sid, node_id.as_str()])?;
    }
    let mut att_refs = HashSet::new();
    collect_attachment_ids_from_value(payload, &mut att_refs);
    if !att_refs.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO item_attachments(session_id, item_id, attachment_id)
             VALUES(?1, ?2, ?3) ON CONFLICT DO NOTHING",
        )?;
        for aid in att_refs {
            stmt.execute(params![sid, node_id.as_str(), aid])?;
        }
    }
    Ok(())
}

fn index_content_block_attachments(
    conn: &Connection,
    sid: SessionId,
    node_id: ContextNodeId,
    payload: &str,
    clear_first: bool,
) -> Result<()> {
    if clear_first {
        conn.prepare_cached("DELETE FROM item_attachments WHERE session_id=?1 AND item_id=?2")?
            .execute(params![sid, node_id.as_str()])?;
    }
    if let Ok(val) = serde_json::from_str::<Value>(payload) {
        index_content_block_attachments_value(conn, sid, node_id, &val, false)?;
    }
    Ok(())
}

fn push_session_events(
    stmt: &mut rusqlite::CachedStatement<'_>,
    sid: SessionId,
    origin_node_id: &str,
    remote_seq: i64,
    decode: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<SessionEventMeta>,
    events: &mut Vec<SessionEventMeta>,
    safe_ceiling: &mut i64,
) -> Result<()> {
    let list = stmt
        .query_map(
            params![sid, origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
            decode,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    collect_bounded_metas(list, |e| e.origin_seq, events, safe_ceiling);
    Ok(())
}

pub fn read_session_delta(
    conn: &Connection,
    has_octet_length: bool,
    sid: SessionId,
    remote_vector: &BTreeMap<String, i64>,
    remote_mut_vector: &BTreeMap<String, i64>,
) -> Result<SessionDelta> {
    let deleted: bool = conn
        .prepare_cached("SELECT coalesce((SELECT deleted FROM sessions WHERE id=?), 0)")?
        .query_row([sid], |r| r.get(0))?;
    if deleted {
        return Ok(SessionDelta::empty(sid, true));
    }

    let scope = session_scope(sid);
    let mut_scope = session_mut_scope(sid);
    let local_vec = read_vector(conn, &scope)?;
    let local_mut_vec = read_vector(conn, &mut_scope)?;
    let mut delta = SessionDelta::empty(sid, false);
    let mut total_bytes = 0usize;
    let append_caught_up = local_vec
        .iter()
        .all(|(origin, &seq)| seq <= remote_vector.get(origin).copied().unwrap_or(0));
    let mut_caught_up = local_mut_vec
        .iter()
        .all(|(origin, &seq)| seq <= remote_mut_vector.get(origin).copied().unwrap_or(0));
    if append_caught_up && mut_caught_up {
        return Ok(delta);
    }
    let mut inline_bytes = 0usize;
    let mut referenced_attachments = HashSet::new();
    let mut emitted_node_ids: HashSet<ContextNodeId> = HashSet::new();

    let mut item_meta_stmt = conn.prepare_cached(size_sql!(
        has_octet_length,
        "SELECT id, origin_seq, octet_length(payload)
         FROM items
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, id ASC LIMIT (?4+0)"
    ))?;
    let mut node_meta_stmt = conn.prepare_cached(size_sql!(
        has_octet_length,
        "SELECT id, origin_seq, octet_length(payload)
         FROM context_nodes
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, id ASC LIMIT (?4+0)"
    ))?;
    let mut settled_meta_stmt = conn.prepare_cached(
        "SELECT context_node_id, origin_seq
         FROM turn_settled
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, context_node_id ASC LIMIT (?4+0)",
    )?;
    let mut warn_meta_stmt = conn.prepare_cached(
        "SELECT item_id, origin_seq
         FROM invalidated_warnings
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, item_id ASC LIMIT (?4+0)",
    )?;
    let mut pruned_meta_stmt = conn.prepare_cached(
        "SELECT context_node_id, origin_seq
         FROM pruned_context_nodes
         WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
         ORDER BY origin_seq ASC, context_node_id ASC LIMIT (?4+0)",
    )?;

    for (origin_node_id, local_max) in local_vec {
        let remote_seq = remote_vector.get(&origin_node_id).copied().unwrap_or(0);
        if local_max <= remote_seq {
            continue;
        }
        if total_bytes >= MAX_DELTA_BYTES {
            delta.has_more = true;
            break;
        }

        let mut events: Vec<SessionEventMeta> = Vec::new();
        let mut safe_ceiling = i64::MAX;
        let mut pull_ev = |stmt: &mut rusqlite::CachedStatement<'_>, decode: fn(&rusqlite::Row<'_>) -> rusqlite::Result<SessionEventMeta>| {
            push_session_events(stmt, sid, &origin_node_id, remote_seq, decode, &mut events, &mut safe_ceiling)
        };
        pull_ev(&mut item_meta_stmt, |r| Ok(SessionEventMeta { origin_seq: r.get(1)?, unpacked_bytes: est_wire_bytes(r.get(2)?, 0, 1, 512), key: SessionEventKey::Item(r.get(0)?) }))?;
        pull_ev(&mut node_meta_stmt, |r| Ok(SessionEventMeta { origin_seq: r.get(1)?, unpacked_bytes: est_wire_bytes(r.get(2)?, 0, 1, 384), key: SessionEventKey::ContextNode(r.get(0)?) }))?;
        pull_ev(&mut settled_meta_stmt, |r| Ok(SessionEventMeta { origin_seq: r.get(1)?, unpacked_bytes: 192, key: SessionEventKey::TurnSettled(r.get(0)?) }))?;
        pull_ev(&mut warn_meta_stmt, |r| Ok(SessionEventMeta { origin_seq: r.get(1)?, unpacked_bytes: 192, key: SessionEventKey::InvalidatedWarning(r.get(0)?) }))?;
        pull_ev(&mut pruned_meta_stmt, |r| Ok(SessionEventMeta { origin_seq: r.get(1)?, unpacked_bytes: 192, key: SessionEventKey::PrunedContextNode(r.get(0)?) }))?;

        events.retain(|e| e.origin_seq <= safe_ceiling);
        events.sort_by_key(|e| e.origin_seq);

        let mut last_seq = remote_seq;
        let mut broke_early = false;
        let mut selected = Vec::new();
        for ev in events {
            if total_bytes > 0 && total_bytes.saturating_add(ev.unpacked_bytes) > MAX_DELTA_BYTES {
                delta.has_more = true;
                broke_early = true;
                break;
            }
            total_bytes += ev.unpacked_bytes;
            last_seq = last_seq.max(ev.origin_seq);
            selected.push((ev.key, ev.origin_seq));
        }

        let mut item_ids = Vec::new();
        let mut nodes = Vec::new();
        for (key, origin_seq) in selected {
            match key {
                SessionEventKey::Item(id) => item_ids.push(id),
                SessionEventKey::ContextNode(id) => nodes.push(id),
                // These three immutable facts are fully covered by the selection query.
                SessionEventKey::TurnSettled(context_node_id) => {
                    delta.turn_settled.push(TurnSettledWire {
                        context_node_id,
                        session_id: sid,
                        origin_node_id: origin_node_id.clone(),
                        origin_seq,
                    })
                }
                SessionEventKey::InvalidatedWarning(item_id) => {
                    delta.invalidated_warnings.push(InvalidatedWarningWire {
                        item_id,
                        session_id: sid,
                        origin_node_id: origin_node_id.clone(),
                        origin_seq,
                    })
                }
                SessionEventKey::PrunedContextNode(context_node_id) => {
                    delta.pruned_context_nodes.push(PrunedContextNodeWire {
                        context_node_id,
                        session_id: sid,
                        origin_node_id: origin_node_id.clone(),
                        origin_seq,
                    })
                }
            }
        }
        let items = page_rows(
            conn,
            "SELECT i.id, session_id, kind, payload, target_id, llm_call_id, idempotency_key,
                    codemode_call_item_id, origin_node_id, origin_seq, j.key
             FROM json_each(?1) j CROSS JOIN items i WHERE i.id=j.value",
            &item_ids,
            |r| {
                Ok(ItemWire {
                    id: r.get(0)?,
                    session_id: r.get(1)?,
                    kind: r.get(2)?,
                    payload: r.get(3)?,
                    inline_payload_len: None,
                    payload_len: None,
                    payload_hash: None,
                    target_id: r.get(4)?,
                    llm_call_id: r.get(5)?,
                    idempotency_key: r.get(6)?,
                    codemode_call_item_id: r.get(7)?,
                    origin_node_id: r.get(8)?,
                    origin_seq: r.get(9)?,
                })
            },
        )?;
        for mut item in items {
            if matches!(
                item.kind.as_str(),
                "user_message" | "function_call_output" | "codemode_event" | "external_event"
            ) {
                collect_attachment_refs_from_item(&item.payload, &mut referenced_attachments);
            }
            if item.payload.len() > MAX_INLINE_ITEM_PAYLOAD_BYTES {
                let bytes = item.payload.as_bytes();
                item.payload_len = Some(bytes.len() as u64);
                item.payload_hash = Some(*blake3::hash(bytes).as_bytes());
                item.payload = String::new();
            } else {
                inline_bytes += item.payload.len();
                if inline_bytes > crate::cluster::net::RPC_BODY_MAX {
                    return Err(Error::bad("SessionDelta inline body exceeds limit"));
                }
                item.inline_payload_len = Some(item.payload.len() as u32);
            }
            delta.items.push(item);
        }
        let loaded_nodes = page_rows(
            conn,
            context_node_wire_sql!(
                ", j.key FROM json_each(?1) j CROSS JOIN context_nodes WHERE context_nodes.id=j.value"
            ),
            &nodes,
            context_node_wire_from_row,
        )?;
        for n in loaded_nodes {
            if n.kind == "content_block" {
                collect_attachment_refs_from_item(&n.payload, &mut referenced_attachments);
            }
            emitted_node_ids.insert(n.id);
            delta.context_nodes.push(n);
        }

        if !broke_early && safe_ceiling == i64::MAX {
            last_seq = local_max;
        } else if safe_ceiling < i64::MAX {
            delta.has_more = true;
        }
        if last_seq > remote_seq {
            delta.advanced_vector.insert(origin_node_id, last_seq);
        }
    }

    // Stream mutable graph deltas (edges, layout, and in-place updated graph node payloads)
    // using `session_mut:{sid}` so frequent canvas drags/edits never violate append-only contiguity.
    if !mut_caught_up {
        let mut edge_stmt = conn.prepare_cached(
            "SELECT child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq
             FROM context_edges
             WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
             ORDER BY origin_seq ASC, child_id ASC, parent_id ASC LIMIT (?4+0)",
        )?;
        let mut layout_stmt = conn.prepare_cached(
            "SELECT node_id, x, y, collapsed, color, hlc_ts, origin_node_id, origin_seq
             FROM node_layout
             WHERE session_id=?1 AND origin_node_id=?2 AND origin_seq>?3
             ORDER BY origin_seq ASC, node_id ASC LIMIT (?4+0)",
        )?;
        let mut mut_node_stmt = conn.prepare_cached(context_node_wire_sql!(
            " FROM context_nodes WHERE session_id=?1 AND mut_node_id=?2 AND mut_seq>?3 ORDER BY mut_seq ASC, id ASC LIMIT (?4+0)"
        ))?;
        for (origin_node_id, local_max) in local_mut_vec {
            let remote_seq = remote_mut_vector.get(&origin_node_id).copied().unwrap_or(0);
            if local_max <= remote_seq {
                continue;
            }
            if total_bytes >= MAX_DELTA_BYTES {
                delta.has_more = true;
                break;
            }
            let mut safe_ceiling = i64::MAX;
            let p = params![sid, &origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64];
            let edges = edge_stmt
                .query_map(p, |r| {
                    Ok(ContextEdgeWire {
                        session_id: sid, child_id: r.get(0)?, parent_id: r.get(1)?,
                        ord: r.get(2)?, deleted: r.get::<_, i64>(3)? != 0,
                        hlc_ts: r.get(4)?, origin_node_id: r.get(5)?, origin_seq: r.get(6)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let layouts = layout_stmt
                .query_map(p, |r| {
                    Ok(NodeLayoutWire {
                        session_id: sid, node_id: r.get(0)?, x: r.get(1)?, y: r.get(2)?,
                        collapsed: r.get::<_, i64>(3)? != 0, color: r.get(4)?,
                        hlc_ts: r.get(5)?, origin_node_id: r.get(6)?, origin_seq: r.get(7)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut_nodes = mut_node_stmt
                .query_map(p, context_node_wire_from_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            enum MutRow {
                Edge(ContextEdgeWire),
                Layout(NodeLayoutWire),
                Node(ContextNodeWire),
            }
            let mut combined: Vec<(i64, usize, MutRow)> = Vec::new();
            collect_bounded_metas(
                edges.into_iter().map(|e| (e.origin_seq, 192, MutRow::Edge(e))).collect(),
                |(seq, ..)| *seq, &mut combined, &mut safe_ceiling,
            );
            collect_bounded_metas(
                layouts.into_iter().map(|l| (l.origin_seq, 192, MutRow::Layout(l))).collect(),
                |(seq, ..)| *seq, &mut combined, &mut safe_ceiling,
            );
            collect_bounded_metas(
                mut_nodes.into_iter().map(|n| (n.mut_seq, n.payload.len().saturating_add(384), MutRow::Node(n))).collect(),
                |(seq, ..)| *seq, &mut combined, &mut safe_ceiling,
            );
            combined.retain(|(seq, ..)| *seq <= safe_ceiling);
            combined.sort_by_key(|(seq, ..)| *seq);

            let mut last_seq = remote_seq;
            let mut broke_early = false;
            for (seq, approx, row) in combined {
                if total_bytes > 0 && total_bytes.saturating_add(approx) > MAX_DELTA_BYTES {
                    delta.has_more = true;
                    broke_early = true;
                    break;
                }
                total_bytes += approx;
                last_seq = last_seq.max(seq);
                match row {
                    MutRow::Edge(e) => delta.context_edges.push(e),
                    MutRow::Layout(l) => delta.node_layout.push(l),
                    MutRow::Node(n) => {
                        if n.kind == "content_block" {
                            collect_attachment_refs_from_item(&n.payload, &mut referenced_attachments);
                        }
                        if emitted_node_ids.insert(n.id) {
                            delta.context_nodes.push(n);
                        }
                    }
                }
            }
            if !broke_early && safe_ceiling == i64::MAX {
                last_seq = local_max;
            } else if safe_ceiling < i64::MAX {
                delta.has_more = true;
            }
            if last_seq > remote_seq {
                delta.advanced_mut_vector.insert(origin_node_id, last_seq);
            }
        }
    }

    let ids: Vec<_> = referenced_attachments.into_iter().collect();
    delta.attachments = page_rows(
        conn,
        "SELECT a.id,mime_type,content_hash,byte_len,j.key FROM json_each(?1) j CROSS JOIN attachments a WHERE a.id=j.value",
        &ids,
        |r| {
            Ok(AttachmentRef {
                id: r.get(0)?,
                mime_type: r.get(1)?,
                content_hash: r.get(2)?,
                byte_len: r.get(3)?,
            })
        },
    )?;

    Ok(delta)
}
