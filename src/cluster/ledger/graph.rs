use std::collections::{BTreeMap, HashMap, HashSet};

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use super::{
    ActiveContextChange, AttachmentRef, CommitEdgeWire, CommitLayoutWire, CommitWire,
    DELTA_PAGE_LIMIT, GRAPH_MUT_SCOPE, GRAPH_SCOPE, GraphDelta, GraphMergeOutcome,
    InvalidatedWarningWire, ItemWire, MAX_DELTA_BYTES, MAX_INLINE_ITEM_PAYLOAD_BYTES, PendingKeys,
    TurnSettledWire, advance_vector, collect_bounded_metas, est_wire_bytes, legacy_byte_lengths,
    on_commit_inserted, on_item_inserted_with_keys, page_rows, read_vector,
    reconcile_branch_context,
};
use crate::{
    Error, Result,
    id::{self, AttachmentId, BranchId, CommitId, ItemId},
    store::DbTx,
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
        let inserted = conn
            .prepare_cached(
                "INSERT INTO attachments(id, mime_type, content_hash, byte_len, created_at, local_present)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(id) DO NOTHING",
            )?
            .execute(params![
                r.id,
                &r.mime_type,
                &r.content_hash,
                r.byte_len,
                now,
                present
            ])?;
        has_missing |= inserted > 0 && !present;
    }
    Ok(has_missing)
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
    commit_id: CommitId,
    payload: &Value,
    clear_first: bool,
) -> Result<()> {
    if clear_first {
        conn.prepare_cached("DELETE FROM item_attachments WHERE item_id=?1")?
            .execute([commit_id.as_str()])?;
    }
    let mut att_refs = HashSet::new();
    collect_attachment_ids_from_value(payload, &mut att_refs);
    if !att_refs.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO item_attachments(item_id, attachment_id)
             VALUES(?1, ?2) ON CONFLICT DO NOTHING",
        )?;
        for aid in att_refs {
            stmt.execute(params![commit_id.as_str(), aid])?;
        }
    }
    Ok(())
}

fn index_content_block_attachments(
    conn: &Connection,
    commit_id: CommitId,
    payload: &str,
    clear_first: bool,
) -> Result<()> {
    if clear_first {
        conn.prepare_cached("DELETE FROM item_attachments WHERE item_id=?1")?
            .execute([commit_id.as_str()])?;
    }
    if let Ok(val) = serde_json::from_str::<Value>(payload) {
        index_content_block_attachments_value(conn, commit_id, &val, false)?;
    }
    Ok(())
}

fn commit_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<CommitWire> {
    from_row_fields!(
        r,
        CommitWire {
            id,
            depth,
            kind,
            item_id,
            turn_id,
            payload,
            send_to_llm: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, i64>(i)? != 0),
            payload_ts,
            mut_node_id,
            mut_seq,
            origin_node_id,
            origin_seq
        }
    )
}

pub fn apply_graph_delta(
    tx: &mut DbTx<'_>,
    delta: &GraphDelta,
    sender_scopes: &crate::cluster::gov::DataScopes,
) -> Result<GraphMergeOutcome> {
    if !sender_scopes.sessions_write {
        return Err(Error::forbidden("peer lacks sessions_write permission"));
    }
    {
        let mut origin_cache: HashMap<&str, bool> = HashMap::new();
        let origins = delta
            .items
            .iter()
            .map(|i| i.origin_node_id.as_str())
            .chain(delta.commits.iter().map(|n| n.origin_node_id.as_str()))
            .chain(
                delta
                    .commits
                    .iter()
                    .filter(|n| !n.mut_node_id.is_empty())
                    .map(|n| n.mut_node_id.as_str()),
            )
            .chain(delta.commit_edges.iter().map(|e| e.origin_node_id.as_str()))
            .chain(
                delta
                    .commit_layout
                    .iter()
                    .map(|l| l.origin_node_id.as_str()),
            )
            .chain(delta.turn_settled.iter().map(|t| t.origin_node_id.as_str()))
            .chain(
                delta
                    .invalidated_warnings
                    .iter()
                    .map(|w| w.origin_node_id.as_str()),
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

    tx.savepoint("merge_graph_delta", |tx| {
        let mut out = GraphMergeOutcome::default();
        if !delta.attachments.is_empty() {
            out.has_null_attachments |= merge_attachment_refs(tx.conn, &delta.attachments)?;
        }

        let mut graph_content_changed = false;
        let mut keys = PendingKeys::Page(HashSet::new());

        for iw in &delta.invalidated_warnings {
            id::observe_id(iw.item_id);
            let ins = tx
                .prepare_cached(
                    "INSERT INTO invalidated_warnings(item_id, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3) ON CONFLICT(item_id, origin_node_id) DO NOTHING",
                )?
                .execute(params![iw.item_id, &iw.origin_node_id, iw.origin_seq])?;
            if ins > 0 {
                tx.prepare_cached("DELETE FROM pending_inputs WHERE item_id=?1")?
                    .execute([iw.item_id])?;
                out.changed = true;
                graph_content_changed = true;
            }
        }

        for item in &delta.items {
            id::observe_id(item.id);
            id::observe_id(item.branch_id);
            if let Some(t) = item.target_id {
                id::observe_id(t);
            }
            if let Some(c) = item.llm_call_id {
                id::observe_id(c);
            }
            if let Some(cm) = item.codemode_call_item_id {
                id::observe_id(cm);
            }
            if (item.payload_len.is_some() || item.payload_hash.is_some())
                && item.payload.is_empty()
            {
                return Err(Error::bad("unresolved oversized item payload"));
            }
            let payload_val: Value = serde_json::from_str(&item.payload)
                .map_err(|_| Error::bad("invalid item payload JSON"))?;
            let ins = tx
                .prepare_cached(
                    "INSERT INTO items(
                        id, branch_id, kind, payload, target_id, llm_call_id,
                        idempotency_key, codemode_call_item_id, origin_node_id, origin_seq
                     ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                     ON CONFLICT(id) DO NOTHING",
                )?
                .execute(params![
                    item.id,
                    item.branch_id,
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
                on_item_inserted_with_keys(
                    tx.conn,
                    item.branch_id,
                    item.id,
                    &item.kind,
                    &payload_val,
                    item.target_id,
                    &mut keys,
                )?;
                out.new_items_by_branch
                    .entry(item.branch_id)
                    .or_default()
                    .push(item.id);
                out.changed = true;
                graph_content_changed = true;
            }
        }

        for node in &delta.commits {
            id::observe_id(node.id);
            if let Some(iid) = node.item_id {
                id::observe_id(iid);
            }
            if !node.payload_ts.is_empty() {
                tx.observe_hlc(&node.payload_ts)?;
            }
            let existing_ts: Option<String> = tx
                .prepare_cached("SELECT payload_ts FROM commits WHERE id=?1")?
                .query_row([node.id], |r| r.get(0))
                .optional()?;
            if existing_ts.is_none() {
                let ins = tx
                    .prepare_cached(
                        "INSERT INTO commits(
                            id, depth, kind, item_id, turn_id,
                            payload, send_to_llm, payload_ts, mut_node_id, mut_seq, origin_node_id, origin_seq
                         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
                         ON CONFLICT(id) DO NOTHING",
                    )?
                    .execute(params![
                        node.id,
                        node.depth,
                        &node.kind,
                        node.item_id,
                        &node.turn_id,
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
                        index_content_block_attachments(tx.conn, node.id, &node.payload, false)?;
                    }
                    on_commit_inserted(tx.conn, node.item_id, &mut keys)?;
                    out.changed = true;
                    graph_content_changed = true;
                }
            } else if let Some(cur_ts) = existing_ts
                && !node.payload_ts.is_empty()
                && node.payload_ts > cur_ts
            {
                tx.prepare_cached(
                    "UPDATE commits
                     SET payload=?2, payload_ts=?3, mut_node_id=?4, mut_seq=?5
                     WHERE id=?1",
                )?
                .execute(params![
                    node.id,
                    &node.payload,
                    &node.payload_ts,
                    &node.mut_node_id,
                    node.mut_seq
                ])?;
                if node.kind == "content_block" {
                    index_content_block_attachments(tx.conn, node.id, &node.payload, true)?;
                }
                tx.clear_validation_cache();
                out.changed = true;
                graph_content_changed = true;
            }
        }

        for edge in &delta.commit_edges {
            id::observe_id(edge.child_id);
            id::observe_id(edge.parent_id);
            if !edge.hlc_ts.is_empty() {
                tx.observe_hlc(&edge.hlc_ts)?;
            }
            let cur_ts: Option<String> = tx
                .prepare_cached(
                    "SELECT hlc_ts FROM commit_edges WHERE child_id=?1 AND parent_id=?2",
                )?
                .query_row(params![edge.child_id, edge.parent_id], |r| r.get(0))
                .optional()?;
            if cur_ts.as_deref().is_none_or(|t| edge.hlc_ts.as_str() > t) {
                tx.prepare_cached(
                    "INSERT INTO commit_edges(child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(child_id, parent_id) DO UPDATE SET
                        ord=excluded.ord,
                        deleted=excluded.deleted,
                        hlc_ts=excluded.hlc_ts,
                        origin_node_id=excluded.origin_node_id,
                        origin_seq=excluded.origin_seq",
                )?
                .execute(params![
                    edge.child_id,
                    edge.parent_id,
                    edge.ord,
                    i64::from(edge.deleted),
                    &edge.hlc_ts,
                    &edge.origin_node_id,
                    edge.origin_seq
                ])?;
                tx.clear_validation_cache();
                out.changed = true;
                graph_content_changed = true;
            }
        }

        for layout in &delta.commit_layout {
            if !layout.hlc_ts.is_empty() {
                tx.observe_hlc(&layout.hlc_ts)?;
            }
            let cur_ts: Option<String> = tx
                .prepare_cached("SELECT hlc_ts FROM commit_layout WHERE commit_id=?1")?
                .query_row([&layout.commit_id], |r| r.get(0))
                .optional()?;
            if cur_ts.as_deref().is_none_or(|t| layout.hlc_ts.as_str() > t) {
                tx.prepare_cached(
                    "INSERT INTO commit_layout(commit_id, x, y, collapsed, color, hlc_ts, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                     ON CONFLICT(commit_id) DO UPDATE SET
                        x=excluded.x,
                        y=excluded.y,
                        collapsed=excluded.collapsed,
                        color=excluded.color,
                        hlc_ts=excluded.hlc_ts,
                        origin_node_id=excluded.origin_node_id,
                        origin_seq=excluded.origin_seq",
                )?
                .execute(params![
                    &layout.commit_id,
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

        for ts in &delta.turn_settled {
            id::observe_id(ts.commit_id);
            let ins = tx
                .prepare_cached(
                    "INSERT INTO turn_settled(commit_id, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3) ON CONFLICT(commit_id, origin_node_id) DO NOTHING",
                )?
                .execute(params![ts.commit_id, &ts.origin_node_id, ts.origin_seq])?;
            if ins > 0 {
                out.changed = true;
            }
        }

        keys.finish(tx.conn)?;

        for (origin_node_id, &claimed_seq) in &delta.advanced_vector {
            let cur_seq: i64 = tx
                .prepare_cached(
                    "SELECT coalesce((SELECT seq FROM sync_vectors WHERE scope=?1 AND node_id=?2), 0)",
                )?
                .query_row(params![GRAPH_SCOPE, origin_node_id], |r| r.get(0))?;
            if claimed_seq > cur_seq {
                let mut seq_stmt = tx.prepare_cached(
                    "SELECT origin_seq FROM items
                     WHERE origin_node_id=?1 AND origin_seq>?2 AND origin_seq<=?3
                     UNION ALL
                     SELECT origin_seq FROM commits
                     WHERE origin_node_id=?1 AND origin_seq>?2 AND origin_seq<=?3
                     UNION ALL
                     SELECT origin_seq FROM turn_settled
                     WHERE origin_node_id=?1 AND origin_seq>?2 AND origin_seq<=?3
                     UNION ALL
                     SELECT origin_seq FROM invalidated_warnings
                     WHERE origin_node_id=?1 AND origin_seq>?2 AND origin_seq<=?3",
                )?;
                let present: HashSet<i64> = seq_stmt
                    .query_map(params![origin_node_id, cur_seq, claimed_seq], |r| r.get(0))?
                    .collect::<rusqlite::Result<HashSet<_>>>()?;
                for seq in (cur_seq + 1)..=claimed_seq {
                    if !present.contains(&seq) {
                        return Err(Error::bad(format!(
                            "incomplete graph delta vector for origin {origin_node_id}: missing origin_seq {seq}"
                        )));
                    }
                }
                advance_vector(tx.conn, GRAPH_SCOPE, origin_node_id, claimed_seq)?;
            }
        }

        for (origin_node_id, &claimed_seq) in &delta.advanced_mut_vector {
            advance_vector(tx.conn, GRAPH_MUT_SCOPE, origin_node_id, claimed_seq)?;
        }

        if graph_content_changed {
            let active_branches: Vec<BranchId> = tx
                .prepare_cached("SELECT id FROM branches WHERE deleted=0 AND head_commit_id IS NOT NULL")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for bid in active_branches {
                match reconcile_branch_context(tx, bid)? {
                    ActiveContextChange::Switched(_) | ActiveContextChange::Cleared => {
                        out.reset_branches.insert(bid);
                        out.new_items_by_branch.remove(&bid);
                    }
                    ActiveContextChange::Appended(_) => {
                        out.reset_branches.insert(bid);
                    }
                    ActiveContextChange::Unchanged | ActiveContextChange::Incomplete => {}
                }
            }
        } else if out.changed {
            out.layout_only = true;
        }
        Ok(out)
    })
}

enum GraphEventKey {
    Item(ItemId),
    Commit(CommitId),
    TurnSettled(CommitId),
    InvalidatedWarning(ItemId),
}

struct GraphEventMeta {
    origin_seq: i64,
    unpacked_bytes: usize,
    key: GraphEventKey,
}

fn push_graph_events(
    stmt: &mut rusqlite::CachedStatement<'_>,
    origin_node_id: &str,
    remote_seq: i64,
    decode: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<GraphEventMeta>,
    events: &mut Vec<GraphEventMeta>,
    safe_ceiling: &mut i64,
) -> Result<()> {
    let list = stmt
        .query_map(
            params![origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64],
            decode,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    collect_bounded_metas(list, |e| e.origin_seq, events, safe_ceiling);
    Ok(())
}

pub fn read_graph_delta(
    conn: &Connection,
    has_octet_length: bool,
    remote_vector: &BTreeMap<String, i64>,
    remote_mut_vector: &BTreeMap<String, i64>,
) -> Result<GraphDelta> {
    let local_vec = read_vector(conn, GRAPH_SCOPE)?;
    let local_mut_vec = read_vector(conn, GRAPH_MUT_SCOPE)?;
    let mut delta = GraphDelta::default();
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
    let mut emitted_commit_ids: HashSet<CommitId> = HashSet::new();

    let mut item_meta_stmt = conn.prepare_cached(size_sql!(
        has_octet_length,
        "SELECT id, origin_seq, octet_length(payload)
         FROM items
         WHERE origin_node_id=?1 AND origin_seq>?2
         ORDER BY origin_seq ASC, id ASC LIMIT (?3+0)"
    ))?;
    let mut commit_meta_stmt = conn.prepare_cached(size_sql!(
        has_octet_length,
        "SELECT id, origin_seq, octet_length(payload)
         FROM commits
         WHERE origin_node_id=?1 AND origin_seq>?2
         ORDER BY origin_seq ASC, id ASC LIMIT (?3+0)"
    ))?;
    let mut settled_meta_stmt = conn.prepare_cached(
        "SELECT commit_id, origin_seq
         FROM turn_settled
         WHERE origin_node_id=?1 AND origin_seq>?2
         ORDER BY origin_seq ASC, commit_id ASC LIMIT (?3+0)",
    )?;
    let mut warn_meta_stmt = conn.prepare_cached(
        "SELECT item_id, origin_seq
         FROM invalidated_warnings
         WHERE origin_node_id=?1 AND origin_seq>?2
         ORDER BY origin_seq ASC, item_id ASC LIMIT (?3+0)",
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

        let mut events: Vec<GraphEventMeta> = Vec::new();
        let mut safe_ceiling = i64::MAX;
        let mut pull_ev =
            |stmt: &mut rusqlite::CachedStatement<'_>,
             decode: fn(&rusqlite::Row<'_>) -> rusqlite::Result<GraphEventMeta>| {
                push_graph_events(
                    stmt,
                    &origin_node_id,
                    remote_seq,
                    decode,
                    &mut events,
                    &mut safe_ceiling,
                )
            };
        pull_ev(&mut item_meta_stmt, |r| {
            Ok(GraphEventMeta {
                origin_seq: r.get(1)?,
                unpacked_bytes: est_wire_bytes(r.get(2)?, 0, 1, 512),
                key: GraphEventKey::Item(r.get(0)?),
            })
        })?;
        pull_ev(&mut commit_meta_stmt, |r| {
            Ok(GraphEventMeta {
                origin_seq: r.get(1)?,
                unpacked_bytes: est_wire_bytes(r.get(2)?, 0, 1, 384),
                key: GraphEventKey::Commit(r.get(0)?),
            })
        })?;
        pull_ev(&mut settled_meta_stmt, |r| {
            Ok(GraphEventMeta {
                origin_seq: r.get(1)?,
                unpacked_bytes: 192,
                key: GraphEventKey::TurnSettled(r.get(0)?),
            })
        })?;
        pull_ev(&mut warn_meta_stmt, |r| {
            Ok(GraphEventMeta {
                origin_seq: r.get(1)?,
                unpacked_bytes: 192,
                key: GraphEventKey::InvalidatedWarning(r.get(0)?),
            })
        })?;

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
        let mut commit_ids = Vec::new();
        for (key, origin_seq) in selected {
            match key {
                GraphEventKey::Item(id) => item_ids.push(id),
                GraphEventKey::Commit(id) => commit_ids.push(id),
                GraphEventKey::TurnSettled(commit_id) => {
                    delta.turn_settled.push(TurnSettledWire {
                        commit_id,
                        origin_node_id: origin_node_id.clone(),
                        origin_seq,
                    });
                }
                GraphEventKey::InvalidatedWarning(item_id) => {
                    delta.invalidated_warnings.push(InvalidatedWarningWire {
                        item_id,
                        origin_node_id: origin_node_id.clone(),
                        origin_seq,
                    });
                }
            }
        }
        let items = page_rows(
            conn,
            "SELECT i.id, branch_id, kind, payload, target_id, llm_call_id, idempotency_key,
                    codemode_call_item_id, origin_node_id, origin_seq, j.key
             FROM json_each(?1) j CROSS JOIN items i WHERE i.id=j.value",
            &item_ids,
            |r| {
                Ok(ItemWire {
                    id: r.get(0)?,
                    branch_id: r.get(1)?,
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
                    return Err(Error::bad("GraphDelta inline body exceeds limit"));
                }
                item.inline_payload_len = Some(item.payload.len() as u32);
            }
            delta.items.push(item);
        }
        let loaded_commits = page_rows(
            conn,
            commit_wire_sql!(
                ", j.key FROM json_each(?1) j CROSS JOIN commits WHERE commits.id=j.value"
            ),
            &commit_ids,
            commit_wire_from_row,
        )?;
        for n in loaded_commits {
            if n.kind == "content_block" {
                collect_attachment_refs_from_item(&n.payload, &mut referenced_attachments);
            }
            emitted_commit_ids.insert(n.id);
            delta.commits.push(n);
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

    if !mut_caught_up {
        let mut edge_stmt = conn.prepare_cached(
            "SELECT child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq
             FROM commit_edges
             WHERE origin_node_id=?1 AND origin_seq>?2
             ORDER BY origin_seq ASC, child_id ASC, parent_id ASC LIMIT (?3+0)",
        )?;
        let mut layout_stmt = conn.prepare_cached(
            "SELECT commit_id, x, y, collapsed, color, hlc_ts, origin_node_id, origin_seq
             FROM commit_layout
             WHERE origin_node_id=?1 AND origin_seq>?2
             ORDER BY origin_seq ASC, commit_id ASC LIMIT (?3+0)",
        )?;
        let mut mut_commit_stmt = conn.prepare_cached(commit_wire_sql!(
            " FROM commits WHERE mut_node_id=?1 AND mut_seq>?2 ORDER BY mut_seq ASC, id ASC LIMIT (?3+0)"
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
            let p = params![&origin_node_id, remote_seq, DELTA_PAGE_LIMIT as i64];
            let edges = edge_stmt
                .query_map(p, |r| {
                    Ok(CommitEdgeWire {
                        child_id: r.get(0)?,
                        parent_id: r.get(1)?,
                        ord: r.get(2)?,
                        deleted: r.get::<_, i64>(3)? != 0,
                        hlc_ts: r.get(4)?,
                        origin_node_id: r.get(5)?,
                        origin_seq: r.get(6)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let layouts = layout_stmt
                .query_map(p, |r| {
                    Ok(CommitLayoutWire {
                        commit_id: r.get(0)?,
                        x: r.get(1)?,
                        y: r.get(2)?,
                        collapsed: r.get::<_, i64>(3)? != 0,
                        color: r.get(4)?,
                        hlc_ts: r.get(5)?,
                        origin_node_id: r.get(6)?,
                        origin_seq: r.get(7)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut_commits = mut_commit_stmt
                .query_map(p, commit_wire_from_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            enum MutRow {
                Edge(CommitEdgeWire),
                Layout(CommitLayoutWire),
                Commit(CommitWire),
            }
            let mut combined: Vec<(i64, usize, MutRow)> = Vec::new();
            collect_bounded_metas(
                edges
                    .into_iter()
                    .map(|e| (e.origin_seq, 192, MutRow::Edge(e)))
                    .collect(),
                |(seq, ..)| *seq,
                &mut combined,
                &mut safe_ceiling,
            );
            collect_bounded_metas(
                layouts
                    .into_iter()
                    .map(|l| (l.origin_seq, 192, MutRow::Layout(l)))
                    .collect(),
                |(seq, ..)| *seq,
                &mut combined,
                &mut safe_ceiling,
            );
            collect_bounded_metas(
                mut_commits
                    .into_iter()
                    .map(|n| {
                        (
                            n.mut_seq,
                            n.payload.len().saturating_add(384),
                            MutRow::Commit(n),
                        )
                    })
                    .collect(),
                |(seq, ..)| *seq,
                &mut combined,
                &mut safe_ceiling,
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
                    MutRow::Edge(e) => delta.commit_edges.push(e),
                    MutRow::Layout(l) => delta.commit_layout.push(l),
                    MutRow::Commit(n) => {
                        if n.kind == "content_block" {
                            collect_attachment_refs_from_item(
                                &n.payload,
                                &mut referenced_attachments,
                            );
                        }
                        if emitted_commit_ids.insert(n.id) {
                            delta.commits.push(n);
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
