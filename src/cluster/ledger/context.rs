use std::collections::HashSet;

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use super::{
    ActiveContextChange, GRAPH_MUT_SCOPE, GRAPH_SCOPE, collect_attachment_ids_from_value,
    next_catalog_rev, next_origin_seq,
};
use crate::{
    Error, Result,
    id::{BranchId, CommitId, ItemId},
    store::DbTx,
};

pub fn touch_branch_body(tx: &mut DbTx<'_>, bid: BranchId) -> Result<()> {
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached("UPDATE branches SET sync_rev=?2 WHERE id=?1 AND deleted=0")?
        .execute(params![bid, rev])?;
    tx.stage_catalog();
    Ok(())
}

pub fn commit_branch_complete(conn: &Connection, head_id: CommitId) -> Result<bool> {
    Ok(crate::graph::project_branch(conn, head_id)?.is_some())
}

pub fn branch_complete(conn: &Connection, bid: BranchId) -> Result<bool> {
    let row: Option<(bool, Option<CommitId>)> = conn
        .prepare_cached("SELECT deleted, head_commit_id FROM branches WHERE id=?")?
        .query_row([bid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((deleted, head_commit_id)) = row else {
        return Ok(true);
    };
    if deleted {
        return Ok(false);
    }
    let Some(head_id) = head_commit_id else {
        return Ok(true);
    };
    commit_branch_complete(conn, head_id)
}

pub fn reconcile_branch_context(tx: &mut DbTx<'_>, bid: BranchId) -> Result<ActiveContextChange> {
    let mut proof = tx.validation_cache.materialized_tip;
    let change = reconcile_branch_context_inner(tx.conn, bid, &mut proof)?;
    match change {
        ActiveContextChange::Switched(Some(prefix))
        | ActiveContextChange::Appended(Some(prefix)) => {
            tx.validation_cache.truncate_to(bid, prefix);
        }
        ActiveContextChange::Appended(None)
        | ActiveContextChange::Switched(None)
        | ActiveContextChange::Cleared
        | ActiveContextChange::Incomplete => tx.invalidate_validation(bid),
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

fn reconcile_branch_context_inner(
    conn: &Connection,
    bid: BranchId,
    proof: &mut Option<(BranchId, CommitId)>,
) -> Result<ActiveContextChange> {
    let row: Option<(bool, Option<CommitId>)> = conn
        .prepare_cached("SELECT deleted, head_commit_id FROM branches WHERE id=?")?
        .query_row([bid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let head_commit = match row {
        Some((false, Some(head_id))) => head_id,
        _ => {
            let deleted = conn
                .prepare_cached("DELETE FROM branch_context WHERE branch_id=?")?
                .execute([bid])?;
            return Ok(if deleted > 0 {
                ActiveContextChange::Cleared
            } else {
                ActiveContextChange::Unchanged
            });
        }
    };
    let change = crate::graph::materialize_projection(conn, bid, head_commit)?;
    if matches!(
        change,
        ActiveContextChange::Appended(_)
            | ActiveContextChange::Switched(_)
            | ActiveContextChange::Unchanged
    ) {
        *proof = Some((bid, head_commit));
    }
    Ok(change)
}

pub fn reconcile_idempotency_key(conn: &Connection, bid: BranchId, key: &str) -> Result<()> {
    for kind in ["user_message", "external_event"] {
        let settled_or_withdrawn: bool = conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM items i
                    WHERE i.branch_id=?1 AND i.idempotency_key=?2 AND i.kind=?3
                      AND (EXISTS(SELECT 1 FROM commits c WHERE c.item_id=i.id)
                           OR (?3='user_message' AND EXISTS(SELECT 1 FROM items w INDEXED BY items_by_target WHERE w.branch_id=?1 AND w.kind='withdrawal' AND w.target_id=i.id))
                           OR (?3='external_event' AND json_extract(i.payload,'$.notify') != 1))
                )",
            )?
            .query_row(params![bid, key, kind], |r| r.get(0))?;
        conn.prepare_cached(
            "DELETE FROM pending_inputs
             WHERE branch_id=?1
               AND item_id IN (SELECT id FROM items WHERE branch_id=?1 AND idempotency_key=?2 AND kind=?3)",
        )?
        .execute(params![bid, key, kind])?;
        if !settled_or_withdrawn {
            conn.prepare_cached(
                "INSERT INTO pending_inputs(branch_id, item_id, kind)
                 SELECT ?1, id, ?3 FROM items
                 WHERE branch_id=?1 AND idempotency_key=?2 AND kind=?3
                   AND (?3!='external_event' OR json_extract(payload,'$.notify')=1)
                 ORDER BY id ASC LIMIT 1
                 ON CONFLICT(branch_id, item_id) DO NOTHING",
            )?
            .execute(params![bid, key, kind])?;
        }
    }
    Ok(())
}

pub(super) enum PendingKeys {
    Immediate,
    Page(HashSet<(BranchId, ItemId)>),
}

impl PendingKeys {
    fn reconcile(&mut self, conn: &Connection, bid: BranchId, id: ItemId) -> Result<bool> {
        match self {
            Self::Immediate => {
                let key: Option<String> = conn
                    .prepare_cached(
                        "SELECT idempotency_key FROM items WHERE id=?1 AND branch_id=?2",
                    )?
                    .query_row(params![id, bid], |r| r.get(0))
                    .optional()?
                    .flatten();
                if let Some(key) = key {
                    reconcile_idempotency_key(conn, bid, &key)?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            Self::Page(pairs) => {
                let keyed: bool = conn
                    .prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM items WHERE id=?1 AND branch_id=?2 AND idempotency_key IS NOT NULL)",
                    )?
                    .query_row(params![id, bid], |r| r.get(0))?;
                if keyed {
                    pairs.insert((bid, id));
                }
                Ok(keyed)
            }
        }
    }

    pub(super) fn finish(self, conn: &Connection) -> Result<()> {
        if let Self::Page(pairs) = self
            && !pairs.is_empty()
        {
            let mut stmt = conn.prepare_cached(
                "SELECT branch_id, idempotency_key FROM items WHERE id=?1 AND idempotency_key IS NOT NULL",
            )?;
            let mut seen = HashSet::new();
            for (_bid, id) in pairs {
                if let Some((bid, key)) = stmt
                    .query_row([id], |r| {
                        Ok((r.get::<_, BranchId>(0)?, r.get::<_, String>(1)?))
                    })
                    .optional()?
                    && seen.insert((bid, key.clone()))
                {
                    reconcile_idempotency_key(conn, bid, &key)?;
                }
            }
        }
        Ok(())
    }
}

pub fn on_item_inserted(
    conn: &Connection,
    bid: BranchId,
    id: ItemId,
    kind: &str,
    payload: &Value,
    target_id: Option<ItemId>,
) -> Result<()> {
    on_item_inserted_with_keys(
        conn,
        bid,
        id,
        kind,
        payload,
        target_id,
        &mut PendingKeys::Immediate,
    )
}

pub(super) fn on_item_inserted_with_keys(
    conn: &Connection,
    bid: BranchId,
    id: ItemId,
    kind: &str,
    payload: &Value,
    target_id: Option<ItemId>,
    keys: &mut PendingKeys,
) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO unattached_items(branch_id, item_id) SELECT ?1, ?2
         WHERE NOT EXISTS(SELECT 1 FROM commits WHERE item_id=?2)
         ON CONFLICT(branch_id, item_id) DO NOTHING",
    )?
    .execute(params![bid, id])?;
    let mut att_refs = HashSet::new();
    collect_attachment_ids_from_value(payload, &mut att_refs);
    if !att_refs.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO item_attachments(item_id, attachment_id)
             VALUES(?1, ?2)
             ON CONFLICT(attachment_id, item_id) DO NOTHING",
        )?;
        for aid in att_refs {
            stmt.execute(params![id, aid])?;
        }
    }
    match kind {
        "user_message" => {
            if !keys.reconcile(conn, bid, id)? {
                conn.prepare_cached(
                    "INSERT INTO pending_inputs(branch_id, item_id, kind)
                     SELECT ?1, ?2, 'user_message'
                     WHERE NOT EXISTS(SELECT 1 FROM items w INDEXED BY items_by_target WHERE w.branch_id=?1 AND w.kind='withdrawal' AND w.target_id=?2)
                       AND NOT EXISTS(SELECT 1 FROM commits c WHERE c.item_id=?2)
                     ON CONFLICT(branch_id, item_id) DO NOTHING",
                )?
                .execute(params![bid, id])?;
            }
        }
        "codemode_event" => {
            if payload.get("notify").and_then(Value::as_bool) == Some(true) {
                conn.prepare_cached(
                    "INSERT INTO pending_inputs(branch_id, item_id, kind)
                     SELECT ?1, ?2, 'codemode_event'
                     WHERE NOT EXISTS(SELECT 1 FROM invalidated_warnings iw WHERE iw.item_id=?2)
                       AND NOT EXISTS(SELECT 1 FROM commits c WHERE c.item_id=?2)
                     ON CONFLICT(branch_id, item_id) DO NOTHING",
                )?
                .execute(params![bid, id])?;
            }
        }
        "external_event" => {
            if payload.get("notify").and_then(Value::as_bool) == Some(true)
                && !keys.reconcile(conn, bid, id)?
            {
                conn.prepare_cached(
                    "INSERT INTO pending_inputs(branch_id, item_id, kind)
                     SELECT ?1, ?2, 'external_event'
                     WHERE NOT EXISTS(SELECT 1 FROM commits c WHERE c.item_id=?2)
                     ON CONFLICT(branch_id, item_id) DO NOTHING",
                )?
                .execute(params![bid, id])?;
            }
        }
        "withdrawal" => {
            if let Some(target) = target_id
                && !keys.reconcile(conn, bid, target)?
            {
                conn.prepare_cached(
                    "DELETE FROM pending_inputs WHERE branch_id=?1 AND item_id=?2",
                )?
                .execute(params![bid, target])?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn on_commit_inserted(
    conn: &Connection,
    item_id: Option<ItemId>,
    keys: &mut PendingKeys,
) -> Result<()> {
    if let Some(iid) = item_id {
        let item_bid: Option<BranchId> = conn
            .prepare_cached("SELECT branch_id FROM items WHERE id=?1")?
            .query_row([iid], |r| r.get(0))
            .optional()?;
        if let Some(bid) = item_bid {
            conn.prepare_cached("DELETE FROM unattached_items WHERE branch_id=?1 AND item_id=?2")?
                .execute(params![bid, iid])?;
            if !keys.reconcile(conn, bid, iid)? {
                conn.prepare_cached(
                    "DELETE FROM pending_inputs WHERE branch_id=?1 AND item_id=?2",
                )?
                .execute(params![bid, iid])?;
            }
        }
    }
    Ok(())
}

pub fn append_commit_items_at(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    item_ids: &[ItemId],
    expected_head: Option<Option<CommitId>>,
    touch_updated_at: Option<i64>,
) -> Result<Vec<CommitId>> {
    let entries: Vec<(ItemId, Vec<CommitId>)> =
        item_ids.iter().map(|&id| (id, Vec::new())).collect();
    append_commit_items_with_extra_parents(tx, bid, &entries, expected_head, touch_updated_at)
}

pub fn append_commit_items_with_extra_parents(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    items_with_extra: &[(ItemId, Vec<CommitId>)],
    expected_head: Option<Option<CommitId>>,
    touch_updated_at: Option<i64>,
) -> Result<Vec<CommitId>> {
    let mut parent_id: Option<CommitId> = tx
        .prepare_cached("SELECT head_commit_id FROM branches WHERE id=? AND deleted=0")?
        .query_row([bid], |r| r.get(0))
        .optional()?
        .flatten();
    if let Some(expected) = expected_head
        && parent_id != expected
    {
        return Err(Error::conflict("branch head changed during execution"));
    }
    if items_with_extra.is_empty() {
        return Ok(Vec::new());
    }
    let mut depth: i64 = match parent_id {
        Some(hid) => tx
            .prepare_cached("SELECT depth FROM commits WHERE id=?1")?
            .query_row([hid], |r| r.get(0))?,
        None => 0,
    };

    let mut created = Vec::with_capacity(items_with_extra.len());
    let edge_ts = tx.tick_hlc()?;
    for (item_id, extra_parents) in items_with_extra {
        let item_id = *item_id;
        let cid = CommitId::new()?;
        depth += 1;
        let origin_seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
        let turn_id = crate::graph::resolve_turn_id(tx, parent_id, cid)?;
        tx.prepare_cached(
            "INSERT INTO commits(id, depth, kind, item_id, turn_id, payload, send_to_llm, origin_node_id, origin_seq)
             VALUES(?1, ?2, 'message_item', ?3, ?4, '{}', 1, ?5, ?6)",
        )?
        .execute(params![cid, depth, item_id, turn_id, tx.node_id, origin_seq])?;
        let mut ord = 0i64;
        if let Some(pid) = parent_id {
            let eseq = next_origin_seq(tx, GRAPH_MUT_SCOPE, tx.node_id)?;
            tx.prepare_cached(
                "INSERT INTO commit_edges(child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                 VALUES(?1, ?2, ?3, 0, ?4, ?5, ?6)",
            )?
            .execute(params![cid, pid, ord, edge_ts, tx.node_id, eseq])?;
            ord += 1;
        }
        for &extra in extra_parents {
            if Some(extra) == parent_id {
                continue;
            }
            let eseq = next_origin_seq(tx, GRAPH_MUT_SCOPE, tx.node_id)?;
            tx.prepare_cached(
                "INSERT INTO commit_edges(child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                 VALUES(?1, ?2, ?3, 0, ?4, ?5, ?6)",
            )?
            .execute(params![cid, extra, ord, edge_ts, tx.node_id, eseq])?;
            ord += 1;
        }
        on_commit_inserted(tx, Some(item_id), &mut PendingKeys::Immediate)?;
        parent_id = Some(cid);
        created.push(cid);
    }

    // Snapshot any working observations recorded by codemode tools during this step before
    // `advance_branch_head` rematerializes `branch_observations` from the causal commit DAG.
    let working_obs: Vec<(String, String, String, String, String)> = {
        let mut st = tx.prepare_cached(
            "SELECT scope, target_key, seen_hash, comments_hash, meta_json
             FROM branch_observations WHERE branch_id=?1",
        )?;
        st.query_map([bid], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    };

    let last_head = *created.last().unwrap();
    advance_branch_head(tx, bid, last_head, touch_updated_at)?;

    if !working_obs.is_empty() {
        let mut flushed = false;
        for (scope, target_key, seen_hash, comments_hash, meta_raw) in working_obs {
            let cur: Option<(String, String)> = tx
                .prepare_cached(
                    "SELECT seen_hash, comments_hash FROM branch_observations
                     WHERE branch_id=?1 AND scope=?2 AND target_key=?3",
                )?
                .query_row(params![bid, &scope, &target_key], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .optional()?;
            if cur
                .as_ref()
                .is_some_and(|(sh, ch)| sh == &seen_hash && ch == &comments_hash)
            {
                continue;
            }
            let meta: serde_json::Value =
                serde_json::from_str(&meta_raw).unwrap_or_else(|_| serde_json::json!({}));
            crate::blocks::record_commit_observation(
                tx,
                last_head,
                &scope,
                &target_key,
                &seen_hash,
                &comments_hash,
                &meta,
            )?;
            flushed = true;
        }
        if flushed {
            crate::graph::rematerialize_branch_observations(tx.conn, bid, last_head)?;
        }
    }
    Ok(created)
}

pub fn advance_branch_head(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    new_head: CommitId,
    touch_updated_at: Option<i64>,
) -> Result<()> {
    let ts = tx.tick_hlc()?;
    let rev = next_catalog_rev(tx)?;
    if let Some(now) = touch_updated_at {
        tx.prepare_cached(
            "UPDATE branches
             SET head_commit_id=?2, head_ts=?3, updated_at=max(updated_at, ?4), sync_rev=?5
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![bid, new_head, ts, now, rev])?;
    } else {
        tx.prepare_cached(
            "UPDATE branches
             SET head_commit_id=?2, head_ts=?3, sync_rev=?4
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![bid, new_head, ts, rev])?;
    }
    reconcile_branch_context(tx, bid)?;
    tx.stage_graph();
    tx.stage_catalog();
    Ok(())
}

pub fn mark_turn_settled_commit(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    expected_head: CommitId,
) -> Result<bool> {
    let cur_head: Option<CommitId> = tx
        .prepare_cached("SELECT head_commit_id FROM branches WHERE id=? AND deleted=0")?
        .query_row([bid], |r| r.get(0))
        .optional()?
        .flatten();
    if cur_head != Some(expected_head) {
        return Err(Error::conflict("branch head changed before settling turn"));
    }
    let already: bool = tx
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE commit_id=?)")?
        .query_row([expected_head], |r| r.get(0))?;
    if already {
        return Ok(false);
    }
    let origin_seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
    let changed = tx
        .prepare_cached(
            "INSERT INTO turn_settled(commit_id, origin_node_id, origin_seq)
             VALUES(?1, ?2, ?3)
             ON CONFLICT(commit_id, origin_node_id) DO NOTHING",
        )?
        .execute(params![expected_head, tx.node_id, origin_seq])?;
    if changed > 0 {
        tx.stage_graph();
    }
    Ok(changed > 0)
}

pub(super) fn upsert_tombstoned_branch(tx: &mut DbTx<'_>, bid: BranchId) -> Result<()> {
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(
        "INSERT INTO branches(
            id, canvas_id, canvas_ts, title, title_ts, created_at, updated_at,
            status, last_error, status_ts, model_id, reasoning_effort, cache_ttl, selection_ts,
            attached_extensions_json, attached_extensions_ts, head_commit_id, head_ts, deleted, sync_rev
         ) VALUES(?1,'','','','',0,0,'idle','','','',NULL,NULL,'','[]','',NULL,'',1,?2)
         ON CONFLICT(id) DO UPDATE SET
            deleted=1, canvas_id='', canvas_ts='', title='', title_ts='', created_at=0, updated_at=0,
            status='idle', last_error='', status_ts='',
            local_status=NULL, local_error='',
            model_id='', reasoning_effort=NULL, cache_ttl=NULL, selection_ts='',
            attached_extensions_json='[]', attached_extensions_ts='',
            head_commit_id=NULL, head_ts='', sync_rev=excluded.sync_rev",
    )?
    .execute(params![bid, rev])?;
    cleanup_deleted_branch_data(tx, bid)
}

/// Tombstones a branch pointer. Shared commits and items remain intact for sibling/merged branches;
/// unreachable orphan commits are reclaimed separately by `POST /graph/gc`.
pub fn tombstone_branch(tx: &mut DbTx<'_>, bid: BranchId) -> Result<bool> {
    let Some(already_deleted) = tx
        .prepare_cached("SELECT deleted FROM branches WHERE id=?")?
        .query_row([bid], |r| r.get::<_, bool>(0))
        .optional()?
    else {
        return Ok(false);
    };
    if !already_deleted {
        upsert_tombstoned_branch(tx, bid)?;
        tx.stage_catalog();
    } else {
        cleanup_deleted_branch_data(tx, bid)?;
    }
    Ok(true)
}

pub(super) fn cleanup_deleted_branch_data(tx: &mut DbTx<'_>, bid: BranchId) -> Result<()> {
    tx.invalidate_validation(bid);
    let conn = tx.conn;
    conn.prepare_cached("UPDATE llm_calls SET branch_id=NULL WHERE branch_id=?")?
        .execute([bid])?;
    for sql in [
        "DELETE FROM branch_context WHERE branch_id=?",
        "DELETE FROM branch_observations WHERE branch_id=?",
        "DELETE FROM pending_inputs WHERE branch_id=?",
        "DELETE FROM unattached_items WHERE branch_id=?",
    ] {
        conn.prepare_cached(sql)?.execute([bid])?;
    }
    Ok(())
}
