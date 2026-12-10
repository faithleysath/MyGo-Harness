use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{delete, get, post},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use crate::{
    App, Error, Json, Query, Result, blocks,
    cluster::{
        exec::WriterTarget,
        ledger::{
            ActiveContextChange, GRAPH_MUT_SCOPE, GRAPH_SCOPE, advance_branch_head,
            index_content_block_attachments_value, next_origin_seq, on_item_inserted,
        },
    },
    id::{BlockId, BranchId, CommitId, ItemId, PointerId},
    store::{self, BranchStatus, DbTx, branch},
    vfs,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActiveEntry {
    MessageItem {
        commit_id: CommitId,
        item_id: ItemId,
    },
    ContextSnapshot {
        commit_id: CommitId,
    },
    Checkpoint {
        commit_id: CommitId,
    },
}

impl ActiveEntry {
    pub fn commit_id(&self) -> CommitId {
        match *self {
            Self::MessageItem { commit_id, .. }
            | Self::ContextSnapshot { commit_id }
            | Self::Checkpoint { commit_id } => commit_id,
        }
    }

    pub fn item_id(&self) -> Option<ItemId> {
        match *self {
            Self::MessageItem { item_id, .. } => Some(item_id),
            Self::ContextSnapshot { .. } | Self::Checkpoint { .. } => None,
        }
    }

    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::MessageItem { .. } => "message_item",
            Self::ContextSnapshot { .. } => "context_snapshot",
            Self::Checkpoint { .. } => "checkpoint",
        }
    }
}

#[derive(Clone, Debug)]
pub struct BranchProjection {
    pub entries: Vec<ActiveEntry>,
    pub meta_markers: Vec<CommitId>,
    #[allow(
        dead_code,
        reason = "projected active checkpoint commit retained on BranchProjection for DAG consumers"
    )]
    pub active_checkpoint: Option<CommitId>,
    pub covered_commits: HashSet<CommitId>,
    pub ancestor_commits: HashSet<CommitId>,
    pub ordered_uncovered: Vec<CommitId>,
}

#[derive(Clone)]
pub(crate) struct RawCommit {
    pub(crate) depth: i64,
    pub(crate) kind: String,
    pub(crate) item_id: Option<ItemId>,
    pub(crate) turn_id: Option<String>,
    pub(crate) payload: String,
    pub(crate) send_to_llm: bool,
}

pub(crate) struct LoadedGraph {
    pub(crate) commits: HashMap<CommitId, RawCommit>,
    pub(crate) edges: HashMap<CommitId, Vec<(i64, CommitId)>>,
}

impl LoadedGraph {
    pub(crate) fn load(conn: &Connection) -> Result<Self> {
        let mut commits = HashMap::new();
        {
            let mut stmt = conn.prepare_cached(
                "SELECT id, depth, kind, item_id, turn_id, payload, send_to_llm FROM commits",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(r) = rows.next()? {
                let id: CommitId = r.get(0)?;
                commits.insert(
                    id,
                    RawCommit {
                        depth: r.get(1)?,
                        kind: r.get(2)?,
                        item_id: r.get(3)?,
                        turn_id: r.get(4)?,
                        payload: r.get(5)?,
                        send_to_llm: r.get::<_, i64>(6)? != 0,
                    },
                );
            }
        }
        let mut edges: HashMap<CommitId, Vec<(i64, CommitId)>> = HashMap::new();
        {
            let mut stmt = conn.prepare_cached(
                "SELECT child_id, ord, parent_id
                 FROM commit_edges
                 WHERE deleted=0
                 ORDER BY child_id, ord ASC, parent_id ASC",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(r) = rows.next()? {
                edges
                    .entry(r.get(0)?)
                    .or_default()
                    .push((r.get(1)?, r.get(2)?));
            }
        }
        Ok(Self { commits, edges })
    }

    pub(crate) fn parents_of(&self, id: CommitId) -> Vec<CommitId> {
        self.edges
            .get(&id)
            .map(|list| list.iter().map(|(_, p)| *p).collect())
            .unwrap_or_default()
    }
}

/// Deterministically projects the global multi-parent Commit DAG rooted at `head_id`:
/// - Primary-parent-first (`ord=0`) DFS post-order preserves Prompt Cache prefix & deduplicates shared ancestors.
/// - Latest `checkpoint` masks earlier ordinary `message_item` and `context_snapshot` commits.
///
/// Returns `Ok(None)` if any reachable commit is missing, cyclic, or references a missing item.
pub fn project_branch(conn: &Connection, head_id: CommitId) -> Result<Option<BranchProjection>> {
    let graph = LoadedGraph::load(conn)?;
    project_branch_loaded(conn, &graph, head_id)
}

pub(crate) fn project_branch_loaded(
    conn: &Connection,
    graph: &LoadedGraph,
    head_id: CommitId,
) -> Result<Option<BranchProjection>> {
    if !graph.commits.contains_key(&head_id) {
        return Ok(None);
    }

    let mut state: HashMap<CommitId, u8> = HashMap::new(); // 1 = visiting, 2 = done
    let mut topo: Vec<CommitId> = Vec::new();
    let mut item_exists = conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM items WHERE id=?1)")?;

    fn dfs_validate(
        u: CommitId,
        graph: &LoadedGraph,
        state: &mut HashMap<CommitId, u8>,
        topo: &mut Vec<CommitId>,
        item_exists: &mut rusqlite::CachedStatement<'_>,
    ) -> Result<bool> {
        match state.get(&u).copied() {
            Some(2) => return Ok(true),
            Some(1) => return Ok(false), // cycle
            _ => {}
        }
        let Some(node) = graph.commits.get(&u) else {
            return Ok(false);
        };
        if node.kind == "message_item" {
            let Some(iid) = node.item_id else {
                return Ok(false);
            };
            let ok: bool = item_exists.query_row([iid], |r| r.get(0))?;
            if !ok {
                return Ok(false);
            }
        }
        state.insert(u, 1);
        for p in graph.parents_of(u) {
            if !dfs_validate(p, graph, state, topo, item_exists)? {
                return Ok(false);
            }
        }
        state.insert(u, 2);
        topo.push(u);
        Ok(true)
    }

    if !dfs_validate(head_id, graph, &mut state, &mut topo, &mut item_exists)? {
        return Ok(None);
    }
    drop(item_exists);

    let ancestor_commits: HashSet<CommitId> = state.keys().copied().collect();

    // Latest checkpoint along the branch.
    let active_checkpoint = topo
        .iter()
        .rev()
        .copied()
        .find(|id| graph.commits[id].kind == "checkpoint");

    // Ancestors masked by `active_checkpoint`.
    let mut covered_commits = HashSet::new();
    let mut insert_checkpoint_before: Option<CommitId> = None;
    let mut kept_root_snapshots: HashSet<CommitId> = HashSet::new();
    if let Some(cp_id) = active_checkpoint {
        let cp_payload: Value =
            serde_json::from_str(&graph.commits[&cp_id].payload).unwrap_or_else(|_| json!({}));
        let kept_from = cp_payload
            .get("kept_from_commit_id")
            .or_else(|| cp_payload.get("kept_from_node_id"))
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<CommitId>().ok())
            .filter(|k| ancestor_commits.contains(k));

        let mask_anchor = match kept_from {
            Some(k) => {
                insert_checkpoint_before = Some(k);
                k
            }
            None => cp_id,
        };
        let mut queue: VecDeque<CommitId> = VecDeque::new();
        for p in graph.parents_of(mask_anchor) {
            if kept_from.is_some()
                && graph
                    .commits
                    .get(&p)
                    .is_some_and(|raw| raw.kind == "context_snapshot")
                && graph.parents_of(p).is_empty()
            {
                // Preserve root `<block_pointer>` snapshots attached directly to the kept turn.
                kept_root_snapshots.insert(p);
                continue;
            }
            queue.push_back(p);
        }
        while let Some(cur) = queue.pop_front() {
            if covered_commits.insert(cur) {
                for p in graph.parents_of(cur) {
                    if !covered_commits.contains(&p) {
                        queue.push_back(p);
                    }
                }
            }
        }
    }

    let mut entries = Vec::with_capacity(topo.len());
    let mut meta_markers = Vec::new();
    let mut ordered_uncovered = Vec::with_capacity(topo.len());
    let mut checkpoint_emitted = false;

    for cid in topo {
        let node = &graph.commits[&cid];
        if node.kind == "meta_marker" {
            meta_markers.push(cid);
            continue;
        }
        if let Some(cp_id) = active_checkpoint
            && !checkpoint_emitted
            && (insert_checkpoint_before == Some(cid) || kept_root_snapshots.contains(&cid))
        {
            entries.push(ActiveEntry::Checkpoint { commit_id: cp_id });
            checkpoint_emitted = true;
        }
        if covered_commits.contains(&cid) {
            continue;
        }
        ordered_uncovered.push(cid);
        match node.kind.as_str() {
            "message_item" => {
                if node.send_to_llm
                    && let Some(item_id) = node.item_id
                {
                    entries.push(ActiveEntry::MessageItem {
                        commit_id: cid,
                        item_id,
                    });
                }
            }
            "context_snapshot" => {
                if node.send_to_llm {
                    entries.push(ActiveEntry::ContextSnapshot { commit_id: cid });
                }
            }
            "checkpoint" if active_checkpoint == Some(cid) && !checkpoint_emitted => {
                entries.push(ActiveEntry::Checkpoint { commit_id: cid });
                checkpoint_emitted = true;
            }
            _ => {}
        }
    }

    if let Some(cp_id) = active_checkpoint
        && !checkpoint_emitted
    {
        entries.push(ActiveEntry::Checkpoint { commit_id: cp_id });
    }

    Ok(Some(BranchProjection {
        entries,
        meta_markers,
        active_checkpoint,
        covered_commits,
        ancestor_commits,
        ordered_uncovered,
    }))
}

/// Deterministically rebuilds `branch_observations` from a branch's current `head_commit_id`.
pub fn rematerialize_branch_observations(
    conn: &Connection,
    bid: BranchId,
    head_id: CommitId,
) -> Result<()> {
    let Some(proj) = project_branch(conn, head_id)? else {
        conn.prepare_cached("DELETE FROM branch_observations WHERE branch_id=?1")?
            .execute([bid])?;
        return Ok(());
    };
    materialize_observations(conn, bid, &proj.ordered_uncovered)
}

/// Deterministically rebuilds `branch_observations` from uncovered causal commits in the DAG
/// (combining `commit_observations` and `context_pointers` mute states).
fn materialize_observations(
    conn: &Connection,
    bid: BranchId,
    ordered_uncovered: &[CommitId],
) -> Result<()> {
    conn.prepare_cached("DELETE FROM branch_observations WHERE branch_id=?1")?
        .execute([bid])?;
    if ordered_uncovered.is_empty() {
        return Ok(());
    }

    // (scope, target_key) -> (seen_hash, comments_hash, meta_json, muted)
    let mut watermarks: BTreeMap<(String, String), (String, String, String, bool)> = BTreeMap::new();
    let mut obs_stmt = conn.prepare_cached(
        "SELECT scope, target_key, seen_hash, comments_hash, meta_json
         FROM commit_observations WHERE commit_id=?1",
    )?;
    let mut ptr_stmt = conn.prepare_cached(
        "SELECT target_block_id, snapshot_hash, comments_hash, watch_muted
         FROM context_pointers WHERE commit_id=?1",
    )?;

    for &cid in ordered_uncovered {
        let mut rows = obs_stmt.query([cid])?;
        while let Some(r) = rows.next()? {
            let scope: String = r.get(0)?;
            let target_key: String = r.get(1)?;
            let seen_hash: String = r.get(2)?;
            let comments_hash: String = r.get(3)?;
            let meta_json: String = r.get(4)?;
            // Preserve existing mute state only if later commit didn't establish a fresh pointer
            let prev_muted = watermarks
                .get(&(scope.clone(), target_key.clone()))
                .map(|v| v.3)
                .unwrap_or(false);
            watermarks.insert(
                (scope, target_key),
                (seen_hash, comments_hash, meta_json, prev_muted),
            );
        }
        drop(rows);

        let mut prows = ptr_stmt.query([cid])?;
        while let Some(r) = prows.next()? {
            let target_bid: String = r.get(0)?;
            let sh: String = r.get(1)?;
            let ch: String = r.get(2)?;
            let muted = r.get::<_, i64>(3)? != 0;
            watermarks.insert(
                ("block".into(), target_bid),
                (sh, ch, "{}".into(), muted),
            );
        }
    }

    let mut ins = conn.prepare_cached(
        "INSERT INTO branch_observations(branch_id, scope, target_key, seen_hash, comments_hash, meta_json, muted)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
    )?;
    for ((scope, target_key), (seen_hash, comments_hash, meta_json, muted)) in watermarks {
        ins.execute(params![
            bid,
            &scope,
            &target_key,
            &seen_hash,
            &comments_hash,
            &meta_json,
            i64::from(muted)
        ])?;
    }
    Ok(())
}

pub fn materialize_projection(
    conn: &Connection,
    bid: BranchId,
    head_id: CommitId,
) -> Result<ActiveContextChange> {
    let old_entries: Vec<(i64, CommitId, Option<ItemId>, String)> = {
        let mut stmt = conn.prepare_cached(
            "SELECT position, commit_id, item_id, kind FROM branch_context
             WHERE branch_id=?1 ORDER BY position ASC",
        )?;
        stmt.query_map([bid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };

    let Some(proj) = project_branch(conn, head_id)? else {
        let deleted = conn
            .prepare_cached("DELETE FROM branch_context WHERE branch_id=?1")?
            .execute([bid])?;
        conn.prepare_cached("DELETE FROM branch_observations WHERE branch_id=?1")?
            .execute([bid])?;
        return Ok(if deleted > 0 {
            ActiveContextChange::Cleared
        } else {
            ActiveContextChange::Incomplete
        });
    };

    // Always keep `branch_observations` deterministically derived from DAG!
    materialize_observations(conn, bid, &proj.ordered_uncovered)?;

    let mut common = 0usize;
    for (old, new) in old_entries.iter().zip(proj.entries.iter()) {
        if old.1 == new.commit_id() && old.2 == new.item_id() && old.3 == new.kind_str() {
            common += 1;
        } else {
            break;
        }
    }

    if common == old_entries.len() && common == proj.entries.len() {
        return Ok(ActiveContextChange::Unchanged);
    }

    let is_pure_append = common == old_entries.len();
    if !is_pure_append {
        conn.prepare_cached("DELETE FROM branch_context WHERE branch_id=?1 AND position>?2")?
            .execute(params![bid, common as i64])?;
    }
    let mut ins = conn.prepare_cached(
        "INSERT INTO branch_context(branch_id, position, commit_id, item_id, kind)
         VALUES(?1, ?2, ?3, ?4, ?5)",
    )?;
    for (i, entry) in proj.entries.iter().enumerate().skip(common) {
        ins.execute(params![
            bid,
            (i + 1) as i64,
            entry.commit_id(),
            entry.item_id(),
            entry.kind_str()
        ])?;
    }

    let retained = (common > 0).then_some(common as i64);
    Ok(if is_pure_append {
        ActiveContextChange::Appended(retained)
    } else {
        ActiveContextChange::Switched(retained)
    })
}

/// Returns all reachable ancestors of `head_id` in primary-parent-first post-order.
pub fn branch_ancestor_topo(conn: &Connection, head_id: CommitId) -> Result<Vec<CommitId>> {
    let graph = LoadedGraph::load(conn)?;
    let mut state: HashMap<CommitId, u8> = HashMap::new();
    let mut topo: Vec<CommitId> = Vec::new();
    fn dfs(
        u: CommitId,
        graph: &LoadedGraph,
        state: &mut HashMap<CommitId, u8>,
        topo: &mut Vec<CommitId>,
    ) {
        if state.contains_key(&u) || !graph.commits.contains_key(&u) {
            return;
        }
        state.insert(u, 1);
        for p in graph.parents_of(u) {
            dfs(p, graph, state, topo);
        }
        state.insert(u, 2);
        topo.push(u);
    }
    dfs(head_id, &graph, &mut state, &mut topo);
    Ok(topo)
}

/// Returns true if `commit_id` is reachable from ANY active (non-deleted) branch or has active children.
pub fn is_commit_attached(conn: &Connection, commit_id: CommitId) -> Result<bool> {
    let has_child: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM commit_edges WHERE parent_id=?1 AND deleted=0)",
        )?
        .query_row([commit_id], |r| r.get(0))?;
    if has_child {
        return Ok(true);
    }
    let is_head: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM branches WHERE deleted=0 AND head_commit_id=?1)",
        )?
        .query_row([commit_id], |r| r.get(0))?;
    if is_head {
        return Ok(true);
    }
    let in_ctx: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM branch_context WHERE commit_id=?1)")?
        .query_row([commit_id], |r| r.get(0))?;
    if in_ctx {
        return Ok(true);
    }
    let heads: Vec<CommitId> = conn
        .prepare_cached(
            "SELECT head_commit_id FROM branches WHERE deleted=0 AND head_commit_id IS NOT NULL",
        )?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if heads.is_empty() {
        return Ok(false);
    }
    let graph = LoadedGraph::load(conn)?;
    let mut visited = HashSet::new();
    let mut queue: VecDeque<CommitId> = heads.into();
    while let Some(cur) = queue.pop_front() {
        if cur == commit_id {
            return Ok(true);
        }
        if !visited.insert(cur) {
            continue;
        }
        for p in graph.parents_of(cur) {
            if !visited.contains(&p) {
                queue.push_back(p);
            }
        }
    }
    Ok(false)
}

/// Validates that `commit_id` has no dangling unclosed `function_call`s.
pub fn is_valid_branch_point(conn: &Connection, commit_id: CommitId) -> Result<bool> {
    let Some(proj) = project_branch(conn, commit_id)? else {
        return Ok(false);
    };
    let mut stmt = conn
        .prepare_cached("SELECT kind, json_extract(payload, '$.call_id') FROM items WHERE id=?1")?;
    let mut open_calls: HashSet<String> = HashSet::new();
    for entry in proj.entries {
        if let ActiveEntry::MessageItem { item_id, .. } = entry
            && let Some((kind, call_id)) = stmt
                .query_row([item_id], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
                })
                .optional()?
        {
            match kind.as_str() {
                "function_call" => {
                    if let Some(cid) = call_id {
                        open_calls.insert(cid);
                    }
                }
                "function_call_output" => {
                    if let Some(cid) = call_id {
                        open_calls.remove(&cid);
                    }
                }
                _ => {}
            }
        }
    }
    Ok(open_calls.is_empty())
}

/// Computes the deterministic `turn_id` for a newly appended `message_item` commit.
pub fn resolve_turn_id(
    conn: &Connection,
    parent_id: Option<CommitId>,
    new_commit_id: CommitId,
) -> Result<String> {
    let Some(pid) = parent_id else {
        return Ok(new_commit_id.to_string());
    };
    let settled: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE commit_id=?1)")?
        .query_row([pid], |r| r.get(0))?;
    if settled {
        return Ok(new_commit_id.to_string());
    }
    let mut cur = pid;
    for _ in 0..16 {
        let parent_row: Option<(String, Option<String>)> = conn
            .prepare_cached("SELECT kind, turn_id FROM commits WHERE id=?1")?
            .query_row([cur], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        match parent_row {
            Some((kind, Some(tid))) if kind == "message_item" && !tid.is_empty() => return Ok(tid),
            Some((kind, _)) if kind == "context_snapshot" => {
                let next_parent: Option<CommitId> = conn
                    .prepare_cached(
                        "SELECT parent_id FROM commit_edges
                         WHERE child_id=?1 AND deleted=0 ORDER BY ord ASC LIMIT 1",
                    )?
                    .query_row([cur], |r| r.get(0))
                    .optional()?;
                let Some(np) = next_parent else {
                    break;
                };
                cur = np;
            }
            _ => break,
        }
    }
    Ok(new_commit_id.to_string())
}

/// Builds the branch's static system prompt:
///   hardcoded host INSTRUCTIONS + branch-attached trusted extensions' static prompts.
/// Dynamic skills and live block updates NEVER mutate this prefix (preserving Prompt Cache).
pub fn effective_system_prompt(
    conn: &Connection,
    bid: BranchId,
    ceiling: &crate::cluster::gov::LocalCapCeiling,
) -> Result<(String, [u8; 32])> {
    let (segments, full) = system_prompt_segments(conn, bid, ceiling)?;
    let _ = segments;
    let hash = *blake3::hash(full.as_bytes()).as_bytes();
    Ok((full, hash))
}

#[derive(Clone, Debug, Serialize)]
pub struct SystemPromptSegment {
    pub source: String,
    pub label: String,
    pub text: String,
    pub est_tokens: usize,
}

pub fn system_prompt_segments(
    conn: &Connection,
    bid: BranchId,
    ceiling: &crate::cluster::gov::LocalCapCeiling,
) -> Result<(Vec<SystemPromptSegment>, String)> {
    let mut segments = vec![SystemPromptSegment {
        source: "builtin".into(),
        label: "MyGo Harness Core Instructions".into(),
        text: crate::model::INSTRUCTIONS.to_owned(),
        est_tokens: crate::model::INSTRUCTIONS.len().div_ceil(4),
    }];
    let mut out = String::from(crate::model::INSTRUCTIONS);

    let exts = crate::extensions::registry::resolve_branch_extensions(conn, bid, ceiling)?;
    for ext in exts {
        if let Some(prompt) = ext.manifest.static_system_prompt.as_deref() {
            let trimmed = prompt.trim();
            if !trimmed.is_empty() {
                out.push_str("\n\n");
                out.push_str(trimmed);
                segments.push(SystemPromptSegment {
                    source: format!("ext:{}", ext.id),
                    label: if ext.manifest.name.is_empty() {
                        ext.id.clone()
                    } else {
                        ext.manifest.name.clone()
                    },
                    text: trimmed.to_owned(),
                    est_tokens: trimmed.len().div_ceil(4),
                });
            }
        }
    }
    Ok((segments, out))
}

fn validate_commit_payload(kind: &str, payload: &Value) -> Result<()> {
    match kind {
        "context_snapshot" => {
            if let Some(content) = payload.get("content") {
                if !(content.is_string() || content.is_array()) {
                    return Err(Error::bad(
                        "context_snapshot payload.content must be string or array",
                    ));
                }
            } else if payload.get("text").and_then(Value::as_str).is_none() {
                return Err(Error::bad(
                    "context_snapshot requires payload.content or payload.text",
                ));
            }
        }
        "checkpoint" => {
            let summary = payload
                .get("summary")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("checkpoint requires payload.summary string"))?;
            if summary.trim().is_empty() {
                return Err(Error::bad("checkpoint summary must be nonempty"));
            }
        }
        _ => {}
    }
    Ok(())
}

fn normalize_snapshot_payload(payload: &Value) -> Value {
    let mut obj = payload.as_object().cloned().unwrap_or_default();
    if !obj.contains_key("content")
        && let Some(text) = obj.get("text").and_then(Value::as_str)
    {
        obj.insert("content".into(), json!([{ "type": "text", "text": text }]));
    }
    Value::Object(obj)
}

fn insert_parent_edges(
    tx: &mut DbTx<'_>,
    child_id: CommitId,
    parents: &[CommitId],
    ts: &str,
) -> Result<()> {
    for (ord, pid) in parents.iter().enumerate() {
        let eseq = next_origin_seq(tx, GRAPH_MUT_SCOPE, tx.node_id)?;
        tx.prepare_cached(
            "INSERT INTO commit_edges(child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
             VALUES(?1, ?2, ?3, 0, ?4, ?5, ?6)",
        )?
        .execute(params![child_id, pid, ord as i64, ts, tx.node_id, eseq])?;
    }
    Ok(())
}

/// Inserts a non-message commit (`context_snapshot`, `checkpoint`, `meta_marker`)
/// into the global immutable Commit DAG, optionally advancing `advance_branch_id`'s head.
#[allow(
    clippy::too_many_arguments,
    reason = "DAG commit insertion takes kind, parents, payload, layout, and optional branch advance explicitly"
)]
pub fn insert_commit(
    tx: &mut DbTx<'_>,
    kind: &str,
    parent_ids: &[CommitId],
    raw_payload: &Value,
    send_to_llm: bool,
    advance_branch_id: Option<BranchId>,
    layout: Option<(f64, f64)>,
) -> Result<CommitId> {
    if !matches!(kind, "context_snapshot" | "checkpoint" | "meta_marker") {
        return Err(Error::bad(format!("invalid commit kind {kind}")));
    }
    let payload = if kind == "context_snapshot" {
        normalize_snapshot_payload(raw_payload)
    } else {
        raw_payload.clone()
    };
    validate_commit_payload(kind, &payload)?;

    let mut dedup_parents = Vec::with_capacity(parent_ids.len());
    let mut seen = HashSet::new();
    let mut max_depth = 0i64;
    for &pid in parent_ids {
        if !seen.insert(pid) {
            continue;
        }
        let d: Option<i64> = tx
            .prepare_cached("SELECT depth FROM commits WHERE id=?1")?
            .query_row([pid], |r| r.get(0))
            .optional()?;
        let Some(d) = d else {
            return Err(Error::bad(format!("parent commit {pid} not found")));
        };
        max_depth = max_depth.max(d);
        dedup_parents.push(pid);
    }

    let cid = CommitId::new()?;
    let depth = max_depth + 1;
    let ts = tx.tick_hlc()?;
    let seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
    let send_flag = if kind == "meta_marker" {
        0
    } else {
        i64::from(send_to_llm)
    };

    tx.prepare_cached(
        "INSERT INTO commits(id, depth, kind, item_id, turn_id, payload, send_to_llm, origin_node_id, origin_seq)
         VALUES(?1, ?2, ?3, NULL, NULL, ?4, ?5, ?6, ?7)",
    )?
    .execute(params![
        cid,
        depth,
        kind,
        payload,
        send_flag,
        tx.node_id,
        seq
    ])?;

    insert_parent_edges(tx, cid, &dedup_parents, &ts)?;

    if let Some((x, y)) = layout
        && let Some(bid) = advance_branch_id
        && let Ok(br) = branch(tx, bid)
        && !br.canvas_id.is_empty()
    {
        blocks::upsert_placement(
            tx,
            &br.canvas_id,
            "commit",
            cid.as_str(),
            x,
            y,
            None,
            None,
            None,
            None,
        )?;
    }

    if kind == "context_snapshot" {
        index_content_block_attachments_value(tx.conn, cid, &payload, false)?;
    }

    if let Some(bid) = advance_branch_id {
        let should_settle = match dedup_parents.first().copied() {
            None => true,
            Some(pid) => tx
                .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE commit_id=?1)")?
                .query_row([pid], |r| r.get::<_, bool>(0))?,
        };
        if should_settle {
            let sseq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
            tx.prepare_cached(
                "INSERT INTO turn_settled(commit_id, origin_node_id, origin_seq)
                 VALUES(?1, ?2, ?3) ON CONFLICT DO NOTHING",
            )?
            .execute(params![cid, tx.node_id, sseq])?;
        }
        advance_branch_head(tx, bid, cid, Some(crate::utc::now_ms()))?;
    } else {
        tx.stage_graph();
    }

    Ok(cid)
}

/// Checks if `(branch_id, idempotency_key)` already exists; returns `Ok(Some((item_id, commit_id)))`
/// when content matches, `Err(Conflict)` when content differs, or `Ok(None)` if unseen.
pub fn lookup_idempotent_turn(
    conn: &Connection,
    bid: BranchId,
    key: &str,
    content: &Value,
) -> Result<Option<(ItemId, Option<CommitId>)>> {
    let mut lookup = conn.prepare_cached(
        "SELECT i.id, json_extract(i.payload, '$.content'),
                (SELECT c.id FROM commits c WHERE c.item_id = i.id ORDER BY c.id ASC LIMIT 1)
         FROM items i
         WHERE i.branch_id = ?1 AND i.idempotency_key = ?2
         ORDER BY i.id ASC LIMIT 1",
    )?;
    if let Some((id, existing_content, existing_cid)) = lookup
        .query_row(params![bid, key], |r| {
            Ok((
                r.get::<_, ItemId>(0)?,
                r.get::<_, Value>(1)?,
                r.get::<_, Option<CommitId>>(2)?,
            ))
        })
        .optional()?
    {
        if &existing_content != content {
            return Err(Error::conflict(
                "idempotency key reused with different content",
            ));
        }
        return Ok(Some((id, existing_cid)));
    }
    Ok(None)
}

/// Inserts a new user message attached to explicit ordered `parent_ids` on an idle branch.
pub fn enqueue_turn_with_parents(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    mut content: Value,
    parent_ids: &[CommitId],
    idempotency_key: Option<String>,
    layout: Option<(f64, f64)>,
) -> Result<(ItemId, CommitId)> {
    crate::media::pin_vfs_media_parts(tx, &mut content);
    if let Some(ref key) = idempotency_key
        && let Some((existing_item, existing_cid)) =
            lookup_idempotent_turn(tx.conn, bid, key, &content)?
    {
        let Some(cid) = existing_cid else {
            return Err(Error::conflict(
                "idempotency key already belongs to a queued message",
            ));
        };
        return Ok((existing_item, cid));
    }
    let cur = branch(tx, bid)?;
    if matches!(cur.status, BranchStatus::Running | BranchStatus::Pausing) {
        return Err(Error::conflict(
            "pause the branch before starting a multi-parent turn",
        ));
    }

    let mut dedup_parents = Vec::with_capacity(parent_ids.len());
    let mut seen = HashSet::new();
    let mut max_depth = 0i64;
    for &pid in parent_ids {
        if !seen.insert(pid) {
            continue;
        }
        if !is_valid_branch_point(tx, pid)? {
            return Err(Error::conflict(format!(
                "parent commit {pid} is incomplete or has unclosed tool calls"
            )));
        }
        let d: i64 = tx
            .prepare_cached("SELECT depth FROM commits WHERE id=?1")?
            .query_row([pid], |r| r.get(0))?;
        max_depth = max_depth.max(d);
        dedup_parents.push(pid);
    }

    let (modalities, _, _, protocol) = crate::catalog::available_capabilities(tx, cur.model_id)?;
    crate::media::validate_message(tx, &content, protocol, &modalities)?;

    let item_id = ItemId::new()?;
    let iseq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
    let payload = json!({"role": "user", "content": content});
    tx.prepare_cached(
        "INSERT INTO items(id, branch_id, kind, payload, idempotency_key, origin_node_id, origin_seq)
         VALUES(?1, ?2, 'user_message', ?3, ?4, ?5, ?6)",
    )?
    .execute(params![item_id, bid, payload, idempotency_key, tx.node_id, iseq])?;
    on_item_inserted(tx, bid, item_id, "user_message", &payload, None)?;

    let cid = CommitId::new()?;
    let depth = max_depth + 1;
    let ts = tx.tick_hlc()?;
    let cseq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
    let turn_id = cid.to_string();

    tx.prepare_cached(
        "INSERT INTO commits(id, depth, kind, item_id, turn_id, payload, send_to_llm, origin_node_id, origin_seq)
         VALUES(?1, ?2, 'message_item', ?3, ?4, '{}', 1, ?5, ?6)",
    )?
    .execute(params![cid, depth, item_id, turn_id, tx.node_id, cseq])?;

    insert_parent_edges(tx, cid, &dedup_parents, &ts)?;
    if let Some((x, y)) = layout
        && !cur.canvas_id.is_empty()
    {
        blocks::upsert_placement(
            tx,
            &cur.canvas_id,
            "turn",
            &turn_id,
            x,
            y,
            None,
            None,
            None,
            None,
        )?;
    }

    tx.prepare_cached("DELETE FROM unattached_items WHERE branch_id=?1 AND item_id=?2")?
        .execute(params![bid, item_id])?;
    tx.prepare_cached("DELETE FROM pending_inputs WHERE branch_id=?1 AND item_id=?2")?
        .execute(params![bid, item_id])?;

    let now = crate::utc::now_ms();
    advance_branch_head(tx, bid, cid, Some(now))?;

    let end = store::max_context_position(tx, bid)?;
    crate::media::check_call_input(tx, bid, cur.model_id, protocol, &modalities, end, Some(cid))?;
    Ok((item_id, cid))
}

/// Reclaims unreachable orphan commits, pointers, observations & items from deleted branches.
/// Skipped while joined to a P2P cluster so GRAPH_SCOPE origin_seq remains gapless for lagging/new peers.
pub fn run_orphan_gc(tx: &mut DbTx<'_>) -> Result<usize> {
    if crate::cluster::identity::load_local_node(tx.conn)?.is_clustered() {
        return Ok(0);
    }
    let graph = LoadedGraph::load(tx.conn)?;
    let heads: Vec<CommitId> = tx
        .prepare_cached(
            "SELECT head_commit_id FROM branches WHERE deleted=0 AND head_commit_id IS NOT NULL",
        )?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let mut reachable: HashSet<CommitId> = HashSet::new();
    let mut queue: VecDeque<CommitId> = heads.into();
    while let Some(cur) = queue.pop_front() {
        if !reachable.insert(cur) {
            continue;
        }
        for p in graph.parents_of(cur) {
            if !reachable.contains(&p) {
                queue.push_back(p);
            }
        }
    }
    let orphans: Vec<(CommitId, Option<ItemId>)> = graph
        .commits
        .iter()
        .filter(|(cid, _)| !reachable.contains(cid))
        .map(|(&cid, raw)| (cid, raw.item_id))
        .collect();

    if orphans.is_empty() {
        return Ok(0);
    }

    for &(cid, item_id) in &orphans {
        tx.prepare_cached("DELETE FROM commit_edges WHERE child_id=?1 OR parent_id=?1")?
            .execute([cid])?;
        tx.prepare_cached("DELETE FROM context_pointers WHERE commit_id=?1")?
            .execute([cid])?;
        tx.prepare_cached("DELETE FROM commit_observations WHERE commit_id=?1")?
            .execute([cid])?;
        tx.prepare_cached("DELETE FROM turn_settled WHERE commit_id=?1")?
            .execute([cid])?;
        tx.prepare_cached("DELETE FROM item_attachments WHERE item_id=?1")?
            .execute([cid.as_str()])?;
        tx.prepare_cached("DELETE FROM commits WHERE id=?1")?
            .execute([cid])?;
        if let Some(iid) = item_id {
            let still_used: bool = tx
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM commits WHERE item_id=?1)
                       OR EXISTS(SELECT 1 FROM pending_inputs WHERE item_id=?1)",
                )?
                .query_row([iid], |r| r.get(0))?;
            if !still_used {
                tx.prepare_cached("DELETE FROM item_attachments WHERE item_id=?1")?
                    .execute([iid])?;
                tx.prepare_cached("DELETE FROM invalidated_warnings WHERE item_id=?1")?
                    .execute([iid])?;
                tx.prepare_cached("DELETE FROM items WHERE id=?1")?
                    .execute([iid])?;
            }
        }
    }
    Ok(orphans.len())
}

// =============================================================================
// 0% Black-Box Context X-Ray Preview (`GET /branches/{bid}/context-preview`)
// =============================================================================

#[derive(Serialize)]
struct ContextPreviewMedia {
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    filename: Option<String>,
    mime_type: String,
    degraded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    vfs_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    blob_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attachment_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

#[derive(Serialize)]
struct ContextPreviewSegment {
    index: usize,
    role: String,
    category: String,
    source_label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit_id: Option<CommitId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    item_id: Option<ItemId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    block_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pointer_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_id: Option<String>,
    est_tokens: usize,
    cached: bool,
    content_preview: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    media_items: Vec<ContextPreviewMedia>,
}

pub fn build_context_preview(
    conn: &Connection,
    bid: BranchId,
    ceiling: &crate::cluster::gov::LocalCapCeiling,
    ephemeral_tail: Option<Vec<Value>>,
) -> Result<Value> {
    let br = branch(conn, bid)?;
    let (modalities, _, _, protocol) = crate::catalog::available_capabilities(conn, br.model_id)?;
    let (model_key, ctx_window): (String, Option<i64>) = conn
        .prepare_cached("SELECT model_key, context_window_tokens FROM llm_models WHERE id=?1")?
        .query_row([br.model_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let provider_id: crate::id::ProviderId = conn
        .prepare_cached("SELECT provider_id FROM llm_models WHERE id=?1")?
        .query_row([br.model_id], |r| r.get(0))?;

    let (system_segments, full_system) = system_prompt_segments(conn, bid, ceiling)?;
    let system_tokens = full_system.len().div_ceil(4);

    let tool_defs = if matches!(protocol, crate::model::Protocol::OpenaiResponses) {
        crate::tools::strict_definitions()
    } else {
        crate::tools::definitions()
    };
    let mut tools_summary = Vec::new();
    let mut tools_tokens = 0usize;
    if let Some(arr) = tool_defs.as_array() {
        for t in arr {
            let name = t.get("name").and_then(Value::as_str).unwrap_or("");
            let desc = t.get("description").and_then(Value::as_str).unwrap_or("");
            let est = t.to_string().len().div_ceil(4);
            tools_tokens += est;
            tools_summary.push(json!({
                "name": name,
                "est_tokens": est,
                "description": desc,
            }));
        }
    }

    // Last succeeded call end position on the same model whose commit still matches branch_context
    let cached_end_pos: i64 = conn
        .prepare_cached(
            "SELECT lc.input_end_position
             FROM llm_calls lc
             JOIN branch_context ac
               ON ac.branch_id = lc.branch_id
              AND ac.position = lc.input_end_position
              AND (lc.input_head IS NULL OR ac.commit_id = lc.input_head)
             WHERE lc.branch_id = ?1
               AND lc.model_id = ?2
               AND lc.status = 'succeeded'
               AND lc.input_end_position IS NOT NULL
               AND lc.input_end_position > 0
             ORDER BY lc.id DESC
             LIMIT 1",
        )?
        .query_row(params![bid, br.model_id], |r| r.get(0))
        .optional()?
        .unwrap_or(0);

    let mut segments: Vec<ContextPreviewSegment> = Vec::new();
    let mut history_tokens = 0usize;
    let mut pointers_deltas_tokens = 0usize;
    // Only count system + tools in cached prefix if there was a prior succeeded call matching this prefix
    let mut cached_prefix_tokens = if cached_end_pos > 0 {
        system_tokens + tools_tokens
    } else {
        0
    };
    let mut cache_breakpoint_index: Option<usize> = None;

    let mut stmt = conn.prepare_cached(
        "SELECT bc.position, bc.commit_id, bc.item_id, bc.kind,
                c.turn_id, c.payload, i.kind, i.payload
         FROM branch_context bc
         JOIN commits c ON c.id = bc.commit_id
         LEFT JOIN items i ON i.id = bc.item_id
         WHERE bc.branch_id = ?1
         ORDER BY bc.position ASC",
    )?;
    let mut rows = stmt.query([bid])?;
    while let Some(r) = rows.next()? {
        let pos: i64 = r.get(0)?;
        let commit_id: CommitId = r.get(1)?;
        let item_id: Option<ItemId> = r.get(2)?;
        let bc_kind: String = r.get(3)?;
        let turn_id: Option<String> = r.get(4)?;
        let c_payload_str: String = r.get(5)?;
        let item_kind: Option<String> = r.get(6)?;
        let i_payload_str: Option<String> = r.get(7)?;
        let is_cached = cached_end_pos > 0 && pos <= cached_end_pos;

        let idx = segments.len();

        match bc_kind.as_str() {
            "checkpoint" => {
                let cp: Value = serde_json::from_str(&c_payload_str).unwrap_or_else(|_| json!({}));
                let raw_summary = cp.get("summary").and_then(Value::as_str).unwrap_or("").trim();
                let text = if raw_summary.is_empty() {
                    String::new()
                } else {
                    format!("[Compaction Checkpoint]\n{raw_summary}")
                };
                let est = text.len().div_ceil(4);
                history_tokens += est;
                if is_cached {
                    cached_prefix_tokens += est;
                    cache_breakpoint_index = Some(idx);
                }
                segments.push(ContextPreviewSegment {
                    index: idx,
                    role: "user".into(),
                    category: "checkpoint".into(),
                    source_label: "Compaction Checkpoint".into(),
                    commit_id: Some(commit_id),
                    item_id: None,
                    block_id: None,
                    pointer_id: None,
                    turn_id: None,
                    est_tokens: est,
                    cached: is_cached,
                    content_preview: text,
                    media_items: Vec::new(),
                });
            }
            "context_snapshot" => {
                let sp: Value = serde_json::from_str(&c_payload_str).unwrap_or_else(|_| json!({}));
                let snap_type = sp
                    .get("snapshot_type")
                    .and_then(Value::as_str)
                    .unwrap_or("context_snapshot");
                let (cat, label) = match snap_type {
                    "block_pointer" => (
                        "pointer".to_owned(),
                        format!(
                            "Pointer: {}",
                            sp.get("title")
                                .and_then(Value::as_str)
                                .unwrap_or("Live Block")
                        ),
                    ),
                    "skills_catalog" => ("skills".to_owned(), "Global Skills Catalog".to_owned()),
                    "observation_delta" => ("delta".to_owned(), "Live Context Delta".to_owned()),
                    _ => ("pointer".to_owned(), "Context Snapshot".to_owned()),
                };
                let (text, media) =
                    summarize_content_for_xray(conn, &sp["content"], protocol, &modalities);
                let est = text.len().div_ceil(4) + media.iter().filter(|m| !m.degraded).count() * 256;
                pointers_deltas_tokens += est;
                if is_cached {
                    cached_prefix_tokens += est;
                    cache_breakpoint_index = Some(idx);
                }
                segments.push(ContextPreviewSegment {
                    index: idx,
                    role: "user".into(),
                    category: cat,
                    source_label: label,
                    commit_id: Some(commit_id),
                    item_id: None,
                    block_id: sp
                        .get("block_id")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    pointer_id: sp
                        .get("pointer_id")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    turn_id,
                    est_tokens: est,
                    cached: is_cached,
                    content_preview: text,
                    media_items: media,
                });
            }
            _ => {
                let ik = item_kind.as_deref().unwrap_or("unknown");
                let ip: Value = i_payload_str
                    .as_deref()
                    .and_then(|s| serde_json::from_str(s).ok())
                    .unwrap_or_else(|| json!({}));
                match ik {
                    "reasoning" => {
                        let mut replay = crate::media::reasoning_replayable(
                            protocol,
                            provider_id,
                            &model_key,
                            &ip,
                        );
                        if replay && matches!(protocol, crate::model::Protocol::OpenaiResponses) {
                            replay = ip
                                .get("encrypted_content")
                                .and_then(Value::as_str)
                                .is_some_and(|s| !s.is_empty());
                        }
                        let (text, _) =
                            summarize_content_for_xray(conn, &ip["summary"], protocol, &modalities);
                        let est = if replay { text.len().div_ceil(4) } else { 0 };
                        if replay {
                            history_tokens += est;
                            if is_cached {
                                cached_prefix_tokens += est;
                                cache_breakpoint_index = Some(idx);
                            }
                        }
                        segments.push(ContextPreviewSegment {
                            index: idx,
                            role: "assistant".into(),
                            category: if replay { "history" } else { "skipped" }.into(),
                            source_label: if replay {
                                "Model Reasoning (replayed)".into()
                            } else {
                                "Model Reasoning (skipped for current model)".into()
                            },
                            commit_id: Some(commit_id),
                            item_id,
                            block_id: None,
                            pointer_id: None,
                            turn_id,
                            est_tokens: est,
                            cached: is_cached && replay,
                            content_preview: if text.is_empty() {
                                "(encrypted reasoning)".into()
                            } else {
                                text
                            },
                            media_items: Vec::new(),
                        });
                    }
                    "function_call" => {
                        let name = ip.get("name").and_then(Value::as_str).unwrap_or("tool");
                        let args = ip.get("arguments").and_then(Value::as_str).unwrap_or("");
                        let est = (name.len() + args.len()).div_ceil(4);
                        history_tokens += est;
                        if is_cached {
                            cached_prefix_tokens += est;
                            cache_breakpoint_index = Some(idx);
                        }
                        segments.push(ContextPreviewSegment {
                            index: idx,
                            role: "assistant".into(),
                            category: "tool".into(),
                            source_label: format!("Tool Call · {name}"),
                            commit_id: Some(commit_id),
                            item_id,
                            block_id: None,
                            pointer_id: None,
                            turn_id,
                            est_tokens: est,
                            cached: is_cached,
                            content_preview: args.to_owned(),
                            media_items: Vec::new(),
                        });
                    }
                    "function_call_output" => {
                        let (text, media) =
                            summarize_content_for_xray(conn, &ip["output"], protocol, &modalities);
                        let est = text.len().div_ceil(4)
                            + media.iter().filter(|m| !m.degraded).count() * 256;
                        history_tokens += est;
                        if is_cached {
                            cached_prefix_tokens += est;
                            cache_breakpoint_index = Some(idx);
                        }
                        segments.push(ContextPreviewSegment {
                            index: idx,
                            role: "tool".into(),
                            category: "tool".into(),
                            source_label: "Tool Output".into(),
                            commit_id: Some(commit_id),
                            item_id,
                            block_id: None,
                            pointer_id: None,
                            turn_id,
                            est_tokens: est,
                            cached: is_cached,
                            content_preview: text,
                            media_items: media,
                        });
                    }
                    "assistant_message" => {
                        let (text, media) =
                            summarize_content_for_xray(conn, &ip["content"], protocol, &modalities);
                        let est = text.len().div_ceil(4);
                        history_tokens += est;
                        if is_cached {
                            cached_prefix_tokens += est;
                            cache_breakpoint_index = Some(idx);
                        }
                        segments.push(ContextPreviewSegment {
                            index: idx,
                            role: "assistant".into(),
                            category: "history".into(),
                            source_label: "Assistant".into(),
                            commit_id: Some(commit_id),
                            item_id,
                            block_id: None,
                            pointer_id: None,
                            turn_id,
                            est_tokens: est,
                            cached: is_cached,
                            content_preview: text,
                            media_items: media,
                        });
                    }
                    _ => {
                        let (mut text, media) =
                            summarize_content_for_xray(conn, &ip["content"], protocol, &modalities);
                        if let Some(hdr) = format_event_wire_header(ik, &ip) {
                            text = if text.is_empty() {
                                hdr
                            } else {
                                format!("{hdr}\n{text}")
                            };
                        }
                        let est = text.len().div_ceil(4)
                            + media.iter().filter(|m| !m.degraded).count() * 256;
                        history_tokens += est;
                        if is_cached {
                            cached_prefix_tokens += est;
                            cache_breakpoint_index = Some(idx);
                        }
                        let label = match ik {
                            "user_message" => "User".into(),
                            "codemode_event" => format!(
                                "Task Event ({})",
                                ip.get("event").and_then(Value::as_str).unwrap_or("event")
                            ),
                            "external_event" => format!(
                                "External Event ({})",
                                ip.get("source")
                                    .and_then(Value::as_str)
                                    .unwrap_or("external")
                            ),
                            other => other.to_owned(),
                        };
                        segments.push(ContextPreviewSegment {
                            index: idx,
                            role: "user".into(),
                            category: "history".into(),
                            source_label: label,
                            commit_id: Some(commit_id),
                            item_id,
                            block_id: None,
                            pointer_id: None,
                            turn_id,
                            est_tokens: est,
                            cached: is_cached,
                            content_preview: text,
                            media_items: media,
                        });
                    }
                }
            }
        }
    }

    // Tail order matches real execution wire order:
    // 1) pending_inputs (drained via take_pending, including queued <block_pointer> parent snapshots)
    {
        let mut p_stmt = conn.prepare_cached(
            "SELECT p.item_id, i.kind, i.payload
             FROM pending_inputs p
             JOIN items i ON i.id = p.item_id
             WHERE p.branch_id = ?1
             ORDER BY p.item_id ASC",
        )?;
        let mut prows = p_stmt.query([bid])?;
        while let Some(r) = prows.next()? {
            let pid: ItemId = r.get(0)?;
            let ik: String = r.get(1)?;
            let raw: String = r.get(2)?;
            let val: Value = serde_json::from_str(&raw).unwrap_or_else(|_| json!({}));

            // Preview <block_pointer> snapshots that take_pending will attach before this queued user message
            if ik == "user_message" {
                let mut ref_ids = Vec::new();
                if let Some(arr) = val.get("content").and_then(Value::as_array) {
                    for part in arr {
                        if let Some(txt) = part.get("text").and_then(Value::as_str) {
                            for b_id in blocks::extract_markdown_block_ids(txt) {
                                if !ref_ids.contains(&b_id) {
                                    ref_ids.push(b_id);
                                }
                            }
                        }
                    }
                } else if let Some(txt) = val.get("content").and_then(Value::as_str) {
                    for b_id in blocks::extract_markdown_block_ids(txt) {
                        if !ref_ids.contains(&b_id) {
                            ref_ids.push(b_id);
                        }
                    }
                }
                for b_id in ref_ids {
                    if let Ok(dummy_ptr) = PointerId::new()
                        && let Ok((sp, _, _)) =
                            blocks::build_block_snapshot_payload(conn, b_id, dummy_ptr, None)
                    {
                        let (ptext, pmedia) =
                            summarize_content_for_xray(conn, &sp["content"], protocol, &modalities);
                        let est = ptext.len().div_ceil(4)
                            + pmedia.iter().filter(|m| !m.degraded).count() * 256;
                        pointers_deltas_tokens += est;
                        let idx = segments.len();
                        segments.push(ContextPreviewSegment {
                            index: idx,
                            role: "user".into(),
                            category: "pointer".into(),
                            source_label: format!(
                                "Pointer: {} (queued)",
                                sp.get("title")
                                    .and_then(Value::as_str)
                                    .unwrap_or("Live Block")
                            ),
                            commit_id: None,
                            item_id: None,
                            block_id: Some(b_id.to_string()),
                            pointer_id: None,
                            turn_id: None,
                            est_tokens: est,
                            cached: false,
                            content_preview: ptext,
                            media_items: pmedia,
                        });
                    }
                }
            }

            let (mut preview, media_items) = summarize_content_for_xray(
                conn,
                val.get("content").unwrap_or(&Value::Null),
                protocol,
                &modalities,
            );
            if let Some(hdr) = format_event_wire_header(&ik, &val) {
                preview = if preview.is_empty() {
                    hdr
                } else {
                    format!("{hdr}\n{preview}")
                };
            }
            let est = preview.len().div_ceil(4)
                + media_items.iter().filter(|m| !m.degraded).count() * 256;
            history_tokens += est;
            let source_label = match ik.as_str() {
                "user_message" => "Queued User Message (pending)".into(),
                "codemode_event" => format!(
                    "Queued Task Event ({}) (pending)",
                    val.get("event").and_then(Value::as_str).unwrap_or("event")
                ),
                "external_event" => format!(
                    "Queued External Event ({}) (pending)",
                    val.get("source")
                        .and_then(Value::as_str)
                        .unwrap_or("external")
                ),
                other => format!("Queued {other} (pending)"),
            };
            let idx = segments.len();
            segments.push(ContextPreviewSegment {
                index: idx,
                role: "user".into(),
                category: "user".into(),
                source_label,
                commit_id: None,
                item_id: Some(pid),
                block_id: None,
                pointer_id: None,
                turn_id: None,
                est_tokens: est,
                cached: false,
                content_preview: preview,
                media_items,
            });
        }
    }

    // 2) pending dynamic observations (skills catalog / merged <context_delta>)
    let pending_notes = crate::agent::preview_dynamic_observations(conn, bid)?;
    if pending_notes.len() > 1 && pending_notes.iter().all(|(c, _, _)| c == "delta") {
        let inner = pending_notes
            .iter()
            .map(|(_, _, t)| t.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let combined = format!(
            "<context_delta merged=\"{}\">\n{inner}\n</context_delta>",
            pending_notes.len()
        );
        let est = combined.len().div_ceil(4);
        pointers_deltas_tokens += est;
        let idx = segments.len();
        segments.push(ContextPreviewSegment {
            index: idx,
            role: "user".into(),
            category: "delta".into(),
            source_label: format!(
                "Live Context Delta ({} merged, next-step pending)",
                pending_notes.len()
            ),
            commit_id: None,
            item_id: None,
            block_id: None,
            pointer_id: None,
            turn_id: None,
            est_tokens: est,
            cached: false,
            content_preview: combined,
            media_items: Vec::new(),
        });
    } else {
        for (cat, label, text) in pending_notes {
            let est = text.len().div_ceil(4);
            pointers_deltas_tokens += est;
            let idx = segments.len();
            segments.push(ContextPreviewSegment {
                index: idx,
                role: "user".into(),
                category: cat,
                source_label: format!("{label} (next-step pending)"),
                commit_id: None,
                item_id: None,
                block_id: None,
                pointer_id: None,
                turn_id: None,
                est_tokens: est,
                cached: false,
                content_preview: text,
                media_items: Vec::new(),
            });
        }
    }

    // 3) ephemeral tail from transform_context hooks (matches wire extract_ephemeral_text)
    let mut ephemeral_tokens = 0usize;
    if let Some(tail) = ephemeral_tail {
        for item in tail {
            let Some(txt) = extract_ephemeral_text_xray(&item) else {
                continue;
            };
            let est = txt.len().div_ceil(4);
            ephemeral_tokens += est;
            let idx = segments.len();
            segments.push(ContextPreviewSegment {
                index: idx,
                role: "user".into(),
                category: "ephemeral".into(),
                source_label: "Ephemeral Extension Context (not stored)".into(),
                commit_id: None,
                item_id: None,
                block_id: None,
                pointer_id: None,
                turn_id: None,
                est_tokens: est,
                cached: false,
                content_preview: txt,
                media_items: Vec::new(),
            });
        }
    }

    let total_tokens =
        system_tokens + tools_tokens + history_tokens + pointers_deltas_tokens + ephemeral_tokens;

    Ok(json!({
        "branch_id": bid,
        "model_id": br.model_id,
        "model_key": model_key,
        "protocol": protocol,
        "context_window_tokens": ctx_window,
        "modalities": modalities,
        "budget": {
            "system_tokens": system_tokens,
            "tools_tokens": tools_tokens,
            "history_tokens": history_tokens,
            "pointers_and_deltas_tokens": pointers_deltas_tokens,
            "ephemeral_tokens": ephemeral_tokens,
            "total_tokens": total_tokens,
            "cached_prefix_tokens": cached_prefix_tokens.min(total_tokens),
            "cache_breakpoint_index": cache_breakpoint_index,
        },
        "system_segments": system_segments,
        "tools_summary": tools_summary,
        "segments": segments,
    }))
}

fn format_event_wire_header(kind: &str, payload: &Value) -> Option<String> {
    match kind {
        "codemode_event" => {
            let ev = payload.get("event").and_then(Value::as_str).unwrap_or("event");
            let tid = payload.get("task_id").and_then(Value::as_str).unwrap_or("task");
            let seq = payload.get("sequence").and_then(Value::as_i64).unwrap_or(0);
            Some(format!("Codemode {ev} event from {tid} (sequence {seq})."))
        }
        "external_event" => {
            let src = payload
                .get("source")
                .and_then(Value::as_str)
                .unwrap_or("external");
            let et = payload
                .get("event_type")
                .and_then(Value::as_str)
                .unwrap_or("event");
            if let Some(group) = payload
                .get("group_key")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                Some(format!(
                    "External event [source={src}, type={et}, group={group}]."
                ))
            } else {
                Some(format!("External event [source={src}, type={et}]."))
            }
        }
        _ => None,
    }
}

fn extract_ephemeral_text_xray(v: &Value) -> Option<String> {
    if let Some(s) = v.as_str() {
        let t = s.trim();
        return (!t.is_empty()).then(|| t.to_owned());
    }
    if let Some(obj) = v.as_object() {
        if let Some(s) = obj.get("text").and_then(Value::as_str) {
            let t = s.trim();
            if !t.is_empty() {
                return Some(t.to_owned());
            }
        }
        if let Some(c) = obj.get("content") {
            if let Some(s) = c.as_str() {
                let t = s.trim();
                if !t.is_empty() {
                    return Some(t.to_owned());
                }
            } else if let Some(arr) = c.as_array() {
                let joined: Vec<&str> = arr
                    .iter()
                    .filter_map(|p| p.get("text").and_then(Value::as_str))
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .collect();
                if !joined.is_empty() {
                    return Some(joined.join("\n"));
                }
            }
        }
    }
    None
}

fn summarize_content_for_xray(
    conn: &Connection,
    content: &Value,
    protocol: crate::model::Protocol,
    modalities: &Value,
) -> (String, Vec<ContextPreviewMedia>) {
    if let Some(s) = content.as_str() {
        return (s.to_owned(), Vec::new());
    }
    let Some(arr) = content.as_array() else {
        return (String::new(), Vec::new());
    };
    let mut texts = Vec::new();
    let mut media = Vec::new();
    for part in arr {
        match part.get("type").and_then(Value::as_str) {
            Some("text" | "input_text" | "output_text" | "summary_text" | "refusal") => {
                if let Some(t) = part
                    .get("text")
                    .or_else(|| part.get("refusal"))
                    .and_then(Value::as_str)
                    && !t.is_empty()
                {
                    texts.push(t.to_owned());
                }
            }
            Some(kind @ ("image" | "audio" | "video" | "file")) => {
                let info = crate::media::resolve_part_media_meta(conn, part);
                let supported = crate::media::can_send_inline_media(
                    protocol,
                    modalities,
                    kind,
                    &info.mime_type,
                );
                let live_vfs = info
                    .vfs_path
                    .as_deref()
                    .filter(|p| vfs::stat(conn, p).ok().flatten().is_some())
                    .map(str::to_owned);
                let blob_available = if !supported {
                    false
                } else if let Some(ref bh) = info.blob_hash
                    && let Ok(h) = crate::blobs::hex_decode_32(bh)
                {
                    crate::blobs::blob_present(conn, &h, None).unwrap_or(false)
                } else if let Some(ref aid) = info.attachment_id {
                    conn.prepare_cached(
                        "SELECT EXISTS(
                            SELECT 1 FROM attachments a
                            LEFT JOIN blobs b ON b.content_hash = a.content_hash
                            WHERE a.id=?1 AND (b.data IS NOT NULL OR a.data IS NOT NULL)
                         )",
                    )
                    .and_then(|mut s| s.query_row([aid], |r| r.get::<_, bool>(0)))
                    .unwrap_or(false)
                } else {
                    false
                };
                let sent_inline = supported && blob_available;
                let note = if sent_inline {
                    if let Some(ref vp) = live_vfs {
                        texts.push(format!("[Attached file also saved in VFS: `{vp}`]"));
                        Some(format!("Sent inline + VFS hint: {vp}"))
                    } else {
                        Some("Sent inline".into())
                    }
                } else {
                    let placeholder = crate::media::format_degraded_file_placeholder(
                        info.filename.as_deref(),
                        &info.mime_type,
                        info.byte_len,
                        live_vfs.as_deref(),
                    );
                    texts.push(placeholder.clone());
                    Some(if supported && !blob_available {
                        format!("Blob unavailable locally — degraded: {placeholder}")
                    } else {
                        placeholder
                    })
                };
                media.push(ContextPreviewMedia {
                    kind: kind.to_owned(),
                    filename: info.filename,
                    mime_type: info.mime_type,
                    degraded: !sent_inline,
                    vfs_path: live_vfs,
                    blob_hash: info.blob_hash,
                    attachment_id: info.attachment_id,
                    note,
                });
            }
            _ => {}
        }
    }
    (texts.join("\n"), media)
}

// =============================================================================
// HTTP API Routes & Global Graph View Serialization
// =============================================================================

pub fn routes() -> Router<App> {
    Router::new()
        .route("/graph", get(get_graph))
        .route("/graph/turns/{turn_id}", get(get_turn_detail))
        .route("/graph/search", get(search_graph))
        .route("/graph/gc", post(post_gc))
        .route("/commits", post(create_commit))
        .route("/commits/{cid}", delete(delete_commit))
        .route("/branches/{bid}/compact", post(compact_branch))
        .route("/branches/{bid}/context-preview", get(get_context_preview))
}

#[derive(Deserialize)]
struct GraphQuery {
    #[serde(default)]
    canvas_id: Option<BlockId>,
    #[serde(default)]
    branch_id: Option<BranchId>,
}

#[derive(Deserialize)]
struct SearchQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateCommitReq {
    kind: String,
    #[serde(default)]
    parent_ids: Vec<CommitId>,
    payload: Value,
    #[serde(default = "default_true")]
    send_to_llm: bool,
    #[serde(default)]
    advance_branch_id: Option<BranchId>,
    #[serde(default)]
    x: Option<f64>,
    #[serde(default)]
    y: Option<f64>,
}

fn default_true() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompactReq {
    #[serde(default)]
    keep_recent_turns: Option<usize>,
    #[serde(default)]
    x: Option<f64>,
    #[serde(default)]
    y: Option<f64>,
}

#[derive(Serialize)]
struct CommitResp {
    id: CommitId,
    kind: String,
    payload: Value,
    send_to_llm: bool,
}

#[derive(Serialize)]
struct CardLayoutView {
    x: f64,
    y: f64,
    collapsed: bool,
    color: String,
    pinned: bool,
}

#[derive(Serialize)]
struct TurnSteerView {
    kind: String,
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<String>,
}

#[derive(Serialize)]
struct GraphCardView {
    card_id: String,
    kind: String,
    root_commit_id: CommitId,
    head_commit_id: CommitId,
    commit_ids: Vec<CommitId>,
    depth: i64,
    created_at: i64,
    attached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_preview: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    assistant_preview: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    text_preview: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    steers: Vec<TurnSteerView>,
    is_external_event: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    char_len: Option<usize>,
    step_count: usize,
    tool_call_count: usize,
    attachment_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    model_id: Option<String>,
    total_cost_nano_usd: i64,
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<Value>,
    layout: CardLayoutView,
}

#[derive(Serialize)]
struct GraphEdgeView {
    from_card_id: String,
    to_card_id: String,
    parent_commit_id: CommitId,
    child_commit_id: CommitId,
    ord: i64,
    edge_kind: String,
}

#[derive(Serialize)]
struct GraphBranchPointer {
    id: BranchId,
    canvas_id: String,
    title: String,
    head_commit_id: Option<CommitId>,
    head_card_id: Option<String>,
    status: BranchStatus,
    model_id: crate::id::ModelId,
    #[serde(skip_serializing_if = "Option::is_none")]
    runner_node_id: Option<String>,
}

#[derive(Serialize)]
struct GraphPointerEdgeView {
    pointer_id: PointerId,
    direction: String,
    from_block_id: BlockId,
    to_card_id: String,
    commit_id: CommitId,
    target_kind: String,
    target_title: String,
    snapshot_hash: String,
    stale: bool,
    target_deleted: bool,
    watch_muted: bool,
}

#[derive(Serialize)]
struct GlobalGraphView {
    canvas_id: Option<BlockId>,
    canvases: Vec<blocks::CanvasTreeItem>,
    active_branch_id: Option<BranchId>,
    branches: Vec<GraphBranchPointer>,
    active_order: Vec<String>,
    active_ancestor_card_ids: Vec<String>,
    covered_card_ids: Vec<String>,
    cards: Vec<GraphCardView>,
    edges: Vec<GraphEdgeView>,
    blocks: Vec<blocks::BlockView>,
    placements: Vec<blocks::PlacementView>,
    canvas_links: Vec<blocks::CanvasLinkView>,
    pointers: Vec<GraphPointerEdgeView>,
    block_kinds: Vec<blocks::BlockKindDescriptor>,
}

fn preview_chars(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    let mut out = String::new();
    for (count, ch) in trimmed.chars().enumerate() {
        if count >= max_chars {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

fn extract_preview_from_content(content: &Value, max_chars: usize) -> (String, usize) {
    if let Some(s) = content.as_str() {
        return (preview_chars(s, max_chars), 0);
    }
    let Some(arr) = content.as_array() else {
        return (String::new(), 0);
    };
    let mut texts = Vec::new();
    let mut media = 0usize;
    for part in arr {
        match part.get("type").and_then(Value::as_str) {
            Some("text" | "input_text" | "output_text" | "refusal") => {
                if let Some(t) = part
                    .get("text")
                    .or_else(|| part.get("refusal"))
                    .and_then(Value::as_str)
                    && !t.trim().is_empty()
                {
                    texts.push(t.trim());
                }
            }
            Some("image" | "audio" | "video" | "file") => media += 1,
            _ => {}
        }
    }
    let joined = texts.join("\n");
    (preview_chars(&joined, max_chars), media)
}

fn layout_view(stored: Option<&blocks::PlacementView>) -> CardLayoutView {
    match stored {
        Some(p) => CardLayoutView {
            x: p.x,
            y: p.y,
            collapsed: p.collapsed,
            color: p.color.clone(),
            pinned: true,
        },
        None => CardLayoutView {
            x: 0.0,
            y: 0.0,
            collapsed: false,
            color: String::new(),
            pinned: false,
        },
    }
}

async fn get_graph(
    State(app): State<App>,
    Query(q): Query<GraphQuery>,
) -> Result<Json<GlobalGraphView>> {
    crate::api::sync_graph_if_clustered(&app).await?;
    // Ensure a default root canvas exists on brand new databases
    let _ = app
        .db
        .write(blocks::ensure_default_canvas, |_, id| Ok(id))
        .await?;
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let view = app
        .db
        .call(move |s| build_global_graph_view(s, q.canvas_id, q.branch_id, &ceiling))
        .await?;
    Ok(Json(view))
}

fn build_global_graph_view(
    store: &store::Store,
    requested_canvas_id: Option<BlockId>,
    requested_branch_id: Option<BranchId>,
    ceiling: &crate::cluster::gov::LocalCapCeiling,
) -> Result<GlobalGraphView> {
    let conn = &store.conn;
    let graph = LoadedGraph::load(conn)?;
    let canvases = blocks::list_canvas_tree(conn)?;
    let all_branches: Vec<store::Branch> = store::list_branches(conn)?
        .into_iter()
        .map(|b| store.branch_view(b))
        .collect();

    // Determine target canvas_id
    let canvas_id: Option<BlockId> = requested_canvas_id
        .or_else(|| {
            requested_branch_id
                .and_then(|bid| all_branches.iter().find(|b| b.id == bid))
                .and_then(|b| b.canvas_id.parse::<BlockId>().ok())
        })
        .or_else(|| canvases.first().map(|c| c.id));

    let canvas_id_str = canvas_id.map(|c| c.to_string()).unwrap_or_default();

    // Filter branches belonging to this canvas (or unassigned legacy ones into default canvas)
    let is_root_default = canvases.first().map(|c| c.id) == canvas_id;
    let branches_list: Vec<store::Branch> = all_branches
        .into_iter()
        .filter(|b| {
            if canvas_id_str.is_empty() {
                true
            } else {
                b.canvas_id == canvas_id_str || (b.canvas_id.is_empty() && is_root_default)
            }
        })
        .collect();

    let active_branch = requested_branch_id
        .and_then(|id| branches_list.iter().find(|b| b.id == id))
        .or_else(|| branches_list.first());
    let active_branch_id = active_branch.map(|b| b.id);

    // Reachable commits for THIS canvas's branches
    let mut canvas_commits: HashSet<CommitId> = HashSet::new();
    {
        let mut q: VecDeque<CommitId> = branches_list
            .iter()
            .filter_map(|b| b.head_commit_id)
            .collect();
        while let Some(cur) = q.pop_front() {
            if !canvas_commits.insert(cur) {
                continue;
            }
            for p in graph.parents_of(cur) {
                if !canvas_commits.contains(&p) {
                    q.push_back(p);
                }
            }
        }
    }

    let mut settled_set: HashSet<CommitId> = HashSet::new();
    {
        let mut stmt = conn.prepare_cached("SELECT commit_id FROM turn_settled")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            settled_set.insert(r.get(0)?);
        }
    }

    let placements = blocks::list_placements(
        conn,
        (!canvas_id_str.is_empty()).then_some(canvas_id_str.as_str()),
    )?;
    let mut placement_map: HashMap<(&str, &str), &blocks::PlacementView> = HashMap::new();
    for p in &placements {
        placement_map.insert((p.target_kind.as_str(), p.target_id.as_str()), p);
    }

    let mut commit_to_card: HashMap<CommitId, String> = HashMap::new();
    let mut turn_groups: HashMap<String, Vec<CommitId>> = HashMap::new();
    let mut standalone_commits: Vec<CommitId> = Vec::new();

    for &cid in &canvas_commits {
        let Some(raw) = graph.commits.get(&cid) else {
            continue;
        };
        match raw.kind.as_str() {
            "message_item" => {
                let tid = raw
                    .turn_id
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| cid.to_string());
                commit_to_card.insert(cid, tid.clone());
                turn_groups.entry(tid).or_default().push(cid);
            }
            "checkpoint" => {
                let card_id = cid.to_string();
                commit_to_card.insert(cid, card_id);
                standalone_commits.push(cid);
            }
            // `context_snapshot` collapses into pointer edges; `meta_marker` never appears on canvas!
            _ => {}
        }
    }

    let mut item_info: HashMap<ItemId, (String, Value, Option<crate::id::CallId>)> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached("SELECT id, kind, payload, llm_call_id FROM items")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            item_info.insert(r.get(0)?, (r.get(1)?, r.get(2)?, r.get(3)?));
        }
    }
    let mut call_info: HashMap<crate::id::CallId, (String, i64)> = HashMap::new();
    {
        let mut stmt =
            conn.prepare_cached("SELECT id, model_id, coalesce(cost_nano_usd, 0) FROM llm_calls")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            call_info.insert(r.get(0)?, (r.get(1)?, r.get(2)?));
        }
    }
    let mut att_counts: HashMap<String, usize> = HashMap::new();
    {
        let mut stmt =
            conn.prepare_cached("SELECT item_id, count(*) FROM item_attachments GROUP BY item_id")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let cnt: i64 = r.get(1)?;
            att_counts.insert(r.get(0)?, usize::try_from(cnt).unwrap_or(0));
        }
    }

    let mut head_status: HashMap<CommitId, BranchStatus> = HashMap::new();
    for br in &branches_list {
        if let Some(h) = br.head_commit_id {
            let mut cur = h;
            for _ in 0..64 {
                if let Some(raw) = graph.commits.get(&cur)
                    && matches!(raw.kind.as_str(), "context_snapshot" | "meta_marker")
                    && let Some(p) = graph.parents_of(cur).into_iter().next()
                {
                    cur = p;
                    continue;
                }
                break;
            }
            for target in [h, cur] {
                let entry = head_status.entry(target).or_insert_with(|| br.status.clone());
                if matches!(br.status, BranchStatus::Running | BranchStatus::Pausing) {
                    *entry = br.status.clone();
                }
            }
        }
    }

    let mut cards: Vec<GraphCardView> =
        Vec::with_capacity(turn_groups.len() + standalone_commits.len());

    let mut turn_entries: Vec<(String, Vec<CommitId>)> = turn_groups.into_iter().collect();
    turn_entries.sort_by(|a, b| a.0.cmp(&b.0));
    for (tid, mut cids) in turn_entries {
        cids.sort_by_key(|cid| (graph.commits[cid].depth, *cid));
        let root_commit_id = cids[0];
        let head_commit_id = *cids.last().unwrap();
        let depth = graph.commits[&head_commit_id].depth;

        let mut user_preview: Option<String> = None;
        let mut assistant_preview: Option<String> = None;
        let mut steers: Vec<TurnSteerView> = Vec::new();
        let mut is_external_event = false;
        let mut event_source: Option<String> = None;
        let mut tool_call_count = 0usize;
        let mut attachment_count = 0usize;
        let mut seen_calls: HashSet<crate::id::CallId> = HashSet::new();
        let mut last_model: Option<String> = None;
        let mut total_cost = 0i64;
        let mut seen_primary_input = false;

        for &cid in &cids {
            let Some(iid) = graph.commits[&cid].item_id else {
                continue;
            };
            attachment_count += att_counts.get(iid.as_str()).copied().unwrap_or(0);
            let Some((ikind, payload, call_id)) = item_info.get(&iid) else {
                continue;
            };
            if let Some(call_id) = call_id
                && seen_calls.insert(*call_id)
                && let Some((mid, cost)) = call_info.get(call_id)
            {
                last_model = Some(mid.clone());
                total_cost = total_cost.saturating_add(*cost);
            }
            match ikind.as_str() {
                "user_message" => {
                    let (txt, _) = extract_preview_from_content(&payload["content"], 240);
                    if !seen_primary_input {
                        seen_primary_input = true;
                        if !txt.is_empty() {
                            user_preview = Some(txt);
                        }
                    } else if !txt.is_empty() {
                        steers.push(TurnSteerView {
                            kind: "user".into(),
                            text: txt,
                            source: None,
                        });
                    }
                }
                "external_event" => {
                    let src = payload
                        .get("source")
                        .and_then(Value::as_str)
                        .unwrap_or("event");
                    let ev = payload
                        .get("event_type")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let (txt, _) = extract_preview_from_content(&payload["content"], 200);
                    let formatted = if ev.is_empty() {
                        format!("[{src}] {txt}")
                    } else {
                        format!("[{src}/{ev}] {txt}")
                    };
                    if !seen_primary_input {
                        seen_primary_input = true;
                        is_external_event = true;
                        event_source = Some(src.to_owned());
                        user_preview = Some(formatted);
                    } else {
                        steers.push(TurnSteerView {
                            kind: "event".into(),
                            text: formatted,
                            source: Some(src.to_owned()),
                        });
                    }
                }
                "codemode_event" => {
                    let (txt, _) = extract_preview_from_content(&payload["content"], 200);
                    if !seen_primary_input {
                        seen_primary_input = true;
                        user_preview = Some(format!("[codemode] {txt}"));
                    } else if !txt.is_empty() {
                        steers.push(TurnSteerView {
                            kind: "event".into(),
                            text: format!("[codemode] {txt}"),
                            source: Some("codemode".into()),
                        });
                    }
                }
                "assistant_message" => {
                    let (txt, _) = extract_preview_from_content(&payload["content"], 360);
                    if !txt.is_empty() {
                        assistant_preview = Some(txt);
                    }
                }
                "function_call" => tool_call_count += 1,
                _ => {}
            }
        }

        let status = match head_status.get(&head_commit_id) {
            Some(BranchStatus::Running | BranchStatus::Pausing) => "running",
            Some(BranchStatus::Paused) => "paused",
            _ if settled_set.contains(&head_commit_id) => "settled",
            _ => "pending",
        };
        let step_count = if !seen_calls.is_empty() {
            seen_calls.len()
        } else if assistant_preview.is_some() {
            1
        } else {
            0
        };
        let layout = layout_view(placement_map.get(&("turn", tid.as_str())).copied());
        let title = user_preview.as_deref().map(|s| preview_chars(s, 28));
        cards.push(GraphCardView {
            card_id: tid,
            kind: "turn".into(),
            root_commit_id,
            head_commit_id,
            commit_ids: cids,
            depth,
            created_at: root_commit_id.timestamp_ms(),
            attached: true,
            title,
            user_preview,
            assistant_preview,
            text_preview: None,
            source: event_source,
            steers,
            is_external_event,
            char_len: None,
            step_count,
            tool_call_count,
            attachment_count,
            model_id: last_model,
            total_cost_nano_usd: total_cost,
            status: status.into(),
            payload: None,
            layout,
        });
    }

    // Build Checkpoint Cards
    standalone_commits.sort_by_key(|cid| (graph.commits[cid].depth, *cid));
    for cid in standalone_commits {
        let raw = &graph.commits[&cid];
        let payload: Value = serde_json::from_str(&raw.payload).unwrap_or_else(|_| json!({}));
        let title = payload
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let summary = payload.get("summary").and_then(Value::as_str).unwrap_or("");
        let card_id = cid.to_string();
        let layout = layout_view(placement_map.get(&("commit", card_id.as_str())).copied());
        cards.push(GraphCardView {
            card_id,
            kind: raw.kind.clone(),
            root_commit_id: cid,
            head_commit_id: cid,
            commit_ids: vec![cid],
            depth: raw.depth,
            created_at: cid.timestamp_ms(),
            attached: true,
            title,
            user_preview: None,
            assistant_preview: None,
            text_preview: Some(preview_chars(summary, 300)),
            source: None,
            steers: Vec::new(),
            is_external_event: false,
            char_len: Some(summary.chars().count()),
            step_count: 0,
            tool_call_count: 0,
            attachment_count: 0,
            model_id: None,
            total_cost_nano_usd: 0,
            status: "settled".into(),
            payload: Some(payload),
            layout,
        });
    }

    // Live blocks directly on this canvas (including nested sub-canvas portal cards!)
    let mut live_blocks = match canvas_id {
        Some(cid) => blocks::list_blocks(conn, Some(Some(cid)), None, None, false, false)?,
        None => Vec::new(),
    };
    for blk in &mut live_blocks {
        if blk.kind == "doc"
            && let Ok(md) = blocks::render_doc_markdown(conn, blk.id)
            && let Some(obj) = blk.props.as_object_mut()
        {
            obj.insert("markdown".into(), json!(md));
        }
    }
    let canvas_links = blocks::list_canvas_links(
        conn,
        (!canvas_id_str.is_empty()).then_some(canvas_id_str.as_str()),
    )?;
    let block_kinds = blocks::list_block_kinds(conn, ceiling)?;

    // Build card-to-card DAG edges bridging over `context_snapshot` & `meta_marker` commits
    let mut edges: Vec<GraphEdgeView> = Vec::new();
    let mut seen_edges: HashSet<(String, String)> = HashSet::new();
    let mut snapshot_to_child_card: HashMap<CommitId, String> = HashMap::new();
    let mut edge_children: Vec<CommitId> = graph.edges.keys().copied().collect();
    edge_children.sort();
    for child_cid in edge_children {
        let Some(to_card) = commit_to_card.get(&child_cid) else {
            continue;
        };
        let mut stack: Vec<(i64, CommitId)> = graph
            .edges
            .get(&child_cid)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .rev()
            .collect();
        let mut visited_bridge: HashSet<CommitId> = HashSet::new();
        while let Some((ord, parent_cid)) = stack.pop() {
            if let Some(raw_p) = graph.commits.get(&parent_cid)
                && matches!(raw_p.kind.as_str(), "context_snapshot" | "meta_marker")
            {
                if !visited_bridge.insert(parent_cid) {
                    continue;
                }
                if raw_p.kind == "context_snapshot" {
                    snapshot_to_child_card
                        .entry(parent_cid)
                        .or_insert_with(|| to_card.clone());
                }
                for &(p_ord, gp_cid) in graph.edges.get(&parent_cid).into_iter().flatten().rev() {
                    stack.push((
                        if ord == 0 && p_ord == 0 {
                            0
                        } else {
                            ord.max(1)
                        },
                        gp_cid,
                    ));
                }
                continue;
            }
            let Some(from_card) = commit_to_card.get(&parent_cid) else {
                continue;
            };
            if from_card == to_card || !seen_edges.insert((from_card.clone(), to_card.clone())) {
                continue;
            }
            let pkind = graph
                .commits
                .get(&parent_cid)
                .map(|c| c.kind.as_str())
                .unwrap_or("message_item");
            let edge_kind = match pkind {
                "checkpoint" => "checkpoint",
                _ if ord == 0 => "primary",
                _ => "secondary",
            };
            edges.push(GraphEdgeView {
                from_card_id: from_card.clone(),
                to_card_id: to_card.clone(),
                parent_commit_id: parent_cid,
                child_commit_id: child_cid,
                ord,
                edge_kind: edge_kind.into(),
            });
        }
    }

    // Build bidirectional one-shot Pointer edges (`context_pointers`) for commits on this canvas
    let mut pointers: Vec<GraphPointerEdgeView> = Vec::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT id, commit_id, direction, target_block_id, target_kind, target_title,
                    snapshot_hash, comments_hash, watch_muted
             FROM context_pointers ORDER BY id ASC",
        )?;
        let mut rows = stmt.query([])?;
        let mut live_hash_cache: HashMap<BlockId, Option<String>> = HashMap::new();
        let mut live_cmt_cache: HashMap<BlockId, String> = HashMap::new();
        while let Some(r) = rows.next()? {
            let pid: PointerId = r.get(0)?;
            let cid: CommitId = r.get(1)?;
            if !canvas_commits.contains(&cid) {
                continue;
            }
            let to_card = commit_to_card
                .get(&cid)
                .or_else(|| snapshot_to_child_card.get(&cid));
            let Some(to_card_id) = to_card else {
                continue;
            };
            let direction: String = r.get(2)?;
            let target_bid: BlockId = r.get(3)?;
            let target_kind: String = r.get(4)?;
            let target_title: String = r.get(5)?;
            let snap_hash: String = r.get(6)?;
            let snap_chash: String = r.get(7)?;
            let watch_muted = r.get::<_, i64>(8)? != 0;

            let live_h = if let Some(cached) = live_hash_cache.get(&target_bid) {
                cached.clone()
            } else {
                let h = blocks::compute_live_block_hash(conn, target_bid)?;
                live_hash_cache.insert(target_bid, h.clone());
                h
            };
            let target_deleted = live_h.is_none();
            let stale = if target_deleted {
                false
            } else {
                let c_h = if let Some(c) = live_cmt_cache.get(&target_bid) {
                    c.clone()
                } else {
                    let open = blocks::list_comments(conn, target_bid, Some("open"))?;
                    let fp = blocks::comments_fingerprint(&open);
                    live_cmt_cache.insert(target_bid, fp.clone());
                    fp
                };
                live_h.as_deref() != Some(snap_hash.as_str()) || c_h != snap_chash
            };

            pointers.push(GraphPointerEdgeView {
                pointer_id: pid,
                direction,
                from_block_id: target_bid,
                to_card_id: to_card_id.clone(),
                commit_id: cid,
                target_kind,
                target_title,
                snapshot_hash: snap_hash,
                stale,
                target_deleted,
                watch_muted,
            });
        }
    }

    // Active branch projection overlays
    let mut active_order = Vec::new();
    let mut active_ancestor_card_ids = Vec::new();
    let mut covered_card_ids = Vec::new();
    if let Some(head_id) = active_branch.and_then(|b| b.head_commit_id)
        && let Some(proj) = project_branch_loaded(conn, &graph, head_id)?
    {
        let mut seen_ord = HashSet::new();
        for entry in &proj.entries {
            if let Some(card_id) = commit_to_card.get(&entry.commit_id())
                && seen_ord.insert(card_id.clone())
            {
                active_order.push(card_id.clone());
            }
        }
        let mut seen_anc = HashSet::new();
        for cid in &proj.ancestor_commits {
            if let Some(card_id) = commit_to_card.get(cid)
                && seen_anc.insert(card_id.clone())
            {
                active_ancestor_card_ids.push(card_id.clone());
            }
        }
        let mut seen_cov = HashSet::new();
        for cid in &proj.covered_commits {
            if let Some(card_id) = commit_to_card.get(cid)
                && seen_cov.insert(card_id.clone())
            {
                covered_card_ids.push(card_id.clone());
            }
        }
    }

    let branch_ptrs = branches_list
        .into_iter()
        .map(|b| {
            let head_card_id = b.head_commit_id.and_then(|cid| {
                if let Some(c) = commit_to_card.get(&cid) {
                    return Some(c.clone());
                }
                let mut cur = cid;
                for _ in 0..16 {
                    let Some(p) = graph.parents_of(cur).into_iter().next() else {
                        break;
                    };
                    if let Some(c) = commit_to_card.get(&p) {
                        return Some(c.clone());
                    }
                    cur = p;
                }
                None
            });
            GraphBranchPointer {
                id: b.id,
                canvas_id: b.canvas_id,
                title: b.title,
                head_commit_id: b.head_commit_id,
                head_card_id,
                status: b.status,
                model_id: b.model_id,
                runner_node_id: b.runner_node_id,
            }
        })
        .collect();

    Ok(GlobalGraphView {
        canvas_id,
        canvases,
        active_branch_id,
        branches: branch_ptrs,
        active_order,
        active_ancestor_card_ids,
        covered_card_ids,
        cards,
        edges,
        blocks: live_blocks,
        placements,
        canvas_links,
        pointers,
        block_kinds,
    })
}

async fn get_turn_detail(
    State(app): State<App>,
    Path(turn_id): Path<String>,
) -> Result<Json<Value>> {
    crate::api::sync_graph_if_clustered(&app).await?;
    let resp = app
        .db
        .call(move |s| {
            let mut stmt = s.conn.prepare_cached(
                "SELECT c.id, c.depth, c.kind, c.item_id, i.kind, i.payload, i.llm_call_id
                 FROM commits c
                 LEFT JOIN items i ON i.id = c.item_id
                 WHERE c.turn_id = ?1 OR c.id = ?1
                 ORDER BY c.depth ASC, c.id ASC",
            )?;
            let rows = stmt
                .query_map([&turn_id], |r| {
                    let commit_id: CommitId = r.get(0)?;
                    let depth: i64 = r.get(1)?;
                    let ckind: String = r.get(2)?;
                    let item_id: Option<ItemId> = r.get(3)?;
                    let ikind: Option<String> = r.get(4)?;
                    let payload: Option<Value> = r.get(5)?;
                    let call_id: Option<crate::id::CallId> = r.get(6)?;
                    Ok(json!({
                        "commit_id": commit_id,
                        "depth": depth,
                        "commit_kind": ckind,
                        "item_id": item_id,
                        "kind": ikind,
                        "payload": payload,
                        "llm_call_id": call_id,
                    }))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if rows.is_empty() {
                return Err(Error::not_found("turn not found"));
            }
            Ok(json!({ "turn_id": turn_id, "commits": rows }))
        })
        .await?;
    Ok(Json(resp))
}

async fn search_graph(State(app): State<App>, Query(q): Query<SearchQuery>) -> Result<Json<Value>> {
    let needle = q.q.trim().to_lowercase();
    let limit = q.limit.unwrap_or(40).clamp(1, 100);
    let resp = app
        .db
        .call(move |s| {
            let branches: Vec<store::Branch> = store::list_branches(&s.conn)?
                .into_iter()
                .map(|b| s.branch_view(b))
                .collect();
            let mut results = Vec::new();
            // 1. Live Blocks (Canvas, Doc, Artifact, File, Plugin)
            for b in blocks::list_blocks(&s.conn, None, None, Some(&needle), false, false)? {
                if results.len() >= limit {
                    break;
                }
                results.push(json!({
                    "type": "block",
                    "id": b.id,
                    "block_id": b.id,
                    "parent_id": b.parent_id,
                    "kind": b.kind,
                    "label": if b.title.is_empty() { b.id.to_string() } else { b.title.clone() },
                    "sub": b.kind,
                }));
            }
            // 2. Global Skills (/skills/)
            for sk in vfs::list_skills(&s.conn)? {
                if results.len() >= limit {
                    break;
                }
                let hay = format!("{} {} {}", sk.name, sk.description, sk.path).to_lowercase();
                if needle.is_empty() || hay.contains(&needle) {
                    results.push(json!({
                        "type": "skill",
                        "id": sk.name,
                        "path": sk.path,
                        "kind": "skill",
                        "label": sk.name,
                        "sub": sk.description,
                    }));
                }
            }
            // 3. Branches
            for br in &branches {
                if results.len() >= limit {
                    break;
                }
                let hay = format!("{} {}", br.title, br.id).to_lowercase();
                if needle.is_empty() || hay.contains(&needle) {
                    results.push(json!({
                        "type": "branch",
                        "id": br.id,
                        "canvas_id": br.canvas_id,
                        "commit_id": br.head_commit_id,
                        "label": if br.title.is_empty() { br.id.to_string() } else { br.title.clone() },
                        "sub": format!("{:?}", br.status),
                    }));
                }
            }
            let branch_canvas: HashMap<BranchId, String> = branches
                .iter()
                .map(|b| (b.id, b.canvas_id.clone()))
                .collect();
            // 4. History Commits
            let mut stmt = s.conn.prepare_cached(
                "SELECT c.id, c.kind, c.turn_id, c.payload, i.kind, i.payload, i.branch_id
                 FROM commits c
                 LEFT JOIN items i ON i.id = c.item_id
                 WHERE c.kind != 'meta_marker'
                 ORDER BY c.id DESC",
            )?;
            let mut rows = stmt.query([])?;
            let mut seen_cards = HashSet::new();
            while let Some(r) = rows.next()? {
                if results.len() >= limit {
                    break;
                }
                let cid: CommitId = r.get(0)?;
                let ckind: String = r.get(1)?;
                let turn_id: Option<String> = r.get(2)?;
                let cpayload: String = r.get(3)?;
                let ikind: Option<String> = r.get(4)?;
                let ipayload: Option<String> = r.get(5)?;
                let item_bid: Option<BranchId> = r.get(6)?;
                let card_id = turn_id.clone().unwrap_or_else(|| cid.to_string());
                let hay = format!(
                    "{} {} {} {}",
                    cid,
                    ckind,
                    cpayload,
                    ipayload.as_deref().unwrap_or("")
                )
                .to_lowercase();
                if needle.is_empty() || hay.contains(&needle) {
                    if !seen_cards.insert(card_id.clone()) {
                        continue;
                    }
                    let preview = if let Some(ip) = ipayload.as_deref()
                        && let Ok(v) = serde_json::from_str::<Value>(ip)
                    {
                        extract_preview_from_content(&v["content"], 60).0
                    } else if let Ok(v) = serde_json::from_str::<Value>(&cpayload) {
                        v.get("title")
                            .or_else(|| v.get("text"))
                            .or_else(|| v.get("summary"))
                            .and_then(Value::as_str)
                            .map(|s| preview_chars(s, 60))
                            .unwrap_or_default()
                    } else {
                        String::new()
                    };
                    let commit_canvas = item_bid
                        .and_then(|bid| branch_canvas.get(&bid).cloned())
                        .filter(|c| !c.is_empty());
                    results.push(json!({
                        "type": "commit",
                        "id": cid,
                        "card_id": card_id,
                        "commit_id": cid,
                        "canvas_id": commit_canvas,
                        "kind": ikind.unwrap_or(ckind),
                        "label": if preview.is_empty() { cid.to_string() } else { preview.clone() },
                        "sub": cid.to_string(),
                    }));
                }
            }
            Ok(json!({ "results": results }))
        })
        .await?;
    Ok(Json(resp))
}

async fn post_gc(State(app): State<App>) -> Result<Json<Value>> {
    let (removed_commits, removed_blobs) = app
        .db
        .write(
            |tx| {
                let c = run_orphan_gc(tx)?;
                let cutoff = crate::utc::now_ms() - crate::media::ATTACHMENT_GC_GRACE_MS;
                let _ = crate::media::gc_orphan_attachments(tx, cutoff, 256)?;
                let b = crate::blobs::gc_orphan_blobs(tx, cutoff, 256)?;
                Ok((c, b))
            },
            |_, res| Ok(res),
        )
        .await?;
    app.streams.publish_global(
        "graph.changed",
        json!({ "gc_removed": removed_commits, "gc_blobs": removed_blobs }),
    );
    Ok(Json(json!({
        "removed_commits": removed_commits,
        "removed_blobs": removed_blobs,
    })))
}

async fn create_commit(
    State(app): State<App>,
    Json(req): Json<CreateCommitReq>,
) -> Result<(StatusCode, Json<CommitResp>)> {
    if let Some(bid) = req.advance_branch_id
        && let WriterTarget::Remote(peer) = app.exec.resolve_branch_writer(bid, true).await?
    {
        return Err(Error::conflict(format!(
            "branch is currently running on remote node {peer}"
        )));
    }
    let layout = req.x.zip(req.y);
    let kind = req.kind.clone();
    let payload = req.payload.clone();
    let send_to_llm = req.send_to_llm;
    let advance_bid = req.advance_branch_id;
    let cid = app
        .db
        .write(
            move |tx| {
                insert_commit(
                    tx,
                    &req.kind,
                    &req.parent_ids,
                    &req.payload,
                    req.send_to_llm,
                    req.advance_branch_id,
                    layout,
                )
            },
            move |s, cid| {
                if let Some(bid) = advance_bid {
                    s.bump_view_rev(bid);
                    s.streams.publish_branch(bid, "branch.reset", json!({}));
                }
                s.streams
                    .publish_global("graph.changed", json!({ "commit_id": cid }));
                Ok(cid)
            },
        )
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(CommitResp {
            id: cid,
            kind,
            payload,
            send_to_llm,
        }),
    ))
}

async fn delete_commit(State(app): State<App>, Path(cid): Path<CommitId>) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                if crate::cluster::identity::load_local_node(tx.conn)?.is_clustered() {
                    return Err(Error::conflict(
                        "deleting individual commits is disabled while joined to a cluster to preserve causal sync continuity",
                    ));
                }
                let exists: bool = tx
                    .prepare_cached("SELECT EXISTS(SELECT 1 FROM commits WHERE id=?1)")?
                    .query_row([cid], |r| r.get(0))?;
                if !exists {
                    return Err(Error::not_found("commit not found"));
                }
                let item_id: Option<ItemId> = tx
                    .prepare_cached("SELECT item_id FROM commits WHERE id=?1")?
                    .query_row([cid], |r| r.get(0))
                    .optional()?
                    .flatten();
                if is_commit_attached(tx.conn, cid)? {
                    return Err(Error::conflict(
                        "commit is attached to an active branch; fork or rewind the branch head instead",
                    ));
                }
                tx.prepare_cached(
                    "DELETE FROM canvas_placements WHERE target_kind IN ('commit','turn') AND target_id=?1",
                )?
                .execute([cid.as_str()])?;
                tx.prepare_cached("DELETE FROM canvas_links WHERE from_id=?1 OR to_id=?1")?
                    .execute([cid.as_str()])?;
                tx.prepare_cached("DELETE FROM commit_edges WHERE child_id=?1 OR parent_id=?1")?
                    .execute([cid])?;
                tx.prepare_cached("DELETE FROM context_pointers WHERE commit_id=?1")?
                    .execute([cid])?;
                tx.prepare_cached("DELETE FROM commit_observations WHERE commit_id=?1")?
                    .execute([cid])?;
                tx.prepare_cached("DELETE FROM turn_settled WHERE commit_id=?1")?
                    .execute([cid])?;
                tx.prepare_cached("DELETE FROM item_attachments WHERE item_id=?1")?
                    .execute([cid.as_str()])?;
                tx.prepare_cached("DELETE FROM commits WHERE id=?1")?
                    .execute([cid])?;
                if let Some(iid) = item_id {
                    let still_used: bool = tx
                        .prepare_cached(
                            "SELECT EXISTS(SELECT 1 FROM commits WHERE item_id=?1)
                               OR EXISTS(SELECT 1 FROM pending_inputs WHERE item_id=?1)",
                        )?
                        .query_row([iid], |r| r.get(0))?;
                    if !still_used {
                        tx.prepare_cached("DELETE FROM item_attachments WHERE item_id=?1")?
                            .execute([iid])?;
                        tx.prepare_cached("DELETE FROM invalidated_warnings WHERE item_id=?1")?
                            .execute([iid])?;
                        tx.prepare_cached("DELETE FROM items WHERE id=?1")?
                            .execute([iid])?;
                    }
                }
                Ok(())
            },
            move |s, ()| {
                s.streams
                    .publish_global("graph.changed", json!({ "deleted_commit_id": cid }));
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn compact_branch(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    body: Option<Json<CompactReq>>,
) -> Result<(StatusCode, Json<CommitResp>)> {
    if let WriterTarget::Remote(peer) = app.exec.resolve_branch_writer(bid, true).await? {
        return Err(Error::conflict(format!(
            "branch is currently running on remote node {peer}"
        )));
    }
    let req = body.map(|b| b.0).unwrap_or(CompactReq {
        keep_recent_turns: None,
        x: None,
        y: None,
    });
    let keep_recent = req.keep_recent_turns.unwrap_or(1).max(1);
    let layout = req.x.zip(req.y);

    let resp = app
        .db
        .write(
            move |tx| {
                let cur = branch(tx, bid)?;
                if matches!(cur.status, BranchStatus::Running | BranchStatus::Pausing) {
                    return Err(Error::conflict("pause the branch before compacting"));
                }
                let Some(head) = cur.head_commit_id else {
                    return Err(Error::bad("branch has no commits to compact"));
                };
                let Some(proj) = project_branch(tx.conn, head)? else {
                    return Err(Error::conflict("branch projection is incomplete"));
                };
                let mut turn_roots: Vec<(String, CommitId)> = Vec::new();
                let mut seen_turns: HashSet<String> = HashSet::new();
                for entry in &proj.entries {
                    if let ActiveEntry::MessageItem { commit_id, .. } = entry {
                        let tid: String = tx
                            .prepare_cached(
                                "SELECT coalesce(turn_id, id) FROM commits WHERE id=?1",
                            )?
                            .query_row([commit_id], |r| r.get(0))?;
                        if seen_turns.insert(tid.clone()) {
                            turn_roots.push((tid, *commit_id));
                        }
                    }
                }
                if turn_roots.len() <= keep_recent {
                    return Err(Error::bad("not enough active turns to compact"));
                }
                let fold_count = turn_roots.len() - keep_recent;
                let kept_from = turn_roots[fold_count].1;
                let summary = format!(
                    "Folded {} earlier turn(s) (kept most recent {}).",
                    fold_count, keep_recent
                );
                let payload = json!({
                    "title": "compaction",
                    "kept_from_commit_id": kept_from,
                    "folded_turns": fold_count,
                    "summary": summary,
                });
                let cid =
                    insert_commit(tx, "checkpoint", &[head], &payload, true, Some(bid), layout)?;
                Ok(CommitResp {
                    id: cid,
                    kind: "checkpoint".into(),
                    payload,
                    send_to_llm: true,
                })
            },
            move |s, resp| {
                s.bump_view_rev(bid);
                s.streams.publish_branch(bid, "branch.reset", json!({}));
                s.streams.publish_global(
                    "graph.changed",
                    json!({ "branch_id": bid, "commit_id": resp.id }),
                );
                Ok(resp)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(resp)))
}

async fn get_context_preview(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
) -> Result<Json<Value>> {
    let model_key: String = app
        .db
        .call(move |s| {
            let br = branch(&s.conn, bid)?;
            Ok(s.conn
                .prepare_cached("SELECT model_key FROM llm_models WHERE id=?1")?
                .query_row([br.model_id], |r| r.get(0))?)
        })
        .await?;
    let ephemeral_tail = app
        .extensions
        .run_transform_context(&app, bid, &model_key)
        .await
        .ok()
        .flatten();
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let preview = app
        .db
        .call(move |s| build_context_preview(&s.conn, bid, &ceiling, ephemeral_tail))
        .await?;
    Ok(Json(preview))
}
