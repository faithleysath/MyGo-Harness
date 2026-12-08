use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, patch, post, put},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};

use crate::{
    App, Error, Json, Query, Result,
    cluster::{
        exec::WriterTarget,
        ledger::{
            ActiveContextChange, GRAPH_MUT_SCOPE, GRAPH_SCOPE, advance_branch_head,
            index_content_block_attachments_value, next_origin_seq, on_item_inserted,
        },
    },
    id::{BranchId, CommitId, ItemId},
    store::{self, BranchStatus, DbTx, branch},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActiveEntry {
    MessageItem {
        commit_id: CommitId,
        item_id: ItemId,
    },
    ContentBlock {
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
            | Self::ContentBlock { commit_id }
            | Self::Checkpoint { commit_id } => commit_id,
        }
    }

    pub fn item_id(&self) -> Option<ItemId> {
        match *self {
            Self::MessageItem { item_id, .. } => Some(item_id),
            Self::ContentBlock { .. } | Self::Checkpoint { .. } => None,
        }
    }

    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::MessageItem { .. } => "message_item",
            Self::ContentBlock { .. } => "content_block",
            Self::Checkpoint { .. } => "checkpoint",
        }
    }
}

#[derive(Clone, Debug)]
pub struct BranchProjection {
    pub entries: Vec<ActiveEntry>,
    pub system_blocks: Vec<CommitId>,
    pub event_sources: Vec<(CommitId, String)>,
    pub custom_commits: Vec<CommitId>,
    #[allow(
        dead_code,
        reason = "projected active checkpoint commit retained on BranchProjection for DAG consumers"
    )]
    pub active_checkpoint: Option<CommitId>,
    pub reverted_commits: HashSet<CommitId>,
    pub covered_commits: HashSet<CommitId>,
    pub ancestor_commits: HashSet<CommitId>,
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

fn parse_revert_targets(payload: &str) -> Vec<CommitId> {
    let Ok(val) = serde_json::from_str::<Value>(payload) else {
        return Vec::new();
    };
    val.get("target_commit_ids")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .filter_map(|s| s.parse::<CommitId>().ok())
                .collect()
        })
        .unwrap_or_default()
}

fn parse_event_source_key(payload: &str) -> Option<String> {
    let val = serde_json::from_str::<Value>(payload).ok()?;
    let src = val.get("source").and_then(Value::as_str)?.trim();
    (!src.is_empty()).then(|| src.to_owned())
}

/// Deterministically projects the global multi-parent Commit DAG rooted at `head_id`:
/// - Primary-parent-first (`ord=0`) DFS post-order preserves Prompt Cache prefix & deduplicates shared ancestors.
/// - Reverse-topo `revert` resolution cancels target commits (supporting revert-of-revert).
/// - `system_block` and `event_source` commits are collected in topological order from anywhere in the DAG
///   and are NEVER masked by historical compaction checkpoints (only removable via `revert`).
/// - Latest unreverted `checkpoint` masks earlier ordinary `message_item` and `content_block` commits.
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

    // Reverse topological pass: active unreverted `revert` commits cancel their targets.
    let mut reverted_commits: HashSet<CommitId> = HashSet::new();
    for &cid in topo.iter().rev() {
        if reverted_commits.contains(&cid) {
            continue;
        }
        let node = &graph.commits[&cid];
        if node.kind == "revert" {
            for tid in parse_revert_targets(&node.payload) {
                reverted_commits.insert(tid);
            }
        }
    }

    // Latest unreverted checkpoint along the branch.
    let active_checkpoint = topo
        .iter()
        .rev()
        .copied()
        .find(|id| !reverted_commits.contains(id) && graph.commits[id].kind == "checkpoint");

    // Ancestors masked by `active_checkpoint` (never hides `system_block` or `event_source`).
    let mut covered_commits = HashSet::new();
    let mut insert_checkpoint_before: Option<CommitId> = None;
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
        let mut queue: VecDeque<CommitId> = graph.parents_of(mask_anchor).into();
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
    let mut system_blocks = Vec::new();
    let mut event_sources = Vec::new();
    let mut custom_commits = Vec::new();
    let mut checkpoint_emitted = false;

    for cid in topo {
        if reverted_commits.contains(&cid) {
            continue;
        }
        let node = &graph.commits[&cid];
        match node.kind.as_str() {
            "revert" => continue,
            "system_block" => {
                if node.send_to_llm {
                    system_blocks.push(cid);
                }
                continue;
            }
            "event_source" => {
                if let Some(src) = parse_event_source_key(&node.payload) {
                    event_sources.push((cid, src));
                }
                continue;
            }
            "custom" => {
                custom_commits.push(cid);
                continue;
            }
            _ => {}
        }

        if let Some(cp_id) = active_checkpoint
            && !checkpoint_emitted
            && insert_checkpoint_before == Some(cid)
        {
            entries.push(ActiveEntry::Checkpoint { commit_id: cp_id });
            checkpoint_emitted = true;
        }
        if covered_commits.contains(&cid) {
            continue;
        }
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
            "content_block" => {
                if node.send_to_llm {
                    entries.push(ActiveEntry::ContentBlock { commit_id: cid });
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
        system_blocks,
        event_sources,
        custom_commits,
        active_checkpoint,
        reverted_commits,
        covered_commits,
        ancestor_commits,
    }))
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
    let old_sys: Vec<CommitId> = {
        let mut stmt = conn.prepare_cached(
            "SELECT commit_id FROM branch_system_blocks WHERE branch_id=?1 ORDER BY position ASC",
        )?;
        stmt.query_map([bid], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let old_sources: Vec<(CommitId, String)> = {
        let mut stmt = conn.prepare_cached(
            "SELECT commit_id, source FROM branch_event_sources WHERE branch_id=?1 ORDER BY position ASC",
        )?;
        stmt.query_map([bid], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };

    let Some(proj) = project_branch(conn, head_id)? else {
        let deleted = conn
            .prepare_cached("DELETE FROM branch_context WHERE branch_id=?1")?
            .execute([bid])?;
        conn.prepare_cached("DELETE FROM branch_system_blocks WHERE branch_id=?1")?
            .execute([bid])?;
        conn.prepare_cached("DELETE FROM branch_event_sources WHERE branch_id=?1")?
            .execute([bid])?;
        return Ok(
            if deleted > 0 || !old_sys.is_empty() || !old_sources.is_empty() {
                ActiveContextChange::Cleared
            } else {
                ActiveContextChange::Incomplete
            },
        );
    };

    let sys_changed = old_sys != proj.system_blocks;
    let src_changed = old_sources != proj.event_sources;
    let mut common = 0usize;
    for (old, new) in old_entries.iter().zip(proj.entries.iter()) {
        if old.1 == new.commit_id() && old.2 == new.item_id() && old.3 == new.kind_str() {
            common += 1;
        } else {
            break;
        }
    }

    if !sys_changed && !src_changed && common == old_entries.len() && common == proj.entries.len() {
        return Ok(ActiveContextChange::Unchanged);
    }

    if sys_changed {
        conn.prepare_cached("DELETE FROM branch_system_blocks WHERE branch_id=?1")?
            .execute([bid])?;
        let mut ins_sys = conn.prepare_cached(
            "INSERT INTO branch_system_blocks(branch_id, position, commit_id) VALUES(?1, ?2, ?3)",
        )?;
        for (i, cid) in proj.system_blocks.iter().enumerate() {
            ins_sys.execute(params![bid, (i + 1) as i64, cid])?;
        }
    }

    if src_changed {
        conn.prepare_cached("DELETE FROM branch_event_sources WHERE branch_id=?1")?
            .execute([bid])?;
        let mut ins_src = conn.prepare_cached(
            "INSERT INTO branch_event_sources(branch_id, position, commit_id, source) VALUES(?1, ?2, ?3, ?4)",
        )?;
        for (i, (cid, src)) in proj.event_sources.iter().enumerate() {
            ins_src.execute(params![bid, (i + 1) as i64, cid, src])?;
        }
    }

    let is_pure_append = !sys_changed && common == old_entries.len();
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

    let retained = if sys_changed {
        None
    } else {
        (common > 0).then_some(common as i64)
    };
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

/// Checks whether adding edge `parent_id -> child_id` creates a cycle in the global Commit DAG.
pub fn would_create_cycle(
    conn: &Connection,
    child_id: CommitId,
    parent_id: CommitId,
) -> Result<bool> {
    if child_id == parent_id {
        return Ok(true);
    }
    let graph = LoadedGraph::load(conn)?;
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    queue.push_back(parent_id);
    while let Some(cur) = queue.pop_front() {
        if cur == child_id {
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
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM branch_context WHERE commit_id=?1)
                 OR EXISTS(SELECT 1 FROM branch_system_blocks WHERE commit_id=?1)
                 OR EXISTS(SELECT 1 FROM branch_event_sources WHERE commit_id=?1)",
        )?
        .query_row([commit_id], |r| r.get(0))?;
    if in_ctx {
        return Ok(true);
    }
    // Check reachability from any active branch (covers reverted/covered commits too).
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
/// Starting a new turn (after root, settled commit, or non-message commit) creates a fresh `turn_id`
/// anchored at the new commit's ID; intra-turn steps/tools/steers (including Option A mid-run
/// external events) inherit the active `turn_id`.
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
    let parent_row: Option<(String, Option<String>)> = conn
        .prepare_cached("SELECT kind, turn_id FROM commits WHERE id=?1")?
        .query_row([pid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    match parent_row {
        Some((kind, Some(tid))) if kind == "message_item" && !tid.is_empty() => Ok(tid),
        _ => Ok(new_commit_id.to_string()),
    }
}

/// Builds the branch's effective static system prompt:
///   host INSTRUCTIONS + ordered `branch_system_blocks` + enabled trusted extensions' static prompts.
pub fn effective_system_prompt(conn: &Connection, bid: BranchId) -> Result<(String, [u8; 32])> {
    let mut out = String::from(crate::model::INSTRUCTIONS);

    {
        let mut stmt = conn.prepare_cached(
            "SELECT c.payload FROM branch_system_blocks b
             JOIN commits c ON c.id=b.commit_id
             WHERE b.branch_id=?1 ORDER BY b.position ASC",
        )?;
        let mut rows = stmt.query([bid])?;
        while let Some(r) = rows.next()? {
            let payload: Value = r.get(0)?;
            let text = payload
                .get("text")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !text.is_empty() {
                out.push_str("\n\n");
                if let Some(title) = payload
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                {
                    out.push_str("## ");
                    out.push_str(title);
                    out.push('\n');
                }
                out.push_str(text);
            }
        }
    }

    let exts = crate::extensions::registry::resolve_branch_extensions(
        conn,
        bid,
        &crate::cluster::gov::LocalCapCeiling::default(),
    )?;
    for ext in exts {
        if let Some(prompt) = ext.manifest.static_system_prompt.as_deref() {
            let trimmed = prompt.trim();
            if !trimmed.is_empty() {
                out.push_str("\n\n");
                out.push_str(trimmed);
            }
        }
    }

    let hash = *blake3::hash(out.as_bytes()).as_bytes();
    Ok((out, hash))
}

fn validate_commit_payload(
    conn: &Connection,
    kind: &str,
    payload: &Value,
    model_id: Option<crate::id::ModelId>,
) -> Result<()> {
    match kind {
        "content_block" => {
            if let Some(content) = payload.get("content") {
                if let Some(mid) = model_id {
                    let (modalities, _, _, protocol) =
                        crate::catalog::available_capabilities(conn, mid)?;
                    crate::media::validate_message(conn, content, protocol, &modalities)?;
                } else if !(content.is_string() || content.is_array()) {
                    return Err(Error::bad(
                        "content_block payload.content must be string or array",
                    ));
                }
            } else if let Some(text) = payload.get("text").and_then(Value::as_str) {
                if text.trim().is_empty() || text.len() > 256 * 1024 {
                    return Err(Error::bad(
                        "content_block text must be nonempty and at most 256 KiB",
                    ));
                }
            } else {
                return Err(Error::bad(
                    "content_block requires payload.content or payload.text",
                ));
            }
        }
        "system_block" => {
            let text = payload
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("system_block requires payload.text string"))?;
            if text.trim().is_empty() || text.len() > 256 * 1024 {
                return Err(Error::bad(
                    "system_block text must be nonempty and at most 256 KiB",
                ));
            }
        }
        "event_source" => {
            let src = payload
                .get("source")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if src.is_empty() || src.len() > 128 {
                return Err(Error::bad(
                    "event_source requires nonempty payload.source (<= 128 chars)",
                ));
            }
        }
        "revert" => {
            let arr = payload
                .get("target_commit_ids")
                .and_then(Value::as_array)
                .ok_or_else(|| Error::bad("revert requires payload.target_commit_ids array"))?;
            if arr.is_empty() || arr.len() > 256 {
                return Err(Error::bad(
                    "revert target_commit_ids must have 1..=256 entries",
                ));
            }
            for item in arr {
                let s = item
                    .as_str()
                    .ok_or_else(|| Error::bad("revert target_commit_ids must be cmt_ strings"))?;
                s.parse::<CommitId>()
                    .map_err(|e| Error::bad(format!("invalid target commit id: {e}")))?;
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

fn normalize_content_block_payload(payload: &Value) -> Value {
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

pub fn upsert_commit_layout(
    tx: &mut DbTx<'_>,
    commit_id: &str,
    x: f64,
    y: f64,
    collapsed: Option<bool>,
    color: Option<&str>,
) -> Result<()> {
    let ts = tx.tick_hlc()?;
    let lseq = next_origin_seq(tx, GRAPH_MUT_SCOPE, tx.node_id)?;
    let (cur_col, cur_color): (bool, String) = tx
        .prepare_cached("SELECT collapsed, color FROM commit_layout WHERE commit_id=?1")?
        .query_row([commit_id], |r| Ok((r.get::<_, i64>(0)? != 0, r.get(1)?)))
        .optional()?
        .unwrap_or((false, String::new()));
    let next_col = collapsed.unwrap_or(cur_col);
    let next_color = color.unwrap_or(&cur_color);
    tx.prepare_cached(
        "INSERT INTO commit_layout(commit_id, x, y, collapsed, color, hlc_ts, origin_node_id, origin_seq)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(commit_id) DO UPDATE SET
            x=excluded.x, y=excluded.y, collapsed=excluded.collapsed, color=excluded.color,
            hlc_ts=excluded.hlc_ts, origin_node_id=excluded.origin_node_id, origin_seq=excluded.origin_seq",
    )?
    .execute(params![
        commit_id,
        x,
        y,
        i64::from(next_col),
        next_color,
        ts,
        tx.node_id,
        lseq
    ])?;
    tx.stage_graph();
    Ok(())
}

/// Inserts a non-message commit (`system_block`, `content_block`, `event_source`, `revert`, `checkpoint`, `custom`)
/// into the global Commit DAG, optionally advancing `advance_branch_id`'s head.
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
    if !matches!(
        kind,
        "system_block" | "content_block" | "event_source" | "revert" | "checkpoint" | "custom"
    ) {
        return Err(Error::bad(format!("invalid commit kind {kind}")));
    }
    let payload = if kind == "content_block" {
        normalize_content_block_payload(raw_payload)
    } else {
        raw_payload.clone()
    };
    let model_id = match advance_branch_id {
        Some(bid) => Some(branch(tx, bid)?.model_id),
        None => None,
    };
    validate_commit_payload(tx, kind, &payload, model_id)?;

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
    let send_flag = if matches!(kind, "custom" | "revert" | "event_source") {
        0
    } else {
        i64::from(send_to_llm)
    };

    tx.prepare_cached(
        "INSERT INTO commits(id, depth, kind, item_id, turn_id, payload, send_to_llm, payload_ts, origin_node_id, origin_seq)
         VALUES(?1, ?2, ?3, NULL, NULL, ?4, ?5, ?6, ?7, ?8)",
    )?
    .execute(params![
        cid,
        depth,
        kind,
        payload,
        send_flag,
        ts,
        tx.node_id,
        seq
    ])?;

    insert_parent_edges(tx, cid, &dedup_parents, &ts)?;

    if let Some((x, y)) = layout {
        upsert_commit_layout(tx, cid.as_str(), x, y, None, None)?;
    }

    if kind == "content_block" {
        index_content_block_attachments_value(tx.conn, cid, &payload, false)?;
    }

    // Non-conversation commits inherit their primary parent's settled state (roots start settled)
    // so appending a block/event_source/revert/checkpoint on an idle branch leaves it idle.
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

/// Inserts a new user message attached to explicit ordered `parent_ids` on an idle branch
/// (continuing with extra parents like an isolated `content_block`, or starting a forked/merged branch).
pub fn enqueue_turn_with_parents(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    content: Value,
    parent_ids: &[CommitId],
    idempotency_key: Option<String>,
    layout: Option<(f64, f64)>,
) -> Result<(ItemId, CommitId)> {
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
        "INSERT INTO commits(id, depth, kind, item_id, turn_id, payload, send_to_llm, payload_ts, origin_node_id, origin_seq)
         VALUES(?1, ?2, 'message_item', ?3, ?4, '{}', 1, '', ?5, ?6)",
    )?
    .execute(params![cid, depth, item_id, turn_id, tx.node_id, cseq])?;

    insert_parent_edges(tx, cid, &dedup_parents, &ts)?;
    if let Some((x, y)) = layout {
        upsert_commit_layout(tx, cid.as_str(), x, y, None, None)?;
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

/// Reclaims unreachable orphan commits & items from deleted branches while preserving
/// all commits reachable from active branches and standalone parentless resource blocks.
pub fn run_orphan_gc(tx: &mut DbTx<'_>) -> Result<usize> {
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
    // Preserve standalone parentless resource blocks (reusable library blocks on the canvas)
    for (&cid, raw) in &graph.commits {
        if matches!(
            raw.kind.as_str(),
            "system_block" | "content_block" | "event_source"
        ) && graph.parents_of(cid).is_empty()
        {
            reachable.insert(cid);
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
        tx.prepare_cached("DELETE FROM commit_layout WHERE commit_id=?1")?
            .execute([cid.as_str()])?;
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
// HTTP API Routes & View Serialization
// =============================================================================

pub fn routes() -> Router<App> {
    Router::new()
        .route("/graph", get(get_graph))
        .route("/graph/turns/{turn_id}", get(get_turn_detail))
        .route("/graph/layout", patch(patch_layout).put(patch_layout))
        .route("/graph/search", get(search_graph))
        .route("/graph/gc", post(post_gc))
        .route("/commits", post(create_commit))
        .route("/commits/{cid}", patch(update_commit).delete(delete_commit))
        .route("/commits/edges", put(put_edge).delete(delete_edge))
        .route("/branches/{bid}/revert", post(revert_on_branch))
        .route(
            "/branches/{bid}/replace-commit",
            post(replace_commit_on_branch),
        )
        .route("/branches/{bid}/compact", post(compact_branch))
}

#[derive(Deserialize)]
struct GraphQuery {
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
struct UpdateCommitReq {
    payload: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EdgeReq {
    parent_id: CommitId,
    child_id: CommitId,
    #[serde(default)]
    ord: Option<i64>,
    #[serde(default)]
    advance_branch_id: Option<BranchId>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LayoutEntryReq {
    commit_id: String,
    x: f64,
    y: f64,
    #[serde(default)]
    collapsed: Option<bool>,
    #[serde(default)]
    color: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LayoutPatchReq {
    layouts: Vec<LayoutEntryReq>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevertReq {
    target_commit_ids: Vec<CommitId>,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    x: Option<f64>,
    #[serde(default)]
    y: Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplaceCommitReq {
    target_commit_id: CommitId,
    payload: Value,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    x: Option<f64>,
    #[serde(default)]
    y: Option<f64>,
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
    target_commit_ids: Vec<CommitId>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    target_card_ids: Vec<String>,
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
    title: String,
    head_commit_id: Option<CommitId>,
    head_card_id: Option<String>,
    status: BranchStatus,
    model_id: crate::id::ModelId,
    #[serde(skip_serializing_if = "Option::is_none")]
    runner_node_id: Option<String>,
}

#[derive(Serialize)]
struct GlobalGraphView {
    active_branch_id: Option<BranchId>,
    branches: Vec<GraphBranchPointer>,
    active_order: Vec<String>,
    active_ancestor_card_ids: Vec<String>,
    reverted_card_ids: Vec<String>,
    covered_card_ids: Vec<String>,
    cards: Vec<GraphCardView>,
    edges: Vec<GraphEdgeView>,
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
            Some("image" | "audio" | "video") => media += 1,
            _ => {}
        }
    }
    let joined = texts.join("\n");
    (preview_chars(&joined, max_chars), media)
}

fn layout_view(stored: Option<&(f64, f64, bool, String)>) -> CardLayoutView {
    match stored {
        Some((x, y, collapsed, color)) => CardLayoutView {
            x: *x,
            y: *y,
            collapsed: *collapsed,
            color: color.clone(),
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
    let view = app
        .db
        .call(move |s| build_global_graph_view(s, q.branch_id))
        .await?;
    Ok(Json(view))
}

fn build_global_graph_view(
    store: &store::Store,
    requested_branch_id: Option<BranchId>,
) -> Result<GlobalGraphView> {
    let conn = &store.conn;
    let graph = LoadedGraph::load(conn)?;
    let branches_list: Vec<store::Branch> = store::list_branches(conn)?
        .into_iter()
        .map(|b| store.branch_view(b))
        .collect();
    let active_branch = requested_branch_id
        .and_then(|id| branches_list.iter().find(|b| b.id == id))
        .or_else(|| branches_list.first());
    let active_branch_id = active_branch.map(|b| b.id);

    // Compute set of all commits reachable from any non-deleted branch (or having children)
    let mut attached_commits: HashSet<CommitId> = HashSet::new();
    {
        let mut q: VecDeque<CommitId> = branches_list
            .iter()
            .filter_map(|b| b.head_commit_id)
            .collect();
        while let Some(cur) = q.pop_front() {
            if !attached_commits.insert(cur) {
                continue;
            }
            for p in graph.parents_of(cur) {
                if !attached_commits.contains(&p) {
                    q.push_back(p);
                }
            }
        }
        for ps in graph.edges.values() {
            for &(_, p) in ps {
                attached_commits.insert(p);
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

    let mut layouts: HashMap<String, (f64, f64, bool, String)> = HashMap::new();
    {
        let mut stmt =
            conn.prepare_cached("SELECT commit_id, x, y, collapsed, color FROM commit_layout")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            layouts.insert(
                r.get(0)?,
                (r.get(1)?, r.get(2)?, r.get::<_, i64>(3)? != 0, r.get(4)?),
            );
        }
    }

    let mut commit_to_card: HashMap<CommitId, String> = HashMap::new();
    let mut turn_groups: HashMap<String, Vec<CommitId>> = HashMap::new();
    let mut standalone_commits: Vec<CommitId> = Vec::new();

    for (&cid, raw) in &graph.commits {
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
            "system_block" | "content_block" | "event_source" | "revert" | "checkpoint" => {
                let card_id = cid.to_string();
                commit_to_card.insert(cid, card_id);
                standalone_commits.push(cid);
            }
            "custom" => {
                let val: Value = serde_json::from_str(&raw.payload).unwrap_or(Value::Null);
                if val.get("canvas_visible").and_then(Value::as_bool) == Some(true) {
                    let card_id = cid.to_string();
                    commit_to_card.insert(cid, card_id);
                    standalone_commits.push(cid);
                }
            }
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

    // Track running/paused branch statuses per head commit
    let mut head_status: HashMap<CommitId, BranchStatus> = HashMap::new();
    for br in &branches_list {
        if let Some(h) = br.head_commit_id {
            let entry = head_status.entry(h).or_insert_with(|| br.status.clone());
            if matches!(br.status, BranchStatus::Running | BranchStatus::Pausing) {
                *entry = br.status.clone();
            }
        }
    }

    let mut cards: Vec<GraphCardView> =
        Vec::with_capacity(turn_groups.len() + standalone_commits.len());

    // Build Turn Cards
    let mut turn_entries: Vec<(String, Vec<CommitId>)> = turn_groups.into_iter().collect();
    turn_entries.sort_by(|a, b| a.0.cmp(&b.0));
    for (tid, mut cids) in turn_entries {
        cids.sort_by_key(|cid| (graph.commits[cid].depth, *cid));
        let root_commit_id = cids[0];
        let head_commit_id = *cids.last().unwrap();
        let depth = graph.commits[&head_commit_id].depth;
        let attached = cids.iter().any(|c| attached_commits.contains(c));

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
                        // Option A: mid-run external event absorbed into the active Turn as an inline steer!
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
        let layout = layout_view(
            layouts
                .get(&tid)
                .or_else(|| layouts.get(root_commit_id.as_str()))
                .or_else(|| layouts.get(head_commit_id.as_str())),
        );
        let title = user_preview.as_deref().map(|s| preview_chars(s, 28));
        cards.push(GraphCardView {
            card_id: tid,
            kind: "turn".into(),
            root_commit_id,
            head_commit_id,
            commit_ids: cids,
            depth,
            created_at: root_commit_id.timestamp_ms(),
            attached,
            title,
            user_preview,
            assistant_preview,
            text_preview: None,
            source: event_source,
            target_commit_ids: Vec::new(),
            target_card_ids: Vec::new(),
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

    // Build Standalone Commit Cards (system_block, content_block, event_source, revert, checkpoint, custom)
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
        let source = if raw.kind == "event_source" {
            payload
                .get("source")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        } else {
            None
        };
        let target_commit_ids = if raw.kind == "revert" {
            parse_revert_targets(&raw.payload)
        } else {
            Vec::new()
        };
        let mut target_card_ids = Vec::new();
        let mut seen_tcards = HashSet::new();
        for tid in &target_commit_ids {
            if let Some(tc) = commit_to_card.get(tid)
                && seen_tcards.insert(tc.clone())
            {
                target_card_ids.push(tc.clone());
            }
        }
        let (text_preview, char_len, media_cnt) = match raw.kind.as_str() {
            "system_block" => {
                let t = payload.get("text").and_then(Value::as_str).unwrap_or("");
                (Some(preview_chars(t, 280)), Some(t.chars().count()), 0)
            }
            "content_block" => {
                if let Some(content) = payload.get("content") {
                    let (p, m) = extract_preview_from_content(content, 280);
                    let len = payload
                        .get("text")
                        .and_then(Value::as_str)
                        .map(|s| s.chars().count())
                        .unwrap_or_else(|| p.chars().count());
                    (Some(p), Some(len), m)
                } else {
                    let t = payload.get("text").and_then(Value::as_str).unwrap_or("");
                    (Some(preview_chars(t, 280)), Some(t.chars().count()), 0)
                }
            }
            "event_source" => {
                let desc = payload
                    .get("description")
                    .or_else(|| payload.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                (
                    Some(preview_chars(desc, 220)),
                    Some(desc.chars().count()),
                    0,
                )
            }
            "revert" => {
                let reason = payload.get("reason").and_then(Value::as_str).unwrap_or("");
                (Some(preview_chars(reason, 220)), None, 0)
            }
            "checkpoint" => {
                let s = payload.get("summary").and_then(Value::as_str).unwrap_or("");
                (Some(preview_chars(s, 300)), Some(s.chars().count()), 0)
            }
            _ => {
                let s = payload
                    .get("summary")
                    .or_else(|| payload.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                (Some(preview_chars(s, 220)), Some(s.chars().count()), 0)
            }
        };
        let card_id = cid.to_string();
        let layout = layout_view(layouts.get(&card_id));
        let att_count = att_counts
            .get(&card_id)
            .copied()
            .unwrap_or(0)
            .max(media_cnt);
        cards.push(GraphCardView {
            card_id,
            kind: raw.kind.clone(),
            root_commit_id: cid,
            head_commit_id: cid,
            commit_ids: vec![cid],
            depth: raw.depth,
            created_at: cid.timestamp_ms(),
            attached: attached_commits.contains(&cid),
            title,
            user_preview: None,
            assistant_preview: None,
            text_preview,
            source,
            target_commit_ids,
            target_card_ids,
            steers: Vec::new(),
            is_external_event: false,
            char_len,
            step_count: 0,
            tool_call_count: 0,
            attachment_count: att_count,
            model_id: None,
            total_cost_nano_usd: 0,
            status: "settled".into(),
            payload: Some(payload),
            layout,
        });
    }

    // Deduplicated card-to-card edges preserving ord
    let mut edges: Vec<GraphEdgeView> = Vec::new();
    let mut seen_edges: HashSet<(String, String)> = HashSet::new();
    let mut edge_children: Vec<CommitId> = graph.edges.keys().copied().collect();
    edge_children.sort();
    for child_cid in edge_children {
        let Some(to_card) = commit_to_card.get(&child_cid) else {
            continue;
        };
        for &(ord, parent_cid) in graph.edges.get(&child_cid).into_iter().flatten() {
            let Some(from_card) = commit_to_card.get(&parent_cid) else {
                continue;
            };
            if from_card == to_card {
                continue;
            }
            if !seen_edges.insert((from_card.clone(), to_card.clone())) {
                continue;
            }
            let pkind = graph
                .commits
                .get(&parent_cid)
                .map(|c| c.kind.as_str())
                .unwrap_or("message_item");
            let edge_kind = match pkind {
                "system_block" => "system",
                "content_block" => "content",
                "event_source" => "event_source",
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

    // Synthetic dotted reference arcs from `revert` cards back to each reverted target card
    let mut seen_rev_arcs: HashSet<(String, String)> = HashSet::new();
    for card in &cards {
        if card.kind != "revert" {
            continue;
        }
        for (&target_cid, target_card_id) in card
            .target_commit_ids
            .iter()
            .zip(card.target_card_ids.iter())
        {
            if target_card_id == &card.card_id {
                continue;
            }
            if seen_rev_arcs.insert((card.card_id.clone(), target_card_id.clone())) {
                edges.push(GraphEdgeView {
                    from_card_id: card.card_id.clone(),
                    to_card_id: target_card_id.clone(),
                    parent_commit_id: card.head_commit_id,
                    child_commit_id: target_cid,
                    ord: 0,
                    edge_kind: "revert_ref".into(),
                });
            }
        }
    }

    // Active branch projection overlays (active order, ancestors, reverted, covered)
    let mut active_order = Vec::new();
    let mut active_ancestor_card_ids = Vec::new();
    let mut reverted_card_ids = Vec::new();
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
        let mut seen_rev = HashSet::new();
        for cid in &proj.reverted_commits {
            if let Some(card_id) = commit_to_card.get(cid)
                && seen_rev.insert(card_id.clone())
            {
                reverted_card_ids.push(card_id.clone());
            }
        }
        let mut seen_cov = HashSet::new();
        for cid in &proj.covered_commits {
            if let Some(raw) = graph.commits.get(cid)
                && !matches!(
                    raw.kind.as_str(),
                    "system_block" | "event_source" | "revert"
                )
                && let Some(card_id) = commit_to_card.get(cid)
                && seen_cov.insert(card_id.clone())
            {
                covered_card_ids.push(card_id.clone());
            }
        }
    }

    let branch_ptrs = branches_list
        .into_iter()
        .map(|b| {
            let head_card_id = b
                .head_commit_id
                .and_then(|cid| commit_to_card.get(&cid).cloned());
            GraphBranchPointer {
                id: b.id,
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
        active_branch_id,
        branches: branch_ptrs,
        active_order,
        active_ancestor_card_ids,
        reverted_card_ids,
        covered_card_ids,
        cards,
        edges,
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
            for br in &branches {
                let hay = format!("{} {}", br.title, br.id).to_lowercase();
                if needle.is_empty() || hay.contains(&needle) {
                    results.push(json!({
                        "type": "branch",
                        "id": br.id,
                        "commit_id": br.head_commit_id,
                        "label": if br.title.is_empty() { br.id.to_string() } else { br.title.clone() },
                        "sub": format!("{:?}", br.status),
                    }));
                }
            }
            let mut stmt = s.conn.prepare_cached(
                "SELECT c.id, c.kind, c.turn_id, c.payload, i.kind, i.payload
                 FROM commits c
                 LEFT JOIN items i ON i.id = c.item_id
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
                            .or_else(|| v.get("reason"))
                            .and_then(Value::as_str)
                            .map(|s| preview_chars(s, 60))
                            .unwrap_or_default()
                    } else {
                        String::new()
                    };
                    results.push(json!({
                        "type": "commit",
                        "id": cid,
                        "card_id": card_id,
                        "commit_id": cid,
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
    let removed = app.db.write(run_orphan_gc, |_, n| Ok(n)).await?;
    app.streams
        .publish_global("graph.changed", json!({ "gc_removed": removed }));
    Ok(Json(json!({ "removed_commits": removed })))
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

async fn update_commit(
    State(app): State<App>,
    Path(cid): Path<CommitId>,
    Json(req): Json<UpdateCommitReq>,
) -> Result<Json<CommitResp>> {
    let resp = app
        .db
        .write(
            move |tx| {
                let row: Option<(String, bool)> = tx
                    .prepare_cached("SELECT kind, send_to_llm FROM commits WHERE id=?1")?
                    .query_row([cid], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? != 0)))
                    .optional()?;
                let Some((kind, send_to_llm)) = row else {
                    return Err(Error::not_found("commit not found"));
                };
                if !matches!(
                    kind.as_str(),
                    "system_block" | "content_block" | "event_source" | "custom"
                ) {
                    return Err(Error::conflict(
                        "only detached block commits can be edited in place",
                    ));
                }
                if is_commit_attached(tx.conn, cid)? {
                    return Err(Error::conflict(
                        "commit is already attached to a branch; use POST /branches/{bid}/replace-commit to append revert + new version",
                    ));
                }
                let payload = if kind == "content_block" {
                    normalize_content_block_payload(&req.payload)
                } else {
                    req.payload.clone()
                };
                validate_commit_payload(tx, &kind, &payload, None)?;
                let ts = tx.tick_hlc()?;
                let mseq = next_origin_seq(tx, GRAPH_MUT_SCOPE, tx.node_id)?;
                tx.prepare_cached(
                    "UPDATE commits SET payload=?2, payload_ts=?3, mut_node_id=?4, mut_seq=?5 WHERE id=?1",
                )?
                .execute(params![cid, &payload, ts, tx.node_id, mseq])?;
                if kind == "content_block" {
                    index_content_block_attachments_value(tx.conn, cid, &payload, true)?;
                }
                tx.stage_graph();
                Ok(CommitResp {
                    id: cid,
                    kind,
                    payload,
                    send_to_llm,
                })
            },
            |s, resp| {
                s.streams
                    .publish_global("graph.changed", json!({ "commit_id": resp.id }));
                Ok(resp)
            },
        )
        .await?;
    Ok(Json(resp))
}

async fn delete_commit(State(app): State<App>, Path(cid): Path<CommitId>) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                let exists: bool = tx
                    .prepare_cached("SELECT EXISTS(SELECT 1 FROM commits WHERE id=?1)")?
                    .query_row([cid], |r| r.get(0))?;
                if !exists {
                    return Err(Error::not_found("commit not found"));
                }
                if is_commit_attached(tx.conn, cid)? {
                    return Err(Error::conflict(
                        "commit is attached to a branch; append a revert commit on that branch instead",
                    ));
                }
                tx.prepare_cached("DELETE FROM commit_edges WHERE child_id=?1 OR parent_id=?1")?
                    .execute([cid])?;
                tx.prepare_cached("DELETE FROM commit_layout WHERE commit_id=?1")?
                    .execute([cid.as_str()])?;
                tx.prepare_cached("DELETE FROM item_attachments WHERE item_id=?1")?
                    .execute([cid.as_str()])?;
                tx.prepare_cached("DELETE FROM commits WHERE id=?1")?
                    .execute([cid])?;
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

async fn put_edge(State(app): State<App>, Json(req): Json<EdgeReq>) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                let child_kind: Option<String> = tx
                    .prepare_cached("SELECT kind FROM commits WHERE id=?1")?
                    .query_row([req.child_id], |r| r.get(0))
                    .optional()?;
                let Some(child_kind) = child_kind else {
                    return Err(Error::not_found("child commit not found"));
                };
                let parent_exists: bool = tx
                    .prepare_cached("SELECT EXISTS(SELECT 1 FROM commits WHERE id=?1)")?
                    .query_row([req.parent_id], |r| r.get(0))?;
                if !parent_exists {
                    return Err(Error::not_found("parent commit not found"));
                }
                // Protect immutability: only detached resource blocks may receive a new incoming edge inline
                if !matches!(
                    child_kind.as_str(),
                    "system_block" | "content_block" | "event_source"
                ) || is_commit_attached(tx.conn, req.child_id)?
                {
                    return Err(Error::conflict(
                        "immutable history commits cannot gain new parents; wire into a new turn instead",
                    ));
                }
                if would_create_cycle(tx, req.child_id, req.parent_id)? {
                    return Err(Error::conflict("adding this edge would create a cycle"));
                }
                let ord = match req.ord {
                    Some(o) if o >= 0 => o,
                    _ => {
                        let max_ord: i64 = tx
                            .prepare_cached(
                                "SELECT coalesce(max(ord), -1) FROM commit_edges WHERE child_id=?1 AND deleted=0",
                            )?
                            .query_row([req.child_id], |r| r.get(0))?;
                        max_ord + 1
                    }
                };
                let ts = tx.tick_hlc()?;
                let eseq = next_origin_seq(tx, GRAPH_MUT_SCOPE, tx.node_id)?;
                tx.prepare_cached(
                    "INSERT INTO commit_edges(child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, 0, ?4, ?5, ?6)
                     ON CONFLICT(child_id, parent_id) DO UPDATE SET
                        ord=excluded.ord, deleted=0, hlc_ts=excluded.hlc_ts,
                        origin_node_id=excluded.origin_node_id, origin_seq=excluded.origin_seq",
                )?
                .execute(params![req.child_id, req.parent_id, ord, ts, tx.node_id, eseq])?;

                // Advance any branch whose head was parent_id (or explicitly requested advance_branch_id)
                let to_advance: Vec<BranchId> = if let Some(bid) = req.advance_branch_id {
                    vec![bid]
                } else {
                    tx.prepare_cached(
                        "SELECT id FROM branches WHERE deleted=0 AND head_commit_id=?1",
                    )?
                    .query_map([req.parent_id], |r| r.get(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                };
                for bid in to_advance {
                    advance_branch_head(tx, bid, req.child_id, Some(crate::utc::now_ms()))?;
                }
                tx.stage_graph();
                Ok(())
            },
            |s, ()| {
                s.streams.publish_global("graph.changed", json!({}));
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_edge(State(app): State<App>, Json(req): Json<EdgeReq>) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                let child_kind: Option<String> = tx
                    .prepare_cached("SELECT kind FROM commits WHERE id=?1")?
                    .query_row([req.child_id], |r| r.get(0))
                    .optional()?;
                let Some(child_kind) = child_kind else {
                    return Err(Error::not_found("child commit not found"));
                };
                if !matches!(
                    child_kind.as_str(),
                    "system_block" | "content_block" | "event_source"
                ) || is_commit_attached(tx.conn, req.child_id)?
                {
                    return Err(Error::conflict(
                        "immutable history edges cannot be disconnected; append a revert commit instead",
                    ));
                }
                let ts = tx.tick_hlc()?;
                let eseq = next_origin_seq(tx, GRAPH_MUT_SCOPE, tx.node_id)?;
                tx.prepare_cached(
                    "UPDATE commit_edges SET deleted=1, hlc_ts=?3, origin_node_id=?4, origin_seq=?5
                     WHERE child_id=?1 AND parent_id=?2",
                )?
                .execute(params![req.child_id, req.parent_id, ts, tx.node_id, eseq])?;
                tx.stage_graph();
                Ok(())
            },
            |s, ()| {
                s.streams.publish_global("graph.changed", json!({}));
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn patch_layout(
    State(app): State<App>,
    Json(req): Json<LayoutPatchReq>,
) -> Result<StatusCode> {
    if req.layouts.len() > 2048 {
        return Err(Error::bad("at most 2048 layout entries per batch"));
    }
    app.db
        .write(
            move |tx| {
                for entry in &req.layouts {
                    if !entry.x.is_finite() || !entry.y.is_finite() {
                        return Err(Error::bad("layout x/y must be finite numbers"));
                    }
                    upsert_commit_layout(
                        tx,
                        &entry.commit_id,
                        entry.x,
                        entry.y,
                        entry.collapsed,
                        entry.color.as_deref(),
                    )?;
                }
                Ok(())
            },
            |_, ()| Ok(()),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn revert_on_branch(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Json(req): Json<RevertReq>,
) -> Result<(StatusCode, Json<CommitResp>)> {
    if let WriterTarget::Remote(peer) = app.exec.resolve_branch_writer(bid, true).await? {
        return Err(Error::conflict(format!(
            "branch is currently running on remote node {peer}"
        )));
    }
    let layout = req.x.zip(req.y);
    let resp = app
        .db
        .write(
            move |tx| {
                let cur = branch(tx, bid)?;
                if matches!(cur.status, BranchStatus::Running | BranchStatus::Pausing) {
                    return Err(Error::conflict(
                        "pause the branch before reverting a commit",
                    ));
                }
                let Some(head) = cur.head_commit_id else {
                    return Err(Error::bad("branch has no commits to revert"));
                };
                let title = req.title.unwrap_or_else(|| {
                    if req.target_commit_ids.len() == 1 {
                        format!("撤销 {}", req.target_commit_ids[0])
                    } else {
                        format!("撤销 {} 个节点", req.target_commit_ids.len())
                    }
                });
                let payload = json!({
                    "title": title,
                    "target_commit_ids": req.target_commit_ids,
                    "reason": req.reason,
                });
                let cid = insert_commit(tx, "revert", &[head], &payload, false, Some(bid), layout)?;
                Ok(CommitResp {
                    id: cid,
                    kind: "revert".into(),
                    payload,
                    send_to_llm: false,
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

async fn replace_commit_on_branch(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Json(req): Json<ReplaceCommitReq>,
) -> Result<(StatusCode, Json<Value>)> {
    if let WriterTarget::Remote(peer) = app.exec.resolve_branch_writer(bid, true).await? {
        return Err(Error::conflict(format!(
            "branch is currently running on remote node {peer}"
        )));
    }
    let resp = app
        .db
        .write(
            move |tx| {
                let cur = branch(tx, bid)?;
                if matches!(cur.status, BranchStatus::Running | BranchStatus::Pausing) {
                    return Err(Error::conflict("pause the branch before replacing a commit"));
                }
                let Some(head) = cur.head_commit_id else {
                    return Err(Error::bad("branch has no head commit"));
                };
                let old_kind: Option<String> = tx
                    .prepare_cached("SELECT kind FROM commits WHERE id=?1")?
                    .query_row([req.target_commit_id], |r| r.get(0))
                    .optional()?;
                let Some(old_kind) = old_kind else {
                    return Err(Error::not_found("target commit not found"));
                };
                if !matches!(
                    old_kind.as_str(),
                    "system_block" | "content_block" | "event_source"
                ) {
                    return Err(Error::bad(
                        "replace-commit only supports system_block, content_block, and event_source",
                    ));
                }
                let rev_payload = json!({
                    "title": format!("撤销旧版 {}", req.target_commit_id),
                    "target_commit_ids": [req.target_commit_id],
                    "reason": req.reason.unwrap_or_else(|| "替换为新版本".into()),
                });
                let rev_layout = req.x.zip(req.y);
                let rev_id = insert_commit(
                    tx,
                    "revert",
                    &[head],
                    &rev_payload,
                    false,
                    Some(bid),
                    rev_layout,
                )?;
                let new_layout = rev_layout.map(|(x, y)| (x, y + 175.0));
                let new_id = insert_commit(
                    tx,
                    &old_kind,
                    &[rev_id],
                    &req.payload,
                    old_kind != "event_source",
                    Some(bid),
                    new_layout,
                )?;
                Ok(json!({
                    "revert_commit_id": rev_id,
                    "new_commit_id": new_id,
                    "kind": old_kind,
                }))
            },
            move |s, resp| {
                s.bump_view_rev(bid);
                s.streams.publish_branch(bid, "branch.reset", json!({}));
                s.streams
                    .publish_global("graph.changed", json!({ "branch_id": bid }));
                Ok(resp)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(resp)))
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
                // Find distinct turn_ids in active entries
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
                    "已折叠较早的 {} 个回合（保留最近 {} 个回合、全部系统提示词块与活跃事件源）。",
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

/// Returns all non-deleted branches that currently subscribe to `source` via an unreverted `event_source` commit.
pub fn branches_subscribed_to_source(conn: &Connection, source: &str) -> Result<Vec<BranchId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT DISTINCT s.branch_id
         FROM branch_event_sources s
         JOIN branches b ON b.id = s.branch_id
         WHERE s.source = ?1 AND b.deleted = 0
         ORDER BY s.branch_id ASC",
    )?;
    let rows = stmt
        .query_map([source], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}
