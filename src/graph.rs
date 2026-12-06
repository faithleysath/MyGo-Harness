use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, patch, post, put},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};

use crate::{
    App, Error, Result,
    cluster::{
        exec::WriterTarget,
        ledger::{
            ActiveContextChange, collect_attachment_ids_from_value, next_catalog_rev,
            next_origin_seq, on_item_inserted, rebuild_session_leaves, session_mut_scope,
            session_scope, touch_hot_session, touch_session_body,
        },
    },
    id::{ContextNodeId, ItemId, SessionId},
    store::{self, DbTx, SessionStatus, session},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActiveEntry {
    MessageItem {
        node_id: ContextNodeId,
        item_id: ItemId,
    },
    ContentBlock {
        node_id: ContextNodeId,
    },
    Checkpoint {
        node_id: ContextNodeId,
    },
}

impl ActiveEntry {
    pub fn node_id(&self) -> ContextNodeId {
        match *self {
            Self::MessageItem { node_id, .. }
            | Self::ContentBlock { node_id }
            | Self::Checkpoint { node_id } => node_id,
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
    pub system_blocks: Vec<ContextNodeId>,
    pub custom_nodes: Vec<ContextNodeId>,
    #[allow(dead_code)]
    pub active_checkpoint: Option<ContextNodeId>,
    pub covered_nodes: HashSet<ContextNodeId>,
}

#[derive(Clone)]
struct RawGraphNode {
    parent_id: Option<ContextNodeId>,
    kind: String,
    item_id: Option<ItemId>,
    payload: String,
    send_to_llm: bool,
}

struct LoadedGraph {
    nodes: HashMap<ContextNodeId, RawGraphNode>,
    edges: HashMap<ContextNodeId, Vec<(i64, ContextNodeId)>>,
    pruned: HashSet<ContextNodeId>,
}

impl LoadedGraph {
    fn load(conn: &Connection, sid: SessionId) -> Result<Self> {
        let mut nodes = HashMap::new();
        {
            let mut stmt = conn.prepare_cached(
                "SELECT id, parent_id, kind, item_id, payload, send_to_llm
                 FROM context_nodes WHERE session_id=?1",
            )?;
            let mut rows = stmt.query([sid])?;
            while let Some(r) = rows.next()? {
                let id: ContextNodeId = r.get(0)?;
                nodes.insert(
                    id,
                    RawGraphNode {
                        parent_id: r.get(1)?,
                        kind: r.get(2)?,
                        item_id: r.get(3)?,
                        payload: r.get(4)?,
                        send_to_llm: r.get::<_, i64>(5)? != 0,
                    },
                );
            }
        }
        let mut edges: HashMap<ContextNodeId, Vec<(i64, ContextNodeId)>> = HashMap::new();
        {
            let mut stmt = conn.prepare_cached(
                "SELECT child_id, ord, parent_id
                 FROM context_edges
                 WHERE session_id=?1 AND deleted=0
                 ORDER BY child_id, ord ASC, parent_id ASC",
            )?;
            let mut rows = stmt.query([sid])?;
            while let Some(r) = rows.next()? {
                let child: ContextNodeId = r.get(0)?;
                let ord: i64 = r.get(1)?;
                let parent: ContextNodeId = r.get(2)?;
                edges.entry(child).or_default().push((ord, parent));
            }
        }
        let mut pruned = HashSet::new();
        {
            let mut stmt = conn.prepare_cached(
                "SELECT context_node_id FROM pruned_context_nodes WHERE session_id=?1",
            )?;
            let mut rows = stmt.query([sid])?;
            while let Some(r) = rows.next()? {
                pruned.insert(r.get(0)?);
            }
        }
        Ok(Self {
            nodes,
            edges,
            pruned,
        })
    }

    fn parents_of(&self, id: ContextNodeId) -> Vec<ContextNodeId> {
        if let Some(list) = self.edges.get(&id)
            && !list.is_empty()
        {
            return list.iter().map(|(_, p)| *p).collect();
        }
        if let Some(node) = self.nodes.get(&id)
            && let Some(p) = node.parent_id
        {
            return vec![p];
        }
        Vec::new()
    }
}

/// Deterministically projects the multi-parent DAG rooted at `head_id` into:
/// - `system_blocks`: ordered static system prompt blocks (never masked by checkpoints)
/// - `entries`: primary-parent-first (ord=0) post-order DFS with common-ancestor deduplication
///   and active checkpoint masking
/// - `custom_nodes`: branch-scoped custom entries in causal order (never sent to LLM)
///
/// Returns `Ok(None)` if any reachable node is missing, pruned, cyclic, or references a missing item.
pub fn project_branch(
    conn: &Connection,
    sid: SessionId,
    head_id: ContextNodeId,
) -> Result<Option<BranchProjection>> {
    let graph = LoadedGraph::load(conn, sid)?;
    if !graph.nodes.contains_key(&head_id) || graph.pruned.contains(&head_id) {
        return Ok(None);
    }

    // Pass 1: validate reachability, acyclicity, and item presence; collect topological order
    // (primary-parent-first DFS post-order) so we can identify the latest active checkpoint.
    let mut state: HashMap<ContextNodeId, u8> = HashMap::new(); // 1 = visiting, 2 = done
    let mut topo: Vec<ContextNodeId> = Vec::new();
    let mut item_exists = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM items WHERE id=?1 AND session_id=?2)",
    )?;

    fn dfs_validate(
        u: ContextNodeId,
        sid: SessionId,
        graph: &LoadedGraph,
        state: &mut HashMap<ContextNodeId, u8>,
        topo: &mut Vec<ContextNodeId>,
        item_exists: &mut rusqlite::CachedStatement<'_>,
    ) -> Result<bool> {
        match state.get(&u).copied() {
            Some(2) => return Ok(true),
            Some(1) => return Ok(false), // cycle
            _ => {}
        }
        if graph.pruned.contains(&u) {
            return Ok(false);
        }
        let Some(node) = graph.nodes.get(&u) else {
            return Ok(false);
        };
        if node.kind == "message_item" {
            let Some(iid) = node.item_id else {
                return Ok(false);
            };
            let ok: bool = item_exists.query_row(params![iid, sid], |r| r.get(0))?;
            if !ok {
                return Ok(false);
            }
        }
        state.insert(u, 1);
        for p in graph.parents_of(u) {
            if !dfs_validate(p, sid, graph, state, topo, item_exists)? {
                return Ok(false);
            }
        }
        state.insert(u, 2);
        topo.push(u);
        Ok(true)
    }

    if !dfs_validate(head_id, sid, &graph, &mut state, &mut topo, &mut item_exists)? {
        return Ok(None);
    }
    drop(item_exists);

    // Latest checkpoint along the reachable topological order (closest to active_head).
    let active_checkpoint = topo
        .iter()
        .rev()
        .copied()
        .find(|id| graph.nodes[id].kind == "checkpoint");

    // Determine masked ancestors covered by `active_checkpoint`.
    // Static `system_block` nodes are never masked by historical compaction checkpoints.
    let mut covered_nodes = HashSet::new();
    let mut insert_checkpoint_before: Option<ContextNodeId> = None;
    if let Some(cp_id) = active_checkpoint {
        let cp_payload: Value = serde_json::from_str(&graph.nodes[&cp_id].payload)
            .unwrap_or_else(|_| json!({}));
        let kept_from = cp_payload
            .get("kept_from_node_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<ContextNodeId>().ok())
            .filter(|k| state.contains_key(k));

        let mask_anchor = match kept_from {
            Some(k) => {
                insert_checkpoint_before = Some(k);
                k
            }
            None => cp_id,
        };
        let mut queue: VecDeque<ContextNodeId> = graph.parents_of(mask_anchor).into();
        while let Some(cur) = queue.pop_front() {
            if covered_nodes.insert(cur) {
                for p in graph.parents_of(cur) {
                    if !covered_nodes.contains(&p) {
                        queue.push_back(p);
                    }
                }
            }
        }
    }

    // Pass 2: build materialized projection in primary-parent-first post-order.
    let mut entries = Vec::with_capacity(topo.len());
    let mut system_blocks = Vec::new();
    let mut custom_nodes = Vec::new();
    let mut checkpoint_emitted = false;

    for nid in topo {
        let node = &graph.nodes[&nid];
        if node.kind == "system_block" {
            if node.send_to_llm {
                system_blocks.push(nid);
            }
            continue;
        }
        if node.kind == "custom" {
            custom_nodes.push(nid);
            continue;
        }
        if let Some(cp_id) = active_checkpoint
            && !checkpoint_emitted
            && insert_checkpoint_before == Some(nid)
        {
            entries.push(ActiveEntry::Checkpoint { node_id: cp_id });
            checkpoint_emitted = true;
        }
        if covered_nodes.contains(&nid) {
            continue;
        }
        match node.kind.as_str() {
            "message_item" => {
                if node.send_to_llm
                    && let Some(item_id) = node.item_id
                {
                    entries.push(ActiveEntry::MessageItem {
                        node_id: nid,
                        item_id,
                    });
                }
            }
            "content_block" => {
                if node.send_to_llm {
                    entries.push(ActiveEntry::ContentBlock { node_id: nid });
                }
            }
            "checkpoint" => {
                if active_checkpoint == Some(nid) && !checkpoint_emitted {
                    entries.push(ActiveEntry::Checkpoint { node_id: nid });
                    checkpoint_emitted = true;
                }
            }
            _ => {}
        }
    }

    if let Some(cp_id) = active_checkpoint
        && !checkpoint_emitted
    {
        entries.push(ActiveEntry::Checkpoint { node_id: cp_id });
    }

    Ok(Some(BranchProjection {
        entries,
        system_blocks,
        custom_nodes,
        active_checkpoint,
        covered_nodes,
    }))
}

pub fn materialize_projection(
    conn: &Connection,
    sid: SessionId,
    head_id: ContextNodeId,
) -> Result<ActiveContextChange> {
    let old_entries: Vec<(i64, ContextNodeId, Option<ItemId>, String)> = {
        let mut stmt = conn.prepare_cached(
            "SELECT position, node_id, item_id, kind FROM active_context
             WHERE session_id=?1 ORDER BY position ASC",
        )?;
        stmt.query_map([sid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let old_sys: Vec<ContextNodeId> = {
        let mut stmt = conn.prepare_cached(
            "SELECT node_id FROM active_system_blocks WHERE session_id=?1 ORDER BY position ASC",
        )?;
        stmt.query_map([sid], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };

    let Some(proj) = project_branch(conn, sid, head_id)? else {
        let deleted = conn
            .prepare_cached("DELETE FROM active_context WHERE session_id=?1")?
            .execute([sid])?;
        conn.prepare_cached("DELETE FROM active_system_blocks WHERE session_id=?1")?
            .execute([sid])?;
        return Ok(if deleted > 0 || !old_sys.is_empty() {
            ActiveContextChange::Cleared
        } else {
            ActiveContextChange::Incomplete
        });
    };

    let sys_changed = old_sys != proj.system_blocks;
    let mut common = 0usize;
    for (old, new) in old_entries.iter().zip(proj.entries.iter()) {
        if old.1 == new.node_id() && old.2 == new.item_id() && old.3 == new.kind_str() {
            common += 1;
        } else {
            break;
        }
    }

    if !sys_changed && common == old_entries.len() && common == proj.entries.len() {
        return Ok(ActiveContextChange::Unchanged);
    }

    if sys_changed {
        conn.prepare_cached("DELETE FROM active_system_blocks WHERE session_id=?1")?
            .execute([sid])?;
        let mut ins_sys = conn.prepare_cached(
            "INSERT INTO active_system_blocks(session_id, position, node_id) VALUES(?1, ?2, ?3)",
        )?;
        for (i, nid) in proj.system_blocks.iter().enumerate() {
            ins_sys.execute(params![sid, (i + 1) as i64, nid])?;
        }
    }

    let is_pure_append = !sys_changed && common == old_entries.len();
    if !is_pure_append {
        conn.prepare_cached("DELETE FROM active_context WHERE session_id=?1 AND position>?2")?
            .execute(params![sid, common as i64])?;
    }
    let mut ins = conn.prepare_cached(
        "INSERT INTO active_context(session_id, position, node_id, item_id, kind)
         VALUES(?1, ?2, ?3, ?4, ?5)",
    )?;
    for (i, entry) in proj.entries.iter().enumerate().skip(common) {
        ins.execute(params![
            sid,
            (i + 1) as i64,
            entry.node_id(),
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

/// Returns all reachable non-pruned ancestors of `head_id` in primary-parent-first post-order
/// (including nodes masked by previous checkpoints), used by compaction/extension inspectors.
pub fn branch_ancestor_topo(
    conn: &Connection,
    sid: SessionId,
    head_id: ContextNodeId,
) -> Result<Vec<ContextNodeId>> {
    let graph = LoadedGraph::load(conn, sid)?;
    let mut state: HashMap<ContextNodeId, u8> = HashMap::new();
    let mut topo: Vec<ContextNodeId> = Vec::new();
    fn dfs(
        u: ContextNodeId,
        graph: &LoadedGraph,
        state: &mut HashMap<ContextNodeId, u8>,
        topo: &mut Vec<ContextNodeId>,
    ) {
        if state.contains_key(&u) || graph.pruned.contains(&u) || !graph.nodes.contains_key(&u) {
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

/// Checks whether adding edge `parent_id -> child_id` creates a cycle in the session DAG.
pub fn would_create_cycle(
    conn: &Connection,
    sid: SessionId,
    child_id: ContextNodeId,
    parent_id: ContextNodeId,
) -> Result<bool> {
    if child_id == parent_id {
        return Ok(true);
    }
    let graph = LoadedGraph::load(conn, sid)?;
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

/// Validates that `node_id` is a complete branch point with no dangling unclosed `function_call`s,
/// allowing in-place branching/merging from any historical complete step or turn boundary.
pub fn is_valid_branch_point(
    conn: &Connection,
    sid: SessionId,
    node_id: ContextNodeId,
) -> Result<bool> {
    let Some(proj) = project_branch(conn, sid, node_id)? else {
        return Ok(false);
    };
    let mut stmt = conn.prepare_cached(
        "SELECT kind, json_extract(payload, '$.call_id') FROM items WHERE id=?1 AND session_id=?2",
    )?;
    let mut open_calls: HashSet<String> = HashSet::new();
    for entry in proj.entries {
        if let ActiveEntry::MessageItem { item_id, .. } = entry
            && let Some((kind, call_id)) = stmt
                .query_row(params![item_id, sid], |r| {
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

/// Computes the deterministic turn_group_id for a newly appended message node.
/// Starting a new turn (after root, settled node, or non-message node) creates a fresh turn group
/// anchored at the new node's own ID; intra-turn steps/tools/steers inherit the active turn group.
pub fn resolve_turn_group_id(
    conn: &Connection,
    sid: SessionId,
    parent_id: Option<ContextNodeId>,
    new_node_id: ContextNodeId,
) -> Result<String> {
    let Some(pid) = parent_id else {
        return Ok(new_node_id.to_string());
    };
    let settled: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE context_node_id=?1)")?
        .query_row([pid], |r| r.get(0))?;
    if settled {
        return Ok(new_node_id.to_string());
    }
    let parent_row: Option<(String, Option<String>)> = conn
        .prepare_cached(
            "SELECT kind, turn_group_id FROM context_nodes WHERE id=?1 AND session_id=?2",
        )?
        .query_row(params![pid, sid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    match parent_row {
        Some((kind, Some(tg))) if kind == "message_item" && !tg.is_empty() => Ok(tg),
        _ => Ok(new_node_id.to_string()),
    }
}

/// Builds the session's effective static system prompt:
///   host INSTRUCTIONS + materialized active_system_blocks + enabled trusted extensions' static prompts.
/// Never runs dynamic extension code; extensions may only supply static manifest strings.
pub fn effective_system_prompt(conn: &Connection, sid: SessionId) -> Result<(String, [u8; 32])> {
    let mut out = String::from(crate::model::INSTRUCTIONS);

    // 1. Static system_block nodes along active branch
    {
        let mut stmt = conn.prepare_cached(
            "SELECT n.payload FROM active_system_blocks b
             JOIN context_nodes n ON n.id=b.node_id AND n.session_id=b.session_id
             WHERE b.session_id=?1 ORDER BY b.position ASC",
        )?;
        let mut rows = stmt.query([sid])?;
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

    // 2. Static manifest system prompts of enabled trusted extensions on this session
    let exts = crate::extensions::registry::resolve_session_extensions(
        conn,
        sid,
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

/// Inserts a non-message graph node (`system_block`, `content_block`, `checkpoint`, `custom`)
/// with optional ordered parent edges and optional initial layout.
#[allow(clippy::too_many_arguments)]
pub fn insert_graph_node(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    kind: &str,
    parent_ids: &[ContextNodeId],
    payload: &Value,
    send_to_llm: bool,
    set_active_head: bool,
    layout: Option<(f64, f64)>,
) -> Result<ContextNodeId> {
    if !matches!(
        kind,
        "system_block" | "content_block" | "checkpoint" | "custom"
    ) {
        return Err(Error::bad(format!("invalid graph node kind {kind}")));
    }
    let cur_sess = session(tx, sid)?;
    if kind == "content_block" {
        let (modalities, _, _, protocol) =
            crate::catalog::available_capabilities(tx, cur_sess.model_id)?;
        let content = payload
            .get("content")
            .ok_or_else(|| Error::bad("content_block requires payload.content"))?;
        crate::media::validate_message(tx, content, protocol, &modalities)?;
    } else if kind == "system_block" {
        let text = payload
            .get("text")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::bad("system_block requires payload.text string"))?;
        if text.trim().is_empty() || text.len() > 256 * 1024 {
            return Err(Error::bad(
                "system_block text must be nonempty and at most 256 KiB",
            ));
        }
    } else if kind == "checkpoint" {
        let summary = payload
            .get("summary")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::bad("checkpoint requires payload.summary string"))?;
        if summary.trim().is_empty() {
            return Err(Error::bad("checkpoint summary must be nonempty"));
        }
    }

    let mut dedup_parents = Vec::with_capacity(parent_ids.len());
    let mut seen = HashSet::new();
    let mut max_depth = 0i64;
    for &pid in parent_ids {
        if !seen.insert(pid) {
            continue;
        }
        let d: Option<i64> = tx
            .prepare_cached("SELECT depth FROM context_nodes WHERE id=?1 AND session_id=?2")?
            .query_row(params![pid, sid], |r| r.get(0))
            .optional()?;
        let Some(d) = d else {
            return Err(Error::bad(format!("parent node {pid} not found in session")));
        };
        max_depth = max_depth.max(d);
        dedup_parents.push(pid);
    }

    let scope = session_scope(sid);
    let mut_scope = session_mut_scope(sid);
    let nid = ContextNodeId::new()?;
    let depth = max_depth + 1;
    let primary_parent = dedup_parents.first().copied();
    let ts = tx.tick_hlc()?;
    let seq = next_origin_seq(tx, &scope, tx.node_id)?;
    let send_flag = if kind == "custom" { 0 } else { i64::from(send_to_llm) };

    tx.prepare_cached(
        "INSERT INTO context_nodes(id, session_id, parent_id, depth, kind, item_id, turn_group_id, payload, send_to_llm, payload_ts, origin_node_id, origin_seq)
         VALUES(?1, ?2, ?3, ?4, ?5, NULL, NULL, ?6, ?7, ?8, ?9, ?10)",
    )?
    .execute(params![
        nid,
        sid,
        primary_parent,
        depth,
        kind,
        payload,
        send_flag,
        ts,
        tx.node_id,
        seq
    ])?;

    for (ord, pid) in dedup_parents.iter().enumerate() {
        let eseq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
        tx.prepare_cached(
            "INSERT INTO context_edges(session_id, child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
             VALUES(?1, ?2, ?3, ?4, 0, ?5, ?6, ?7)",
        )?
        .execute(params![sid, nid, pid, ord as i64, ts, tx.node_id, eseq])?;
    }

    if let Some((x, y)) = layout {
        let lseq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
        tx.prepare_cached(
            "INSERT INTO node_layout(session_id, node_id, x, y, collapsed, color, hlc_ts, origin_node_id, origin_seq)
             VALUES(?1, ?2, ?3, ?4, 0, '', ?5, ?6, ?7)
             ON CONFLICT(session_id, node_id) DO UPDATE SET x=excluded.x, y=excluded.y, hlc_ts=excluded.hlc_ts, origin_node_id=excluded.origin_node_id, origin_seq=excluded.origin_seq",
        )?
        .execute(params![sid, nid, x, y, ts, tx.node_id, lseq])?;
    }

    if kind == "content_block" {
        let mut att_refs = HashSet::new();
        collect_attachment_ids_from_value(payload, &mut att_refs);
        if !att_refs.is_empty() {
            // Track attachment references so cluster sync knows which blobs belong to this session.
            let mut stmt = tx.prepare_cached(
                "INSERT INTO item_attachments(session_id, item_id, attachment_id)
                 VALUES(?1, ?2, ?3) ON CONFLICT DO NOTHING",
            )?;
            for aid in att_refs {
                stmt.execute(params![sid, nid.as_str(), aid])?;
            }
        }
    }

    // Non-conversation checkpoints/custom/blocks attached as active head inherit their primary
    // parent's settled state (roots with no parent start settled) so inserting a checkpoint or
    // custom metadata mid-step never falsely marks an in-flight turn as settled, while idle
    // branches stay idle.
    if set_active_head {
        let should_settle = match primary_parent {
            None => true,
            Some(pid) => tx
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM turn_settled WHERE context_node_id=?1)",
                )?
                .query_row([pid], |r| r.get::<_, bool>(0))?,
        };
        if should_settle {
            let sseq = next_origin_seq(tx, &scope, tx.node_id)?;
            tx.prepare_cached(
                "INSERT INTO turn_settled(context_node_id, session_id, origin_node_id, origin_seq)
                 VALUES(?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING",
            )?
            .execute(params![nid, sid, tx.node_id, sseq])?;
        }
        let now = chrono::Utc::now().timestamp_millis();
        let rev = next_catalog_rev(tx)?;
        tx.prepare_cached(
            "UPDATE sessions SET active_head=?2, active_head_ts=?3, updated_at=max(updated_at,?4), sync_rev=?5
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![sid, nid, ts, now, rev])?;
        tx.stage_catalog();
    }

    rebuild_session_leaves(tx, sid)?;
    crate::cluster::ledger::reconcile_active_context(tx, sid)?;
    touch_session_body(tx, sid)?;
    touch_hot_session(tx, sid, chrono::Utc::now().timestamp_millis())?;
    tx.stage_session(sid);
    Ok(nid)
}

/// Inserts a user message directly attached to explicit `parent_ids` (in-place branching or
/// multi-parent merge) and updates `active_head` to the new node ready for model execution.
pub fn enqueue_message_with_parents(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    content: Value,
    parent_ids: &[ContextNodeId],
    idempotency_key: Option<String>,
) -> Result<(ItemId, ContextNodeId)> {
    let cur = session(tx, sid)?;
    if matches!(cur.status, SessionStatus::Running | SessionStatus::Pausing) {
        return Err(Error::conflict(
            "pause the session before branching or merging from explicit parents",
        ));
    }
    if parent_ids.is_empty() {
        return Err(Error::bad("parent_ids must be nonempty when provided"));
    }

    let mut dedup_parents = Vec::with_capacity(parent_ids.len());
    let mut seen = HashSet::new();
    let mut max_depth = 0i64;
    for &pid in parent_ids {
        if !seen.insert(pid) {
            continue;
        }
        if !is_valid_branch_point(tx, sid, pid)? {
            return Err(Error::conflict(format!(
                "parent node {pid} is incomplete or has unclosed tool calls"
            )));
        }
        let d: i64 = tx
            .prepare_cached("SELECT depth FROM context_nodes WHERE id=?1 AND session_id=?2")?
            .query_row(params![pid, sid], |r| r.get(0))?;
        max_depth = max_depth.max(d);
        dedup_parents.push(pid);
    }

    let (modalities, _, _, protocol) = crate::catalog::available_capabilities(tx, cur.model_id)?;
    crate::media::validate_message(tx, &content, protocol, &modalities)?;

    let scope = session_scope(sid);
    let item_id = ItemId::new()?;
    let iseq = next_origin_seq(tx, &scope, tx.node_id)?;
    let payload = json!({"role": "user", "content": content});
    tx.prepare_cached(
        "INSERT INTO items(id, session_id, kind, payload, idempotency_key, origin_node_id, origin_seq)
         VALUES(?1, ?2, 'user_message', ?3, ?4, ?5, ?6)",
    )?
    .execute(params![item_id, sid, payload, idempotency_key, tx.node_id, iseq])?;
    on_item_inserted(tx, sid, item_id, "user_message", &payload, None)?;

    let nid = ContextNodeId::new()?;
    let depth = max_depth + 1;
    let primary_parent = dedup_parents[0];
    let ts = tx.tick_hlc()?;
    let nseq = next_origin_seq(tx, &scope, tx.node_id)?;
    let turn_group_id = nid.to_string();

    tx.prepare_cached(
        "INSERT INTO context_nodes(id, session_id, parent_id, depth, kind, item_id, turn_group_id, payload, send_to_llm, payload_ts, origin_node_id, origin_seq)
         VALUES(?1, ?2, ?3, ?4, 'message_item', ?5, ?6, '{}', 1, '', ?7, ?8)",
    )?
    .execute(params![
        nid,
        sid,
        primary_parent,
        depth,
        item_id,
        turn_group_id,
        tx.node_id,
        nseq
    ])?;

    let mut_scope = session_mut_scope(sid);
    for (ord, pid) in dedup_parents.iter().enumerate() {
        let eseq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
        tx.prepare_cached(
            "INSERT INTO context_edges(session_id, child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
             VALUES(?1, ?2, ?3, ?4, 0, ?5, ?6, ?7)",
        )?
        .execute(params![sid, nid, pid, ord as i64, ts, tx.node_id, eseq])?;
    }

    // Remove item from pending/unattached now that it is placed in the graph.
    tx.prepare_cached("DELETE FROM unattached_items WHERE session_id=?1 AND item_id=?2")?
        .execute(params![sid, item_id])?;
    tx.prepare_cached("DELETE FROM pending_inputs WHERE session_id=?1 AND item_id=?2")?
        .execute(params![sid, item_id])?;

    let now = chrono::Utc::now().timestamp_millis();
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(
        "UPDATE sessions SET active_head=?2, active_head_ts=?3, updated_at=max(updated_at,?4), sync_rev=?5
         WHERE id=?1 AND deleted=0",
    )?
    .execute(params![sid, nid, ts, now, rev])?;

    rebuild_session_leaves(tx, sid)?;
    crate::cluster::ledger::reconcile_active_context(tx, sid)?;
    let end = store::max_context_position(tx, sid)?;
    crate::media::check_call_input(tx, sid, cur.model_id, protocol, &modalities, end, Some(nid))?;

    touch_session_body(tx, sid)?;
    touch_hot_session(tx, sid, now)?;
    tx.stage_session(sid);
    tx.stage_catalog();
    Ok((item_id, nid))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateNodeReq {
    kind: String,
    #[serde(default)]
    parent_ids: Vec<ContextNodeId>,
    payload: Value,
    #[serde(default = "default_true")]
    send_to_llm: bool,
    #[serde(default)]
    set_active_head: bool,
    #[serde(default)]
    x: Option<f64>,
    #[serde(default)]
    y: Option<f64>,
}

fn default_true() -> bool {
    true
}

#[derive(Serialize)]
struct NodeResp {
    id: ContextNodeId,
    session_id: SessionId,
    kind: String,
    payload: Value,
    send_to_llm: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateNodeReq {
    payload: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EdgeReq {
    parent_id: ContextNodeId,
    child_id: ContextNodeId,
    #[serde(default)]
    ord: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LayoutEntryReq {
    node_id: String,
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
    nodes: Vec<LayoutEntryReq>,
}

pub fn routes() -> Router<App> {
    Router::new()
        .route("/sessions/{sid}/graph", get(get_graph))
        .route(
            "/sessions/{sid}/graph/turns/{turn_group_id}",
            get(get_turn_detail),
        )
        .route("/sessions/{sid}/graph/nodes", post(create_node))
        .route(
            "/sessions/{sid}/graph/nodes/{nid}",
            patch(update_node).delete(delete_node),
        )
        .route(
            "/sessions/{sid}/graph/edges",
            put(put_edge).delete(delete_edge),
        )
        .route("/sessions/{sid}/graph/layout", patch(patch_layout))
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
struct GraphCardView {
    card_id: String,
    kind: String,
    root_node_id: ContextNodeId,
    head_node_id: ContextNodeId,
    depth: i64,
    created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_preview: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    assistant_preview: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    text_preview: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    char_len: Option<usize>,
    step_count: usize,
    tool_call_count: usize,
    steer_count: usize,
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
    parent_node_id: ContextNodeId,
    child_node_id: ContextNodeId,
    ord: i64,
    edge_kind: String,
}

#[derive(Serialize)]
struct GraphTriggerView {
    id: String,
    kind: String,
    source: String,
    label: String,
    event_count: usize,
    target_card_ids: Vec<String>,
    active: bool,
}

#[derive(Serialize)]
struct SessionGraphView {
    session_id: SessionId,
    active_head: Option<ContextNodeId>,
    active_card_id: Option<String>,
    active_order: Vec<String>,
    covered_card_ids: Vec<String>,
    cards: Vec<GraphCardView>,
    edges: Vec<GraphEdgeView>,
    triggers: Vec<GraphTriggerView>,
}

fn preview_chars(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    let mut out = String::new();
    let mut count = 0;
    for ch in trimmed.chars() {
        if count >= max_chars {
            out.push('…');
            break;
        }
        out.push(ch);
        count += 1;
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

async fn get_graph(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
) -> Result<Json<SessionGraphView>> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    let running_services = app.extensions.services.list(None);
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let view = app
        .db
        .call(move |s| build_session_graph_view(&s.conn, sid, &running_services, &ceiling))
        .await?;
    Ok(Json(view))
}

fn build_session_graph_view(
    conn: &Connection,
    sid: SessionId,
    running_services: &[crate::extensions::service::ServiceStatusView],
    ceiling: &crate::cluster::gov::LocalCapCeiling,
) -> Result<SessionGraphView> {
    let sess = session(conn, sid)?;

    struct NodeRow {
        parent_id: Option<ContextNodeId>,
        depth: i64,
        kind: String,
        item_id: Option<ItemId>,
        turn_group_id: Option<String>,
        payload: String,
        send_to_llm: bool,
    }

    let mut nodes: HashMap<ContextNodeId, NodeRow> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT id, parent_id, depth, kind, item_id, turn_group_id, payload, send_to_llm
             FROM context_nodes WHERE session_id=?1",
        )?;
        let mut rows = stmt.query([sid])?;
        while let Some(r) = rows.next()? {
            let id: ContextNodeId = r.get(0)?;
            nodes.insert(
                id,
                NodeRow {
                    parent_id: r.get(1)?,
                    depth: r.get(2)?,
                    kind: r.get(3)?,
                    item_id: r.get(4)?,
                    turn_group_id: r.get(5)?,
                    payload: r.get(6)?,
                    send_to_llm: r.get::<_, i64>(7)? != 0,
                },
            );
        }
    }

    let mut raw_edges: HashMap<ContextNodeId, Vec<(i64, ContextNodeId)>> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT child_id, ord, parent_id FROM context_edges
             WHERE session_id=?1 AND deleted=0
             ORDER BY child_id, ord ASC, parent_id ASC",
        )?;
        let mut rows = stmt.query([sid])?;
        while let Some(r) = rows.next()? {
            raw_edges
                .entry(r.get(0)?)
                .or_default()
                .push((r.get(1)?, r.get(2)?));
        }
    }

    let mut pruned_roots: HashSet<ContextNodeId> = HashSet::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT context_node_id FROM pruned_context_nodes WHERE session_id=?1",
        )?;
        let mut rows = stmt.query([sid])?;
        while let Some(r) = rows.next()? {
            pruned_roots.insert(r.get(0)?);
        }
    }

    let parents_of = |nid: ContextNodeId| -> Vec<(i64, ContextNodeId)> {
        if let Some(list) = raw_edges.get(&nid)
            && !list.is_empty()
        {
            return list.clone();
        }
        nodes
            .get(&nid)
            .and_then(|n| n.parent_id)
            .map(|p| vec![(0, p)])
            .unwrap_or_default()
    };

    // Determine pruned nodes (any node with a pruned ancestor) so deleted branches stay hidden.
    let mut pruned_memo: HashMap<ContextNodeId, bool> = HashMap::with_capacity(nodes.len());
    if !pruned_roots.is_empty() {
        let mut all_ids: Vec<ContextNodeId> = nodes.keys().copied().collect();
        all_ids.sort();
        for nid in all_ids {
            let mut stack = vec![nid];
            let mut visited = HashSet::new();
            let mut is_p = false;
            while let Some(cur) = stack.pop() {
                if let Some(&known) = pruned_memo.get(&cur) {
                    if known {
                        is_p = true;
                        break;
                    }
                    continue;
                }
                if pruned_roots.contains(&cur) {
                    is_p = true;
                    break;
                }
                if !visited.insert(cur) {
                    continue;
                }
                for (_, p) in parents_of(cur) {
                    stack.push(p);
                }
            }
            pruned_memo.insert(nid, is_p);
        }
    }

    let mut settled_set: HashSet<ContextNodeId> = HashSet::new();
    {
        let mut stmt =
            conn.prepare_cached("SELECT context_node_id FROM turn_settled WHERE session_id=?1")?;
        let mut rows = stmt.query([sid])?;
        while let Some(r) = rows.next()? {
            settled_set.insert(r.get(0)?);
        }
    }

    let mut layouts: HashMap<String, (f64, f64, bool, String)> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT node_id, x, y, collapsed, color FROM node_layout WHERE session_id=?1",
        )?;
        let mut rows = stmt.query([sid])?;
        while let Some(r) = rows.next()? {
            layouts.insert(
                r.get(0)?,
                (r.get(1)?, r.get(2)?, r.get::<_, i64>(3)? != 0, r.get(4)?),
            );
        }
    }

    // Group visible nodes into cards.
    let mut node_to_card: HashMap<ContextNodeId, String> = HashMap::new();
    let mut turn_groups: HashMap<String, Vec<ContextNodeId>> = HashMap::new();
    let mut standalone_nodes: Vec<ContextNodeId> = Vec::new();

    for (nid, node) in &nodes {
        if pruned_memo.get(nid).copied().unwrap_or(false) {
            continue;
        }
        match node.kind.as_str() {
            "message_item" => {
                let gid = node
                    .turn_group_id
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| nid.to_string());
                node_to_card.insert(*nid, gid.clone());
                turn_groups.entry(gid).or_default().push(*nid);
            }
            "system_block" | "content_block" | "checkpoint" => {
                let cid = nid.to_string();
                node_to_card.insert(*nid, cid);
                standalone_nodes.push(*nid);
            }
            "custom" => {
                let val: Value = serde_json::from_str(&node.payload).unwrap_or(Value::Null);
                if val.get("canvas_visible").and_then(Value::as_bool) == Some(true) {
                    let cid = nid.to_string();
                    node_to_card.insert(*nid, cid);
                    standalone_nodes.push(*nid);
                }
            }
            _ => {}
        }
    }

    // Preload item metadata and llm_calls costs for turn aggregation in bounded SQL queries.
    let mut item_info: HashMap<ItemId, (String, Value, Option<crate::id::CallId>)> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT id, kind, payload, llm_call_id FROM items WHERE session_id=?1",
        )?;
        let mut rows = stmt.query([sid])?;
        while let Some(r) = rows.next()? {
            item_info.insert(r.get(0)?, (r.get(1)?, r.get(2)?, r.get(3)?));
        }
    }
    let mut call_info: HashMap<crate::id::CallId, (String, i64)> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT id, model_id, coalesce(cost_nano_usd, 0) FROM llm_calls WHERE session_id=?1",
        )?;
        let mut rows = stmt.query([sid])?;
        while let Some(r) = rows.next()? {
            call_info.insert(r.get(0)?, (r.get(1)?, r.get(2)?));
        }
    }
    let mut att_counts: HashMap<String, usize> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT item_id, count(*) FROM item_attachments WHERE session_id=?1 GROUP BY item_id",
        )?;
        let mut rows = stmt.query([sid])?;
        while let Some(r) = rows.next()? {
            let cnt: i64 = r.get(1)?;
            att_counts.insert(r.get(0)?, usize::try_from(cnt).unwrap_or(0));
        }
    }

    let mut cards: Vec<GraphCardView> = Vec::with_capacity(turn_groups.len() + standalone_nodes.len());

    // Build QA turn cards
    let mut turn_entries: Vec<(String, Vec<ContextNodeId>)> = turn_groups.into_iter().collect();
    turn_entries.sort_by(|a, b| a.0.cmp(&b.0));
    for (gid, mut nids) in turn_entries {
        nids.sort_by_key(|nid| (nodes[nid].depth, *nid));
        let root_node_id = nids[0];
        let head_node_id = *nids.last().unwrap();
        let depth = nodes[&head_node_id].depth;

        let mut user_preview: Option<String> = None;
        let mut assistant_preview: Option<String> = None;
        let mut user_msg_count = 0usize;
        let mut tool_call_count = 0usize;
        let mut attachment_count = 0usize;
        let mut seen_calls: HashSet<crate::id::CallId> = HashSet::new();
        let mut last_model: Option<String> = None;
        let mut total_cost = 0i64;

        for nid in &nids {
            let Some(iid) = nodes[nid].item_id else {
                continue;
            };
            attachment_count += att_counts.get(iid.as_str()).copied().unwrap_or(0);
            let Some((ikind, payload, call_id)) = item_info.get(&iid) else {
                continue;
            };
            if let Some(cid) = call_id
                && seen_calls.insert(*cid)
                && let Some((mid, cost)) = call_info.get(cid)
            {
                last_model = Some(mid.clone());
                total_cost = total_cost.saturating_add(*cost);
            }
            match ikind.as_str() {
                "user_message" => {
                    user_msg_count += 1;
                    if user_preview.is_none() {
                        let (txt, _) = extract_preview_from_content(&payload["content"], 240);
                        if !txt.is_empty() {
                            user_preview = Some(txt);
                        }
                    }
                }
                "external_event" => {
                    if user_preview.is_none() {
                        let src = payload.get("source").and_then(Value::as_str).unwrap_or("event");
                        let ev = payload.get("event_type").and_then(Value::as_str).unwrap_or("");
                        let (txt, _) = extract_preview_from_content(&payload["content"], 200);
                        user_preview = Some(format!("[{src}/{ev}] {txt}"));
                    }
                }
                "codemode_event" => {
                    if user_preview.is_none() {
                        let (txt, _) = extract_preview_from_content(&payload["content"], 200);
                        user_preview = Some(format!("[codemode] {txt}"));
                    }
                }
                "assistant_message" => {
                    let (txt, _) = extract_preview_from_content(&payload["content"], 360);
                    if !txt.is_empty() {
                        assistant_preview = Some(txt);
                    }
                }
                "function_call" => {
                    tool_call_count += 1;
                }
                _ => {}
            }
        }
        let status = if sess.active_head == Some(head_node_id)
            && matches!(sess.status, SessionStatus::Running | SessionStatus::Pausing)
        {
            "running"
        } else if sess.active_head == Some(head_node_id) && sess.status == SessionStatus::Paused {
            "paused"
        } else if settled_set.contains(&head_node_id) {
            "settled"
        } else {
            "pending"
        };
        let step_count = if !seen_calls.is_empty() {
            seen_calls.len()
        } else if assistant_preview.is_some() {
            1
        } else {
            0
        };
        let stored_layout = layouts
            .get(&gid)
            .or_else(|| layouts.get(root_node_id.as_str()))
            .or_else(|| layouts.get(head_node_id.as_str()));
        let layout = match stored_layout {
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
        };
        cards.push(GraphCardView {
            card_id: gid,
            kind: "turn".into(),
            root_node_id,
            head_node_id,
            depth,
            created_at: root_node_id.timestamp_ms(),
            title: None,
            user_preview,
            assistant_preview,
            text_preview: None,
            char_len: None,
            step_count,
            tool_call_count,
            steer_count: user_msg_count.saturating_sub(1),
            attachment_count,
            model_id: last_model,
            total_cost_nano_usd: total_cost,
            status: status.into(),
            payload: None,
            layout,
        });
    }

    // Build standalone cards (`system_block`, `content_block`, `checkpoint`, visible `custom`)
    standalone_nodes.sort_by_key(|nid| (nodes[nid].depth, *nid));
    for nid in standalone_nodes {
        let node = &nodes[&nid];
        let payload_val: Value = serde_json::from_str(&node.payload).unwrap_or_else(|_| json!({}));
        let (title, text_preview, char_len, att_cnt) = match node.kind.as_str() {
            "system_block" => {
                let title = payload_val
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let txt = payload_val.get("text").and_then(Value::as_str).unwrap_or("");
                (
                    title,
                    Some(preview_chars(txt, 360)),
                    Some(txt.chars().count()),
                    0,
                )
            }
            "content_block" => {
                let title = payload_val
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let (prev, media) = extract_preview_from_content(&payload_val["content"], 360);
                let total_len = payload_val["content"].to_string().chars().count();
                (title, Some(prev), Some(total_len), media)
            }
            "checkpoint" => {
                let title = payload_val
                    .get("ext_id")
                    .and_then(Value::as_str)
                    .map(|e| format!("Checkpoint ({e})"))
                    .or_else(|| Some("Checkpoint".into()));
                let summary = payload_val
                    .get("summary")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                (
                    title,
                    Some(preview_chars(summary, 360)),
                    Some(summary.chars().count()),
                    0,
                )
            }
            _ => {
                let title = payload_val
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let prev = payload_val
                    .get("summary")
                    .or_else(|| payload_val.get("text"))
                    .and_then(Value::as_str)
                    .map(|s| preview_chars(s, 300));
                (title, prev, None, 0)
            }
        };
        let cid = nid.to_string();
        let layout = match layouts.get(&cid) {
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
        };
        cards.push(GraphCardView {
            card_id: cid,
            kind: node.kind.clone(),
            root_node_id: nid,
            head_node_id: nid,
            depth: node.depth,
            created_at: nid.timestamp_ms(),
            title,
            user_preview: None,
            assistant_preview: None,
            text_preview,
            char_len,
            step_count: 0,
            tool_call_count: 0,
            steer_count: 0,
            attachment_count: att_cnt,
            model_id: None,
            total_cost_nano_usd: 0,
            status: if node.send_to_llm {
                "active".into()
            } else {
                "muted".into()
            },
            payload: Some(payload_val),
            layout,
        });
    }

    // Build inter-card directed edges
    let mut edges: Vec<GraphEdgeView> = Vec::new();
    let mut seen_edges: HashSet<(String, String)> = HashSet::new();
    let mut card_nodes: Vec<ContextNodeId> = node_to_card.keys().copied().collect();
    card_nodes.sort_by_key(|nid| (nodes[nid].depth, *nid));
    for child_nid in card_nodes {
        let to_card = &node_to_card[&child_nid];
        for (ord, parent_nid) in parents_of(child_nid) {
            let Some(from_card) = node_to_card.get(&parent_nid) else {
                continue;
            };
            if from_card == to_card {
                continue;
            }
            if !seen_edges.insert((from_card.clone(), to_card.clone())) {
                continue;
            }
            let parent_kind = nodes.get(&parent_nid).map(|n| n.kind.as_str()).unwrap_or("");
            let edge_kind = match parent_kind {
                "system_block" => "system",
                "content_block" => "content",
                "checkpoint" => "checkpoint",
                _ if ord == 0 => "primary",
                _ => "secondary",
            };
            edges.push(GraphEdgeView {
                from_card_id: from_card.clone(),
                to_card_id: to_card.clone(),
                parent_node_id: parent_nid,
                child_node_id: child_nid,
                ord,
                edge_kind: edge_kind.into(),
            });
        }
    }

    // Deterministic layered auto-layout for any cards without persisted coordinates
    assign_default_layout(&mut cards, &edges);

    // Active path projection for highlighting & linear order badges (#1, #2, ...)
    let mut active_order: Vec<String> = Vec::new();
    let mut active_seen: HashSet<String> = HashSet::new();
    let mut covered_card_ids: Vec<String> = Vec::new();
    let mut covered_seen: HashSet<String> = HashSet::new();
    if let Some(head) = sess.active_head
        && let Some(proj) = project_branch(conn, sid, head)?
    {
        for nid in proj.system_blocks {
            if let Some(cid) = node_to_card.get(&nid)
                && active_seen.insert(cid.clone())
            {
                active_order.push(cid.clone());
            }
        }
        for entry in proj.entries {
            if let Some(cid) = node_to_card.get(&entry.node_id())
                && active_seen.insert(cid.clone())
            {
                active_order.push(cid.clone());
            }
        }
        for nid in proj.covered_nodes {
            if let Some(cid) = node_to_card.get(&nid)
                && !active_seen.contains(cid)
                && covered_seen.insert(cid.clone())
            {
                covered_card_ids.push(cid.clone());
            }
        }
    }
    let active_card_id = sess
        .active_head
        .and_then(|h| node_to_card.get(&h).cloned());

    // Canvas v2: collect external event source triggers, running managed services, and enabled crons.
    let mut triggers: Vec<GraphTriggerView> = Vec::new();
    let mut ext_source_targets: HashMap<String, (usize, Vec<String>)> = HashMap::new();
    for (nid, node) in &nodes {
        if node.kind != "message_item" {
            continue;
        }
        let Some(iid) = node.item_id else { continue; };
        let Some((ikind, payload, _)) = item_info.get(&iid) else { continue; };
        if ikind == "external_event"
            && let Some(card_id) = node_to_card.get(nid)
        {
            let src = payload
                .get("source")
                .and_then(Value::as_str)
                .unwrap_or("external")
                .to_owned();
            let entry = ext_source_targets.entry(src).or_insert_with(|| (0, Vec::new()));
            entry.0 += 1;
            if !entry.1.contains(card_id) {
                entry.1.push(card_id.clone());
            }
        }
    }
    let mut sorted_sources: Vec<(String, (usize, Vec<String>))> =
        ext_source_targets.into_iter().collect();
    sorted_sources.sort_by(|a, b| a.0.cmp(&b.0));
    for (src, (cnt, targets)) in sorted_sources {
        let svc_active = running_services
            .iter()
            .any(|s| s.ext_id == src && s.running);
        triggers.push(GraphTriggerView {
            id: format!("trig:event:{src}"),
            kind: if svc_active { "service".into() } else { "external_event".into() },
            source: src.clone(),
            label: src,
            event_count: cnt,
            target_card_ids: targets,
            active: svc_active,
        });
    }
    // Add active running services or enabled cron sources not already represented
    if let Ok(session_exts) =
        crate::extensions::registry::resolve_session_extensions(conn, sid, ceiling)
    {
        for ext in session_exts {
            for c in &ext.manifest.crons {
                let tid = format!("trig:cron:{}:{}", ext.id, c.name);
                triggers.push(GraphTriggerView {
                    id: tid,
                    kind: "cron".into(),
                    source: ext.id.clone(),
                    label: format!("{}/{} ({}s)", ext.id, c.name, c.interval_secs),
                    event_count: 0,
                    target_card_ids: active_card_id.iter().cloned().collect(),
                    active: true,
                });
            }
        }
    }

    Ok(SessionGraphView {
        session_id: sid,
        active_head: sess.active_head,
        active_card_id,
        active_order,
        covered_card_ids,
        cards,
        edges,
        triggers,
    })
}

fn assign_default_layout(cards: &mut [GraphCardView], edges: &[GraphEdgeView]) {
    if cards.iter().all(|c| c.layout.pinned) {
        return;
    }
    let mut parents: HashMap<&str, Vec<&str>> = HashMap::new();
    for e in edges {
        parents
            .entry(e.to_card_id.as_str())
            .or_default()
            .push(e.from_card_id.as_str());
    }
    let mut layer: HashMap<String, usize> = HashMap::new();
    let mut order_ids: Vec<String> = cards.iter().map(|c| c.card_id.clone()).collect();
    order_ids.sort();
    // Compute topological layer = max(parent layer) + 1
    let card_index: HashMap<String, usize> = cards
        .iter()
        .enumerate()
        .map(|(i, c)| (c.card_id.clone(), i))
        .collect();
    let mut changed = true;
    let mut guard = 0usize;
    while changed && guard < cards.len() + 4 {
        changed = false;
        guard += 1;
        for c in cards.iter() {
            let want = parents
                .get(c.card_id.as_str())
                .map(|ps| {
                    ps.iter()
                        .filter_map(|p| layer.get(*p))
                        .max()
                        .map_or(0, |m| m + 1)
                })
                .unwrap_or(0);
            if layer.get(&c.card_id).copied().unwrap_or(0) < want {
                layer.insert(c.card_id.clone(), want);
                changed = true;
            }
        }
    }
    let mut buckets: HashMap<usize, Vec<usize>> = HashMap::new();
    for (idx, c) in cards.iter().enumerate() {
        let l = layer.get(&c.card_id).copied().unwrap_or(0);
        buckets.entry(l).or_default().push(idx);
    }
    let col_w = 340.0;
    let row_h = 230.0;
    for (lvl, mut indices) in buckets {
        indices.sort_by(|&a, &b| {
            let ca = &cards[a];
            let cb = &cards[b];
            let ka = matches!(ca.kind.as_str(), "system_block" | "content_block");
            let kb = matches!(cb.kind.as_str(), "system_block" | "content_block");
            kb.cmp(&ka).then_with(|| ca.created_at.cmp(&cb.created_at))
        });
        let total_w = (indices.len().saturating_sub(1) as f64) * col_w;
        for (slot, idx) in indices.into_iter().enumerate() {
            if !cards[idx].layout.pinned {
                cards[idx].layout.x = (slot as f64) * col_w - total_w / 2.0;
                cards[idx].layout.y = (lvl as f64) * row_h;
            }
        }
    }
    let _ = (order_ids, card_index);
}

#[derive(Serialize)]
struct TurnDetailResp {
    turn_group_id: String,
    node_ids: Vec<ContextNodeId>,
    items: Vec<Value>,
}

async fn get_turn_detail(
    State(app): State<App>,
    Path((sid, turn_group_id)): Path<(SessionId, String)>,
) -> Result<Json<TurnDetailResp>> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    let resp = app
        .db
        .call(move |s| {
            session(&s.conn, sid)?;
            let mut stmt = s.conn.prepare_cached(
                "SELECT n.id, i.id, i.kind, i.payload, i.target_id, i.llm_call_id, i.origin_node_id
                 FROM context_nodes n
                 JOIN items i ON i.id = n.item_id AND i.session_id = n.session_id
                 WHERE n.session_id = ?1 AND (n.turn_group_id = ?2 OR n.id = ?2)
                 ORDER BY n.depth ASC, n.id ASC",
            )?;
            let mut node_ids = Vec::new();
            let mut items = Vec::new();
            let mut rows = stmt.query(params![sid, &turn_group_id])?;
            while let Some(r) = rows.next()? {
                let nid: ContextNodeId = r.get(0)?;
                let iid: ItemId = r.get(1)?;
                let kind: String = r.get(2)?;
                let payload: Value = r.get(3)?;
                let target_id: Option<ItemId> = r.get(4)?;
                let llm_call_id: Option<crate::id::CallId> = r.get(5)?;
                let origin_node_id: String = r.get(6)?;
                node_ids.push(nid);
                items.push(json!({
                    "id": iid,
                    "kind": kind,
                    "payload": payload,
                    "target_id": target_id,
                    "llm_call_id": llm_call_id,
                    "created_at": iid.timestamp_ms(),
                    "origin_node_id": origin_node_id,
                }));
            }
            if items.is_empty() {
                return Err(Error(StatusCode::NOT_FOUND, "turn not found".into()));
            }
            Ok(TurnDetailResp {
                turn_group_id,
                node_ids,
                items,
            })
        })
        .await?;
    Ok(Json(resp))
}

async fn create_node(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
    Json(req): Json<CreateNodeReq>,
) -> Result<(StatusCode, Json<NodeResp>)> {
    if app.exec.presence().known_peer_count() > 0
        && let WriterTarget::Remote(_) = app.exec.resolve_session_writer(sid, false).await?
    {
        return Err(Error::conflict(
            "session is actively running on another node; pause before editing graph",
        ));
    }
    let layout = req.x.zip(req.y);
    let kind = req.kind;
    let payload = req.payload;
    let send_to_llm = req.send_to_llm;
    let set_active_head = req.set_active_head;
    let parent_ids = req.parent_ids;
    let resp = app
        .db
        .write(
            move |tx| {
                let nid = insert_graph_node(
                    tx,
                    sid,
                    &kind,
                    &parent_ids,
                    &payload,
                    send_to_llm,
                    set_active_head,
                    layout,
                )?;
                Ok((
                    NodeResp {
                        id: nid,
                        session_id: sid,
                        kind: kind.clone(),
                        payload: payload.clone(),
                        send_to_llm: kind != "custom" && send_to_llm,
                    },
                    session(tx, sid)?,
                ))
            },
            move |s, (resp, updated)| {
                let view = s.bump_view_rev(sid);
                s.streams
                    .publish_session(sid, "graph.updated", json!({ "view": view, "node_id": resp.id }));
                if set_active_head {
                    let sv = s.session_view(updated);
                    s.streams.publish_session(sid, "session.updated", json!(sv));
                    s.publish_global("session.updated", json!(sv));
                }
                Ok(resp)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(resp)))
}

async fn update_node(
    State(app): State<App>,
    Path((sid, nid)): Path<(SessionId, ContextNodeId)>,
    Json(req): Json<UpdateNodeReq>,
) -> Result<Json<NodeResp>> {
    let payload = req.payload;
    let resp = app
        .db
        .write(
            move |tx| {
                let cur = session(tx, sid)?;
                if matches!(cur.status, SessionStatus::Running | SessionStatus::Pausing) {
                    return Err(Error::conflict("pause session before editing graph nodes"));
                }
                let kind: String = tx
                    .prepare_cached(
                        "SELECT kind FROM context_nodes WHERE id=?1 AND session_id=?2",
                    )?
                    .query_row(params![nid, sid], |r| r.get(0))?;
                if !matches!(kind.as_str(), "system_block" | "content_block") {
                    return Err(Error::bad(
                        "only system_block and content_block nodes can be edited in place",
                    ));
                }
                if kind == "content_block" {
                    let (modalities, _, _, protocol) =
                        crate::catalog::available_capabilities(tx, cur.model_id)?;
                    let content = payload
                        .get("content")
                        .ok_or_else(|| Error::bad("content_block requires payload.content"))?;
                    crate::media::validate_message(tx, content, protocol, &modalities)?;
                } else {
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
                let ts = tx.tick_hlc()?;
                let mseq = next_origin_seq(tx, &session_mut_scope(sid), tx.node_id)?;
                tx.prepare_cached(
                    "UPDATE context_nodes
                     SET payload=?3, payload_ts=?4, mut_node_id=?5, mut_seq=?6
                     WHERE id=?1 AND session_id=?2",
                )?
                .execute(params![nid, sid, payload, ts, tx.node_id, mseq])?;
                if kind == "content_block" {
                    tx.prepare_cached(
                        "DELETE FROM item_attachments WHERE session_id=?1 AND item_id=?2",
                    )?
                    .execute(params![sid, nid.as_str()])?;
                    let mut att_refs = HashSet::new();
                    collect_attachment_ids_from_value(&payload, &mut att_refs);
                    if !att_refs.is_empty() {
                        let mut stmt = tx.prepare_cached(
                            "INSERT INTO item_attachments(session_id, item_id, attachment_id)
                             VALUES(?1, ?2, ?3) ON CONFLICT DO NOTHING",
                        )?;
                        for aid in att_refs {
                            stmt.execute(params![sid, nid.as_str(), aid])?;
                        }
                    }
                }
                tx.invalidate_validation(sid);
                touch_session_body(tx, sid)?;
                tx.stage_session(sid);
                Ok(NodeResp {
                    id: nid,
                    session_id: sid,
                    kind,
                    payload,
                    send_to_llm: true,
                })
            },
            move |s, resp| {
                let view = s.bump_view_rev(sid);
                s.streams.publish_session(
                    sid,
                    "graph.updated",
                    json!({ "view": view, "node_id": resp.id }),
                );
                Ok(resp)
            },
        )
        .await?;
    Ok(Json(resp))
}

async fn delete_node(
    State(app): State<App>,
    Path((sid, nid)): Path<(SessionId, ContextNodeId)>,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                let cur = session(tx, sid)?;
                if matches!(cur.status, SessionStatus::Running | SessionStatus::Pausing) {
                    return Err(Error::conflict("pause session before deleting graph nodes"));
                }
                let kind: String = tx
                    .prepare_cached(
                        "SELECT kind FROM context_nodes WHERE id=?1 AND session_id=?2",
                    )?
                    .query_row(params![nid, sid], |r| r.get(0))?;
                if !matches!(kind.as_str(), "system_block" | "content_block" | "custom") {
                    return Err(Error::bad(
                        "cannot delete message_item or checkpoint nodes directly; prune branch instead",
                    ));
                }
                let ts = tx.tick_hlc()?;
                let scope = session_scope(sid);
                let mut_scope = session_mut_scope(sid);
                // Soft-delete all incident edges first so dependents remain valid.
                let incident: Vec<(ContextNodeId, ContextNodeId)> = {
                    let mut stmt = tx.prepare_cached(
                        "SELECT child_id, parent_id FROM context_edges
                         WHERE session_id=?1 AND deleted=0 AND (child_id=?2 OR parent_id=?2)",
                    )?;
                    stmt.query_map(params![sid, nid], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                };
                for (c, p) in incident {
                    let seq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
                    tx.prepare_cached(
                        "UPDATE context_edges SET deleted=1, hlc_ts=?4, origin_node_id=?5, origin_seq=?6
                         WHERE session_id=?1 AND child_id=?2 AND parent_id=?3",
                    )?
                    .execute(params![sid, c, p, ts, tx.node_id, seq])?;
                }
                let pseq = next_origin_seq(tx, &scope, tx.node_id)?;
                tx.prepare_cached(
                    "INSERT INTO pruned_context_nodes(context_node_id, session_id, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING",
                )?
                .execute(params![nid, sid, tx.node_id, pseq])?;
                if cur.active_head == Some(nid) {
                    let rev = next_catalog_rev(tx)?;
                    tx.prepare_cached(
                        "UPDATE sessions SET active_head=NULL, active_head_ts=?2, sync_rev=?3 WHERE id=?1",
                    )?
                    .execute(params![sid, ts, rev])?;
                    tx.stage_catalog();
                }
                rebuild_session_leaves(tx, sid)?;
                crate::cluster::ledger::reconcile_active_context(tx, sid)?;
                touch_session_body(tx, sid)?;
                tx.stage_session(sid);
                Ok(())
            },
            move |s, ()| {
                let view = s.bump_view_rev(sid);
                s.streams
                    .publish_session(sid, "graph.updated", json!({ "view": view, "deleted": nid }));
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn put_edge(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
    Json(req): Json<EdgeReq>,
) -> Result<Json<Value>> {
    let parent_id = req.parent_id;
    let child_id = req.child_id;
    let ord_req = req.ord;
    let out = app
        .db
        .write(
            move |tx| {
                let cur = session(tx, sid)?;
                if matches!(cur.status, SessionStatus::Running | SessionStatus::Pausing) {
                    return Err(Error::conflict("pause session before modifying graph edges"));
                }
                for nid in [parent_id, child_id] {
                    let exists: bool = tx
                        .prepare_cached(
                            "SELECT EXISTS(SELECT 1 FROM context_nodes WHERE id=?1 AND session_id=?2)",
                        )?
                        .query_row(params![nid, sid], |r| r.get(0))?;
                    if !exists {
                        return Err(Error::bad(format!("node {nid} not found in session")));
                    }
                }
                if would_create_cycle(tx, sid, child_id, parent_id)? {
                    return Err(Error::bad("edge would create a cycle in the context graph"));
                }
                if !is_valid_branch_point(tx, sid, parent_id)? {
                    return Err(Error::conflict(
                        "parent node is incomplete or has unclosed tool calls",
                    ));
                }
                let ord = match ord_req {
                    Some(v) if v >= 0 => v,
                    Some(_) => return Err(Error::bad("ord must be >= 0")),
                    None => {
                        let max_ord: Option<i64> = tx
                            .prepare_cached(
                                "SELECT max(ord) FROM context_edges
                                 WHERE session_id=?1 AND child_id=?2 AND deleted=0",
                            )?
                            .query_row(params![sid, child_id], |r| r.get(0))?;
                        max_ord.map_or(0, |m| m + 1)
                    }
                };
                let ts = tx.tick_hlc()?;
                let mut_scope = session_mut_scope(sid);
                let seq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
                // Ensure any legacy single parent_id on child is also mirrored into context_edges.
                let legacy_parent: Option<ContextNodeId> = tx
                    .prepare_cached(
                        "SELECT parent_id FROM context_nodes WHERE id=?1 AND session_id=?2",
                    )?
                    .query_row(params![child_id, sid], |r| r.get(0))?;
                if let Some(lp) = legacy_parent
                    && lp != parent_id
                {
                    let lseq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
                    tx.prepare_cached(
                        "INSERT INTO context_edges(session_id, child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                         VALUES(?1, ?2, ?3, 0, 0, ?4, ?5, ?6)
                         ON CONFLICT(session_id, child_id, parent_id) DO NOTHING",
                    )?
                    .execute(params![sid, child_id, lp, ts, tx.node_id, lseq])?;
                }
                tx.prepare_cached(
                    "INSERT INTO context_edges(session_id, child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, ?4, 0, ?5, ?6, ?7)
                     ON CONFLICT(session_id, child_id, parent_id)
                     DO UPDATE SET ord=excluded.ord, deleted=0, hlc_ts=excluded.hlc_ts, origin_node_id=excluded.origin_node_id, origin_seq=excluded.origin_seq",
                )?
                .execute(params![sid, child_id, parent_id, ord, ts, tx.node_id, seq])?;
                if ord == 0 {
                    tx.prepare_cached(
                        "UPDATE context_nodes SET parent_id=?3 WHERE id=?1 AND session_id=?2",
                    )?
                    .execute(params![child_id, sid, parent_id])?;
                }
                rebuild_session_leaves(tx, sid)?;
                let changed = crate::cluster::ledger::reconcile_active_context(tx, sid)?;
                let (modalities, _, _, protocol) =
                    crate::catalog::available_capabilities(tx, cur.model_id)?;
                let end = store::max_context_position(tx, sid)?;
                crate::media::check_call_input(
                    tx,
                    sid,
                    cur.model_id,
                    protocol,
                    &modalities,
                    end,
                    cur.active_head,
                )?;
                touch_session_body(tx, sid)?;
                tx.stage_session(sid);
                Ok((
                    json!({ "parent_id": parent_id, "child_id": child_id, "ord": ord }),
                    !matches!(changed, ActiveContextChange::Unchanged),
                ))
            },
            move |s, (val, reset)| {
                let view = s.bump_view_rev(sid);
                if reset {
                    s.bump_reset_gen(sid);
                    s.streams
                        .publish_session(sid, "session.reset", json!({ "view": view }));
                }
                s.streams
                    .publish_session(sid, "graph.updated", json!({ "view": view }));
                Ok(val)
            },
        )
        .await?;
    Ok(Json(out))
}

async fn delete_edge(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
    Json(req): Json<EdgeReq>,
) -> Result<StatusCode> {
    let parent_id = req.parent_id;
    let child_id = req.child_id;
    app.db
        .write(
            move |tx| {
                let cur = session(tx, sid)?;
                if matches!(cur.status, SessionStatus::Running | SessionStatus::Pausing) {
                    return Err(Error::conflict("pause session before modifying graph edges"));
                }
                // Guard against tearing apart an intra-step tool call / output chain.
                let child_info: Option<(String, Option<ItemId>)> = tx
                    .prepare_cached(
                        "SELECT kind, item_id FROM context_nodes WHERE id=?1 AND session_id=?2",
                    )?
                    .query_row(params![child_id, sid], |r| Ok((r.get(0)?, r.get(1)?)))
                    .optional()?;
                if let Some((ckind, Some(ciid))) = child_info
                    && ckind == "message_item"
                {
                    let ikind: String = tx
                        .prepare_cached("SELECT kind FROM items WHERE id=?1 AND session_id=?2")?
                        .query_row(params![ciid, sid], |r| r.get(0))?;
                    if ikind == "function_call_output" {
                        return Err(Error::conflict(
                            "cannot detach edge inside an active tool call/result step",
                        ));
                    }
                }
                let ts = tx.tick_hlc()?;
                let seq = next_origin_seq(tx, &session_mut_scope(sid), tx.node_id)?;
                tx.prepare_cached(
                    "INSERT INTO context_edges(session_id, child_id, parent_id, ord, deleted, hlc_ts, origin_node_id, origin_seq)
                     VALUES(?1, ?2, ?3, 0, 1, ?4, ?5, ?6)
                     ON CONFLICT(session_id, child_id, parent_id)
                     DO UPDATE SET deleted=1, hlc_ts=excluded.hlc_ts, origin_node_id=excluded.origin_node_id, origin_seq=excluded.origin_seq",
                )?
                .execute(params![sid, child_id, parent_id, ts, tx.node_id, seq])?;
                // Refresh cached primary parent_id on child.
                let next_primary: Option<ContextNodeId> = tx
                    .prepare_cached(
                        "SELECT parent_id FROM context_edges
                         WHERE session_id=?1 AND child_id=?2 AND deleted=0
                         ORDER BY ord ASC, parent_id ASC LIMIT 1",
                    )?
                    .query_row(params![sid, child_id], |r| r.get(0))
                    .optional()?;
                tx.prepare_cached(
                    "UPDATE context_nodes SET parent_id=?3 WHERE id=?1 AND session_id=?2",
                )?
                .execute(params![child_id, sid, next_primary])?;
                rebuild_session_leaves(tx, sid)?;
                let changed = crate::cluster::ledger::reconcile_active_context(tx, sid)?;
                touch_session_body(tx, sid)?;
                tx.stage_session(sid);
                Ok(!matches!(changed, ActiveContextChange::Unchanged))
            },
            move |s, reset| {
                let view = s.bump_view_rev(sid);
                if reset {
                    s.bump_reset_gen(sid);
                    s.streams
                        .publish_session(sid, "session.reset", json!({ "view": view }));
                }
                s.streams
                    .publish_session(sid, "graph.updated", json!({ "view": view }));
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn patch_layout(
    State(app): State<App>,
    Path(sid): Path<SessionId>,
    Json(req): Json<LayoutPatchReq>,
) -> Result<Json<Value>> {
    if req.nodes.len() > 1000 {
        return Err(Error::bad("at most 1000 layout entries per batch"));
    }
    let nodes = req.nodes;
    let count = app
        .db
        .write(
            move |tx| {
                session(tx, sid)?;
                let mut_scope = session_mut_scope(sid);
                let ts = tx.tick_hlc()?;
                let mut updated = 0usize;
                {
                    let mut stmt = tx.prepare_cached(
                        "INSERT INTO node_layout(session_id, node_id, x, y, collapsed, color, hlc_ts, origin_node_id, origin_seq)
                         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                         ON CONFLICT(session_id, node_id) DO UPDATE SET
                            x=excluded.x,
                            y=excluded.y,
                            collapsed=coalesce(?10, node_layout.collapsed),
                            color=coalesce(?11, node_layout.color),
                            hlc_ts=excluded.hlc_ts,
                            origin_node_id=excluded.origin_node_id,
                            origin_seq=excluded.origin_seq",
                    )?;
                    for entry in &nodes {
                        if !entry.x.is_finite()
                            || !entry.y.is_finite()
                            || entry.node_id.is_empty()
                            || entry.node_id.len() > 64
                        {
                            return Err(Error::bad("invalid node layout entry"));
                        }
                        if let Some(ref color) = entry.color
                            && color.len() > 32
                        {
                            return Err(Error::bad("color must be at most 32 bytes"));
                        }
                        let seq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
                        stmt.execute(params![
                            sid,
                            entry.node_id,
                            entry.x,
                            entry.y,
                            i64::from(entry.collapsed.unwrap_or(false)),
                            entry.color.as_deref().unwrap_or(""),
                            ts,
                            tx.node_id,
                            seq,
                            entry.collapsed.map(i64::from),
                            entry.color.as_deref(),
                        ])?;
                        updated += 1;
                    }
                }
                touch_session_body(tx, sid)?;
                tx.stage_session(sid);
                Ok(updated)
            },
            move |s, updated| {
                s.streams
                    .publish_session(sid, "graph.layout", json!({ "updated": updated }));
                Ok(updated)
            },
        )
        .await?;
    Ok(Json(json!({ "ok": true, "updated": count })))
}
