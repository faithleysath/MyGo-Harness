use crate::{
    App, Error, Json, Query, Result, calls,
    id::{BranchId, ItemId},
    model::{self, Failure},
    store::{self, Branch, BranchStatus, Store, branch},
};
use axum::{
    body::Bytes,
    extract::{Path, State},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
pub struct Control {
    pub soft: CancellationToken,
    pub hard: CancellationToken,
    pub run_gen: u64,
}

enum StartEffect {
    None,
    Idle(i64),
    Worker(Vec<ItemId>, i64),
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StartRunBody {
    #[serde(default)]
    node: Option<String>,
}

/// 启动或恢复分支执行
///
/// 分支需要可用模型；没有待处理工作时返回当前分支。
pub async fn start_branch(app: &App, bid: BranchId, node: Option<String>) -> Result<Branch> {
    if node.is_none() && app.exec.presence().known_peer_count() == 0 {
        match app.start_local_checked(bid, true).await {
            Err(err) if crate::cluster::exec::is_membership_changed_err(&err) => {}
            other => return other,
        }
    }
    app.exec.start_run(app, bid, node).await
}

pub async fn start(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    body: Bytes,
) -> Result<Json<Branch>> {
    let req: StartRunBody = if body.is_empty() {
        StartRunBody::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| Error::bad(e.to_string()))?
    };
    start_branch(&app, bid, req.node).await.map(Json)
}

impl App {
    pub fn wake(&self, bid: BranchId, ticket: ItemId) {
        let app = self.clone();
        self.workers.spawn(async move {
            loop {
                let result = app.exec.start_wake_run(&app, bid, ticket).await;
                let stopping = app.stopping.is_cancelled();
                let again = app.db.call(move |s| {
                    let Some(pending) = s.pending_wakes.get_mut(&bid).filter(|w| w.ticket == ticket) else { return Ok(false); };
                    if std::mem::take(&mut pending.again) && !stopping && !s.closing && !s.active.contains_key(&bid)
                        && s.presence.remote_owner(bid).is_none() && branch(&s.conn, bid).is_ok_and(|current| current.status == BranchStatus::Idle) {
                        return Ok(true);
                    }
                    s.pending_wakes.remove(&bid);
                    s.refresh_local_presence(bid);
                    if let Err(e) = result && !stopping {
                        tracing::error!(%bid, error=%e, "could not start branch for a pending event");
                        let can_sync_pause = !matches!(
                            e.0,
                            axum::http::StatusCode::SERVICE_UNAVAILABLE
                                | axum::http::StatusCode::GATEWAY_TIMEOUT
                                | axum::http::StatusCode::CONFLICT
                        );
                        if !s.closing
                            && branch(&s.conn, bid)?.status == BranchStatus::Idle
                            && store::has_pending(&s.conn, bid)?
                        {
                            let msg = crate::calls::truncate_utf8(
                                &e.to_string(),
                                crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                            );
                            if can_sync_pause {
                                s.status(bid, "paused", &msg)?;
                            } else if s.presence.remote_owner(bid).is_none() {
                                let now = crate::utc::now_ms();
                                let _ = s.tx().set_branch_local_status(bid, "paused", &msg, now);
                                s.refresh_local_presence_with(
                                    bid,
                                    BranchStatus::Paused,
                                    &msg,
                                    now,
                                );
                                s.notify_status(bid, "paused", &msg, now);
                            }
                        }
                    }
                    Ok(false)
                }).await;
                if !matches!(again, Ok(true)) { break; }
            }
        });
    }

    pub async fn start_local_checked(
        &self,
        bid: BranchId,
        verify_standalone: bool,
    ) -> Result<Branch> {
        self.start_worker_inner(bid, None, verify_standalone).await
    }

    pub(crate) async fn start_wake_checked(
        &self,
        bid: BranchId,
        ticket: ItemId,
        verify_standalone: bool,
    ) -> Result<Branch> {
        self.start_worker_inner(bid, Some(ticket), verify_standalone)
            .await
    }

    async fn start_worker_inner(
        &self,
        bid: BranchId,
        ticket: Option<ItemId>,
        verify_standalone: bool,
    ) -> Result<Branch> {
        let automatic = ticket.is_some();
        if automatic && self.exec.presence().remote_owner(bid).is_some() {
            return self
                .db
                .call(move |s| Ok(s.branch_view(branch(&s.conn, bid)?)))
                .await;
        }
        let worker = self.clone();
        self.db
            .start_write(
                bid,
                ticket,
                move |conn, active| {
                    if verify_standalone {
                        let has_peers: bool = conn.query_row(
                            "SELECT EXISTS(SELECT 1 FROM cluster_peers)",
                            [],
                            |r| r.get(0),
                        )?;
                        if has_peers {
                            return Err(Error::conflict(
                                "cluster membership changed while starting branch",
                            ));
                        }
                    }
                    let current = branch(conn, bid)?;
                    if automatic
                        && (active
                            || current.status != BranchStatus::Idle
                            || !store::has_pending(conn, bid)?)
                    {
                        return Ok((current, StartEffect::None));
                    }
                    let model_id = current.model_id;
                    let (modalities, _, _, protocol) =
                        crate::catalog::available_capabilities(conn, model_id)?;
                    if current.status == BranchStatus::Pausing {
                        return Err(Error::conflict("branch is pausing"));
                    }
                    if active {
                        return Ok((current, StartEffect::None));
                    }
                    if !crate::cluster::ledger::branch_complete(conn, bid)? {
                        return Err(Error::conflict(
                            "branch commit history is incomplete locally; sync before running",
                        ));
                    }
                    let unfinished = store::needs_model(conn, bid)?;
                    let now = crate::utc::now_ms();
                    if !unfinished && !store::has_pending(conn, bid)? {
                        if current.status == BranchStatus::Paused {
                            conn.set_branch_durable_status(bid, "idle", "", now)?;
                            return Ok((branch(conn, bid)?, StartEffect::Idle(now)));
                        }
                        return Ok((current, StartEffect::None));
                    }
                    // Validate active context + pending items against the model's protocol BEFORE
                    // moving pending messages into append-only branch_context so unsupported MIME
                    // types never poison the branch.
                    let end = store::max_context_position(conn, bid)?;
                    crate::media::check_call_input(
                        conn,
                        bid,
                        model_id,
                        protocol,
                        &modalities,
                        end,
                        current.head_commit_id,
                    )?;
                    let recovered = if unfinished {
                        store::publish_tools(conn, bid, true, None, Some(current.head_commit_id))?.0
                    } else {
                        Vec::new()
                    };
                    store::take_pending(conn, bid)?;
                    conn.set_branch_local_status(bid, "running", "", now)?;
                    Ok((branch(conn, bid)?, StartEffect::Worker(recovered, now)))
                },
                move |s, (current, effect)| {
                    // This committed start observed all earlier notifications. A later
                    // event gets a fresh ticket, even while the cluster gate winds down.
                    if ticket.is_none()
                        || s.pending_wakes
                            .get(&bid)
                            .is_some_and(|w| Some(w.ticket) == ticket)
                    {
                        s.pending_wakes.remove(&bid);
                    }
                    match effect {
                        StartEffect::None => {
                            s.refresh_local_presence_with(
                                bid,
                                current.status.clone(),
                                &current.last_error,
                                current.updated_at,
                            );
                        }
                        StartEffect::Idle(updated_at) => {
                            s.refresh_local_presence_with(bid, BranchStatus::Idle, "", updated_at);
                            s.notify_status(bid, "idle", "", updated_at);
                        }
                        StartEffect::Worker(recovered, updated_at) => {
                            let notices = recovered
                                .into_iter()
                                .try_for_each(|id| s.item_saved(bid, id));
                            let run_gen = s.bump_run_gen(bid);
                            let control = Control {
                                soft: CancellationToken::new(),
                                hard: CancellationToken::new(),
                                run_gen,
                            };
                            s.active.insert(bid, control.clone());
                            s.refresh_local_presence_with(
                                bid,
                                BranchStatus::Running,
                                "",
                                updated_at,
                            );
                            s.notify_status(bid, "running", "", updated_at);
                            s.publish_global("graph.changed", json!({"branch_id": bid}));
                            let tracker = worker.workers.clone();
                            // A committed start owns a worker even if the client left or a notice failed.
                            tracker.spawn(worker.run(bid, control));
                            notices?;
                        }
                    }
                    Ok(s.branch_view(current))
                },
            )
            .await
    }
}

struct PendingObservation {
    category: String,
    label: String,
    text: String,
    scope: String,
    target_key: String,
    seen_hash: String,
    comments_hash: String,
    meta: serde_json::Value,
}

fn collect_pending_observations(
    conn: &rusqlite::Connection,
    bid: BranchId,
) -> Result<Vec<PendingObservation>> {
    use rusqlite::OptionalExtension;
    use std::collections::BTreeMap;

    let mut pending = Vec::new();

    // 1. Global Skills catalog (`/skills/`) initial snapshot or incremental diff
    let skills = crate::vfs::list_skills(conn)?;
    let cur_fp = crate::vfs::skills_catalog_fingerprint(&skills);
    let cur_map: BTreeMap<String, (String, String)> = skills
        .iter()
        .map(|s| {
            (
                s.name.clone(),
                (s.description.clone(), s.content_hash.clone()),
            )
        })
        .collect();
    let cur_meta_val = serde_json::to_value(&cur_map).unwrap_or_else(|_| json!({}));

    let seen_cat: Option<(String, String)> = conn
        .prepare_cached(
            "SELECT seen_hash, meta_json FROM branch_observations
             WHERE branch_id=?1 AND scope='skills_catalog' AND target_key=''",
        )?
        .query_row([bid], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;

    match seen_cat {
        None => {
            if !skills.is_empty() {
                let mut block = String::from(
                    "<skills_catalog>\nAvailable global skills in distributed VFS (`/skills/`):\n",
                );
                for s in &skills {
                    block.push_str(&format!("- {} ({}): {}\n", s.name, s.path, s.description));
                }
                block.push_str("</skills_catalog>");
                pending.push(PendingObservation {
                    category: "skills".into(),
                    label: "Global Skills Catalog".into(),
                    text: block,
                    scope: "skills_catalog".into(),
                    target_key: String::new(),
                    seen_hash: cur_fp,
                    comments_hash: String::new(),
                    meta: cur_meta_val,
                });
            }
        }
        Some((prev_fp, prev_meta)) if prev_fp != cur_fp => {
            let prev_map: BTreeMap<String, (String, String)> =
                serde_json::from_str(&prev_meta).unwrap_or_default();
            if prev_map.is_empty() && !skills.is_empty() {
                let mut block = String::from(
                    "<skills_catalog>\nAvailable global skills in distributed VFS (`/skills/`):\n",
                );
                for s in &skills {
                    block.push_str(&format!("- {} ({}): {}\n", s.name, s.path, s.description));
                }
                block.push_str("</skills_catalog>");
                pending.push(PendingObservation {
                    category: "skills".into(),
                    label: "Global Skills Catalog".into(),
                    text: block,
                    scope: "skills_catalog".into(),
                    target_key: String::new(),
                    seen_hash: cur_fp,
                    comments_hash: String::new(),
                    meta: cur_meta_val,
                });
            } else {
                let mut parts = Vec::new();
                for (name, (desc, hash)) in &cur_map {
                    match prev_map.get(name) {
                        None => parts.push(format!("+ {name} ({desc})")),
                        Some((_, old_hash)) if old_hash != hash => {
                            parts.push(format!("~ {name} ({desc})"));
                        }
                        _ => {}
                    }
                }
                for name in prev_map.keys() {
                    if !cur_map.contains_key(name) {
                        parts.push(format!("- {name}"));
                    }
                }
                if !parts.is_empty() {
                    pending.push(PendingObservation {
                        category: "delta".into(),
                        label: "Skills Catalog Delta".into(),
                        text: format!(
                            "<context_delta scope=\"skills_catalog\">\nGlobal skills changed: {}\nCall vfs.readText('/skills/<name>/SKILL.md') for latest.\n</context_delta>",
                            parts.join("; ")
                        ),
                        scope: "skills_catalog".into(),
                        target_key: String::new(),
                        seen_hash: cur_fp,
                        comments_hash: String::new(),
                        meta: cur_meta_val,
                    });
                }
            }
        }
        _ => {}
    }

    // 2. Previously read skill files that changed content_hash or were removed in VFS
    let skill_files: Vec<(String, String)> = {
        let mut stmt = conn.prepare_cached(
            "SELECT target_key, seen_hash FROM branch_observations
             WHERE branch_id=?1 AND scope='skill_file' AND muted=0 ORDER BY target_key ASC",
        )?;
        stmt.query_map([bid], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (path, seen_hash) in skill_files {
        if seen_hash == "__deleted__" {
            continue;
        }
        match crate::vfs::stat(conn, &path)? {
            Some(info) => {
                let cur_h = info.content_hash.unwrap_or_default();
                if !cur_h.is_empty() && cur_h != seen_hash {
                    pending.push(PendingObservation {
                        category: "delta".into(),
                        label: format!("Skill Updated · {path}"),
                        text: format!(
                            "<context_delta scope=\"skill_file\" path=\"{path}\">\nSkill file updated in VFS. Call vfs.readText(\"{path}\") if needed.\n</context_delta>"
                        ),
                        scope: "skill_file".into(),
                        target_key: path,
                        seen_hash: cur_h,
                        comments_hash: String::new(),
                        meta: json!({}),
                    });
                }
            }
            None => {
                pending.push(PendingObservation {
                    category: "delta".into(),
                    label: format!("Skill Removed · {path}"),
                    text: format!(
                        "<context_delta scope=\"skill_file\" path=\"{path}\" status=\"deleted\">\nSkill file removed from VFS.\n</context_delta>"
                    ),
                    scope: "skill_file".into(),
                    target_key: path,
                    seen_hash: "__deleted__".into(),
                    comments_hash: String::new(),
                    meta: json!({}),
                });
            }
        }
    }

    // 3. Previously referenced/observed Live Blocks that changed content_hash or open comments
    let obs_blocks: Vec<(String, String, String)> = {
        let mut stmt = conn.prepare_cached(
            "SELECT target_key, seen_hash, comments_hash FROM branch_observations
             WHERE branch_id=?1 AND scope='block' AND muted=0 ORDER BY target_key ASC",
        )?;
        stmt.query_map([bid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (bid_str, seen_hash, seen_chash) in obs_blocks {
        if seen_hash == "__deleted__" {
            continue;
        }
        let Ok(blk_id) = bid_str.parse::<crate::id::BlockId>() else {
            continue;
        };
        match crate::blocks::compute_live_block_hash(conn, blk_id)? {
            Some(live_hash) => {
                let Ok(live) = crate::blocks::get_block(conn, blk_id) else {
                    continue;
                };
                let open_comments = crate::blocks::list_comments(conn, blk_id, Some("open"))?;
                let chash = crate::blocks::comments_fingerprint(&open_comments);
                if live_hash != seen_hash || chash != seen_chash {
                    let vfs_hint = live
                        .vfs_path
                        .as_deref()
                        .filter(|p| !p.is_empty())
                        .map(|p| format!(" vfs_path=\"{p}\""))
                        .unwrap_or_default();
                    let comment_block = if chash != seen_chash && !open_comments.is_empty() {
                        crate::blocks::format_comments_block(&open_comments)
                    } else {
                        String::new()
                    };
                    let title_safe = live.title.replace('"', "'");
                    pending.push(PendingObservation {
                        category: "delta".into(),
                        label: format!("Block Updated · {}", if live.title.is_empty() { blk_id.to_string() } else { live.title.clone() }),
                        text: format!(
                            "<context_delta block_id=\"{blk_id}\" kind=\"{}\" title=\"{title_safe}\"{vfs_hint}>\nLive workspace block updated ({} open comments). Call blocks.get(\"{blk_id}\") for latest content.{comment_block}\n</context_delta>",
                            live.kind,
                            open_comments.len(),
                        ),
                        scope: "block".into(),
                        target_key: bid_str,
                        seen_hash: live_hash,
                        comments_hash: chash,
                        meta: json!({ "kind": live.kind, "title": live.title }),
                    });
                }
            }
            None => {
                pending.push(PendingObservation {
                    category: "delta".into(),
                    label: format!("Block Deleted · {bid_str}"),
                    text: format!(
                        "<context_delta block_id=\"{bid_str}\" status=\"deleted\">\nReferenced live block was deleted (earlier pointer snapshot remains in history).\n</context_delta>"
                    ),
                    scope: "block".into(),
                    target_key: bid_str,
                    seen_hash: "__deleted__".into(),
                    comments_hash: String::new(),
                    meta: json!({ "deleted": true }),
                });
            }
        }
    }

    Ok(pending)
}

pub fn preview_dynamic_observations(
    conn: &rusqlite::Connection,
    bid: BranchId,
) -> Result<Vec<(String, String, String)>> {
    Ok(collect_pending_observations(conn, bid)?
        .into_iter()
        .map(|p| (p.category, p.label, p.text))
        .collect())
}

fn inject_dynamic_observations(tx: &mut store::DbTx<'_>, bid: BranchId) -> Result<()> {
    use rusqlite::OptionalExtension as _;
    use serde_json::Value;

    let Some(mut head) = branch(tx, bid)?.head_commit_id else {
        return Ok(());
    };
    // Bind input `context_pointers` for any steered user message commit referencing `block://blk_...`
    // that arrived via `pending_inputs` while the branch was running.
    if let Ok(Some((ckind, Some(item_id)))) = tx
        .prepare_cached("SELECT kind, item_id FROM commits WHERE id=?1")
        .and_then(|mut st| {
            st.query_row([head], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<crate::id::ItemId>>(1)?))
            })
            .optional()
        })
        && ckind == "message_item"
        && let Ok(Some((ikind, payload_str))) = tx
            .prepare_cached("SELECT kind, payload FROM items WHERE id=?1")
            .and_then(|mut st| {
                st.query_row([item_id], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })
                .optional()
            })
        && ikind == "user_message"
        && let Ok(val) = serde_json::from_str::<Value>(&payload_str)
    {
        let mut referenced = Vec::new();
        if let Some(arr) = val.get("content").and_then(Value::as_array) {
            for part in arr {
                if let Some(txt) = part.get("text").and_then(Value::as_str) {
                    for blk_id in crate::blocks::extract_markdown_block_ids(txt) {
                        if !referenced.contains(&blk_id) {
                            referenced.push(blk_id);
                        }
                    }
                }
            }
        }
        for blk_id in referenced {
            let already_tracked: bool = tx
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM branch_observations WHERE branch_id=?1 AND scope='block' AND target_key=?2)",
                )?
                .query_row(rusqlite::params![bid, blk_id.as_str()], |r| r.get(0))
                .unwrap_or(false);
            if !already_tracked
                && let Ok(blk) = crate::blocks::get_block(tx.conn, blk_id)
                && let Ok(ptr_id) = crate::id::PointerId::new()
                && let Ok((snap_payload, snap_hash, chash)) =
                    crate::blocks::build_block_snapshot_payload(tx.conn, blk.id, ptr_id, None)
            {
                let snap_cid = crate::graph::insert_commit(
                    tx,
                    "context_snapshot",
                    &[head],
                    &snap_payload,
                    true,
                    Some(bid),
                    None,
                )?;
                crate::blocks::insert_context_pointer(
                    tx,
                    ptr_id,
                    snap_cid,
                    "in",
                    blk.id,
                    &blk.kind,
                    &blk.title,
                    &snap_payload,
                    &snap_hash,
                    &chash,
                )?;
                crate::graph::rematerialize_branch_observations(tx.conn, bid, snap_cid)?;
                head = snap_cid;
            }
        }
    }

    let pending = collect_pending_observations(tx.conn, bid)?;
    if pending.is_empty() {
        return Ok(());
    }
    let only_skills = pending.len() == 1 && pending[0].category == "skills";
    let snapshot_type = if only_skills {
        "skills_catalog"
    } else {
        "observation_delta"
    };
    let combined = if pending.len() > 1 && pending.iter().all(|p| p.category == "delta") {
        let inner = pending
            .iter()
            .map(|p| p.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        format!(
            "<context_delta merged=\"{}\">\n{inner}\n</context_delta>",
            pending.len()
        )
    } else {
        pending
            .iter()
            .map(|p| p.text.as_str())
            .collect::<Vec<_>>()
            .join("\n\n")
    };
    let payload = json!({
        "snapshot_type": snapshot_type,
        "content": [{ "type": "text", "text": combined }],
    });
    let cid = crate::graph::insert_commit(
        tx,
        "context_snapshot",
        &[head],
        &payload,
        true,
        Some(bid),
        None,
    )?;
    for obs in pending {
        crate::blocks::record_commit_observation(
            tx,
            cid,
            &obs.scope,
            &obs.target_key,
            &obs.seen_hash,
            &obs.comments_hash,
            &obs.meta,
        )?;
    }
    crate::graph::rematerialize_branch_observations(tx.conn, bid, cid)?;
    Ok(())
}

/// Scans an assistant message for `block://blk_...` links and automatically binds one-shot
/// output `context_pointers` (`direction = "out"`) on `commit_id` so subsequent edits or comments
/// on those blocks trigger `<context_delta>` notifications on the next turn.
pub(crate) fn bind_output_block_pointers(
    tx: &mut store::DbTx<'_>,
    bid: BranchId,
    commit_id: crate::id::CommitId,
    item: &serde_json::Value,
) -> Result<()> {
    let mut text = String::new();
    if let Some(arr) = item.get("content").and_then(serde_json::Value::as_array) {
        for part in arr {
            if let Some(t) = part.get("text").and_then(serde_json::Value::as_str) {
                text.push_str(t);
                text.push('\n');
            }
        }
    } else if let Some(s) = item.get("content").and_then(serde_json::Value::as_str) {
        text.push_str(s);
    }
    if !text.contains("block://") {
        return Ok(());
    }
    let blk_ids = crate::blocks::extract_markdown_block_ids(&text);
    if blk_ids.is_empty() {
        return Ok(());
    }
    let mut created = 0usize;
    for blk_id in blk_ids {
        let Ok(block) = crate::blocks::get_block(tx.conn, blk_id) else {
            continue;
        };
        let ptr_id = crate::id::PointerId::new()?;
        let Ok((snap_payload, live_hash, comments_hash)) =
            crate::blocks::build_block_snapshot_payload(tx.conn, blk_id, ptr_id, None)
        else {
            continue;
        };
        crate::blocks::insert_context_pointer(
            tx,
            ptr_id,
            commit_id,
            "out",
            blk_id,
            &block.kind,
            &block.title,
            &snap_payload,
            &live_hash,
            &comments_hash,
        )?;
        created += 1;
    }
    if created > 0 {
        crate::graph::rematerialize_branch_observations(tx.conn, bid, commit_id)?;
    }
    Ok(())
}

fn ensure_not_deleted(conn: &rusqlite::Connection, bid: BranchId) -> Result<()> {
    if conn
        .prepare_cached("SELECT deleted FROM branches WHERE id=?")?
        .query_row([bid], |r| r.get::<_, bool>(0))?
    {
        return Err(Error::conflict("branch deleted"));
    }
    Ok(())
}

fn persist_step_state(
    conn: &mut store::DbTx<'_>,
    bid: BranchId,
    state: &str,
    err_override: &str,
) -> Result<i64> {
    let now = crate::utc::now_ms();
    if matches!(state, "idle" | "paused") {
        let status_ts = conn.tick_hlc()?;
        let rev = crate::cluster::ledger::next_catalog_rev(conn)?;
        conn.prepare_cached(
            "UPDATE branches
             SET status=?2,
                 last_error=CASE WHEN ?2='paused' THEN coalesce(nullif(?6,''), nullif(local_error,''), last_error) ELSE '' END,
                 local_status=NULL,
                 local_error='',
                 updated_at=max(updated_at,?3),
                 status_ts=?4,
                 sync_rev=?5
             WHERE id=?1",
        )?
        .execute((bid, state, now, status_ts, rev, err_override))?;
        conn.stage_catalog();
    } else {
        conn.set_branch_local_status(bid, "running", "", now)?;
    }
    Ok(now)
}

fn finalize_run_state(
    s: &mut Store,
    bid: BranchId,
    run_gen: u64,
    state: &str,
    now: i64,
) -> Result<()> {
    if s.active.get(&bid).is_some_and(|c| c.run_gen == run_gen) {
        s.active.remove(&bid);
    }
    if state == "idle" {
        s.refresh_local_presence_with(bid, BranchStatus::Idle, "", now);
        s.notify_status(bid, "idle", "", now);
    } else {
        s.refresh_local_presence(bid);
        let info = branch(&s.conn, bid)?;
        s.notify_status(bid, state, &info.last_error, now);
    }
    s.publish_global("graph.changed", json!({"branch_id": bid}));
    Ok(())
}

async fn finish_fallback_report(
    db: &store::Db,
    report: Option<Arc<Mutex<calls::Report>>>,
    call_id: crate::id::CallId,
    finished_at: i64,
) {
    if let Some(report) = report {
        let _ = db
            .call(move |s| {
                report
                    .lock()
                    .unwrap()
                    .finish(&mut s.tx(), call_id, "succeeded", None, finished_at)
            })
            .await;
    }
}

fn pause_failed_run(s: &mut Store, bid: BranchId, control: &Control, problem: Error) -> Result<()> {
    let Ok(current) = branch(&s.conn, bid) else {
        return Ok(());
    };
    if current.status == BranchStatus::Paused {
        s.notify_status(bid, "paused", &current.last_error, current.updated_at);
        return Ok(());
    }
    let reason = if control.soft.is_cancelled() {
        current.last_error
    } else {
        problem.1
    };
    s.status(bid, "paused", &reason)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "lowercase")]
enum PauseMode {
    #[default]
    Soft,
    Hard,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pause {
    #[serde(default)]
    mode: PauseMode,
}
pub async fn pause(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(q): Query<Pause>,
) -> Result<Json<Branch>> {
    app.exec
        .pause_run(&app, bid, matches!(q.mode, PauseMode::Hard))
        .await
        .map(Json)
}

impl App {
    pub async fn pause_local(&self, bid: BranchId, hard: bool) -> Result<Branch> {
        self.db
            .call(move |s| {
                let current = branch(&s.conn, bid)?;
                if current.status != BranchStatus::Paused {
                    request_pause(s, bid, hard, "paused by user")?;
                } else if hard {
                    crate::codemode::stop_branch(s, bid);
                    s.refresh_local_presence(bid);
                }
                Ok(s.branch_view(branch(&s.conn, bid)?))
            })
            .await
    }
}
fn request_pause(s: &mut Store, bid: BranchId, hard: bool, reason: &str) -> Result<()> {
    s.pending_wakes.remove(&bid);
    if let Some(control) = s.active.get(&bid).cloned() {
        if !control.soft.is_cancelled() {
            s.status(bid, "pausing", reason)?;
            control.soft.cancel();
        }
        if hard {
            control.hard.cancel();
            crate::codemode::stop_branch(s, bid);
        }
    } else {
        s.status(bid, "paused", reason)?;
        if hard {
            crate::codemode::stop_branch(s, bid);
        }
    }
    s.wake_waiters(bid);
    Ok(())
}

impl App {
    pub async fn shutdown(&self) -> Result<()> {
        self.db
            .call(|s| {
                s.closing = true;
                crate::codemode::shutdown_tasks(s, false)?;
                for bid in s.active.keys().copied().collect::<Vec<_>>() {
                    request_pause(s, bid, false, "daemon shutting down")?;
                }
                Ok(())
            })
            .await?;
        self.stopping.cancel();
        self.extensions.shutdown();
        self.workers.close();
        if tokio::time::timeout(Duration::from_secs(5), self.workers.wait())
            .await
            .is_err()
        {
            self.db
                .call(|s| {
                    crate::codemode::shutdown_tasks(s, true)?;
                    for c in s.active.values() {
                        c.hard.cancel();
                    }
                    Ok(())
                })
                .await?;
            if tokio::time::timeout(Duration::from_secs(5), self.workers.wait())
                .await
                .is_err()
            {
                tracing::warn!("shutdown deadline reached with unfinished work");
            }
        }
        crate::mcp::close(&self.db).await
    }

    fn spawn_handoff(&self, bid: BranchId, target_node: String) {
        let app = self.clone();
        self.workers.spawn(async move {
            // Let the settling run frame drop its RunClaim and let PresenceSync propagate
            // before asking the remote peer to acquire occupancy for this branch.
            let backoffs = [120u64, 250, 450, 800, 1200];
            for (idx, delay_ms) in backoffs.into_iter().enumerate() {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                match app.exec.start_run(&app, bid, Some(target_node.clone())).await {
                    Ok(_) => return,
                    Err(e)
                        if e.0 == axum::http::StatusCode::CONFLICT
                            && idx + 1 < backoffs.len() =>
                    {
                        tracing::debug!(
                            %bid,
                            target = %target_node,
                            attempt = idx + 1,
                            error = %e,
                            "graceful migration handoff waiting for occupancy release"
                        );
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(%bid, target = %target_node, error = %e, "graceful migration remote handoff failed");
                        return;
                    }
                }
            }
        });
    }

    async fn run(self, bid: BranchId, control: Control) {
        let outcome = self.run_loop(bid, &control).await;
        if let Err(problem) = outcome {
            let settled = self
                .db
                .call(move |s| {
                    if s.active
                        .get(&bid)
                        .is_none_or(|run| run.run_gen != control.run_gen)
                    {
                        return Ok(());
                    }
                    s.active.remove(&bid);
                    let result = pause_failed_run(s, bid, &control, problem);
                    s.refresh_local_presence(bid);
                    result
                })
                .await;
            if let Err(err) = settled {
                tracing::error!(%bid, error = %err, "cannot pause branch");
            }
        }
    }

    async fn run_loop(&self, bid: BranchId, control: &Control) -> Result<()> {
        let mut retries = 0;
        let mut overflow_retries = 0u32;
        let mut attempt = 0u64;
        let mut prior_retries: Vec<calls::RetryRecord> = Vec::new();
        let mut retry_body: Option<model::CachedBody> = None;
        let run_gen = control.run_gen;
        loop {
            // Phase 1: ingest pending inputs and verify the branch still needs a model call.
            let soft_pre = control.soft.clone();
            let pre_needed = self
                .db
                .write_for_run(
                    bid,
                    run_gen,
                    move |conn| {
                        if soft_pre.is_cancelled() {
                            return Err(Error::conflict("paused"));
                        }
                        ensure_not_deleted(conn, bid)?;
                        store::take_pending(conn, bid)?;
                        if !store::needs_model(conn, bid)? {
                            let now = crate::utc::now_ms();
                            conn.set_branch_durable_status(bid, "idle", "", now)?;
                            return Ok(Err(now));
                        }
                        Ok(Ok(()))
                    },
                    move |s, outcome| match outcome {
                        Ok(()) => Ok(true),
                        Err(now) => {
                            finalize_run_state(s, bid, run_gen, "idle", now)?;
                            Ok(false)
                        }
                    },
                )
                .await?;
            if !pre_needed {
                return Ok(());
            }

            // Phase 2: L2 `before_step` lifecycle hooks (fail-open, outside DB write lock).
            if let Err(e) = self.extensions.run_before_step(self, bid).await {
                tracing::warn!(%bid, error = %e, "before_step extension hooks failed");
            }

            // Phase 3: ingest any events emitted by `before_step` and begin the LLM call.
            enum BeginOutcome {
                Input(Box<model::Input>),
                Idle(i64),
            }
            let soft = control.soft.clone();
            crate::vfs::ensure_skills_md_blobs(self).await;
            let ceiling = self.cluster.net.local_cap_ceiling().clone();
            let input = self
                .db
                .write_for_run(
                    bid,
                    run_gen,
                    move |conn| {
                        if soft.is_cancelled() {
                            return Err(Error::conflict("paused"));
                        }
                        ensure_not_deleted(conn, bid)?;
                        store::take_pending(conn, bid)?;
                        // A queued message can be withdrawn before this worker takes it.
                        if !store::needs_model(conn, bid)? {
                            let now = crate::utc::now_ms();
                            conn.set_branch_durable_status(bid, "idle", "", now)?;
                            return Ok(BeginOutcome::Idle(now));
                        }
                        // Zero-cache-busting dynamic observations: inject initial global skills catalog
                        // once per branch, plus compact delta notices whenever `/skills/` or referenced
                        // live blocks changed since last seen by this branch.
                        inject_dynamic_observations(conn, bid)?;
                        let end = store::max_context_position(conn, bid)?;
                        let input = calls::begin(conn, bid, end, &ceiling)?;
                        Ok(BeginOutcome::Input(Box::new(input)))
                    },
                    move |s, outcome| match outcome {
                        BeginOutcome::Input(input) => Ok(Some(*input)),
                        BeginOutcome::Idle(now) => {
                            finalize_run_state(s, bid, run_gen, "idle", now)?;
                            Ok(None)
                        }
                    },
                )
                .await?;
            let Some(mut input) = input else {
                return Ok(());
            };

            // Phase 4: L2 `transform_context` hooks (injects ephemeral_tail without breaking cache).
            match self
                .extensions
                .run_transform_context(self, bid, &input.model)
                .await
            {
                Ok(tail) => input.ephemeral_tail = tail,
                Err(e) => {
                    tracing::warn!(%bid, error = %e, "transform_context extension hooks failed");
                }
            }
            attempt += 1;
            let call_id = input.call_id;
            let call_started_ms = crate::utc::now_ms();
            let attempt_started = std::time::Instant::now();
            self.streams.start_call(bid, call_id);
            let mut output = model::Output {
                current_head: input.head,
                ..Default::default()
            };
            let has_null_att = self.exec.presence().has_null_attachments();
            let streamed = tokio::select! {
                biased;
                _ = control.hard.cancelled() => Err(Failure::Cancelled),
                result = async {
                    if has_null_att {
                        self.cluster
                            .ensure_branch_attachments(bid)
                            .await
                            .map_err(Failure::Fatal)?;
                    }
                    self.stream(
                        bid,
                        input,
                        &mut output,
                        &control.hard,
                        run_gen,
                        &mut retry_body,
                    )
                    .await
                } => result,
            };
            let finished_at = crate::utc::now_ms();
            let attempt_elapsed_ms =
                i64::try_from(attempt_started.elapsed().as_millis()).unwrap_or(i64::MAX);
            let last_http_status = output.report.http_status;
            let mut report = std::mem::take(&mut output.report);
            report.attach_retries(&prior_retries);
            if streamed.is_ok()
                && let Some(cache_diff) = crate::media::record_cache_diff(
                    bid,
                    call_started_ms,
                    finished_at,
                    &output.slot_hashes,
                )
            {
                let obj = report.metrics.get_or_insert_with(|| json!({}));
                if let Some(map) = obj.as_object_mut() {
                    map.insert("cache_diff".into(), cache_diff);
                }
            }
            // The buffered terminal reply and its billing record can commit together.
            let final_report = if streamed.is_ok() && output.final_item.is_some() {
                Some(Arc::new(Mutex::new(report)))
            } else {
                let (status, reason): (&str, Option<String>) = match &streamed {
                    Ok(()) => ("succeeded", None),
                    Err(Failure::Cancelled) => {
                        ("cancelled", Some("request cancelled locally".into()))
                    }
                    Err(Failure::Transient { message, .. }) => (
                        "failed",
                        Some(calls::truncate_utf8(
                            message,
                            calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                        )),
                    ),
                    Err(Failure::Fatal(err)) => (
                        "failed",
                        Some(calls::truncate_utf8(
                            &err.1,
                            calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                        )),
                    ),
                };
                self.db
                    .call(move |s| {
                        report.finish(&mut s.tx(), call_id, status, reason.as_deref(), finished_at)
                    })
                    .await?;
                None
            };
            let fallback_report = final_report.clone();
            // Tool writes outlive a transient upstream disconnect. Publish only once all finish.
            while let Some(result) = output.tasks.join_next().await {
                if let Err(err) = result.unwrap_or_else(|e| Err(Error::internal(e.to_string()))) {
                    self.streams.clear_call(bid, call_id, true);
                    output.tasks.shutdown().await;
                    finish_fallback_report(&self.db, fallback_report, call_id, finished_at).await;
                    return Err(err);
                }
            }
            let interrupted = control.hard.is_cancelled() && output.final_item.is_none();
            if streamed.is_err() || interrupted {
                self.streams.clear_call(bid, call_id, true);
            }
            let mut step_head = output.current_head;
            // A call may have reached the store just as the stream was cancelled, before spawn.
            if interrupted || (output.tools && streamed.is_err()) {
                self.db
                    .call(move |s| {
                        if s.active.get(&bid).is_none_or(|run| run.run_gen != run_gen) {
                            return Ok(());
                        }
                        let missing = s.transaction(|tx| {
                            if tx
                                .prepare_cached("SELECT deleted FROM branches WHERE id=?")?
                                .query_row([bid], |r| r.get::<_, bool>(0))?
                            {
                                return Ok(Vec::new());
                            }
                            let (missing, _) = store::publish_tools(
                                tx,
                                bid,
                                interrupted,
                                Some(call_id),
                                Some(step_head),
                            )?;
                            Ok(missing)
                        })?;
                        for id in missing {
                            s.item_saved(bid, id)?;
                        }
                        Ok(())
                    })
                    .await?;
            }
            if interrupted {
                return Err(Error::conflict("paused"));
            }
            match streamed {
                Err(Failure::Transient {
                    message: reason,
                    retry_after,
                }) if retries < 3 => {
                    retries += 1;
                    let base_ms = 1000u64 << (retries - 1); // 1s, 2s, 4s
                    let mut rand_bytes = [0u8; 4];
                    let _ = getrandom::fill(&mut rand_bytes);
                    let rand_val = u32::from_le_bytes(rand_bytes) as u64;
                    let backoff_ms = match retry_after {
                        Some(ra) => {
                            let ra_ms = (ra.as_millis() as u64).min(60_000);
                            let jitter = rand_val % 250;
                            ra_ms.max(base_ms).saturating_add(jitter).min(60_000) as i64
                        }
                        None => {
                            let jitter = rand_val % (base_ms / 2).max(1);
                            base_ms.saturating_add(jitter) as i64
                        }
                    };
                    prior_retries.push(calls::RetryRecord {
                        attempt: retries as u32,
                        reason: calls::truncate_utf8(&reason, 256),
                        http_status: last_http_status,
                        elapsed_ms: attempt_elapsed_ms,
                        backoff_ms,
                    });
                    self.streams.publish_branch(
                        bid,
                        "attempt.retry",
                        json!({"attempt":attempt,"reason":reason,"backoff_ms":backoff_ms}),
                    );
                    tokio::select! {_=control.soft.cancelled()=>return Err(Error::conflict("paused")),_=tokio::time::sleep(Duration::from_millis(backoff_ms as u64))=>()}
                    continue;
                }
                Err(Failure::Transient {
                    message: reason, ..
                }) => {
                    return Err(Error::internal(format!("retry limit reached: {reason}")));
                }
                Err(Failure::Cancelled) => return Err(Error::conflict("paused")),
                Err(Failure::Fatal(err)) => {
                    if overflow_retries < 2 && is_context_overflow_error(&err.1) {
                        match self
                            .extensions
                            .run_on_context_overflow(self, bid, &err.1)
                            .await
                        {
                            Ok(true) => {
                                overflow_retries += 1;
                                retry_body = None;
                                tracing::info!(%bid, overflow_retries, "extension handled context overflow; retrying step");
                                continue;
                            }
                            Ok(false) => {}
                            Err(e) => {
                                tracing::warn!(%bid, error = %e, "on_context_overflow hook failed");
                            }
                        }
                    }
                    return Err(err);
                }
                Ok(()) if !output.answer && !output.tools => {
                    self.streams.clear_call(bid, call_id, true);
                    return Err(Error::internal(
                        "model completed without an answer or tool call",
                    ));
                }
                Ok(()) => (),
            }
            retries = 0;
            overflow_retries = 0;
            prior_retries.clear();
            retry_body = None;
            let tools = output.tools;
            let final_output_index = output.final_output_index;
            let soft = control.soft.clone();
            let will_settle = !tools && !soft.is_cancelled();
            let (stopped, committed_state) = match self
                .db
                .write_for_run(
                    bid,
                    run_gen,
                    move |conn| {
                        ensure_not_deleted(conn, bid)?;
                        if tools {
                            // If a codemode extension attached a custom/checkpoint commit onto head_commit_id
                            // during this step, link tool outputs linearly after it to avoid forking.
                            if let Ok(br_now) = branch(conn, bid)
                                && let Some(cur_h) = br_now.head_commit_id
                                && Some(cur_h) != step_head
                                && let Ok(Some(kind)) = conn
                                    .prepare_cached("SELECT kind FROM commits WHERE id=?1")
                                    .and_then(|mut st| {
                                        rusqlite::OptionalExtension::optional(
                                            st.query_row(rusqlite::params![cur_h], |r| {
                                                r.get::<_, String>(0)
                                            }),
                                        )
                                    })
                                && matches!(kind.as_str(), "meta_marker" | "checkpoint")
                            {
                                step_head = Some(cur_h);
                            }
                            let (_, next_head) = store::publish_tools(
                                conn,
                                bid,
                                false,
                                Some(call_id),
                                Some(step_head),
                            )?;
                            step_head = next_head;
                        }
                        if let Some(report) = final_report {
                            report.lock().unwrap().finish(conn, call_id, "succeeded", None, finished_at)?;
                        }
                        let saved = if let Some(item) = output.final_item {
                            let (id, next_head) = store::add_context_item_at(
                                conn,
                                bid,
                                "assistant_message",
                                &item,
                                call_id,
                                Some(step_head),
                            )?;
                            if let Some(cid) = next_head {
                                bind_output_block_pointers(conn, bid, cid, &item)?;
                            }
                            step_head = next_head;
                            Some(id)
                        } else {
                            None
                        };
                        let has_pending = store::has_pending(conn, bid)?;
                        if will_settle && !has_pending {
                            // Hold status as running while `before_settle` hooks execute outside DB lock.
                            let now = crate::utc::now_ms();
                            conn.set_branch_local_status(bid, "running", "", now)?;
                            return Ok((saved, "settling", now));
                        }
                        let loop_guard_reason = if tools && !soft.is_cancelled() {
                            let streak = store::recent_tool_streak(conn, bid)?;
                            let count = streak.repeat.max(streak.error);
                            if count >= store::LOOP_STOP_THRESHOLD {
                                let kind = match (
                                    streak.repeat >= store::LOOP_STOP_THRESHOLD,
                                    streak.error >= store::LOOP_STOP_THRESHOLD,
                                ) {
                                    (true, true) => "repeated and failing",
                                    (false, true) => "failing",
                                    (true, false) => "repeated",
                                    (false, false) => unreachable!(),
                                };
                                Some(format!(
                                    "anti-loop guard: {count} consecutive {kind} tool steps; review the trace and resume when ready"
                                ))
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        let state = if soft.is_cancelled() || loop_guard_reason.is_some() {
                            "paused"
                        } else if tools || has_pending {
                            "running"
                        } else {
                            "idle"
                        };
                        if !tools
                            && state != "running"
                            && let Some(h) = step_head
                        {
                            crate::cluster::ledger::mark_turn_settled_commit(conn, bid, h)?;
                        }
                        let now = persist_step_state(
                            conn,
                            bid,
                            state,
                            loop_guard_reason.as_deref().unwrap_or(""),
                        )?;
                        Ok((saved, state, now))
                    },
                    move |s, (saved, state, now)| {
                        if let Some(id) = saved {
                            s.item_saved(bid, id)?;
                        }
                        let stopped = !matches!(state, "running" | "settling");
                        if stopped {
                            finalize_run_state(s, bid, run_gen, state, now)?;
                        } else {
                            s.publish_global("graph.changed", json!({"branch_id": bid}));
                        }
                        Ok((stopped, state))
                    },
                )
                .await
            {
                Ok(res) => res,
                Err(err) => {
                    finish_fallback_report(&self.db, fallback_report, call_id, finished_at).await;
                    return Err(err);
                }
            };
            if let Some(idx) = final_output_index {
                self.streams.finish_item(bid, call_id, idx);
            }
            self.streams.clear_call(bid, call_id, true);

            if committed_state == "settling" {
                let settle_out = self
                    .extensions
                    .run_before_settle(self, bid)
                    .await
                    .unwrap_or_default();
                let handoff_target = settle_out.handoff_node.clone();
                let continue_req = settle_out.continue_run;
                let soft_fin = control.soft.clone();
                let (fin_stopped, fin_state) = self
                    .db
                    .write_for_run(
                        bid,
                        run_gen,
                        move |conn| {
                            ensure_not_deleted(conn, bid)?;
                            let cur_br = branch(conn, bid)?;
                            let state = if soft_fin.is_cancelled() {
                                "paused"
                            } else if handoff_target.is_some() {
                                "idle"
                            } else if continue_req || store::has_pending(conn, bid)? {
                                "running"
                            } else {
                                "idle"
                            };
                            if state != "running"
                                && let Some(h) = cur_br.head_commit_id
                            {
                                crate::cluster::ledger::mark_turn_settled_commit(conn, bid, h)?;
                            }
                            let now = persist_step_state(conn, bid, state, "")?;
                            Ok((state, now))
                        },
                        move |s, (state, now)| {
                            if state != "running" {
                                finalize_run_state(s, bid, run_gen, state, now)?;
                            }
                            Ok((state != "running", state))
                        },
                    )
                    .await?;
                if fin_stopped {
                    self.extensions.spawn_after_turn(
                        self.clone(),
                        bid,
                        json!({
                            "call_id": call_id,
                            "status": fin_state,
                            "handoff_node": settle_out.handoff_node,
                        }),
                    );
                    if let Some(target_node) = settle_out.handoff_node {
                        self.spawn_handoff(bid, target_node);
                    }
                    return Ok(());
                }
            } else if stopped {
                self.extensions.spawn_after_turn(
                    self.clone(),
                    bid,
                    json!({ "call_id": call_id, "status": committed_state }),
                );
                return Ok(());
            }
        }
    }
}

fn is_context_overflow_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("context_length_exceeded")
        || lower.contains("maximum context length")
        || lower.contains("prompt is too long")
        || lower.contains("input is too long")
        || lower.contains("too many tokens")
        || lower.contains("exceeds the maximum number of tokens")
        || lower.contains("context window")
        || lower.contains("context_length")
}
