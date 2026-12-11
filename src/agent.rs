use crate::{
    App, Error, Json, Query, Result, calls,
    id::{BranchId, HistoryId, MessageId},
    model::{self, Failure},
    store::{self, Branch, BranchStatus, Store, branch},
};
use axum::{
    body::Bytes,
    extract::{Path, State},
};
use serde::{Deserialize, Serialize};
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
    Worker(Vec<MessageId>, i64, Option<Box<model::Input>>),
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StartRunBody {
    #[serde(default)]
    node: Option<String>,
    #[serde(default)]
    plan_id: Option<crate::id::PlanId>,
    #[serde(default)]
    preview_fingerprint: Option<String>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct RunAnchor {
    head: Option<MessageId>,
    pending: Vec<crate::id::InboxId>,
    selection: String,
    destination: String,
}
impl RunAnchor {
    pub fn read(conn: &rusqlite::Connection, bid: BranchId) -> Result<Self> {
        let (selection,destination):(String,String)=conn.query_row("SELECT json_array(b.selection_ts,b.attached_extensions_ts,b.directory_ts,m.id,m.model_key,p.protocol),p.base_url FROM branches b JOIN llm_models m ON m.id=b.model_id JOIN llm_providers p ON p.id=m.provider_id WHERE b.id=? AND b.deleted=0 AND p.archived_at IS NULL AND m.archived_at IS NULL",[bid],|r|Ok((r.get(0)?,r.get(1)?)))?;
        Ok(Self {
            head: crate::graph::single_head(conn, bid)?,
            pending: store::pending_ids(conn, bid)?,
            selection,
            destination: blake3::hash(destination.as_bytes()).to_hex().to_string(),
        })
    }
}
tokio::task_local! {pub(crate) static REMOTE_ANCHOR:RunAnchor;}

#[derive(Clone)]
struct StartIntent {
    selection: crate::plans::Selection,
    principal: String,
    accepted: Arc<std::sync::atomic::AtomicBool>,
}
tokio::task_local! {static START_INTENT:StartIntent;}

/// 启动或恢复分支执行
///
/// 分支需要可用模型；没有待处理工作时返回当前分支。
pub async fn start_branch(app: &App, bid: BranchId, node: Option<String>) -> Result<Branch> {
    crate::delegation::current()?
        .checked(app)
        .await?
        .require_exec()?;
    if node.is_none() && app.exec.presence().known_peer_count() == 0 {
        match app.start_local_checked(bid, true).await {
            Err(err) if crate::cluster::exec::is_membership_changed_err(&err) => {}
            other => return other,
        }
    }
    app.exec.start_run(app, bid, node).await
}

pub async fn start_branch_as(
    app: &App,
    bid: BranchId,
    node: Option<String>,
    principal: String,
) -> Result<Branch> {
    let intent = StartIntent {
        selection: Default::default(),
        principal,
        accepted: Arc::default(),
    };
    START_INTENT
        .scope(intent, start_branch(app, bid, node))
        .await
}

pub async fn start(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    principal: crate::media::MediaPrincipal,
    body: Bytes,
) -> Result<Json<Branch>> {
    let req: StartRunBody = if body.is_empty() {
        StartRunBody::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| Error::bad(e.to_string()))?
    };
    let actor = principal.0.clone();
    app.db
        .call(move |s| crate::blobs::require_workspace_write(&s.conn, &actor))
        .await?;
    let selection = crate::plans::Selection {
        plan_id: req.plan_id,
        preview_fingerprint: req.preview_fingerprint,
    };
    if selection.plan_id.is_some() && selection.preview_fingerprint.is_some() {
        return Err(Error::bad("specify plan_id or preview_fingerprint"));
    }
    if selection.reviewed()
        && let Some(target) = req.node.clone()
    {
        app.db
            .call(move |s| {
                match crate::cluster::identity::resolve_node_target(&s.conn, target.trim()) {
                    Ok(crate::cluster::identity::ResolvedNode::Local { .. }) => Ok(()),
                    Ok(_) => Err(Error::conflict(
                        "reviewed plan must be sent on its originating node",
                    )),
                    Err((_, e)) => Err(Error::bad(e)),
                }
            })
            .await?;
    }
    let intent = StartIntent {
        selection,
        principal: principal.0,
        accepted: Arc::default(),
    };
    let result = START_INTENT
        .scope(intent.clone(), start_branch(&app, bid, req.node))
        .await?;
    if intent.selection.reviewed() && !intent.accepted.load(std::sync::atomic::Ordering::Acquire) {
        return Err(Error::conflict("branch already running"));
    }
    Ok(Json(result))
}

impl App {
    pub fn wake(&self, bid: BranchId, ticket: HistoryId) {
        let app = self.clone();
        self.workers.spawn(crate::delegation::inherit(async move {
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
                                | axum::http::StatusCode::FORBIDDEN
                                | axum::http::StatusCode::GATEWAY_TIMEOUT
                                | axum::http::StatusCode::CONFLICT
                        );
                        if !s.closing
                            && branch(&s.conn, bid)?.status == BranchStatus::Idle
                            && store::has_pending(&s.conn, bid, &s.ceiling)?
                        {
                            let msg = crate::calls::truncate_utf8(
                                &e.to_string(),
                                crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                            );
                            if can_sync_pause {
                                s.status(bid, "paused", &msg)?;
                            } else if s.presence.remote_owner(bid).is_none() {
                                let now = crate::utc::now_ms();
                                let _ = s.transaction(|tx|tx.set_branch_local_status(bid, "paused", &msg));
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
        }));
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
        ticket: HistoryId,
        verify_standalone: bool,
    ) -> Result<Branch> {
        self.start_worker_inner(bid, Some(ticket), verify_standalone)
            .await
    }

    async fn start_worker_inner(
        &self,
        bid: BranchId,
        ticket: Option<HistoryId>,
        verify_standalone: bool,
    ) -> Result<Branch> {
        crate::delegation::current()?
            .checked(self)
            .await?
            .require_exec()?;
        let automatic = ticket.is_some();
        if automatic && self.exec.presence().remote_owner(bid).is_some() {
            return self
                .db
                .call(move |s| Ok(s.branch_view(branch(&s.conn, bid)?)))
                .await;
        }
        let intent = START_INTENT.try_with(Clone::clone).ok();
        let principal = intent
            .as_ref()
            .map(|i| i.principal.clone())
            .unwrap_or_else(|| {
                if automatic {
                    "inbox_wake".into()
                } else {
                    "user".into()
                }
            });
        let selection = intent
            .as_ref()
            .map(|i| i.selection.clone())
            .unwrap_or_default();
        let prepared = if selection.reviewed() {
            self.db
                .call(move |s| {
                    if s.active.contains_key(&bid) {
                        Err(Error::conflict("branch already running"))
                    } else {
                        Ok(())
                    }
                })
                .await?;
            Some(crate::plans::prepare(self, bid, &selection).await?)
        } else {
            None
        };
        let review_fingerprint = prepared.as_ref().map(|plan| plan.fingerprint().to_owned());
        let ceiling = self.cluster.net.local_cap_ceiling().clone();
        let anchor = REMOTE_ANCHOR.try_with(Clone::clone).ok();
        let requested_by = principal.clone();
        let worker = self.clone();
        let result = self
            .db
            .start_write(
                bid,
                ticket,
                move |conn, active| {
                    if let Some(anchor) = anchor
                        && anchor != RunAnchor::read(conn, bid)?
                    {
                        return Err(Error::conflict("remote input changed since start request"));
                    }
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
                            || !store::has_pending(conn, bid, conn.ceiling)?)
                    {
                        return Ok((current, StartEffect::None));
                    }
                    let model_id = current.model_id;
                    crate::catalog::available_capabilities(conn, model_id)?;
                    if current.status == BranchStatus::Pausing {
                        return Err(Error::conflict("branch is pausing"));
                    }
                    if active {
                        if selection.reviewed() {
                            return Err(Error::conflict("branch already running"));
                        }
                        return Ok((current, StartEffect::None));
                    }
                    if !crate::cluster::ledger::branch_complete(conn, bid)? {
                        return Err(Error::conflict(
                            "branch commit history is incomplete locally; sync before running",
                        ));
                    }
                    let unfinished = store::needs_model(conn, bid)?;
                    let now = crate::utc::now_ms();
                    if !unfinished && !store::has_pending(conn, bid, conn.ceiling)? {
                        if let Some(plan) = &prepared {
                            plan.verify_for_start(conn, bid, &ceiling)?;
                            return Err(Error::conflict("branch has no pending model input"));
                        }
                        if current.status == BranchStatus::Paused {
                            conn.set_branch_durable_status(bid, "idle", "", now)?;
                            return Ok((branch(conn, bid)?, StartEffect::Idle(now)));
                        }
                        return Ok((current, StartEffect::None));
                    }
                    let mut saved = if unfinished {
                        store::publish_tools(conn, bid, true, None, Some(current.head_message_id))?
                            .0
                    } else {
                        Vec::new()
                    };
                    let first = if let Some(plan) = prepared {
                        let (input, messages) =
                            crate::plans::begin_attempt(conn, bid, plan, &ceiling, &requested_by)?;
                        saved.extend(messages);
                        Some(Box::new(input))
                    } else {
                        None
                    };
                    conn.set_branch_local_status(bid, "running", "")?;
                    Ok((branch(conn, bid)?, StartEffect::Worker(saved, now, first)))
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
                        StartEffect::Worker(saved, updated_at, first) => {
                            if let Some(ref intent) = intent {
                                intent
                                    .accepted
                                    .store(true, std::sync::atomic::Ordering::Release);
                            }
                            publish_saved(s, bid, saved);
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
                            tracker.spawn(crate::delegation::inherit(worker.run(
                                bid,
                                control,
                                first.map(|v| *v),
                                principal,
                            )));
                        }
                    }
                    Ok(s.branch_view(current))
                },
            )
            .await;
        match (result, review_fingerprint) {
            (Err(err), Some(fp)) if crate::plans::is_drift(&err) => {
                Err(crate::plans::drift_details(self, bid, &fp, err).await)
            }
            (result, _) => result,
        }
    }
}

pub(crate) fn append_output(
    tx: &mut store::DbTx<'_>,
    bid: BranchId,
    kind: &str,
    item: &serde_json::Value,
    run: crate::id::RunId,
    head: Option<MessageId>,
) -> Result<(MessageId, Option<MessageId>)> {
    if kind != "assistant_message" && kind != "assistant" {
        return store::add_context_item_at(tx, bid, kind, item, run, Some(head));
    }
    let mut observed = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut note = |text: &str| -> Result<()> {
        if !text.contains("entry://") && !text.contains("vfs://") {
            return Ok(());
        }
        for id in crate::resources::extract_references(tx, text)? {
            if seen.insert(id) {
                if seen.len() > 64 {
                    return Err(Error::bad(
                        "too many workspace references in assistant output",
                    ));
                }
                let resource = match crate::resources::render_resource(tx, id, None) {
                    Ok(r) => r,
                    Err(e) if e.0 == axum::http::StatusCode::NOT_FOUND => continue,
                    Err(e) => return Err(e),
                };
                observed.push(
                    serde_json::from_value(resource.observation())
                        .map_err(|e| Error::internal(e.to_string()))?,
                );
            }
        }
        Ok(())
    };
    if let Some(text) = item["content"].as_str() {
        note(text)?;
    }
    if let Some(parts) = item["content"].as_array() {
        for part in parts {
            if let Some(text) = part.get("text").and_then(serde_json::Value::as_str) {
                note(text)?;
            }
        }
    }
    let id = crate::graph::append_message(tx, bid, head, "assistant", item, &observed, Some(run))?;
    Ok((id, Some(id)))
}

// SQLite commits before these notices. A subscriber disappearing or malformed local
// display data cannot undo an already opened attempt or prevent its worker from running.
fn publish_saved(s: &Store, bid: BranchId, ids: Vec<MessageId>) {
    for id in ids {
        if let Err(err) = s.item_saved(bid, id) {
            tracing::error!(%bid,%id,error=%err,"could not publish committed message");
        }
    }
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
        conn.prepare_cached(
            "UPDATE branches
             SET status=?2,
                 last_error=CASE WHEN ?2='paused' THEN coalesce(nullif(?5,''), nullif(local_error,''), last_error) ELSE '' END,
                 local_status=NULL,
                 local_error='',
                 updated_at=max(updated_at,?3),
                 status_ts=?4
             WHERE id=?1",
        )?
        .execute((bid, state, now, status_ts, err_override))?;
        conn.stage_graph();
    } else {
        conn.set_branch_local_status(bid, "running", "")?;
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
    call_id: crate::id::RunId,
    finished_at: i64,
) {
    if let Some(report) = report {
        let _ = db
            .call(move |s| {
                s.transaction(|tx| {
                    report.lock().unwrap().finish(
                        tx,
                        call_id,
                        "error",
                        Some("upstream completed but local output did not commit"),
                        finished_at,
                    )
                })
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
    if problem.0 == axum::http::StatusCode::FORBIDDEN && !control.soft.is_cancelled() {
        s.transaction(|tx| tx.set_branch_local_status(bid, "paused", &reason))?;
        s.refresh_local_presence(bid);
        s.notify_status(bid, "paused", &reason, crate::utc::now_ms());
        return Ok(());
    }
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
    if !crate::delegation::current()?.can_exec_control {
        return Err(Error::forbidden("exec.control required"));
    }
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
        let mut stopped = self
            .db
            .call(|s| {
                s.closing = true;
                crate::codemode::shutdown_tasks(s, false)?;
                for bid in s.active.keys().copied().collect::<Vec<_>>() {
                    request_pause(s, bid, false, "daemon shutting down")?;
                }
                Ok(())
            })
            .await;
        self.stopping.cancel();
        self.extensions.shutdown();
        self.workers.close();
        if tokio::time::timeout(Duration::from_secs(5), self.workers.wait())
            .await
            .is_err()
        {
            let forced = self
                .db
                .call(|s| {
                    let result = crate::codemode::shutdown_tasks(s, true);
                    for c in s.active.values() {
                        c.hard.cancel();
                    }
                    result
                })
                .await;
            stopped = stopped.and(forced);
            if tokio::time::timeout(Duration::from_secs(5), self.workers.wait())
                .await
                .is_err()
            {
                tracing::warn!("shutdown deadline reached with unfinished work");
            }
        }
        stopped.and(crate::mcp::close(&self.db).await)
    }

    fn spawn_handoff(&self, bid: BranchId, target_node: String) {
        let app = self.clone();
        self.workers.spawn(crate::delegation::inherit(async move {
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
        }));
    }

    async fn run(
        self,
        bid: BranchId,
        control: Control,
        first: Option<model::Input>,
        principal: String,
    ) {
        let outcome = self.run_loop(bid, &control, first, &principal).await;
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

    async fn run_loop(
        &self,
        bid: BranchId,
        control: &Control,
        mut first: Option<model::Input>,
        principal: &str,
    ) -> Result<()> {
        let mut retries = 0;
        let mut overflow_retries = 0u32;
        let mut attempt = 0u64;
        let mut prior_retries: Vec<calls::RetryRecord> = Vec::new();
        let mut retry_plan: Option<crate::id::PlanId> = None;
        let run_gen = control.run_gen;
        loop {
            let input = if let Some(input) = first.take() {
                input
            } else if let Some(pid) = retry_plan.take() {
                if control.soft.is_cancelled() {
                    return Err(Error::conflict("paused"));
                }
                crate::plans::retry(self, bid, pid, run_gen).await?
            } else {
                let soft = control.soft.clone();
                let needed = self
                    .db
                    .write_for_run(
                        bid,
                        run_gen,
                        move |tx| {
                            if soft.is_cancelled() {
                                return Err(Error::conflict("paused"));
                            }
                            ensure_not_deleted(tx, bid)?;
                            if store::needs_model(tx, bid)?
                                || store::has_pending(tx, bid, tx.ceiling)?
                            {
                                return Ok(None);
                            }
                            let now = crate::utc::now_ms();
                            tx.set_branch_durable_status(bid, "idle", "", now)?;
                            Ok(Some(now))
                        },
                        move |s, done| {
                            if let Some(now) = done {
                                finalize_run_state(s, bid, run_gen, "idle", now)?;
                            }
                            Ok(done.is_none())
                        },
                    )
                    .await?;
                if !needed {
                    return Ok(());
                }
                if self.exec.presence().has_null_attachments() {
                    self.cluster.ensure_branch_blobs(bid).await?;
                }
                crate::vfs::ensure_skills_md_blobs(self).await?;
                let direct = crate::plans::Selection::default();
                let mut round = 0;
                loop {
                    let frozen = tokio::select! {biased;_=control.soft.cancelled()=>return Err(Error::conflict("paused")),res=crate::plans::prepare_step(self,bid,&direct,round==0)=>res};
                    let ceiling = self.cluster.net.local_cap_ceiling().clone();
                    let who = principal.to_owned();
                    let soft = control.soft.clone();
                    let started = match frozen {
                        Ok(frozen) => {
                            self.db
                                .write_for_run(
                                    bid,
                                    run_gen,
                                    move |tx| {
                                        if soft.is_cancelled() {
                                            return Err(Error::conflict("paused"));
                                        }
                                        crate::plans::begin_attempt(tx, bid, frozen, &ceiling, &who)
                                    },
                                    move |s, (input, saved)| {
                                        publish_saved(s, bid, saved);
                                        Ok(input)
                                    },
                                )
                                .await
                        }
                        Err(e) => Err(e),
                    };
                    match started {
                        Err(e) if crate::plans::is_drift(&e) && round < 2 => {
                            round += 1;
                            continue;
                        }
                        result => break result?,
                    }
                }
            };
            let plan_id = input.plan_id;
            let input_head = input.head;
            attempt += 1;
            let call_id = input.call_id;
            let ceiling = self.cluster.net.local_cap_ceiling().clone();
            let context = self
                .db
                .call(move |s| {
                    crate::cluster::proofs::authority(
                        &s.conn,
                        crate::cluster::proofs::Proof::Run,
                        call_id.as_str(),
                        &ceiling,
                    )
                    .map(|(ctx, _)| ctx)
                })
                .await?;
            context.require_exec()?;
            crate::delegation::restrict_worker(context)?;
            let attempt_started = std::time::Instant::now();
            self.streams.start_call(bid, call_id);
            let mut output = model::Output {
                current_head: input.head,
                ..Default::default()
            };
            let streamed=tokio::select!{biased;_=control.hard.cancelled()=>Err(Failure::Cancelled),result=self.stream(bid,input,&mut output,&control.hard,run_gen)=>result}.and_then(|()|if output.answer || output.tools{Ok(())}else{Err(Failure::Fatal(Error::internal("model completed without an answer or tool call")))});
            let finished_at = crate::utc::now_ms();
            let attempt_elapsed_ms =
                i64::try_from(attempt_started.elapsed().as_millis()).unwrap_or(i64::MAX);
            let last_http_status = output.report.http_status;
            let mut report = std::mem::take(&mut output.report);
            report.attach_retries(&prior_retries);
            // The buffered terminal reply and its billing record can commit together.
            let final_report = if streamed.is_ok() && output.final_item.is_some() {
                Some(Arc::new(Mutex::new(report)))
            } else {
                let (status, reason): (&str, Option<String>) = match &streamed {
                    Ok(()) => ("ok", None),
                    Err(Failure::Cancelled) => {
                        ("cancelled", Some("request cancelled locally".into()))
                    }
                    Err(Failure::Transient { message, .. }) => (
                        "error",
                        Some(calls::truncate_utf8(
                            message,
                            calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                        )),
                    ),
                    Err(Failure::Fatal(err)) => (
                        "error",
                        Some(calls::truncate_utf8(
                            &err.1,
                            calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                        )),
                    ),
                };
                self.db
                    .call(move |s| {
                        s.transaction(|tx| {
                            report.finish(tx, call_id, status, reason.as_deref(), finished_at)
                        })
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
                        publish_saved(s, bid, missing);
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
                }) if retries < 3 && !output.tools && output.current_head == input_head => {
                    retry_plan = Some(plan_id);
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
                                retry_plan = None;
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
                Ok(()) => (),
            }
            retries = 0;
            overflow_retries = 0;
            prior_retries.clear();
            retry_plan = None;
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
                        let mut saved=Vec::new();
                        if tools {
                            let current=crate::graph::single_head(conn,bid)?;
                            if current!=step_head && let Some(head)=current && conn.prepare_cached("SELECT 1 FROM messages WHERE id=? AND (kind='checkpoint' OR send_to_llm=0)")?.exists([head])?{step_head=current;}
                            let (results, next_head) = store::publish_tools(
                                conn,
                                bid,
                                false,
                                Some(call_id),
                                Some(step_head),
                            )?;
                            saved.extend(results);
                            step_head = next_head;
                        }
                        if let Some(report) = final_report {
                            report.lock().unwrap().finish(conn, call_id, "ok", None, finished_at)?;
                        }
                        if let Some(item) = output.final_item {
                            let (id, next_head) = append_output(
                                conn,
                                bid,
                                "assistant_message",
                                &item,
                                call_id,
                                step_head,
                            )?;

                            step_head = next_head;
                            saved.push(id);
                        }
                        let has_pending = store::has_pending(conn, bid, conn.ceiling)?;
                        if will_settle && !has_pending {
                            // Hold status as running while `before_settle` hooks execute outside DB lock.
                            let now = crate::utc::now_ms();
                            conn.set_branch_local_status(bid, "running", "")?;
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
                            store::mark_settled(conn, bid, h)?;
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
                        publish_saved(s,bid,saved);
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
                            } else if continue_req || store::has_pending(conn, bid, conn.ceiling)? {
                                "running"
                            } else {
                                "idle"
                            };
                            if state != "running"
                                && let Some(h) = cur_br.head_message_id
                            {
                                store::mark_settled(conn, bid, h)?;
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
