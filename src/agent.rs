mod execution;

use crate::{
    App, Error, Json, Query, Result, calls,
    id::{BranchId, HistoryId, MessageId},
    model::{self},
    store::{self, Branch, BranchStatus, Store, branch},
};
use axum::{
    body::Bytes,
    extract::{Path, State},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::{Arc, Mutex};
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
            Err(err) if err.is_membership_changed() => {}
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
    principal: crate::principal::MediaPrincipal,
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
                    let Some(retry) = s.runtime.wake_retry(bid,ticket) else { return Ok(false); };
                    if retry && !stopping && !s.runtime.closing && s.runtime.run(bid).is_none()
                        && s.presence.remote_owner(bid).is_none() && branch(&s.conn, bid).is_ok_and(|current| current.status == BranchStatus::Idle) {
                        return Ok(true);
                    }
                    s.runtime.clear_wake(bid,None);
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
                        if !s.runtime.closing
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
                    if s.runtime.run(bid).is_some() {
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
        let ceiling = self.cluster.local.ceiling.clone();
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
                            return Err(Error::membership_changed());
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
                    s.runtime.clear_wake(bid, ticket);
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
                            s.runtime.register_run(bid, control.clone());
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
    s.runtime.finish_run(bid, run_gen);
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
pub(crate) fn request_pause(s: &mut Store, bid: BranchId, hard: bool, reason: &str) -> Result<()> {
    s.runtime.clear_wake(bid, None);
    if let Some(control) = s.runtime.run(bid).cloned() {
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
