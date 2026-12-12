mod execution;

use crate::{
    App, Error, Json, Query, Result,
    id::{BranchId, HistoryId},
    store::{Branch, BranchStatus, RunAnchor, StartRun, Store, branch},
};
use axum::{
    body::Bytes,
    extract::{Path, State},
};
use serde::Deserialize;
use std::sync::Arc;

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
    crate::delegation::checked_current(app)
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
    app.db.require_workspace_write(principal.0.clone()).await?;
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
        app.db.require_review_target(target).await?;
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
                let again = app.db.finish_wake(bid, ticket, stopping, result).await;
                if !matches!(again, Ok(true)) {
                    break;
                }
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
        crate::delegation::checked_current(self)
            .await?
            .require_exec()?;
        let automatic = ticket.is_some();
        if automatic && self.exec.presence().remote_owner(bid).is_some() {
            return self.db.branch_view(bid).await;
        }
        let intent = START_INTENT.try_with(Clone::clone).ok();
        let (selection, principal, accepted) = match intent {
            Some(i) => (i.selection, i.principal, Some(i.accepted)),
            None => (
                Default::default(),
                if automatic { "inbox_wake" } else { "user" }.into(),
                None,
            ),
        };
        let prepared = if selection.reviewed() {
            self.db.require_inactive_run(bid).await?;
            Some(crate::plans::prepare(self, bid, &selection).await?)
        } else {
            None
        };
        let review_fingerprint = prepared.as_ref().map(|plan| plan.fingerprint().to_owned());
        let request = StartRun {
            bid,
            ticket,
            verify_standalone,
            prepared,
            principal,
            accepted,
            anchor: REMOTE_ANCHOR.try_with(Clone::clone).ok(),
        };
        let worker = self.clone();
        let result = self
            .db
            .start_run(request, move |run| {
                let tracker = worker.workers.clone();
                tracker.spawn(crate::delegation::inherit(worker.run(run)));
            })
            .await;
        match (result, review_fingerprint) {
            (Err(err), Some(fp)) if crate::plans::is_drift(&err) => {
                Err(crate::plans::drift_details(self, bid, &fp, err).await)
            }
            (result, _) => result,
        }
    }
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
