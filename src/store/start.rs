use super::{Branch, BranchStatus, Control, Db, branch};
use crate::{
    Error, Result,
    id::{BranchId, HistoryId, MessageId, RunId},
    plans::Frozen,
};
use mygo_types::Protocol;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct RunAnchor {
    head: Option<MessageId>,
    pending: Vec<crate::id::InboxId>,
    selection: String,
    destination: String,
}
impl RunAnchor {
    fn read(conn: &rusqlite::Connection, bid: BranchId) -> Result<Self> {
        let (selection, destination): (String, String) = conn.query_row(
            "SELECT json_array(b.selection_ts,b.directory_ts,m.id,m.model_key,p.protocol),p.base_url
             FROM branches b JOIN llm_models m ON m.id=b.model_id JOIN llm_providers p ON p.id=m.provider_id
             WHERE b.id=? AND b.deleted=0 AND p.archived_at IS NULL AND m.archived_at IS NULL",
            [bid], |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(Self {
            head: crate::graph::single_head(conn, bid)?,
            pending: super::pending_ids(conn, bid)?,
            selection,
            destination: blake3::hash(destination.as_bytes()).to_hex().to_string(),
        })
    }
}

pub(crate) struct RunInput {
    pub protocol: Protocol,
    pub provider_id: crate::id::ProviderId,
    pub call_id: RunId,
    pub plan_id: crate::id::PlanId,
    pub model: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub cache_ttl: Option<String>,
    pub head: Option<MessageId>,
    pub wire: Arc<mygo_model::wire::Wire>,
    pub prefix_bytes: usize,
}

pub(crate) struct StartRun {
    pub bid: BranchId,
    pub ticket: Option<HistoryId>,
    pub verify_standalone: bool,
    pub anchor: Option<RunAnchor>,
    pub prepared: Option<Frozen>,
    pub principal: String,
    pub accepted: Option<Arc<AtomicBool>>,
}

pub(crate) struct StartedRun {
    pub bid: BranchId,
    pub control: Control,
    pub first: Option<RunInput>,
    pub principal: String,
}

enum StartEffect {
    None,
    Idle(i64),
    Worker {
        saved: Vec<MessageId>,
        updated_at: i64,
        first: Option<Box<RunInput>>,
        principal: String,
    },
}

impl Db {
    pub(crate) async fn run_anchor(&self, bid: BranchId) -> Result<RunAnchor> {
        self.call(move |s| RunAnchor::read(&s.conn, bid)).await
    }

    pub(crate) async fn require_workspace_write(&self, actor: String) -> Result<()> {
        self.call(move |s| crate::blobs::require_workspace_write(&s.conn, &actor))
            .await
    }

    pub(crate) async fn require_review_target(&self, target: String) -> Result<()> {
        self.call(move |s| {
            match crate::cluster::identity::resolve_node_target(&s.conn, target.trim()) {
                Ok(crate::cluster::identity::ResolvedNode::Local { .. }) => Ok(()),
                Ok(_) => Err(Error::conflict(
                    "reviewed plan must be sent on its originating node",
                )),
                Err((_, e)) => Err(Error::bad(e)),
            }
        })
        .await
    }

    pub(crate) async fn require_inactive_run(&self, bid: BranchId) -> Result<()> {
        self.call(move |s| {
            if s.runtime.run(bid).is_some() {
                Err(Error::conflict("branch already running"))
            } else {
                Ok(())
            }
        })
        .await
    }

    pub(crate) async fn branch_view(&self, bid: BranchId) -> Result<Branch> {
        self.call(move |s| Ok(s.branch_view(branch(&s.conn, bid)?)))
            .await
    }

    pub(crate) async fn finish_wake(
        &self,
        bid: BranchId,
        ticket: HistoryId,
        stopping: bool,
        result: Result<Branch>,
    ) -> Result<bool> {
        self.call(move |s| {
            let Some(retry) = s.runtime.wake_retry(bid, ticket) else {
                return Ok(false);
            };
            if retry
                && !stopping
                && !s.runtime.closing
                && s.runtime.run(bid).is_none()
                && s.presence.remote_owner(bid).is_none()
                && branch(&s.conn, bid).is_ok_and(|current| current.status == BranchStatus::Idle)
            {
                return Ok(true);
            }
            s.runtime.clear_wake(bid, None);
            s.refresh_local_presence(bid);
            if let Err(e) = result
                && !stopping
            {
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
                    && super::has_pending(&s.conn, bid, &s.ceiling)?
                {
                    let msg = mygo_base::truncate_utf8(
                        &e.to_string(),
                        crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                    );
                    if can_sync_pause {
                        s.status(bid, "paused", &msg)?;
                    } else if s.presence.remote_owner(bid).is_none() {
                        let now = crate::utc::now_ms();
                        let _ = s.transaction(|tx| tx.set_branch_local_status(bid, "paused", &msg));
                        s.refresh_local_presence_with(bid, BranchStatus::Paused, &msg, now);
                        s.notify_status(bid, "paused", &msg, now);
                    }
                }
            }
            Ok(false)
        })
        .await
    }

    pub(crate) async fn start_run(
        &self,
        request: StartRun,
        dispatch: impl FnOnce(StartedRun) + Send + 'static,
    ) -> Result<Branch> {
        let StartRun {
            bid,
            ticket,
            verify_standalone,
            anchor,
            prepared,
            principal,
            accepted,
        } = request;
        self.grouped_write(
            Some((bid, ticket)),
            None,
            move |conn, active| {
                let automatic = ticket.is_some();
                if let Some(anchor) = anchor
                    && anchor != RunAnchor::read(conn, bid)?
                {
                    return Err(Error::conflict("remote input changed since start request"));
                }
                if verify_standalone {
                    let has_peers: bool =
                        conn.query_row("SELECT EXISTS(SELECT 1 FROM cluster_peers)", [], |r| {
                            r.get(0)
                        })?;
                    if has_peers {
                        return Err(Error::membership_changed());
                    }
                }
                let current = branch(conn, bid)?;
                if automatic
                    && (active
                        || current.status != BranchStatus::Idle
                        || !super::has_pending(conn, bid, conn.ceiling)?)
                {
                    return Ok((current, StartEffect::None));
                }
                let model_id = current.model_id;
                crate::catalog::available_capabilities(conn, model_id)?;
                if current.status == BranchStatus::Pausing {
                    return Err(Error::conflict("branch is pausing"));
                }
                if active {
                    if prepared.is_some() {
                        return Err(Error::conflict("branch already running"));
                    }
                    return Ok((current, StartEffect::None));
                }
                if !crate::cluster::ledger::branch_complete(conn, bid)? {
                    return Err(Error::conflict(
                        "branch commit history is incomplete locally; sync before running",
                    ));
                }
                let unfinished = super::needs_model(conn, bid)?;
                let now = crate::utc::now_ms();
                if !unfinished && !super::has_pending(conn, bid, conn.ceiling)? {
                    if let Some(plan) = &prepared {
                        plan.verify_for_start(conn, bid, conn.ceiling)?;
                        return Err(Error::conflict("branch has no pending model input"));
                    }
                    if current.status == BranchStatus::Paused {
                        conn.set_branch_durable_status(bid, "idle", "", now)?;
                        return Ok((branch(conn, bid)?, StartEffect::Idle(now)));
                    }
                    return Ok((current, StartEffect::None));
                }
                let mut saved = if unfinished {
                    super::publish_tools(conn, bid, true, None, Some(current.head_message_id))?.0
                } else {
                    Vec::new()
                };
                let first = if let Some(plan) = prepared {
                    let (input, messages) =
                        crate::plans::begin_attempt(conn, bid, plan, conn.ceiling, &principal)?;
                    saved.extend(messages);
                    Some(Box::new(input))
                } else {
                    None
                };
                conn.set_branch_local_status(bid, "running", "")?;
                Ok((
                    branch(conn, bid)?,
                    StartEffect::Worker {
                        saved,
                        updated_at: now,
                        first,
                        principal,
                    },
                ))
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
                    StartEffect::Worker {
                        saved,
                        updated_at,
                        first,
                        principal,
                    } => {
                        if let Some(accepted) = accepted {
                            accepted.store(true, Ordering::Release);
                        }
                        s.publish_saved(bid, saved);
                        let run_gen = s.bump_run_gen(bid);
                        let control = Control {
                            soft: CancellationToken::new(),
                            hard: CancellationToken::new(),
                            run_gen,
                        };
                        s.runtime.register_run(bid, control.clone());
                        s.refresh_local_presence_with(bid, BranchStatus::Running, "", updated_at);
                        s.notify_status(bid, "running", "", updated_at);
                        s.publish_global("graph.changed", json!({"branch_id": bid}));
                        // Dispatch inside the committed queue entry, even if its receiver left.
                        dispatch(StartedRun {
                            bid,
                            control,
                            first: first.map(|v| *v),
                            principal,
                        });
                    }
                }
                Ok(s.branch_view(current))
            },
        )
        .await
    }
}
