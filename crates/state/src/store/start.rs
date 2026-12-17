use super::{Control, Db, branch};
use crate::{Error, Result};
use ::http::StatusCode;
use mygo_model::retry::MAX_ERROR_SUMMARY_BYTES;
use mygo_types::Protocol;
use mygo_types::{
    Branch, BranchStatus,
    id::{BranchId, HistoryId, MessageId, RunId},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct RunAnchor {
    head: Option<MessageId>,
    pending: Vec<mygo_types::id::InboxId>,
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

pub struct RunInput {
    pub protocol: Protocol,
    pub provider_id: mygo_types::id::ProviderId,
    pub call_id: RunId,
    pub model: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub cache_ttl: Option<String>,
    pub head: Option<MessageId>,
    pub(crate) wire: Arc<mygo_model::wire::Wire>,
    pub(crate) sources: Arc<Vec<crate::input::MessageMedia>>,
    pub(crate) retry: crate::input::Retry,
}

impl RunInput {
    pub fn wire_bytes(&self) -> usize {
        self.wire.wire_bytes
    }
}

pub enum StartGate {
    Standalone,
    Coordinated,
    Resume(u64),
}

pub struct StartRun {
    pub bid: BranchId,
    pub ticket: Option<HistoryId>,
    pub gate: StartGate,
    pub anchor: Option<RunAnchor>,
}

pub struct StartedRun {
    pub bid: BranchId,
    pub control: Control,
}

enum StartEffect {
    None,
    Idle(i64),
    Worker {
        saved: Vec<MessageId>,
        updated_at: i64,
    },
}

impl Db {
    pub async fn run_anchor(&self, bid: BranchId) -> Result<RunAnchor> {
        self.call(move |s| RunAnchor::read(&s.conn, bid)).await
    }

    pub async fn require_active_caller(&self, actor: String) -> Result<()> {
        self.call(move |s| crate::media::require_active_caller(&s.conn, &actor))
            .await
    }

    pub async fn branch_view(&self, bid: BranchId) -> Result<Branch> {
        self.call(move |s| Ok(s.branch_view(branch(&s.conn, bid)?)))
            .await
    }

    pub async fn finish_wake(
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
                    StatusCode::SERVICE_UNAVAILABLE
                        | StatusCode::FORBIDDEN
                        | StatusCode::GATEWAY_TIMEOUT
                        | StatusCode::CONFLICT
                );
                if !s.runtime.closing
                    && branch(&s.conn, bid)?.status == BranchStatus::Idle
                    && super::has_pending(&s.conn, bid)?
                {
                    let msg = mygo_base::truncate_utf8(&e.to_string(), MAX_ERROR_SUMMARY_BYTES);
                    if can_sync_pause {
                        s.status(bid, "paused", &msg)?;
                    } else if s.presence.remote_owner(bid).is_none() {
                        let now = mygo_base::utc::now_ms();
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

    pub async fn start_run(
        &self,
        request: StartRun,
        dispatch: impl FnOnce(StartedRun) + Send + 'static,
    ) -> Result<Branch> {
        let StartRun {
            bid,
            ticket,
            gate,
            anchor,
        } = request;
        let resume = match gate {
            StartGate::Resume(epoch) => Some((self.presence.clone(), epoch)),
            _ => None,
        };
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
                if matches!(gate, StartGate::Standalone) {
                    if crate::cluster::identity::count_peers(conn)? > 0 {
                        return Err(Error::membership_changed());
                    }
                }
                let current = branch(conn, bid)?;
                if automatic
                    && (active
                        || current.status != BranchStatus::Idle
                        || !super::has_pending(conn, bid)?)
                {
                    return Ok((current, StartEffect::None));
                }
                let model_id = current.model_id;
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
                let unfinished = super::needs_model(conn, bid)?;
                let now = mygo_base::utc::now_ms();
                if !unfinished && !super::has_pending(conn, bid)? {
                    if current.status == BranchStatus::Paused {
                        conn.set_branch_durable_status(bid, "idle", "", now)?;
                        return Ok((branch(conn, bid)?, StartEffect::Idle(now)));
                    }
                    return Ok((current, StartEffect::None));
                }
                // Remote claim grants and local occupancy changes run on this same
                // SQLite queue, so neither can interleave before worker registration.
                if let Some((presence, epoch)) = resume
                    && !presence.can_resume(bid, epoch)
                {
                    return Err(Error::conflict("branch occupancy changed; retry start"));
                }
                let saved = if unfinished {
                    super::publish_tools(conn, bid, true, None, Some(current.head_message_id))?.0
                } else {
                    Vec::new()
                };
                conn.set_branch_local_status(bid, "running", "")?;
                Ok((
                    branch(conn, bid)?,
                    StartEffect::Worker {
                        saved,
                        updated_at: now,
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
                    StartEffect::Worker { saved, updated_at } => {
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
                        dispatch(StartedRun { bid, control });
                    }
                }
                Ok(s.branch_view(current))
            },
        )
        .await
    }
}
