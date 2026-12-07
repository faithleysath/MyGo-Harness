use std::{collections::BTreeMap, sync::Arc};

use iroh::endpoint::{RecvStream, SendStream};
use rusqlite::OptionalExtension;
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::{
    App, Error, Result,
    cluster::{
        WeakMap,
        ledger::{AttachmentRef, read_vector, session_scope},
        net::FrameReadErr as ReadExecErr,
    },
    codemode,
    events::{NextSessionNotice, SessionEventStream},
    id::{ItemId, SessionId},
    store::{self, Session, session},
};
use super::{
    EXEC_REQ_BODY_MAX, EXEC_REQ_HEADER_MAX, EXEC_REQ_READ_TIMEOUT, ExecReq, ExecResp,
    MAX_EXEC_BYTE_PERMITS, MAX_GLOBAL_INBOUND_EXEC, MAX_PEER_INBOUND_EXEC,
    MAX_PEER_REMOTE_SSE_SUBS, MAX_REMOTE_SSE_SUBS, RunClaim,
    db_get_task, db_kill_task, db_list_tasks, read_exec_frame, write_exec_frame,
};

pub struct ExecServer {
    app: App,
    global_sem: Arc<Semaphore>,
    peer_sems: WeakMap<String, Semaphore>,
    sse_sem: Arc<Semaphore>,
    peer_sse_sems: WeakMap<String, Semaphore>,
    byte_budget: Arc<Semaphore>,
}

impl ExecServer {
    pub const MAX_INBOUND: usize = MAX_GLOBAL_INBOUND_EXEC;
    pub const MAX_REMOTE_SSE: usize = MAX_REMOTE_SSE_SUBS;

    pub fn new(app: App) -> Self {
        Self {
            app,
            global_sem: Arc::new(Semaphore::new(MAX_GLOBAL_INBOUND_EXEC)),
            peer_sems: WeakMap::default(),
            sse_sem: Arc::new(Semaphore::new(MAX_REMOTE_SSE_SUBS)),
            peer_sse_sems: WeakMap::default(),
            byte_budget: Arc::new(Semaphore::new(MAX_EXEC_BYTE_PERMITS)),
        }
    }

    pub fn inbound_used(&self) -> usize {
        MAX_GLOBAL_INBOUND_EXEC.saturating_sub(self.global_sem.available_permits())
    }

    pub fn remote_sse_used(&self) -> usize {
        MAX_REMOTE_SSE_SUBS.saturating_sub(self.sse_sem.available_permits())
    }

    fn peer_sem(&self, node_id: &str) -> Arc<Semaphore> {
        self.peer_sems
            .get_or_insert_with(node_id, || Semaphore::new(MAX_PEER_INBOUND_EXEC))
    }

    fn peer_sse_sem(&self, node_id: &str) -> Arc<Semaphore> {
        self.peer_sse_sems
            .get_or_insert_with(node_id, || Semaphore::new(MAX_PEER_REMOTE_SSE_SUBS))
    }

    async fn send_reply(send: &mut SendStream, resp: &ExecResp) {
        let _ = write_exec_frame(send, resp).await;
        let _ = send.finish();
    }

    async fn send_err(send: &mut SendStream, status: u16, message: impl Into<String>) {
        Self::send_reply(
            send,
            &ExecResp::Error {
                status,
                message: message.into(),
            },
        )
        .await;
    }

    async fn send_result<T>(send: &mut SendStream, res: Result<T>, ok: impl FnOnce(T) -> ExecResp) {
        let resp = match res {
            Ok(v) => ok(v),
            Err(e) => Self::to_wire_err(e),
        };
        Self::send_reply(send, &resp).await;
    }

    fn to_wire_err(err: Error) -> ExecResp {
        ExecResp::Error {
            status: err.0.as_u16(),
            message: err.1,
        }
    }

    pub async fn handle_stream(
        &self,
        from_peer: String,
        mut send: SendStream,
        mut recv: RecvStream,
        peer_cancel: CancellationToken,
    ) {
        let Ok(global_permit) = self.global_sem.try_acquire() else {
            Self::send_err(&mut send, 429, "remote exec global concurrency limit reached").await;
            return;
        };
        let peer_sem = self.peer_sem(&from_peer);
        let Ok(peer_permit) = peer_sem.try_acquire() else {
            Self::send_err(&mut send, 429, "remote exec peer concurrency limit reached").await;
            return;
        };

        let req = match tokio::time::timeout(
            EXEC_REQ_READ_TIMEOUT,
            read_exec_frame::<ExecReq>(&mut recv, EXEC_REQ_HEADER_MAX, EXEC_REQ_BODY_MAX, &self.byte_budget),
        )
        .await
        {
            Ok(Ok(req)) => req,
            Ok(Err(ReadExecErr::Protocol(message))) => {
                Self::send_err(&mut send, 400, message).await;
                return;
            }
            Ok(Err(ReadExecErr::Transport(_))) | Err(_) => return,
        };

        let caller_id = from_peer.clone();
        let ceiling = self.app.cluster.net.local_cap_ceiling().clone();
        let auth_info = self
            .app
            .db
            .call(move |s| {
                let peer_gov = crate::cluster::gov::load_gov_node(&s.conn, &caller_id)?
                    .filter(crate::cluster::gov::GovNodeRecord::is_active)
                    .ok_or_else(|| Error::forbidden("peer is not active in governance"))?;
                let self_acl = crate::cluster::gov::self_effective_acl(&s.conn, &ceiling)?;
                Ok((peer_gov.acl, self_acl))
            })
            .await;
        let (peer_acl, self_acl) = match auth_info {
            Ok(pair) => pair,
            Err(err) => {
                Self::send_reply(&mut send, &Self::to_wire_err(err)).await;
                return;
            }
        };

        match req {
            ExecReq::PresenceSync {
                mut presence,
                want_reply,
            } => {
                if !peer_acl.exec.run {
                    presence.sessions.clear();
                }
                self.app.exec.apply_remote_presence(&from_peer, presence);
                let resp = if want_reply {
                    let mut reply_presence = self.app.exec.presence().local_snapshot();
                    if !peer_acl.data.sessions_read && !peer_acl.exec.control {
                        reply_presence.sessions.clear();
                    }
                    ExecResp::Presence {
                        presence: reply_presence,
                    }
                } else {
                    ExecResp::Ack
                };
                Self::send_reply(&mut send, &resp).await;
            }
            ExecReq::CheckOccupancy { session_id, claim } => {
                if !peer_acl.exec.run && !peer_acl.exec.control {
                    Self::send_err(&mut send, 403, "peer lacks exec permission").await;
                    return;
                }
                let resp = self
                    .handle_check_occupancy(&from_peer, session_id, claim)
                    .await;
                Self::send_reply(&mut send, &resp).await;
            }
            ExecReq::ReleaseClaim {
                session_id,
                holder_node_id,
                claim_id,
            } => {
                if !peer_acl.exec.run && !peer_acl.exec.control {
                    Self::send_err(&mut send, 403, "peer lacks exec permission").await;
                    return;
                }
                self.app
                    .exec
                    .presence()
                    .release_remote_claim(session_id, &holder_node_id, &claim_id);
                Self::send_reply(&mut send, &ExecResp::Ack).await;
            }
            ExecReq::StartRun { session_id } => {
                if !peer_acl.exec.control {
                    Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                    return;
                }
                if !self_acl.exec.run {
                    Self::send_err(&mut send, 403, "target node lacks exec.run permission").await;
                    return;
                }
                let res = self.app.exec.start_run_local(&self.app, session_id).await;
                Self::send_result(&mut send, res, |session| ExecResp::Session {
                    session: json!(session),
                })
                .await;
            }
            ExecReq::PauseRun { session_id, hard } => {
                if !peer_acl.exec.control {
                    Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                    return;
                }
                let res = self.handle_pause_local(session_id, hard).await;
                Self::send_result(&mut send, res, |session| ExecResp::Session {
                    session: json!(session),
                })
                .await;
            }
            ExecReq::EnqueueMessage {
                session_id,
                content,
                idempotency_key,
                attachments,
            } => {
                if !peer_acl.exec.control {
                    Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                    return;
                }
                let res = self
                    .handle_enqueue_local(session_id, content, idempotency_key, attachments)
                    .await;
                Self::send_result(&mut send, res, |(created, id)| ExecResp::MessageEnqueued {
                    id,
                    created,
                })
                .await;
            }
            ExecReq::WithdrawMessage {
                session_id,
                message_id,
            } => {
                if !peer_acl.exec.control {
                    Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                    return;
                }
                let res = self.handle_withdraw_local(session_id, message_id).await;
                Self::send_result(&mut send, res, |()| ExecResp::Ack).await;
            }
            ExecReq::PatchSession { session_id, fields } => {
                if !peer_acl.exec.control {
                    Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                    return;
                }
                let res = self.handle_patch_local(session_id, fields).await;
                Self::send_result(&mut send, res, |session| ExecResp::Session {
                    session: json!(session),
                })
                .await;
            }
            ExecReq::ListTasks {
                session_id,
                include_output,
            } => {
                if !peer_acl.exec.control && !peer_acl.data.sessions_read {
                    Self::send_err(&mut send, 403, "peer lacks session read/control permission").await;
                    return;
                }
                let res = db_list_tasks(&self.app.db, session_id, include_output).await;
                Self::send_result(&mut send, res, |tasks| ExecResp::Tasks { tasks }).await;
            }
            ExecReq::GetTask {
                session_id,
                task_id,
            } => {
                if !peer_acl.exec.control && !peer_acl.data.sessions_read {
                    Self::send_err(&mut send, 403, "peer lacks session read/control permission").await;
                    return;
                }
                let res = db_get_task(&self.app.db, session_id, &task_id).await;
                Self::send_result(&mut send, res, |task| ExecResp::Task { task }).await;
            }
            ExecReq::KillTask {
                session_id,
                task_id,
            } => {
                if !peer_acl.exec.control {
                    Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                    return;
                }
                let res = db_kill_task(&self.app.db, session_id, &task_id).await;
                Self::send_result(&mut send, res, |result| ExecResp::TaskKilled { result }).await;
            }
            ExecReq::SubscribeSessionEvents { session_id } => {
                if !peer_acl.data.sessions_read && !peer_acl.exec.control {
                    Self::send_err(&mut send, 403, "peer lacks sessions_read permission").await;
                    return;
                }
                let Ok(_sse_permit) = self.sse_sem.try_acquire() else {
                    Self::send_err(&mut send, 429, "remote SSE relay limit reached").await;
                    return;
                };
                let peer_sse_sem = self.peer_sse_sem(&from_peer);
                let Ok(_peer_sse_permit) = peer_sse_sem.try_acquire() else {
                    Self::send_err(&mut send, 429, "remote SSE relay per-peer limit reached").await;
                    return;
                };
                // Long-lived SSE streams use their own semaphores and must not hold short-RPC permits.
                drop(peer_permit);
                drop(global_permit);
                self.handle_subscribe_events(session_id, send, peer_cancel)
                    .await;
            }
            ExecReq::OAuthCallback { server_id, url } => {
                if !peer_acl.data.secrets_write || !self_acl.data.secrets_write {
                    Self::send_err(&mut send, 403, "peer lacks secrets_write permission").await;
                    return;
                }
                let res = crate::mcp::oauth::complete_local(&self.app.db, server_id, &url).await;
                Self::send_result(&mut send, res, |()| ExecResp::Ack).await;
            }
        }
    }

    async fn handle_check_occupancy(
        &self,
        from_peer: &str,
        sid: SessionId,
        claim: Option<RunClaim>,
    ) -> ExecResp {
        if let Some(ref c) = claim
            && !crate::cluster::crypto::is_valid_node_id(&c.node_id)
        {
            return ExecResp::Error {
                status: 400,
                message: "invalid claim node_id".into(),
            };
        }
        let presence = self.app.exec.presence().clone();
        let claim_owner = claim
            .as_ref()
            .map(|c| c.node_id.clone())
            .unwrap_or_else(|| from_peer.to_owned());

        let res = self
            .app
            .db
            .call(move |s| {
                let sess_row: Option<(bool, String)> = s
                    .conn
                    .prepare_cached("SELECT deleted, active_head_ts FROM sessions WHERE id=?")?
                    .query_row([sid], |r| Ok((r.get(0)?, r.get(1)?)))
                    .optional()?;
                let (session_deleted, session_active_head_ts) = match sess_row {
                    Some((true, _)) => (true, String::new()),
                    Some((false, ts)) => (false, ts),
                    None => (false, String::new()),
                };
                if session_deleted {
                    return Ok(ExecResp::Occupancy {
                        occupied: false,
                        runner_node_id: None,
                        status: None,
                        active_tasks: 0,
                        occupied_by_claim: false,
                        session_deleted: true,
                        session_active_head_ts: String::new(),
                        session_vector: BTreeMap::new(),
                    });
                }
                let session_vector = read_vector(&s.conn, &session_scope(sid))?;
                let local_occ = presence.local_owner(sid);
                let local_active_tasks = codemode::count_session_tasks(s, sid);
                let (occupied, runner_node_id, status, active_tasks, occupied_by_claim) =
                    if s.is_local_busy(sid) || local_occ.is_some() {
                        let status = local_occ
                            .map(|o| o.status)
                            .or_else(|| session(&s.conn, sid).ok().map(|r| r.status));
                        (true, Some(s.local_node_id.clone()), status, local_active_tasks, false)
                    } else if let Some((owner_id, remote_occ)) = presence.remote_owner(sid)
                        && owner_id != claim_owner
                    {
                        (true, Some(owner_id), Some(remote_occ.status), remote_occ.active_tasks, false)
                    } else if let Some(ref c) = claim {
                        match presence.check_or_register_remote_claim(sid, c) {
                            Err((holder, by_claim)) => (true, Some(holder), None, 0, by_claim),
                            Ok(()) => (false, None, None, 0, false),
                        }
                    } else if let Some((holder, by_claim)) =
                        presence.active_claim_holder_excluding(sid, &claim_owner)
                    {
                        (true, Some(holder), None, 0, by_claim)
                    } else {
                        (false, None, None, 0, false)
                    };
                Ok(ExecResp::Occupancy {
                    occupied,
                    runner_node_id,
                    status,
                    active_tasks,
                    occupied_by_claim,
                    session_deleted: false,
                    session_active_head_ts,
                    session_vector,
                })
            })
            .await;

        res.unwrap_or_else(Self::to_wire_err)
    }

    async fn prepare_local_write(&self, sid: SessionId) -> Result<()> {
        if let Some((owner_id, _)) = self.app.exec.presence().remote_owner(sid) {
            return Err(Error::conflict(format!(
                "session is currently occupied on node {owner_id}"
            )));
        }
        self.app.cluster.sync_session_on_demand(sid).await
    }

    async fn handle_pause_local(&self, sid: SessionId, hard: bool) -> Result<Session> {
        self.prepare_local_write(sid).await?;
        self.app.pause_local(sid, hard).await
    }

    async fn handle_enqueue_local(
        &self,
        sid: SessionId,
        content: Value,
        key: Option<String>,
        attachments: Vec<AttachmentRef>,
    ) -> Result<(bool, ItemId)> {
        self.prepare_local_write(sid).await?;
        match self
            .app
            .db
            .enqueue_with_attachments(sid, content, key, attachments)
            .await?
        {
            store::Enqueued::Created(id) => Ok((true, id)),
            store::Enqueued::Existing(id) => Ok((false, id)),
        }
    }

    async fn handle_withdraw_local(&self, sid: SessionId, mid: ItemId) -> Result<()> {
        self.prepare_local_write(sid).await?;
        crate::api::withdraw_local(&self.app, sid, mid).await
    }

    async fn handle_patch_local(
        &self,
        sid: SessionId,
        fields: Map<String, Value>,
    ) -> Result<Session> {
        self.prepare_local_write(sid).await?;
        crate::api::patch_session_local(&self.app, sid, fields).await
    }

    async fn handle_subscribe_events(
        &self,
        sid: SessionId,
        mut send: SendStream,
        peer_cancel: CancellationToken,
    ) {
        let mut stream = match SessionEventStream::open(&self.app, sid, true).await {
            Ok(Some(s)) => s,
            Ok(None) => {
                Self::send_err(&mut send, 404, "not found").await;
                return;
            }
            Err(e) => {
                Self::send_reply(&mut send, &Self::to_wire_err(e)).await;
                return;
            }
        };
        if let Some(snap) = stream.take_initial_snapshot()
            && write_exec_frame(
                &mut send,
                &ExecResp::SseEvent {
                    event: snap.name().into(),
                    data: snap.data().to_owned(),
                    item_id: snap.item_id(),
                },
            )
            .await
            .is_err()
        {
            return;
        }
        loop {
            let next = tokio::select! {
                biased;
                _ = self.app.stopping.cancelled() => break,
                _ = peer_cancel.cancelled() => break,
                _ = send.stopped() => break,
                ev = stream.next(&self.app) => ev,
            };
            match next {
                NextSessionNotice::Event(notice) => {
                    if write_exec_frame(
                        &mut send,
                        &ExecResp::SseEvent {
                            event: notice.name().into(),
                            data: notice.data().to_owned(),
                            item_id: notice.item_id(),
                        },
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                }
                NextSessionNotice::ClusterActive => continue,
                NextSessionNotice::Closed => {
                    let _ = write_exec_frame(&mut send, &ExecResp::SseEnd).await;
                    let _ = send.finish();
                    return;
                }
            }
        }
        let _ = write_exec_frame(&mut send, &ExecResp::SseEnd).await;
        let _ = send.finish();
    }
}
