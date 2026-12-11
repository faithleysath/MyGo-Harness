use std::sync::Arc;

use iroh::endpoint::{RecvStream, SendStream};
use rusqlite::OptionalExtension;
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::{
    EXEC_REQ_BODY_MAX, EXEC_REQ_HEADER_MAX, EXEC_REQ_READ_TIMEOUT, ExecReq, ExecResp,
    LocalBranchSettings, LocalInbox, MAX_EXEC_BYTE_PERMITS, MAX_GLOBAL_INBOUND_EXEC,
    MAX_PEER_INBOUND_EXEC, MAX_PEER_REMOTE_SSE_SUBS, MAX_REMOTE_SSE_SUBS, RunClaim, db_get_task,
    db_kill_task, db_list_tasks, read_exec_frame, write_exec_frame,
};
use crate::{
    App, Error, Result,
    cluster::{
        WeakMap, ledger::probe_heads, net::FrameReadErr as ReadExecErr, peer_media_principal,
    },
    codemode,
    events::NextBranchNotice,
    id::{BranchId, InboxId},
    store::{Branch, branch},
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
            Self::send_err(
                &mut send,
                429,
                "remote exec global concurrency limit reached",
            )
            .await;
            return;
        };
        let peer_sem = self.peer_sem(&from_peer);
        let Ok(peer_permit) = peer_sem.try_acquire() else {
            Self::send_err(&mut send, 429, "remote exec peer concurrency limit reached").await;
            return;
        };

        let req = match tokio::time::timeout(
            EXEC_REQ_READ_TIMEOUT,
            read_exec_frame::<ExecReq>(
                &mut recv,
                EXEC_REQ_HEADER_MAX,
                EXEC_REQ_BODY_MAX,
                &self.byte_budget,
            ),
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
                let ctx = crate::delegation::DelegationContext::remote(
                    &s.conn,
                    &caller_id,
                    &s.local_node_id,
                    &ceiling,
                )?;
                Ok((peer_gov.acl, self_acl, ctx))
            })
            .await;
        let (peer_acl, self_acl, ctx) = match auth_info {
            Ok(pair) => pair,
            Err(err) => {
                Self::send_reply(&mut send, &Self::to_wire_err(err)).await;
                return;
            }
        };

        crate::delegation::scope(std::sync::Arc::new(ctx), async {
            match req {
                ExecReq::PresenceSync {
                    mut presence,
                    want_reply,
                } => {
                    if !peer_acl.exec.run {
                        presence.branches.clear();
                    }
                    self.app.exec.apply_remote_presence(&from_peer, presence);
                    let resp = if want_reply {
                        let mut reply_presence = self.app.exec.presence().local_snapshot();
                        if !peer_acl.data.sessions_read && !peer_acl.exec.control {
                            reply_presence.branches.clear();
                        }
                        ExecResp::Presence {
                            presence: reply_presence,
                        }
                    } else {
                        ExecResp::Ack
                    };
                    Self::send_reply(&mut send, &resp).await;
                }
                ExecReq::CheckOccupancy { branch_id, claim } => {
                    if !peer_acl.exec.run && !peer_acl.exec.control {
                        Self::send_err(&mut send, 403, "peer lacks exec permission").await;
                        return;
                    }
                    let resp = self
                        .handle_check_occupancy(
                            &from_peer,
                            branch_id,
                            claim,
                            peer_acl.data.sessions_read && self_acl.data.sessions_read,
                        )
                        .await;
                    Self::send_reply(&mut send, &resp).await;
                }
                ExecReq::ReleaseClaim {
                    branch_id,
                    holder_node_id,
                    claim_id,
                } => {
                    if !peer_acl.exec.run && !peer_acl.exec.control {
                        Self::send_err(&mut send, 403, "peer lacks exec permission").await;
                        return;
                    }
                    if holder_node_id != from_peer {
                        Self::send_err(
                            &mut send,
                            403,
                            "claim owner differs from authenticated peer",
                        )
                        .await;
                        return;
                    }
                    self.app.exec.presence().release_remote_claim(
                        branch_id,
                        &holder_node_id,
                        &claim_id,
                    );
                    Self::send_reply(&mut send, &ExecResp::Ack).await;
                }
                ExecReq::StartRun {
                    branch_id,
                    target,
                    anchor,
                    mut delegation,
                } => {
                    let result = async {
                        if !peer_acl.exec.control
                            || !self_acl.exec.run
                            || !peer_acl.data.sessions_read
                            || !peer_acl.data.sessions_write
                            || !self_acl.data.sessions_read
                            || !self_acl.data.sessions_write
                            || target != self.app.cluster.net.local_node_id()
                            || delegation.is_remote()
                            || delegation.target_node_id != from_peer
                        {
                            return Err(Error::forbidden("remote execution not authorized"));
                        }
                        delegation.target_node_id = target;
                        delegation.intersect(crate::delegation::current()?.as_ref())?;
                        let delegation = delegation.checked(&self.app).await?;
                        delegation.require_exec()?;
                        self.app.cluster.sync.catch_up(&from_peer).await?;
                        let principal = peer_media_principal(&from_peer).0;
                        crate::delegation::scope(
                            std::sync::Arc::new(delegation),
                            crate::agent::REMOTE_ANCHOR.scope(
                                anchor,
                                crate::agent::start_branch_as(
                                    &self.app, branch_id, None, principal,
                                ),
                            ),
                        )
                        .await
                    }
                    .await;
                    Self::send_result(&mut send, result, |branch| ExecResp::Branch {
                        branch: json!(branch),
                    })
                    .await;
                }
                ExecReq::PauseRun { branch_id, hard } => {
                    if !peer_acl.exec.control {
                        Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                        return;
                    }
                    let res = self.handle_pause_local(branch_id, hard).await;
                    Self::send_result(&mut send, res, |branch| ExecResp::Branch {
                        branch: json!(branch),
                    })
                    .await;
                }
                ExecReq::EnqueueMessage {
                    branch_id,
                    content,
                    idempotency_key,
                    entry_ids,
                } => {
                    if !peer_acl.exec.control
                        || !peer_acl.data.sessions_write
                        || !self_acl.data.sessions_write
                        || !peer_acl.data.sessions_read
                        || !self_acl.data.sessions_read
                    {
                        Self::send_err(
                            &mut send,
                            403,
                            "enqueue requires branch control and workspace read access",
                        )
                        .await;
                        return;
                    }
                    let res = match self.prepare_local_write(branch_id) {
                        Ok(()) => {
                            self.app
                                .enqueue_user_local(
                                    branch_id,
                                    content,
                                    entry_ids,
                                    idempotency_key,
                                    peer_media_principal(&from_peer).0,
                                )
                                .await
                        }
                        Err(err) => Err(err),
                    };
                    Self::send_result(&mut send, res, |(created, id)| ExecResp::MessageEnqueued {
                        id,
                        created,
                    })
                    .await;
                }
                ExecReq::WithdrawMessage {
                    branch_id,
                    inbox_id,
                } => {
                    if !peer_acl.exec.control {
                        Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                        return;
                    }
                    let res = self.handle_withdraw_local(branch_id, inbox_id).await;
                    Self::send_result(&mut send, res, |()| ExecResp::Ack).await;
                }
                ExecReq::PatchBranch {
                    branch_id,
                    fields,
                    mut delegation,
                } => {
                    if !peer_acl.exec.control || delegation.target_node_id != from_peer {
                        Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                        return;
                    }
                    let res = async {
                        delegation.target_node_id = self.app.cluster.net.local_node_id().to_owned();
                        delegation.intersect(crate::delegation::current()?.as_ref())?;
                        let ctx = delegation.checked(&self.app).await?;
                        if !ctx.data_scopes.sessions_write {
                            return Err(Error::forbidden("patch requires sessions_write"));
                        }
                        crate::delegation::scope(
                            std::sync::Arc::new(ctx),
                            self.handle_patch_local(branch_id, fields),
                        )
                        .await
                    }
                    .await;
                    Self::send_result(&mut send, res, |branch| ExecResp::Branch {
                        branch: json!(branch),
                    })
                    .await;
                }
                ExecReq::ListTasks {
                    branch_id,
                    include_output,
                } => {
                    if !peer_acl.exec.control && !peer_acl.data.sessions_read {
                        Self::send_err(&mut send, 403, "peer lacks branch read/control permission")
                            .await;
                        return;
                    }
                    let res = db_list_tasks(&self.app.db, branch_id, include_output).await;
                    Self::send_result(&mut send, res, |tasks| ExecResp::Tasks { tasks }).await;
                }
                ExecReq::GetTask { branch_id, task_id } => {
                    if !peer_acl.exec.control && !peer_acl.data.sessions_read {
                        Self::send_err(&mut send, 403, "peer lacks branch read/control permission")
                            .await;
                        return;
                    }
                    let res = db_get_task(&self.app.db, branch_id, &task_id).await;
                    Self::send_result(&mut send, res, |task| ExecResp::Task { task }).await;
                }
                ExecReq::KillTask { branch_id, task_id } => {
                    if !peer_acl.exec.control {
                        Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                        return;
                    }
                    let res = db_kill_task(&self.app.db, branch_id, &task_id).await;
                    Self::send_result(&mut send, res, |result| ExecResp::TaskKilled { result })
                        .await;
                }
                ExecReq::SubscribeBranchEvents { branch_id } => {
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
                        Self::send_err(&mut send, 429, "remote SSE relay per-peer limit reached")
                            .await;
                        return;
                    };
                    // Long-lived SSE streams use their own semaphores and must not hold short-RPC permits.
                    drop(peer_permit);
                    drop(global_permit);
                    self.handle_subscribe_events(branch_id, send, peer_cancel)
                        .await;
                }
                ExecReq::OAuthCallback { server_id, url } => {
                    if !peer_acl.data.secrets_write || !self_acl.data.secrets_write {
                        Self::send_err(&mut send, 403, "peer lacks secrets_write permission").await;
                        return;
                    }
                    let res =
                        crate::mcp::oauth::complete_local(&self.app.db, server_id, &url).await;
                    Self::send_result(&mut send, res, |()| ExecResp::Ack).await;
                }
            }
        })
        .await;
    }

    async fn handle_check_occupancy(
        &self,
        from_peer: &str,
        bid: BranchId,
        claim: Option<RunClaim>,
        share_heads: bool,
    ) -> ExecResp {
        if let Some(ref c) = claim
            && c.node_id != from_peer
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
                let branch_deleted = s
                    .conn
                    .prepare_cached("SELECT deleted FROM branches WHERE id=?1")?
                    .query_row([bid], |r| r.get::<_, bool>(0))
                    .optional()?
                    .unwrap_or(false);
                if branch_deleted {
                    return Ok(ExecResp::Occupancy {
                        occupied: false,
                        runner_node_id: None,
                        status: None,
                        active_tasks: 0,
                        occupied_by_claim: false,
                        branch_deleted: true,
                        heads: Vec::new(),
                    });
                }
                let heads = if share_heads {
                    probe_heads(&s.conn, bid)?
                } else {
                    Vec::new()
                };
                let local_occ = presence.local_owner(bid);
                let local_active_tasks = codemode::count_branch_tasks(s, bid);
                let (occupied, runner_node_id, status, active_tasks, occupied_by_claim) =
                    if s.is_local_busy(bid) || local_occ.is_some() {
                        let status = local_occ
                            .map(|o| o.status)
                            .or_else(|| branch(&s.conn, bid).ok().map(|r| r.status));
                        (
                            true,
                            Some(s.local_node_id.clone()),
                            status,
                            local_active_tasks,
                            false,
                        )
                    } else if let Some((owner_id, remote_occ)) = presence.remote_owner(bid)
                        && owner_id != claim_owner
                    {
                        (
                            true,
                            Some(owner_id),
                            Some(remote_occ.status),
                            remote_occ.active_tasks,
                            false,
                        )
                    } else if let Some(ref c) = claim {
                        match presence.check_or_register_remote_claim(bid, c) {
                            Err((holder, by_claim)) => (true, Some(holder), None, 0, by_claim),
                            Ok(()) => (false, None, None, 0, false),
                        }
                    } else if let Some((holder, by_claim)) =
                        presence.active_claim_holder_excluding(bid, &claim_owner)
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
                    branch_deleted: false,
                    heads,
                })
            })
            .await;

        res.unwrap_or_else(Self::to_wire_err)
    }

    fn prepare_local_write(&self, bid: BranchId) -> Result<()> {
        if let Some((owner_id, _)) = self.app.exec.presence().remote_owner(bid) {
            return Err(Error::conflict(format!(
                "branch is currently occupied on node {owner_id}"
            )));
        }
        Ok(())
    }

    async fn handle_pause_local(&self, bid: BranchId, hard: bool) -> Result<Branch> {
        self.prepare_local_write(bid)?;
        self.app.pause_local(bid, hard).await
    }

    async fn handle_withdraw_local(&self, bid: BranchId, mid: InboxId) -> Result<()> {
        self.prepare_local_write(bid)?;
        self.app.withdraw_local(bid, mid).await
    }

    async fn handle_patch_local(
        &self,
        bid: BranchId,
        fields: Map<String, Value>,
    ) -> Result<Branch> {
        self.prepare_local_write(bid)?;
        self.app.patch_branch_local(bid, fields).await
    }

    async fn handle_subscribe_events(
        &self,
        bid: BranchId,
        mut send: SendStream,
        peer_cancel: CancellationToken,
    ) {
        let mut stream = match self
            .app
            .db
            .call(move |s| s.open_branch_stream(bid, true, None::<fn() -> _>))
            .await
        {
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
                    message_id: snap.message_id(),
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
                ev = stream.next(&self.app.stopping) => ev,
            };
            match next {
                NextBranchNotice::Event(notice) => {
                    if write_exec_frame(
                        &mut send,
                        &ExecResp::SseEvent {
                            event: notice.name().into(),
                            data: notice.data().to_owned(),
                            message_id: notice.message_id(),
                        },
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                }
                NextBranchNotice::ClusterActive => continue,
                NextBranchNotice::Closed => {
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
