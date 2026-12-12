use std::sync::Arc;

use iroh::endpoint::{RecvStream, SendStream};
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::{
    EXEC_REQ_BODY_MAX, EXEC_REQ_HEADER_MAX, EXEC_REQ_READ_TIMEOUT, ExecReq, ExecResp,
    MAX_EXEC_BYTE_PERMITS, MAX_GLOBAL_INBOUND_EXEC, MAX_PEER_INBOUND_EXEC,
    MAX_PEER_REMOTE_SSE_SUBS, MAX_REMOTE_SSE_SUBS, RunClaim, read_exec_frame, write_exec_frame,
};
use crate::{
    App, Error, Result,
    cluster::InboundLimit,
    cluster::net::FrameReadErr as ReadExecErr,
    cluster::peer_media_principal,
    events::NextBranchNotice,
    id::{BranchId, InboxId},
};
use mygo_types::Branch;

pub struct ExecServer {
    app: App,
    inbound: InboundLimit<MAX_GLOBAL_INBOUND_EXEC, MAX_PEER_INBOUND_EXEC>,
    subscriptions: InboundLimit<MAX_REMOTE_SSE_SUBS, MAX_PEER_REMOTE_SSE_SUBS>,
    byte_budget: Arc<Semaphore>,
}

impl ExecServer {
    pub const MAX_INBOUND: usize = MAX_GLOBAL_INBOUND_EXEC;
    pub const MAX_REMOTE_SSE: usize = MAX_REMOTE_SSE_SUBS;

    pub fn new(app: App) -> Self {
        Self {
            app,
            inbound: Default::default(),
            subscriptions: Default::default(),
            byte_budget: Arc::new(Semaphore::new(MAX_EXEC_BYTE_PERMITS)),
        }
    }

    pub fn inbound_used(&self) -> usize {
        self.inbound.used()
    }
    pub fn remote_sse_used(&self) -> usize {
        self.subscriptions.used()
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
        let Some(permits) = self
            .inbound
            .admit(
                &from_peer,
                "remote exec global concurrency limit reached",
                "remote exec peer concurrency limit reached",
                |message| Self::send_err(&mut send, 429, message),
            )
            .await
        else {
            return;
        };

        let read = tokio::time::timeout(
            EXEC_REQ_READ_TIMEOUT,
            read_exec_frame::<ExecReq>(
                &mut recv,
                EXEC_REQ_HEADER_MAX,
                EXEC_REQ_BODY_MAX,
                &self.byte_budget,
            ),
        );
        let req = match tokio::select! { biased; _ = peer_cancel.cancelled() => return, res = read => res }
        {
            Ok(Ok(req)) => req,
            Ok(Err(ReadExecErr::Protocol(message))) => {
                Self::send_err(&mut send, 400, message).await;
                return;
            }
            Ok(Err(ReadExecErr::Transport(_))) | Err(_) => return,
        };

        let auth_info = self.app.db.authorize_exec_peer(from_peer.clone()).await;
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
                            || target != self.app.cluster.local.node_id.as_str()
                            || delegation.is_remote()
                            || delegation.target_node_id != from_peer
                        {
                            return Err(Error::forbidden("remote execution not authorized"));
                        }
                        delegation.target_node_id = target;
                        delegation.intersect(crate::delegation::current()?.as_ref())?;
                        let delegation = crate::delegation::checked(&delegation, &self.app).await?;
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
                                .db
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
                        delegation.target_node_id = self.app.cluster.local.node_id.clone();
                        delegation.intersect(crate::delegation::current()?.as_ref())?;
                        let ctx = crate::delegation::checked(&delegation, &self.app).await?;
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
                    let res = self.app.db.list_tasks(branch_id, include_output).await;
                    Self::send_result(&mut send, res, |tasks| ExecResp::Tasks { tasks }).await;
                }
                ExecReq::GetTask { branch_id, task_id } => {
                    if !peer_acl.exec.control && !peer_acl.data.sessions_read {
                        Self::send_err(&mut send, 403, "peer lacks branch read/control permission")
                            .await;
                        return;
                    }
                    let res = self.app.db.get_task(branch_id, &task_id).await;
                    Self::send_result(&mut send, res, |task| ExecResp::Task { task }).await;
                }
                ExecReq::KillTask { branch_id, task_id } => {
                    if !peer_acl.exec.control {
                        Self::send_err(&mut send, 403, "peer lacks exec.control permission").await;
                        return;
                    }
                    let res = self.app.db.kill_task(branch_id, &task_id).await;
                    Self::send_result(&mut send, res, |result| ExecResp::TaskKilled { result })
                        .await;
                }
                ExecReq::SubscribeBranchEvents { branch_id } => {
                    if !peer_acl.data.sessions_read && !peer_acl.exec.control {
                        Self::send_err(&mut send, 403, "peer lacks sessions_read permission").await;
                        return;
                    }
                    let Some(_subscription) = self
                        .subscriptions
                        .admit(
                            &from_peer,
                            "remote SSE relay limit reached",
                            "remote SSE relay per-peer limit reached",
                            |message| Self::send_err(&mut send, 429, message),
                        )
                        .await
                    else {
                        return;
                    };
                    drop(permits);
                    self.handle_subscribe_events(branch_id, send, peer_cancel)
                        .await;
                }
                ExecReq::OAuthCallback { server_id, url } => {
                    let res = async {
                        self.app
                            .db
                            .check_oauth_peer(
                                &from_peer,
                                self.app.cluster.net.membership_gen(),
                                server_id,
                            )
                            .await?;
                        mygo_mcp::oauth::complete_local(&self.app.db, server_id, &url, None).await
                    }
                    .await;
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
        match self
            .app
            .db
            .check_occupancy(from_peer, bid, claim, share_heads)
            .await
        {
            Ok(probe) => ExecResp::Occupancy {
                occupied: probe.runner_node_id.is_some(),
                runner_node_id: probe.runner_node_id,
                status: probe.status,
                active_tasks: probe.active_tasks,
                occupied_by_claim: probe.occupied_by_claim,
                branch_deleted: probe.branch_deleted,
                heads: probe.heads,
            },
            Err(err) => Self::to_wire_err(err),
        }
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
        self.app.db.pause_local(bid, hard).await
    }

    async fn handle_withdraw_local(&self, bid: BranchId, mid: InboxId) -> Result<()> {
        self.prepare_local_write(bid)?;
        self.app.db.withdraw_local(bid, mid).await
    }

    async fn handle_patch_local(
        &self,
        bid: BranchId,
        fields: Map<String, Value>,
    ) -> Result<Branch> {
        self.prepare_local_write(bid)?;
        self.app.db.patch_branch_local(bid, fields).await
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
            .open_branch_stream(bid, true, None::<fn() -> _>)
            .await
        {
            Ok(s) => s,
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
