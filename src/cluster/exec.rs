use std::{sync::Arc, time::Duration};

use iroh::endpoint::{RecvStream, SendStream};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use tokio::sync::Semaphore;

use crate::{
    Error, Result,
    cluster::net::{FrameReadErr as ReadExecErr, read_json_frame, write_json_frame},
    codemode,
    id::{BranchId, EntryId, InboxId, McpServerId, MessageId},
    store::{Branch, BranchStatus, Db, branch},
};

mod plane;
mod presence;
mod server;

pub(crate) use plane::is_membership_changed_err;
pub use plane::{DeleteGateGuard, ExecPlane, WriterTarget};
pub use presence::{
    BranchOccupancy, NodePresence, PeerNetSummary, PeerWorkload, PresenceState, RunClaim,
};
pub use server::ExecServer;

pub(crate) trait LocalInbox {
    async fn enqueue_user_local(
        &self,
        bid: BranchId,
        content: Value,
        entry_ids: Vec<EntryId>,
        key: Option<String>,
        principal: String,
    ) -> Result<(bool, InboxId)>;
    async fn withdraw_local(&self, bid: BranchId, id: InboxId) -> Result<()>;
}
pub(crate) trait LocalBranchSettings {
    async fn patch_branch_local(&self, bid: BranchId, fields: Map<String, Value>)
    -> Result<Branch>;
}

const EXEC_REQ_HEADER_MAX: usize = 8 * 1024 * 1024;
const EXEC_REQ_BODY_MAX: usize = 1024 * 1024;
const EXEC_RESP_HEADER_MAX: usize = 8 * 1024 * 1024;
const EXEC_RESP_BODY_MAX: usize = 1024 * 1024;
const EXEC_BYTE_UNIT: usize = 64 * 1024;
const MAX_EXEC_BYTE_PERMITS: usize = 512; // 32 MiB byte budget
const MAX_GLOBAL_INBOUND_EXEC: usize = 128;
const MAX_PEER_INBOUND_EXEC: usize = 64;
const MAX_REMOTE_SSE_SUBS: usize = 64;
const MAX_PEER_REMOTE_SSE_SUBS: usize = 32;

const EXEC_REQ_READ_TIMEOUT: Duration = Duration::from_secs(15);
const EXEC_SHORT_TIMEOUT: Duration = Duration::from_secs(10);
const EXEC_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const EXEC_OP_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum ExecReq {
    PresenceSync {
        presence: NodePresence,
        #[serde(default)]
        want_reply: bool,
    },
    CheckOccupancy {
        branch_id: BranchId,
        #[serde(default)]
        claim: Option<RunClaim>,
    },
    ReleaseClaim {
        branch_id: BranchId,
        holder_node_id: String,
        claim_id: String,
    },
    StartRun {
        branch_id: BranchId,
        target: String,
        anchor: crate::agent::RunAnchor,
        delegation: Box<crate::delegation::DelegationContext>,
    },
    PauseRun {
        branch_id: BranchId,
        hard: bool,
    },
    EnqueueMessage {
        branch_id: BranchId,
        content: Value,
        idempotency_key: Option<String>,
        #[serde(default)]
        entry_ids: Vec<EntryId>,
    },
    WithdrawMessage {
        branch_id: BranchId,
        inbox_id: InboxId,
    },
    PatchBranch {
        delegation: Box<crate::delegation::DelegationContext>,
        branch_id: BranchId,
        fields: Map<String, Value>,
    },
    ListTasks {
        branch_id: BranchId,
        #[serde(default)]
        include_output: bool,
    },
    GetTask {
        branch_id: BranchId,
        task_id: String,
    },
    KillTask {
        branch_id: BranchId,
        task_id: String,
    },
    SubscribeBranchEvents {
        branch_id: BranchId,
    },
    OAuthCallback {
        server_id: McpServerId,
        url: String,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum ExecResp {
    Ack,
    Presence {
        presence: NodePresence,
    },
    Occupancy {
        occupied: bool,
        runner_node_id: Option<String>,
        status: Option<BranchStatus>,
        active_tasks: usize,
        #[serde(default)]
        occupied_by_claim: bool,
        #[serde(default)]
        branch_deleted: bool,
        #[serde(default)]
        heads: Vec<MessageId>,
    },
    Branch {
        branch: Value,
    },
    MessageEnqueued {
        id: InboxId,
        created: bool,
    },
    Tasks {
        tasks: Value,
    },
    Task {
        task: Value,
    },
    TaskKilled {
        result: Value,
    },
    SseEvent {
        event: String,
        data: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<MessageId>,
    },
    SseEnd,
    Error {
        status: u16,
        message: String,
    },
}

async fn write_exec_frame(
    send: &mut SendStream,
    header: &impl Serialize,
) -> std::result::Result<(), String> {
    write_json_frame(send, header, None, "exec").await
}

async fn read_exec_frame<T: DeserializeOwned>(
    recv: &mut RecvStream,
    max_header: usize,
    max_body: usize,
    byte_budget: &Arc<Semaphore>,
) -> std::result::Result<T, ReadExecErr> {
    let (parsed, _) = read_json_frame(
        recv,
        max_header,
        max_body,
        byte_budget,
        EXEC_BYTE_UNIT,
        "exec",
    )
    .await?;
    Ok(parsed)
}

fn wire_error(status: u16, message: String) -> Error {
    let code = axum::http::StatusCode::from_u16(status)
        .ok()
        .filter(|s| s.is_client_error() || s.is_server_error())
        .unwrap_or(axum::http::StatusCode::BAD_GATEWAY);
    Error::new(code, message)
}

fn decode_remote_branch(resp: ExecResp, op: &str) -> Result<Branch> {
    match resp {
        ExecResp::Branch { branch } => serde_json::from_value(branch)
            .map_err(|e| Error::internal(format!("invalid remote {op} reply: {e}"))),
        _ => Err(Error::internal(format!("unexpected remote {op} response"))),
    }
}

async fn db_list_tasks(db: &Db, bid: BranchId, include_output: bool) -> Result<Value> {
    db.call(move |s| {
        branch(&s.conn, bid)?;
        Ok(codemode::branch_tasks_snapshot(s, bid, include_output))
    })
    .await
}

async fn db_get_task(db: &Db, bid: BranchId, tid: &str) -> Result<Value> {
    let id = MessageId::from_task_id(tid).map_err(Error::bad)?;
    db.call(move |s| {
        branch(&s.conn, bid)?;
        codemode::get_task_status(s, bid, id)?.ok_or_else(|| {
            Error::new(
                axum::http::StatusCode::NOT_FOUND,
                "unknown codemode task in this branch".into(),
            )
        })
    })
    .await
}

async fn db_kill_task(db: &Db, bid: BranchId, tid: &str) -> Result<Value> {
    let id = MessageId::from_task_id(tid).map_err(Error::bad)?;
    db.call(move |s| {
        branch(&s.conn, bid)?;
        codemode::stop_task(s, bid, id).ok_or_else(|| {
            Error::new(
                axum::http::StatusCode::NOT_FOUND,
                "task is not active".into(),
            )
        })
    })
    .await
}
