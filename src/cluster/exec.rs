use std::{collections::BTreeMap, sync::Arc, time::Duration};

use iroh::endpoint::{RecvStream, SendStream};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use tokio::sync::Semaphore;

use crate::{
    Error, Result,
    cluster::{
        ledger::AttachmentRef,
        net::{FrameReadErr as ReadExecErr, read_json_frame, write_json_frame},
    },
    codemode,
    id::{ItemId, McpServerId, SessionId},
    store::{Db, Session, SessionStatus, session},
};

mod plane;
mod presence;
mod server;

pub use plane::{DeleteGateGuard, ExecPlane, WriterTarget};
pub(crate) use plane::is_membership_changed_err;
pub use presence::{
    NodePresence, PeerNetSummary, PeerWorkload, PresenceState, RunClaim, SessionOccupancy,
};
pub use server::ExecServer;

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
        session_id: SessionId,
        #[serde(default)]
        claim: Option<RunClaim>,
    },
    ReleaseClaim {
        session_id: SessionId,
        holder_node_id: String,
        claim_id: String,
    },
    StartRun {
        session_id: SessionId,
    },
    PauseRun {
        session_id: SessionId,
        hard: bool,
    },
    EnqueueMessage {
        session_id: SessionId,
        content: Value,
        idempotency_key: Option<String>,
        #[serde(default)]
        attachments: Vec<AttachmentRef>,
    },
    WithdrawMessage {
        session_id: SessionId,
        message_id: ItemId,
    },
    PatchSession {
        session_id: SessionId,
        fields: Map<String, Value>,
    },
    ListTasks {
        session_id: SessionId,
        #[serde(default)]
        include_output: bool,
    },
    GetTask {
        session_id: SessionId,
        task_id: String,
    },
    KillTask {
        session_id: SessionId,
        task_id: String,
    },
    SubscribeSessionEvents {
        session_id: SessionId,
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
        status: Option<SessionStatus>,
        active_tasks: usize,
        #[serde(default)]
        occupied_by_claim: bool,
        #[serde(default)]
        session_deleted: bool,
        #[serde(default)]
        session_active_head_ts: String,
        #[serde(default)]
        session_vector: BTreeMap<String, i64>,
    },
    Session {
        session: Value,
    },
    MessageEnqueued {
        id: ItemId,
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
        item_id: Option<ItemId>,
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
    Error(code, message)
}

fn decode_remote_session(resp: ExecResp, op: &str) -> Result<Session> {
    match resp {
        ExecResp::Session { session } => serde_json::from_value(session)
            .map_err(|e| Error::internal(format!("invalid remote {op} reply: {e}"))),
        _ => Err(Error::internal(format!("unexpected remote {op} response"))),
    }
}

async fn db_list_tasks(db: &Db, sid: SessionId, include_output: bool) -> Result<Value> {
    db.call(move |s| {
        session(&s.conn, sid)?;
        Ok(codemode::session_tasks_snapshot(s, sid, include_output))
    })
    .await
}

async fn db_get_task(db: &Db, sid: SessionId, tid: &str) -> Result<Value> {
    let id = ItemId::from_task_id(tid).map_err(Error::bad)?;
    db.call(move |s| {
        session(&s.conn, sid)?;
        codemode::get_task_status(s, sid, id)?.ok_or_else(|| {
            Error(
                axum::http::StatusCode::NOT_FOUND,
                "unknown codemode task in this session".into(),
            )
        })
    })
    .await
}

async fn db_kill_task(db: &Db, sid: SessionId, tid: &str) -> Result<Value> {
    let id = ItemId::from_task_id(tid).map_err(Error::bad)?;
    db.call(move |s| {
        session(&s.conn, sid)?;
        codemode::stop_task(s, sid, id).ok_or_else(|| {
            Error(axum::http::StatusCode::NOT_FOUND, "task is not active".into())
        })
    })
    .await
}
