use crate::net::{FrameReadErr as ReadFrameErr, PermittedBytes, read_json_frame, write_json_frame};
use bytes::Bytes;
use iroh::endpoint::{RecvStream, SendStream};
use mygo_tools::{HostError, limits::BODY_LIMIT};
use mygo_trust::identity::RemoteTarget;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;

pub(super) const CAP_RESP_HEADER_MAX: usize = 4 * 1024 * 1024;
pub(super) const CAP_RESP_BODY_MAX: usize = 16 * 1024 * 1024;
pub(super) const CAP_CHUNK_MAX: usize = mygo_host::streams::CHUNK;
const CAP_BYTE_UNIT: usize = 64 * 1024;
pub(super) const MAX_CAP_BYTE_PERMITS: usize = 1024; // 64 MiB global cap byte budget
pub(super) const MAX_GLOBAL_INBOUND_CAP: usize = 128;
pub(super) const MAX_PEER_INBOUND_CAP: usize = 64;

pub(super) const CAP_REQ_READ_TIMEOUT: Duration = Duration::from_secs(15);
pub(super) const CAP_ERROR_PEEK_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const CAP_PROC_REAP_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) fn client_byte_budget() -> Arc<Semaphore> {
    static BUDGET: std::sync::OnceLock<Arc<Semaphore>> = std::sync::OnceLock::new();
    BUDGET
        .get_or_init(|| Arc::new(Semaphore::new(MAX_CAP_BYTE_PERMITS)))
        .clone()
}

pub(super) async fn write_cap_frame(
    send: &mut SendStream,
    header: &impl Serialize,
    body: Option<Bytes>,
) -> std::result::Result<(), String> {
    write_json_frame(send, header, body, "cap").await
}

pub(super) async fn read_cap_frame<T: DeserializeOwned>(
    recv: &mut RecvStream,
    max_header: usize,
    max_body: usize,
    byte_budget: &Arc<Semaphore>,
) -> std::result::Result<(T, PermittedBytes), ReadFrameErr> {
    read_json_frame(
        recv,
        max_header,
        max_body,
        byte_budget,
        CAP_BYTE_UNIT,
        "capability",
    )
    .await
}

pub(super) async fn read_next_server_msg(
    mut recv: RecvStream,
    max_body: usize,
    byte_budget: Arc<Semaphore>,
) -> (
    RecvStream,
    std::result::Result<(CapServerMsg, PermittedBytes), ReadFrameErr>,
) {
    let res = read_cap_frame(&mut recv, CAP_RESP_HEADER_MAX, max_body, &byte_budget).await;
    (recv, res)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct HostErrorWire {
    message: String,
    code: Option<String>,
}

impl From<HostError> for HostErrorWire {
    fn from(err: HostError) -> Self {
        Self {
            code: err.code().map(str::to_owned),
            message: err.message().to_owned(),
        }
    }
}

impl From<HostErrorWire> for HostError {
    fn from(wire: HostErrorWire) -> Self {
        match wire.code {
            Some(code) => HostError::coded(code, wire.message),
            None => HostError::from(wire.message),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) enum Authority {
    Repository {
        target: String,
        delegation: mygo_trust::delegation::DelegationContext,
    },
    Worker {
        caps: mygo_trust::acl::CapPrimitives,
        deadline_ms: Option<i64>,
    },
}

#[derive(Serialize, Deserialize)]
pub(super) struct DelegatedRequest<T> {
    pub(super) authority: Authority,
    pub(super) operation: T,
}

pub(super) async fn write_request(
    send: &mut SendStream,
    peer: RemoteTarget<'_>,
    req: &CapReq,
    body: Option<Bytes>,
) -> std::result::Result<(), String> {
    let ctx = mygo_state::store::delegation::current().map_err(|e| e.to_string())?;
    if ctx.is_remote() {
        return Err("multi-hop capabilities are forbidden".into());
    }
    let authority = match peer {
        RemoteTarget::Worker(_) => Authority::Worker {
            caps: ctx.effective_caps.clone(),
            deadline_ms: ctx.deadline_ms,
        },
        RemoteTarget::Repository(peer) => Authority::Repository {
            target: peer.node_id.clone(),
            delegation: (*ctx).clone(),
        },
    };
    write_cap_frame(
        send,
        &DelegatedRequest {
            authority,
            operation: req,
        },
        body,
    )
    .await
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(super) enum CapReq {
    Call {
        method: String,
        args: Value,
        has_data: bool,
        bid: Option<String>,
        origin: Option<String>,
    },
    FsReadStream {
        path: String,
    },
    FsWriteStream {
        path: String,
        append: bool,
    },
    FsReadDir {
        path: String,
    },
    HttpStream {
        method: String,
        args: Value,
        has_data: bool,
        has_upload: bool,
        stream_response: bool,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(super) enum CapClientMsg {
    Chunk,
    Eof,
    UploadAbort,
    Cancel,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(super) enum CapServerMsg {
    CommandStarted {
        cwd: String,
    },
    CommandProgress {
        stream: String,
        dropped: u64,
    },
    McpPhase {
        phase: String,
    },
    Opened,
    HttpHead {
        status: u16,
        headers: Map<String, Value>,
    },
    Chunk,
    DirEntry {
        name: String,
        #[serde(rename = "type")]
        kind: String,
    },
    End,
    ProcResult {
        exit_code: Option<i64>,
        signal: Option<i32>,
        timed_out: bool,
        stdout_len: usize,
        stderr_len: usize,
        truncated: bool,
        vfs_sync: Option<Value>,
    },
    Reply {
        value: Value,
        has_data: bool,
    },
    Err(HostErrorWire),
}

pub(super) const CAP_REQ_HEADER_MAX: usize = 512 * 1024;
pub(super) const CAP_REQ_BODY_MAX: usize = BODY_LIMIT;

pub(super) async fn write_chunked_frames<T: Serialize>(
    send: &mut SendStream,
    msg: &T,
    mut bytes: Bytes,
) -> std::result::Result<(), String> {
    while !bytes.is_empty() {
        let piece = bytes.split_to(bytes.len().min(CAP_CHUNK_MAX));
        write_cap_frame(send, msg, Some(piece)).await?;
    }
    Ok(())
}

pub(super) async fn sleep_deadline(deadline: &Option<(tokio::time::Instant, String)>) {
    match deadline {
        Some((at, _)) => tokio::time::sleep_until(*at).await,
        None => std::future::pending().await,
    }
}
