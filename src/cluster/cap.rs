use std::{borrow::Cow, io, sync::Arc, time::Duration};

use axum::body::Bytes;
use futures_util::StreamExt;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use tokio::{
    io::AsyncWriteExt,
    sync::{Semaphore, mpsc},
};
use tokio_util::sync::CancellationToken;

use crate::{
    App,
    cluster::{
        WeakMap,
        identity::PeerInfo,
        net::{
            ClusterNet, FrameReadErr as ReadFrameErr, PermittedBytes, read_json_frame,
            write_json_frame,
        },
    },
    codemode::{
        BoxFuture, ByteReader, ByteWriter, CommandGuard, CommandPreview, DirReader, Host,
        HostError, McpGuard, RemoteCommandProgress, Reply, Stream, StreamResource, files,
        io::{self as cm_io, BODY_LIMIT},
    },
    id::{ItemId, SessionId},
};

const CAP_REQ_HEADER_MAX: usize = 512 * 1024;
const CAP_REQ_BODY_MAX: usize = BODY_LIMIT;
const CAP_RESP_HEADER_MAX: usize = 4 * 1024 * 1024;
const CAP_RESP_BODY_MAX: usize = 16 * 1024 * 1024;
const CAP_CHUNK_MAX: usize = 64 * 1024;
const CAP_BYTE_UNIT: usize = 64 * 1024;
const MAX_CAP_BYTE_PERMITS: usize = 1024; // 64 MiB global cap byte budget
const MAX_GLOBAL_INBOUND_CAP: usize = 128;
const MAX_PEER_INBOUND_CAP: usize = 64;

const CAP_REQ_READ_TIMEOUT: Duration = Duration::from_secs(15);
const CAP_ERROR_PEEK_TIMEOUT: Duration = Duration::from_secs(2);
const CAP_PROC_REAP_TIMEOUT: Duration = Duration::from_secs(3);

fn client_byte_budget() -> Arc<Semaphore> {
    static BUDGET: std::sync::OnceLock<Arc<Semaphore>> = std::sync::OnceLock::new();
    BUDGET
        .get_or_init(|| Arc::new(Semaphore::new(MAX_CAP_BYTE_PERMITS)))
        .clone()
}

async fn write_cap_frame(
    send: &mut SendStream,
    header: &impl Serialize,
    body: Option<Bytes>,
) -> std::result::Result<(), String> {
    write_json_frame(send, header, body, "cap").await
}

async fn read_cap_frame<T: DeserializeOwned>(
    recv: &mut RecvStream,
    max_header: usize,
    max_body: usize,
    byte_budget: &Arc<Semaphore>,
) -> std::result::Result<(T, PermittedBytes), ReadFrameErr> {
    read_json_frame(recv, max_header, max_body, byte_budget, CAP_BYTE_UNIT, "capability").await
}

async fn read_next_server_msg(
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
struct HostErrorWire {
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
#[serde(tag = "op", rename_all = "snake_case")]
enum CapReq {
    Call {
        method: String,
        args: Value,
        has_data: bool,
        sid: Option<String>,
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
enum CapClientMsg {
    Chunk,
    Eof,
    UploadAbort,
    Cancel,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum CapServerMsg {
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
    },
    Reply {
        value: Value,
        has_data: bool,
    },
    Err(HostErrorWire),
}

struct CapStreamGuard {
    send: Option<SendStream>,
    recv: Option<RecvStream>,
    finished: bool,
}

impl CapStreamGuard {
    fn new(send: Option<SendStream>, recv: RecvStream) -> Self {
        Self {
            send,
            recv: Some(recv),
            finished: false,
        }
    }

    fn mark_finished(&mut self) {
        self.finished = true;
    }

    fn take_halves(&mut self) -> (Option<SendStream>, RecvStream) {
        self.finished = true;
        (self.send.take(), self.recv.take().expect("recv present"))
    }
}

impl Drop for CapStreamGuard {
    fn drop(&mut self) {
        if !self.finished {
            if let Some(mut send) = self.send.take() {
                let _ = send.reset(1u32.into());
            }
            if let Some(mut recv) = self.recv.take() {
                let _ = recv.stop(1u32.into());
            }
        }
    }
}

async fn next_stream_frame(
    guard: &mut CapStreamGuard,
    byte_budget: &Arc<Semaphore>,
) -> std::result::Result<Option<(CapServerMsg, PermittedBytes)>, HostError> {
    if guard.finished {
        return Ok(None);
    }
    let recv = guard.recv.as_mut().expect("recv present");
    match read_cap_frame::<CapServerMsg>(recv, CAP_RESP_HEADER_MAX, CAP_CHUNK_MAX, byte_budget)
        .await
    {
        Ok((CapServerMsg::End, _)) => {
            guard.mark_finished();
            if let Some(send) = guard.send.as_mut() {
                let _ = send.finish();
            }
            Ok(None)
        }
        Ok((CapServerMsg::Err(e), _)) => {
            guard.mark_finished();
            if let Some(send) = guard.send.as_mut() {
                let _ = send.finish();
            }
            Err(e.into())
        }
        Ok(frame) => Ok(Some(frame)),
        Err(ReadFrameErr::Protocol(e)) => Err(e.into()),
        Err(ReadFrameErr::Transport(e)) => Err(HostError::coded("ENODEUNREACH", e)),
    }
}

struct RemoteByteReader {
    guard: CapStreamGuard,
    byte_budget: Arc<Semaphore>,
}

impl RemoteByteReader {
    fn new(send: Option<SendStream>, recv: RecvStream, byte_budget: Arc<Semaphore>) -> Self {
        Self {
            guard: CapStreamGuard::new(send, recv),
            byte_budget,
        }
    }
}

impl ByteReader for RemoteByteReader {
    fn next_chunk(&mut self) -> BoxFuture<'_, std::result::Result<Option<Bytes>, HostError>> {
        Box::pin(async move {
            match next_stream_frame(&mut self.guard, &self.byte_budget).await? {
                None => Ok(None),
                Some((CapServerMsg::Chunk, data)) => Ok(Some(data.into_vec().into())),
                Some(_) => Err("unexpected remote stream chunk frame".into()),
            }
        })
    }
}

struct RemoteDirReader {
    guard: CapStreamGuard,
    byte_budget: Arc<Semaphore>,
}

impl RemoteDirReader {
    fn new(send: Option<SendStream>, recv: RecvStream, byte_budget: Arc<Semaphore>) -> Self {
        Self {
            guard: CapStreamGuard::new(send, recv),
            byte_budget,
        }
    }
}

impl DirReader for RemoteDirReader {
    fn next_entry(
        &mut self,
    ) -> BoxFuture<'_, std::result::Result<Option<(String, Cow<'static, str>)>, HostError>> {
        Box::pin(async move {
            match next_stream_frame(&mut self.guard, &self.byte_budget).await? {
                None => Ok(None),
                Some((CapServerMsg::DirEntry { name, kind }, _)) => {
                    Ok(Some((name, Cow::Owned(kind))))
                }
                Some(_) => Err("unexpected remote directory frame".into()),
            }
        })
    }
}

struct RemoteByteWriter {
    guard: CapStreamGuard,
    byte_budget: Arc<Semaphore>,
}

impl RemoteByteWriter {
    fn new(send: SendStream, recv: RecvStream, byte_budget: Arc<Semaphore>) -> Self {
        Self {
            guard: CapStreamGuard::new(Some(send), recv),
            byte_budget,
        }
    }

    async fn read_error_or_unreach(&mut self, write_err: String) -> HostError {
        let recv = self.guard.recv.as_mut().expect("recv present");
        if let Ok(Ok((CapServerMsg::Err(e), _))) = tokio::time::timeout(
            CAP_ERROR_PEEK_TIMEOUT,
            read_cap_frame::<CapServerMsg>(recv, CAP_RESP_HEADER_MAX, CAP_CHUNK_MAX, &self.byte_budget),
        )
        .await
        {
            self.guard.mark_finished();
            return e.into();
        }
        HostError::coded("ENODEUNREACH", write_err)
    }
}

impl ByteWriter for RemoteByteWriter {
    fn write_chunk<'a>(
        &'a mut self,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, std::result::Result<(), HostError>> {
        Box::pin(async move {
            if self.guard.finished {
                return Err("stream closed".into());
            }
            let res = {
                let send = self.guard.send.as_mut().expect("send present");
                write_cap_frame(
                    send,
                    &CapClientMsg::Chunk,
                    Some(Bytes::copy_from_slice(bytes)),
                )
                .await
            };
            if let Err(e) = res {
                return Err(self.read_error_or_unreach(e).await);
            }
            Ok(())
        })
    }

    fn finish(&mut self) -> BoxFuture<'_, std::result::Result<(), HostError>> {
        Box::pin(async move {
            if self.guard.finished {
                return Ok(());
            }
            let send_res = {
                let send = self.guard.send.as_mut().expect("send present");
                let r = write_cap_frame(send, &CapClientMsg::Eof, None).await;
                let _ = send.finish();
                r
            };
            if let Err(e) = send_res {
                return Err(self.read_error_or_unreach(e).await);
            }
            let recv = self.guard.recv.as_mut().expect("recv present");
            match read_cap_frame::<CapServerMsg>(
                recv,
                CAP_RESP_HEADER_MAX,
                CAP_CHUNK_MAX,
                &self.byte_budget,
            )
            .await
            {
                Ok((CapServerMsg::End, _)) => {
                    self.guard.mark_finished();
                    Ok(())
                }
                Ok((CapServerMsg::Err(e), _)) => {
                    self.guard.mark_finished();
                    Err(e.into())
                }
                Ok(_) => Err("unexpected remote stream finish response".into()),
                Err(ReadFrameErr::Protocol(e)) => Err(e.into()),
                Err(ReadFrameErr::Transport(e)) => Err(HostError::coded("ENODEUNREACH", e)),
            }
        })
    }
}

pub struct CapServer {
    app: App,
    global_sem: Arc<Semaphore>,
    peer_sems: WeakMap<String, Semaphore>,
    byte_budget: Arc<Semaphore>,
}

impl CapServer {
    pub const MAX_INBOUND: usize = MAX_GLOBAL_INBOUND_CAP;

    pub fn new(app: App) -> Self {
        Self {
            app,
            global_sem: Arc::new(Semaphore::new(MAX_GLOBAL_INBOUND_CAP)),
            peer_sems: WeakMap::default(),
            byte_budget: Arc::new(Semaphore::new(MAX_CAP_BYTE_PERMITS)),
        }
    }

    pub fn inbound_used(&self) -> usize {
        MAX_GLOBAL_INBOUND_CAP.saturating_sub(self.global_sem.available_permits())
    }

    fn peer_sem(&self, node_id: &str) -> Arc<Semaphore> {
        self.peer_sems
            .get_or_insert_with(node_id, || Semaphore::new(MAX_PEER_INBOUND_CAP))
    }

    async fn send_err(send: &mut SendStream, err: impl Into<HostError>) {
        let wire: HostErrorWire = err.into().into();
        let _ = write_cap_frame(send, &CapServerMsg::Err(wire), None).await;
        let _ = send.finish();
    }

    pub async fn handle_stream(
        &self,
        from_peer: String,
        mut send: SendStream,
        mut recv: RecvStream,
        peer_cancel: CancellationToken,
    ) {
        let Ok(_global) = self.global_sem.try_acquire() else {
            Self::send_err(&mut send, "remote capability global concurrency limit reached").await;
            return;
        };
        let peer_sem = self.peer_sem(&from_peer);
        let Ok(_peer) = peer_sem.try_acquire() else {
            Self::send_err(&mut send, "remote capability peer concurrency limit reached").await;
            return;
        };

        let call_cancel = peer_cancel.child_token();
        let _cancel_on_exit = call_cancel.clone().drop_guard();
        let req = match tokio::time::timeout(
            CAP_REQ_READ_TIMEOUT,
            read_cap_frame::<CapReq>(&mut recv, CAP_REQ_HEADER_MAX, CAP_REQ_BODY_MAX, &self.byte_budget),
        )
        .await
        {
            Ok(Ok(req)) => req,
            Ok(Err(ReadFrameErr::Protocol(msg))) => {
                Self::send_err(&mut send, msg).await;
                return;
            }
            Ok(Err(ReadFrameErr::Transport(_))) | Err(_) => return,
        };

        let (req, req_body) = req;
        let prim = match &req {
            CapReq::Call { method, .. } => crate::cluster::gov::CapPrimitive::from_method(method),
            CapReq::FsReadStream { .. }
            | CapReq::FsWriteStream { .. }
            | CapReq::FsReadDir { .. } => Some(crate::cluster::gov::CapPrimitive::Fs),
            CapReq::HttpStream { method, .. } => {
                crate::cluster::gov::CapPrimitive::from_method(method)
            }
        };
        let Some(prim) = prim else {
            Self::send_err(&mut send, HostError::coded("EINVAL", "unsupported remote capability")).await;
            return;
        };
        let caller_id = from_peer.clone();
        let ceiling = self.app.cluster.net.local_cap_ceiling().clone();
        let auth = self
            .app
            .db
            .call(move |s| {
                let local = crate::cluster::identity::load_local_node(&s.conn)?;
                let Some(caller_gov) = crate::cluster::gov::load_gov_node(&s.conn, &caller_id)?
                else {
                    return Ok((false, false));
                };
                if !caller_gov.is_active() {
                    return Ok((false, false));
                }
                let self_acl = crate::cluster::gov::self_effective_acl(&s.conn, &ceiling)?;
                let eff = crate::cluster::gov::effective_remote_capabilities(
                    &caller_gov.acl,
                    &self_acl,
                    &caller_id,
                    &local.node_id,
                    &ceiling,
                );
                Ok((eff.allows(prim), caller_gov.acl.data.sessions_read))
            })
            .await;
        let caller_sessions_r = match auth {
            Ok((true, sessions_r)) => sessions_r,
            Ok((false, _)) => {
                Self::send_err(
                    &mut send,
                    HostError::coded(
                        "EACCES",
                        format!(
                            "remote capability '{}' denied by cluster ACL or node policy",
                            prim.as_str()
                        ),
                    ),
                )
                .await;
                return;
            }
            Err(err) => {
                Self::send_err(&mut send, format!("ACL verification failed: {err}")).await;
                return;
            }
        };
        match req {
            CapReq::Call {
                method,
                args,
                has_data,
                sid,
                origin,
            } => {
                self.handle_call(
                    method,
                    args,
                    has_data.then_some(req_body),
                    sid,
                    origin,
                    caller_sessions_r,
                    send,
                    recv,
                    call_cancel,
                )
                .await;
            }
            CapReq::FsReadStream { path } => {
                self.spawn_passive_cancel_watcher(&send, recv, call_cancel.clone());
                self.handle_fs_read_stream(path, send, call_cancel).await;
            }
            CapReq::FsWriteStream { path, append } => {
                self.handle_fs_write_stream(path, append, send, recv, call_cancel)
                    .await;
            }
            CapReq::FsReadDir { path } => {
                self.spawn_passive_cancel_watcher(&send, recv, call_cancel.clone());
                self.handle_fs_read_dir(path, send, call_cancel).await;
            }
            CapReq::HttpStream {
                method,
                args,
                has_data,
                has_upload,
                stream_response,
            } => {
                self.handle_http_stream(
                    method,
                    args,
                    (has_data && !has_upload).then_some(req_body),
                    has_upload,
                    stream_response,
                    send,
                    recv,
                    call_cancel,
                )
                .await;
            }
        }
    }

    fn spawn_passive_cancel_watcher(
        &self,
        send: &SendStream,
        mut recv: RecvStream,
        call_cancel: CancellationToken,
    ) {
        let stopped = send.stopped();
        self.app.workers.spawn(async move {
            let mut probe = [0u8; 1];
            tokio::select! {
                biased;
                _ = call_cancel.cancelled() => {}
                _ = stopped => {
                    call_cancel.cancel();
                }
                _ = recv.read_exact(&mut probe) => {
                    call_cancel.cancel();
                }
            }
        });
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_call(
        &self,
        method: String,
        args: Value,
        data: Option<PermittedBytes>,
        sid: Option<String>,
        origin: Option<String>,
        caller_sessions_r: bool,
        mut send: SendStream,
        recv: RecvStream,
        call_cancel: CancellationToken,
    ) {
        if !args.is_object() {
            Self::send_err(&mut send, format!("{method} expects an options object")).await;
            return;
        }
        if method == "proc.exec" {
            self.handle_proc_call(args, data, send, recv, call_cancel).await;
            return;
        }
        let (data_vec, _data_permit) = match data {
            Some(pb) => {
                let (v, p) = pb.into_parts();
                (Some(v), p)
            }
            None => (None, None),
        };
        self.spawn_passive_cancel_watcher(&send, recv, call_cancel.clone());
        let reply = if method.starts_with("fs.") {
            tokio::select! {
                biased;
                _ = call_cancel.cancelled() => Err("cancelled".into()),
                res = files::execute_local(&self.app, &call_cancel, &method, &args, data_vec) => res,
            }
        } else if matches!(
            method.as_str(),
            "mcp.servers"
                | "mcp.tools"
                | "mcp.call"
                | "mcp.resources"
                | "mcp.resourceTemplates"
                | "mcp.readResource"
                | "mcp.prompts"
                | "mcp.getPrompt"
        ) {
            self.handle_mcp_call(&method, args, sid, origin, &mut send, &call_cancel)
                .await
        } else if method == "http.request" {
            tokio::select! {
                biased;
                _ = call_cancel.cancelled() => Err("cancelled".into()),
                res = async {
                    let prep = cm_io::execute_http_prepared(self.app.codemode.client(), &args, None, data_vec, false).await?;
                    cm_io::collect_http_body("http.request", prep).await
                } => res,
            }
        } else if method == "mygo.request" {
            tokio::select! {
                biased;
                _ = call_cancel.cancelled() => Err("cancelled".into()),
                res = async {
                    let prep = cm_io::execute_mygo_prepared(&self.app, &args, None, data_vec, false).await?;
                    cm_io::collect_http_body("mygo.request", prep).await
                } => res,
            }
        } else if matches!(method.as_str(), "ext.list" | "ext.describe" | "ext.call") {
            let parsed_sid = if caller_sessions_r {
                sid.as_deref().and_then(|s| s.parse::<SessionId>().ok())
            } else {
                None
            };
            tokio::select! {
                biased;
                _ = call_cancel.cancelled() => Err("cancelled".into()),
                res = cm_io::execute_ext_op(&self.app, parsed_sid, &method, &args) => res,
            }
        } else {
            Err(format!("unsupported remote capability operation {method}").into())
        };

        match reply {
            Ok(reply) => {
                let msg = CapServerMsg::Reply {
                    value: reply.value,
                    has_data: reply.data.is_some(),
                };
                if write_cap_frame(&mut send, &msg, reply.data).await.is_ok() {
                    let _ = send.finish();
                }
            }
            Err(e) => {
                Self::send_err(&mut send, e).await;
            }
        }
    }

    async fn handle_proc_call(
        &self,
        args: Value,
        stdin: Option<PermittedBytes>,
        mut send: SendStream,
        mut recv: RecvStream,
        call_cancel: CancellationToken,
    ) {
        let (stdin_vec, _stdin_permit) = match stdin {
            Some(pb) => {
                let (v, p) = pb.into_parts();
                (Some(v), p)
            }
            None => (None, None),
        };
        let (program, argv, cwd) = match cm_io::validate_command(&self.app, &args) {
            Ok(validated) => validated,
            Err(e) => {
                Self::send_err(&mut send, HostError::from(e)).await;
                return;
            }
        };
        let cwd_str = cwd.to_string_lossy().into_owned();
        if write_cap_frame(&mut send, &CapServerMsg::CommandStarted { cwd: cwd_str }, None)
            .await
            .is_err()
        {
            return;
        }
        // Watch client Cancel message, EOF/Reset, or SendStream STOP_SENDING.
        let cancel_tok = call_cancel.clone();
        let stopped = send.stopped();
        let budget = self.byte_budget.clone();
        self.app.workers.spawn(async move {
            tokio::select! {
                biased;
                _ = cancel_tok.cancelled() => {}
                _ = stopped => {
                    cancel_tok.cancel();
                }
                _ = read_cap_frame::<CapClientMsg>(&mut recv, CAP_REQ_HEADER_MAX, CAP_CHUNK_MAX, &budget) => {
                    cancel_tok.cancel();
                }
            }
        });

        let progress = Arc::new(RemoteCommandProgress::default());
        let cmd_progress = progress.clone();
        let cmd_cancel = call_cancel.clone();
        let mut cmd_handle = self.app.workers.spawn(async move {
            let preview = CommandPreview::Remote(&cmd_progress);
            cm_io::execute_command_validated(
                &program,
                &argv,
                &cwd,
                &args,
                stdin_vec,
                cmd_cancel,
                &preview,
            )
            .await
        });

        let cmd_res = loop {
            tokio::select! {
                biased;
                res = &mut cmd_handle => {
                    break res;
                }
                _ = progress.wait_pending(), if !call_cancel.is_cancelled() => {
                    let (out_d, out_b, err_d, err_b) = progress.drain();
                    if out_d > 0 || !out_b.is_empty() {
                        let _ = write_cap_frame(
                            &mut send,
                            &CapServerMsg::CommandProgress {
                                stream: "stdout".into(),
                                dropped: out_d,
                            },
                            Some(Bytes::from(out_b)),
                        )
                        .await;
                    }
                    if err_d > 0 || !err_b.is_empty() {
                        let _ = write_cap_frame(
                            &mut send,
                            &CapServerMsg::CommandProgress {
                                stream: "stderr".into(),
                                dropped: err_d,
                            },
                            Some(Bytes::from(err_b)),
                        )
                        .await;
                    }
                    tokio::select! {
                        biased;
                        res = &mut cmd_handle => break res,
                        _ = call_cancel.cancelled() => {}
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                    }
                }
            }
        };

        let result = match cmd_res {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(e)) => Err(HostError::from(e)),
            Err(e) => Err(HostError::from(format!("proc.exec worker panicked: {e}"))),
        };
        match result {
            Ok(val) => {
                let stdout_bytes = val.get("stdout").and_then(Value::as_str).unwrap_or_default().as_bytes();
                let stderr_bytes = val.get("stderr").and_then(Value::as_str).unwrap_or_default().as_bytes();
                let mut body = Vec::with_capacity(stdout_bytes.len() + stderr_bytes.len());
                body.extend_from_slice(stdout_bytes);
                body.extend_from_slice(stderr_bytes);
                let msg = CapServerMsg::ProcResult {
                    exit_code: val.get("exit_code").and_then(Value::as_i64),
                    signal: val
                        .get("signal")
                        .and_then(Value::as_i64)
                        .and_then(|v| i32::try_from(v).ok()),
                    timed_out: val
                        .get("timed_out")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    stdout_len: stdout_bytes.len(),
                    stderr_len: stderr_bytes.len(),
                    truncated: val
                        .get("truncated")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                };
                if write_cap_frame(&mut send, &msg, Some(body.into()))
                    .await
                    .is_ok()
                {
                    let _ = send.finish();
                }
            }
            Err(e) => {
                Self::send_err(&mut send, e).await;
            }
        }
    }

    async fn handle_mcp_call(
        &self,
        method: &str,
        args: Value,
        sid: Option<String>,
        origin: Option<String>,
        send: &mut SendStream,
        call_cancel: &CancellationToken,
    ) -> std::result::Result<Reply, HostError> {
        let sid: SessionId = sid
            .as_deref()
            .ok_or_else(|| HostError::from("missing session id for mcp operation"))?
            .parse()
            .map_err(|_| HostError::from("invalid session id for mcp operation"))?;
        let origin: ItemId = origin
            .as_deref()
            .ok_or_else(|| HostError::from("missing origin id for mcp operation"))?
            .parse()
            .map_err(|_| HostError::from("invalid origin id for mcp operation"))?;

        let (phase_tx, mut phase_rx) = mpsc::unbounded_channel::<&'static str>();
        let fut = crate::mcp::execute(&self.app, sid, origin, method, args, |phase| {
            let _ = phase_tx.send(phase);
        });
        tokio::pin!(fut);

        loop {
            tokio::select! {
                biased;
                _ = call_cancel.cancelled() => return Err("cancelled".into()),
                res = &mut fut => return res.map_err(HostError::from),
                Some(phase) = phase_rx.recv() => {
                    let _ = write_cap_frame(
                        send,
                        &CapServerMsg::McpPhase { phase: phase.to_owned() },
                        None,
                    )
                    .await;
                }
            }
        }
    }

    async fn handle_fs_read_stream(
        &self,
        path: String,
        mut send: SendStream,
        call_cancel: CancellationToken,
    ) {
        let file = match files::open_stream_read(&self.app, &path, &call_cancel).await {
            Ok(f) => f,
            Err(e) => {
                Self::send_err(&mut send, e).await;
                return;
            }
        };
        if write_cap_frame(&mut send, &CapServerMsg::Opened, None)
            .await
            .is_err()
        {
            return;
        }
        let mut chunks = tokio_util::io::ReaderStream::with_capacity(file, CAP_CHUNK_MAX);
        loop {
            let bytes = tokio::select! {
                biased;
                _ = call_cancel.cancelled() => return,
                next = chunks.next() => match next {
                    Some(Ok(bytes)) => bytes,
                    Some(Err(e)) => {
                        Self::send_err(&mut send, HostError::from(e).context(format!("fs.read {path}"))).await;
                        return;
                    }
                    None => break,
                }
            };
            let mut bytes = bytes;
            while !bytes.is_empty() {
                let piece = bytes.split_to(bytes.len().min(CAP_CHUNK_MAX));
                if write_cap_frame(&mut send, &CapServerMsg::Chunk, Some(piece))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
        if write_cap_frame(&mut send, &CapServerMsg::End, None)
            .await
            .is_ok()
        {
            let _ = send.finish();
        }
    }

    async fn handle_fs_write_stream(
        &self,
        path: String,
        append: bool,
        mut send: SendStream,
        mut recv: RecvStream,
        call_cancel: CancellationToken,
    ) {
        let mut file = match files::open_stream_write(&self.app, &path, append, &call_cancel).await
        {
            Ok(f) => f,
            Err(e) => {
                Self::send_err(&mut send, e).await;
                let _ = recv.stop(1u32.into());
                return;
            }
        };
        if write_cap_frame(&mut send, &CapServerMsg::Opened, None)
            .await
            .is_err()
        {
            return;
        }
        loop {
            let msg = tokio::select! {
                biased;
                _ = call_cancel.cancelled() => return,
                r = read_cap_frame::<CapClientMsg>(&mut recv, CAP_REQ_HEADER_MAX, CAP_CHUNK_MAX, &self.byte_budget) => r,
            };
            match msg {
                Ok((CapClientMsg::Chunk, bytes)) => {
                    if let Err(e) = file.write_all(&bytes).await {
                        Self::send_err(&mut send, HostError::from(e).context(format!("fs.write {path}"))).await;
                        let _ = recv.stop(1u32.into());
                        return;
                    }
                }
                Ok((CapClientMsg::Eof, _)) => {
                    if let Err(e) = file.flush().await {
                        Self::send_err(&mut send, HostError::from(e).context(format!("fs.write {path}"))).await;
                        let _ = recv.stop(1u32.into());
                        return;
                    }
                    if write_cap_frame(&mut send, &CapServerMsg::End, None)
                        .await
                        .is_ok()
                    {
                        let _ = send.finish();
                    }
                    return;
                }
                Ok((CapClientMsg::Cancel | CapClientMsg::UploadAbort, _)) => return,
                Err(ReadFrameErr::Protocol(e)) => {
                    Self::send_err(&mut send, e).await;
                    let _ = recv.stop(1u32.into());
                    return;
                }
                Err(ReadFrameErr::Transport(_)) => return,
            }
        }
    }

    async fn handle_fs_read_dir(
        &self,
        path: String,
        mut send: SendStream,
        call_cancel: CancellationToken,
    ) {
        let mut dir = match files::open_read_dir(&self.app, &path, &call_cancel).await {
            Ok(d) => d,
            Err(e) => {
                Self::send_err(&mut send, e).await;
                return;
            }
        };
        if write_cap_frame(&mut send, &CapServerMsg::Opened, None)
            .await
            .is_err()
        {
            return;
        }
        loop {
            let entry = tokio::select! {
                biased;
                _ = call_cancel.cancelled() => return,
                r = files::next_dir_entry(&mut dir) => match r {
                    Ok(e) => e,
                    Err(e) => {
                        Self::send_err(&mut send, e.context(format!("fs.readDir {path}"))).await;
                        return;
                    }
                }
            };
            let Some((name, kind)) = entry else {
                break;
            };
            let msg = CapServerMsg::DirEntry {
                name,
                kind: kind.to_owned(),
            };
            if write_cap_frame(&mut send, &msg, None).await.is_err() {
                return;
            }
        }
        if write_cap_frame(&mut send, &CapServerMsg::End, None)
            .await
            .is_ok()
        {
            let _ = send.finish();
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_http_stream(
        &self,
        method: String,
        args: Value,
        data: Option<PermittedBytes>,
        has_upload: bool,
        stream_response: bool,
        mut send: SendStream,
        mut recv: RecvStream,
        call_cancel: CancellationToken,
    ) {
        if !matches!(method.as_str(), "http.request" | "mygo.request") {
            Self::send_err(&mut send, format!("unsupported stream operation {method}")).await;
            return;
        }
        if !args.is_object() {
            Self::send_err(&mut send, format!("{method} expects an options object")).await;
            return;
        }
        let (data_vec, _data_permit) = match data {
            Some(pb) => {
                let (v, p) = pb.into_parts();
                (Some(v), p)
            }
            None => (None, None),
        };
        let upload: Option<(cm_io::BoxUploadStream, Option<CancellationToken>)> = if has_upload {
            let (tx, rx) = mpsc::channel::<std::result::Result<PermittedBytes, io::Error>>(2);
            let upload_cancel = call_cancel.clone();
            let stopped = send.stopped();
            let budget = self.byte_budget.clone();
            self.app.workers.spawn(async move {
                let mut drop_rx = false;
                let mut eof_or_aborted = false;
                loop {
                    if upload_cancel.is_cancelled() {
                        break;
                    }
                    let res = read_cap_frame::<CapClientMsg>(
                        &mut recv,
                        CAP_REQ_HEADER_MAX,
                        CAP_CHUNK_MAX,
                        &budget,
                    )
                    .await;
                    match res {
                        Ok((CapClientMsg::Chunk, bytes)) => {
                            if !drop_rx {
                                let send_res = tokio::select! {
                                    biased;
                                    _ = upload_cancel.cancelled() => break,
                                    r = tx.send(Ok(bytes)) => r,
                                };
                                if send_res.is_err() {
                                    drop_rx = true;
                                }
                            }
                        }
                        Ok((CapClientMsg::Eof | CapClientMsg::UploadAbort, _)) => {
                            eof_or_aborted = true;
                            break;
                        }
                        Ok((CapClientMsg::Cancel, _)) => {
                            upload_cancel.cancel();
                            return;
                        }
                        Err(_) => {
                            if !drop_rx {
                                let _ = tx
                                    .send(Err(io::Error::new(
                                        io::ErrorKind::Interrupted,
                                        "upload stopped",
                                    )))
                                    .await;
                            }
                            upload_cancel.cancel();
                            return;
                        }
                    }
                }
                drop(tx);
                if eof_or_aborted {
                    let mut buf = [0u8; 1];
                    tokio::select! {
                        biased;
                        _ = upload_cancel.cancelled() => {}
                        _ = stopped => {
                            upload_cancel.cancel();
                        }
                        _ = recv.read_exact(&mut buf) => {
                            upload_cancel.cancel();
                        }
                    }
                }
            });
            let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                rx.recv()
                    .await
                    .map(|part| (part.map(PermittedBytes::into_vec), rx))
            });
            Some((Box::pin(stream), None))
        } else {
            self.spawn_passive_cancel_watcher(&send, recv, call_cancel.clone());
            None
        };

        let prep = tokio::select! {
            biased;
            _ = call_cancel.cancelled() => Err(HostError::from("cancelled")),
            res = async {
                if method == "http.request" {
                    cm_io::execute_http_prepared(
                        self.app.codemode.client(),
                        &args,
                        upload,
                        data_vec,
                        stream_response,
                    )
                    .await
                } else {
                    cm_io::execute_mygo_prepared(&self.app, &args, upload, data_vec, stream_response)
                        .await
                }
            } => res,
        };
        let mut prep = match prep {
            Ok(p) => p,
            Err(e) => {
                Self::send_err(&mut send, e).await;
                return;
            }
        };

        if !stream_response {
            let collected = tokio::select! {
                biased;
                _ = call_cancel.cancelled() => Err(HostError::from("cancelled")),
                res = cm_io::collect_http_body(&method, prep) => res,
            };
            match collected {
                Ok(reply) => {
                    let msg = CapServerMsg::Reply {
                        value: reply.value,
                        has_data: reply.data.is_some(),
                    };
                    if write_cap_frame(&mut send, &msg, reply.data).await.is_ok() {
                        let _ = send.finish();
                    }
                }
                Err(e) => {
                    Self::send_err(&mut send, e).await;
                }
            }
            return;
        }

        let head = CapServerMsg::HttpHead {
            status: prep.status,
            headers: prep.headers,
        };
        if write_cap_frame(&mut send, &head, None).await.is_err() {
            return;
        }
        loop {
            let next: Option<std::result::Result<Bytes, HostError>> = tokio::select! {
                biased;
                _ = call_cancel.cancelled() => return,
                _ = async {
                    match &prep.stream_deadline {
                        Some((at, _)) => tokio::time::sleep_until(*at).await,
                        None => std::future::pending().await,
                    }
                } => {
                    let msg = prep
                        .stream_deadline
                        .map_or_else(|| "timeout".to_owned(), |(_, m)| m);
                    Self::send_err(&mut send, HostError::coded("ETIMEDOUT", msg)).await;
                    return;
                }
                chunk = prep.stream.next() => chunk,
            };
            let Some(chunk_res) = next else {
                break;
            };
            let bytes = match chunk_res {
                Ok(b) => b,
                Err(e) => {
                    Self::send_err(&mut send, e).await;
                    return;
                }
            };
            let mut bytes = bytes;
            while !bytes.is_empty() {
                let piece = bytes.split_to(bytes.len().min(CAP_CHUNK_MAX));
                if write_cap_frame(&mut send, &CapServerMsg::Chunk, Some(piece))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
        if write_cap_frame(&mut send, &CapServerMsg::End, None)
            .await
            .is_ok()
        {
            let _ = send.finish();
        }
    }
}

async fn open_cap_bi(
    net: &Arc<ClusterNet>,
    peer: &PeerInfo,
    cancel: &CancellationToken,
) -> std::result::Result<(Connection, CancellationToken, SendStream, RecvStream), HostError> {
    for attempt in 0..2 {
        let (conn, peer_cancel) = net
            .get_or_dial_cap_connection(peer, cancel)
            .await
            .map_err(|msg| {
                if cancel.is_cancelled() {
                    HostError::from("cancelled")
                } else {
                    HostError::coded("ENODEUNREACH", msg)
                }
            })?;
        let bi = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("cancelled".into()),
            _ = peer_cancel.cancelled() => Err("peer cap connection closed".to_owned()),
            res = conn.open_bi() => res.map_err(|e| e.to_string()),
        };
        match bi {
            Ok((send, recv)) => return Ok((conn, peer_cancel, send, recv)),
            Err(_) if attempt == 0 => {
                net.evict_cap_conn(&peer.node_id, &conn);
                continue;
            }
            Err(e) => {
                net.evict_cap_conn(&peer.node_id, &conn);
                return Err(HostError::coded(
                    "ENODEUNREACH",
                    format!("failed to open stream to {}: {e}", peer.name),
                ));
            }
        }
    }
    unreachable!()
}

pub(crate) async fn execute_remote(
    host: &Host,
    peer: PeerInfo,
    op: &str,
    mut args: Value,
    data: Option<Vec<u8>>,
) -> std::result::Result<Reply, HostError> {
    if host.cancel.is_cancelled() {
        return Err("cancelled".into());
    }
    match op {
        "fs.read" if files::flag(&args, "stream", false)? => {
            let path = files::validate_stream_read(&args, data.is_some())?;
            let slot = host.streams.reserve()?;
            let (send, recv, budget) =
                open_remote_fs_stream(host, &peer, &CapReq::FsReadStream { path }).await?;
            let id = slot.insert(StreamResource::Reader(Box::new(RemoteByteReader::new(
                send, recv, budget,
            ))));
            Ok(Reply::value(json!(id)))
        }
        "fs.write" if files::flag(&args, "stream", false)? => {
            let (path, append) = files::validate_stream_write(&args, data.is_some())?;
            let slot = host.streams.reserve()?;
            let (send, recv, budget) =
                open_remote_fs_stream(host, &peer, &CapReq::FsWriteStream { path, append }).await?;
            let id = slot.insert(StreamResource::Writer(Box::new(RemoteByteWriter::new(
                send.expect("send present"),
                recv,
                budget,
            ))));
            Ok(Reply::value(json!(id)))
        }
        "fs.readDir" => {
            let path = files::path_arg(&args, "path")?.to_string_lossy().into_owned();
            let slot = host.streams.reserve()?;
            let (send, recv, budget) =
                open_remote_fs_stream(host, &peer, &CapReq::FsReadDir { path }).await?;
            let id = slot.insert(StreamResource::Directory(Box::new(RemoteDirReader::new(
                send, recv, budget,
            ))));
            Ok(Reply::value(json!(id)))
        }
        "http.request" | "mygo.request"
            if args.get("stream").and_then(Value::as_bool) == Some(true)
                || args.get("upload").is_some_and(|v| !v.is_null()) =>
        {
            execute_remote_http_stream(host, &peer, op, &mut args, data).await
        }
        "proc.exec" => execute_remote_proc(host, &peer, args, data).await,
        op_name if op_name.starts_with("mcp.") => {
            execute_remote_mcp(host, &peer, op_name, args).await
        }
        _ => execute_remote_simple_call(host, &peer, op, args, data).await,
    }
}

async fn open_remote_fs_stream(
    host: &Host,
    peer: &PeerInfo,
    req: &CapReq,
) -> std::result::Result<(Option<SendStream>, RecvStream, Arc<Semaphore>), HostError> {
    let (_conn, peer_cancel, mut send, mut recv) =
        open_cap_bi(&host.app.cluster.net, peer, &host.cancel).await?;
    if let Err(e) = write_cap_frame(&mut send, req, None).await {
        let _ = send.reset(1u32.into());
        let _ = recv.stop(1u32.into());
        return Err(HostError::coded("ENODEUNREACH", e));
    }
    let mut guard = CapStreamGuard::new(Some(send), recv);
    let budget = client_byte_budget();
    read_opened(
        guard.recv.as_mut().unwrap(),
        &host.cancel,
        &peer_cancel,
        &peer.name,
        &budget,
    )
    .await?;
    let (send, recv) = guard.take_halves();
    Ok((send, recv, budget))
}

async fn read_opened(
    recv: &mut RecvStream,
    cancel: &CancellationToken,
    peer_cancel: &CancellationToken,
    peer_name: &str,
    budget: &Arc<Semaphore>,
) -> std::result::Result<(), HostError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err("cancelled".into()),
        _ = peer_cancel.cancelled() => Err(HostError::coded(
            "ENODEUNREACH",
            format!("node {peer_name} disconnected"),
        )),
        frame = read_cap_frame::<CapServerMsg>(recv, CAP_RESP_HEADER_MAX, CAP_CHUNK_MAX, budget) => match frame {
            Ok((CapServerMsg::Opened, _)) => Ok(()),
            Ok((CapServerMsg::Err(e), _)) => Err(e.into()),
            Ok(_) => Err("unexpected capability open response".into()),
            Err(ReadFrameErr::Protocol(e)) => Err(e.into()),
            Err(ReadFrameErr::Transport(e)) => Err(HostError::coded("ENODEUNREACH", e)),
        }
    }
}

async fn execute_remote_simple_call(
    host: &Host,
    peer: &PeerInfo,
    op: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> std::result::Result<Reply, HostError> {
    if data.as_ref().is_some_and(|b| b.len() > CAP_REQ_BODY_MAX) {
        return Err("host data exceeds 8 MiB".into());
    }
    let http_deadline = match op {
        "http.request" | "mygo.request" => cm_io::timeout(&args)
            .map_err(|e| cm_io::http_validate_error(op, &e))?
            .map(|d| {
                (
                    tokio::time::Instant::now() + d,
                    cm_io::http_timeout_message(op, "send", &args),
                )
            }),
        _ => None,
    };
    let (_conn, peer_cancel, mut send, mut recv) =
        open_cap_bi(&host.app.cluster.net, peer, &host.cancel).await?;
    let req = CapReq::Call {
        method: op.to_owned(),
        args,
        has_data: data.is_some(),
        sid: if op.starts_with("ext.") {
            Some(host.sid.to_string())
        } else {
            None
        },
        origin: None,
    };
    if let Err(e) = write_cap_frame(&mut send, &req, data.map(Bytes::from)).await {
        let _ = send.reset(1u32.into());
        let _ = recv.stop(1u32.into());
        return Err(HostError::coded("ENODEUNREACH", e));
    }
    let mut guard = CapStreamGuard::new(Some(send), recv);
    let budget = client_byte_budget();
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        _ = peer_cancel.cancelled() => Err(HostError::coded(
            "ENODEUNREACH",
            format!("node {} disconnected during {op}", peer.name),
        )),
        _ = async {
            match &http_deadline {
                Some((at, _)) => tokio::time::sleep_until(*at).await,
                None => std::future::pending().await,
            }
        } => Err(HostError::coded(
            "ETIMEDOUT",
            http_deadline.map_or_else(|| "timeout".to_owned(), |(_, m)| m),
        )),
        frame = read_cap_frame::<CapServerMsg>(
            guard.recv.as_mut().unwrap(),
            CAP_RESP_HEADER_MAX,
            CAP_RESP_BODY_MAX,
            &budget,
        ) => match frame {
            Ok((CapServerMsg::Reply { value, has_data }, body)) => {
                guard.mark_finished();
                if let Some(s) = guard.send.as_mut() {
                    let _ = s.finish();
                }
                Ok(Reply {
                    value,
                    data: has_data.then(|| body.into_vec().into()),
                })
            }
            Ok((CapServerMsg::Err(e), _)) => {
                guard.mark_finished();
                if let Some(s) = guard.send.as_mut() {
                    let _ = s.finish();
                }
                Err(e.into())
            }
            Ok(_) => Err(format!("unexpected remote reply for {op}").into()),
            Err(ReadFrameErr::Protocol(e)) => Err(e.into()),
            Err(ReadFrameErr::Transport(e)) => Err(HostError::coded(
                "ENODEUNREACH",
                format!("node {} disconnected during {op}: {e}", peer.name),
            )),
        }
    }
}

async fn execute_remote_mcp(
    host: &Host,
    peer: &PeerInfo,
    op: &str,
    args: Value,
) -> std::result::Result<Reply, HostError> {
    let mcp_guard = McpGuard::start(&host.live, &peer.name, op, &args);
    let (_conn, peer_cancel, mut send, mut recv) =
        open_cap_bi(&host.app.cluster.net, peer, &host.cancel).await?;
    let req = CapReq::Call {
        method: op.to_owned(),
        args,
        has_data: false,
        sid: Some(host.sid.as_str().to_owned()),
        origin: Some(host.origin.as_str().to_owned()),
    };
    if let Err(e) = write_cap_frame(&mut send, &req, None).await {
        let _ = send.reset(1u32.into());
        let _ = recv.stop(1u32.into());
        return Err(disconnect_mcp_error(op, &peer.name, &e));
    }
    let mut guard = CapStreamGuard::new(Some(send), recv);
    let budget = client_byte_budget();
    loop {
        let frame = tokio::select! {
            biased;
            _ = host.cancel.cancelled() => return Err("cancelled".into()),
            _ = peer_cancel.cancelled() => {
                return Err(disconnect_mcp_error(op, &peer.name, "connection closed"));
            }
            frame = read_cap_frame::<CapServerMsg>(
                guard.recv.as_mut().unwrap(),
                CAP_RESP_HEADER_MAX,
                CAP_RESP_BODY_MAX,
                &budget,
            ) => frame,
        };
        match frame {
            Ok((CapServerMsg::McpPhase { phase }, _)) => {
                mcp_guard.set_phase(phase);
            }
            Ok((CapServerMsg::Reply { value, has_data }, body)) => {
                guard.mark_finished();
                if let Some(s) = guard.send.as_mut() {
                    let _ = s.finish();
                }
                return Ok(Reply {
                    value,
                    data: has_data.then(|| body.into_vec().into()),
                });
            }
            Ok((CapServerMsg::Err(e), _)) => {
                guard.mark_finished();
                if let Some(s) = guard.send.as_mut() {
                    let _ = s.finish();
                }
                return Err(e.into());
            }
            Ok(_) => return Err(format!("unexpected remote reply for {op}").into()),
            Err(ReadFrameErr::Protocol(e)) => return Err(e.into()),
            Err(ReadFrameErr::Transport(e)) => {
                return Err(disconnect_mcp_error(op, &peer.name, &e));
            }
        }
    }
}

fn disconnect_mcp_error(op: &str, peer_name: &str, detail: &str) -> HostError {
    if op == "mcp.call" {
        HostError::coded(
            "ENODEUNREACH",
            format!(
                "node {peer_name} disconnected during mcp.call; result unknown; request was not replayed ({detail})"
            ),
        )
    } else {
        HostError::coded(
            "ENODEUNREACH",
            format!("node {peer_name} disconnected during {op}: {detail}"),
        )
    }
}

async fn execute_remote_proc(
    host: &Host,
    peer: &PeerInfo,
    args: Value,
    stdin: Option<Vec<u8>>,
) -> std::result::Result<Reply, HostError> {
    if stdin.as_ref().is_some_and(|b| b.len() > CAP_REQ_BODY_MAX) {
        return Err("host data exceeds 8 MiB".into());
    }
    let preview = args.get("program").and_then(Value::as_str).map(|program| {
        CommandGuard::start(
            &host.live,
            &peer.name,
            program,
            args.get("cwd").and_then(Value::as_str),
        )
    });

    let (_conn, peer_cancel, mut send, mut recv) =
        open_cap_bi(&host.app.cluster.net, peer, &host.cancel).await?;
    let req = CapReq::Call {
        method: "proc.exec".to_owned(),
        args,
        has_data: stdin.is_some(),
        sid: None,
        origin: None,
    };
    if let Err(e) = write_cap_frame(&mut send, &req, stdin.map(Bytes::from)).await {
        let _ = send.reset(1u32.into());
        let _ = recv.stop(1u32.into());
        return Err(HostError::coded("ENODEUNREACH", e));
    }

    let budget = client_byte_budget();
    let mut cancel_armed = !host.cancel.is_cancelled();
    let mut reap_deadline: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = if !cancel_armed {
        let _ = write_cap_frame(&mut send, &CapClientMsg::Cancel, None).await;
        let _ = send.finish();
        Some(Box::pin(tokio::time::sleep(CAP_PROC_REAP_TIMEOUT)))
    } else {
        None
    };

    let mut send = Some(send);
    let mut reader = Box::pin(read_next_server_msg(recv, CAP_RESP_BODY_MAX, budget.clone()));

    loop {
        tokio::select! {
            biased;
            _ = peer_cancel.cancelled() => {
                if let Some(mut s) = send.take() {
                    let _ = s.reset(1u32.into());
                }
                return Err(if cancel_armed {
                    HostError::coded(
                        "ENODEUNREACH",
                        format!("node {} disconnected during proc.exec", peer.name),
                    )
                } else {
                    HostError::from("cancelled")
                });
            }
            _ = async {
                match &mut reap_deadline {
                    Some(sleep) => sleep.as_mut().await,
                    None => std::future::pending().await,
                }
            } => {
                if let Some(mut s) = send.take() {
                    let _ = s.reset(1u32.into());
                }
                return Err("cancelled".into());
            }
            _ = host.cancel.cancelled(), if cancel_armed => {
                cancel_armed = false;
                if let Some(s) = send.as_mut() {
                    if write_cap_frame(s, &CapClientMsg::Cancel, None).await.is_err() {
                        let _ = s.reset(1u32.into());
                        send = None;
                    } else {
                        let _ = s.finish();
                    }
                }
                reap_deadline = Some(Box::pin(tokio::time::sleep(CAP_PROC_REAP_TIMEOUT)));
            }
            (next_recv, frame) = &mut reader => {
                recv = next_recv;
                match frame {
                    Ok((CapServerMsg::CommandStarted { cwd }, _)) => {
                        if let Some(g) = &preview {
                            g.set_cwd(cwd);
                        }
                        reader = Box::pin(read_next_server_msg(recv, CAP_RESP_BODY_MAX, budget.clone()));
                    }
                    Ok((CapServerMsg::CommandProgress { stream, dropped }, body)) => {
                        if let Some(g) = &preview {
                            let st = if stream == "stderr" { Stream::Stderr } else { Stream::Stdout };
                            g.append_with_dropped(&st, dropped, &body);
                        }
                        reader = Box::pin(read_next_server_msg(recv, CAP_RESP_BODY_MAX, budget.clone()));
                    }
                    Ok((
                        CapServerMsg::ProcResult {
                            exit_code,
                            signal,
                            timed_out,
                            stdout_len,
                            stderr_len,
                            truncated,
                        },
                        body,
                    )) => {
                        if let Some(mut s) = send.take() {
                            let _ = s.finish();
                        }
                        if host.cancel.is_cancelled() {
                            return Err("cancelled".into());
                        }
                        let expected_total = stdout_len
                            .checked_add(stderr_len)
                            .ok_or_else(|| HostError::from("remote proc.exec output length overflow"))?;
                        if body.len() != expected_total {
                            return Err("remote proc.exec output length mismatch".into());
                        }
                        let (bytes, _permit) = body.into_parts();
                        let stdout = String::from_utf8_lossy(&bytes[..stdout_len]).into_owned();
                        let stderr =
                            String::from_utf8_lossy(&bytes[stdout_len..expected_total]).into_owned();
                        return Ok(Reply::value(cm_io::command_output(
                            exit_code,
                            signal,
                            timed_out,
                            stdout,
                            stderr,
                            truncated,
                        )));
                    }
                    Ok((CapServerMsg::Reply { value, has_data }, body)) => {
                        if let Some(mut s) = send.take() {
                            let _ = s.finish();
                        }
                        if host.cancel.is_cancelled() {
                            return Err("cancelled".into());
                        }
                        return Ok(Reply {
                            value,
                            data: has_data.then(|| body.into_vec().into()),
                        });
                    }
                    Ok((CapServerMsg::Err(e), _)) => {
                        if let Some(mut s) = send.take() {
                            let _ = s.finish();
                        }
                        return Err(e.into());
                    }
                    Ok(_) => {
                        if let Some(mut s) = send.take() {
                            let _ = s.reset(1u32.into());
                        }
                        let _ = recv.stop(1u32.into());
                        return Err("unexpected remote proc.exec response".into());
                    }
                    Err(ReadFrameErr::Protocol(e)) => {
                        if let Some(mut s) = send.take() {
                            let _ = s.reset(1u32.into());
                        }
                        let _ = recv.stop(1u32.into());
                        return Err(e.into());
                    }
                    Err(ReadFrameErr::Transport(e)) => {
                        if let Some(mut s) = send.take() {
                            let _ = s.reset(1u32.into());
                        }
                        return Err(if cancel_armed {
                            HostError::coded(
                                "ENODEUNREACH",
                                format!("node {} disconnected during proc.exec: {e}", peer.name),
                            )
                        } else {
                            HostError::from("cancelled")
                        });
                    }
                }
            }
        }
    }
}

async fn execute_remote_http_stream(
    host: &Host,
    peer: &PeerInfo,
    op: &str,
    args: &mut Value,
    data: Option<Vec<u8>>,
) -> std::result::Result<Reply, HostError> {
    let stream_response = match args.get("stream") {
        None => false,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| cm_io::http_validate_error(op, "stream must be a boolean"))?,
    };
    let duration = cm_io::timeout(args).map_err(|e| cm_io::http_validate_error(op, &e))?;
    let deadline_at = duration.map(|d| tokio::time::Instant::now() + d);
    let wait_deadline = deadline_at.map(|at| (at, cm_io::http_timeout_message(op, "send", args)));
    let body_deadline = deadline_at.map(|at| (at, cm_io::http_timeout_message(op, "body", args)));

    let upload_id = args
        .as_object_mut()
        .and_then(|m| m.remove("upload"))
        .filter(|v| !v.is_null());
    let has_upload = upload_id.is_some();
    if has_upload && data.is_some() {
        return Err(cm_io::http_validate_error(op, "cannot pass both upload and body"));
    }
    if data.as_ref().is_some_and(|b| b.len() > CAP_REQ_BODY_MAX) {
        return Err("host data exceeds 8 MiB".into());
    }

    let upload_pair = match upload_id {
        Some(id) => Some(host.streams.upload_stream(&id, host.cancel.clone()).await?),
        None => None,
    };
    let slot = if stream_response {
        Some(host.streams.reserve()?)
    } else {
        None
    };

    let (_conn, peer_cancel, mut send, mut recv) =
        open_cap_bi(&host.app.cluster.net, peer, &host.cancel).await?;
    let inline = (!has_upload).then_some(data).flatten();
    let req = CapReq::HttpStream {
        method: op.to_owned(),
        args: args.clone(),
        has_data: inline.is_some(),
        has_upload,
        stream_response,
    };
    if let Err(e) = write_cap_frame(&mut send, &req, inline.map(Bytes::from)).await {
        let _ = send.reset(1u32.into());
        let _ = recv.stop(1u32.into());
        return Err(HostError::coded("ENODEUNREACH", e));
    }

    let budget = client_byte_budget();
    let max_body = if stream_response {
        CAP_CHUNK_MAX
    } else {
        CAP_RESP_BODY_MAX
    };

    let Some((upload_stream, upload_closed)) = upload_pair else {
        let mut guard = CapStreamGuard::new(Some(send), recv);
        return finish_remote_http_wait(
            host,
            peer,
            op,
            slot,
            wait_deadline,
            body_deadline,
            &peer_cancel,
            &mut guard,
            &budget,
            max_body,
        )
        .await;
    };

    let abort_upload = Arc::new(tokio::sync::Notify::new());
    let abort_signal = abort_upload.clone();
    let pump_cancel = host.cancel.clone();
    let mut upload_task = tokio::spawn(async move {
        let mut send = send;
        let mut upload_stopped = false;
        tokio::pin!(upload_stream);
        loop {
            let next = tokio::select! {
                biased;
                _ = abort_signal.notified() => return Ok((send, false)),
                _ = upload_closed.cancelled() => return Err("upload stopped".to_owned()),
                _ = pump_cancel.cancelled() => return Err("cancelled".to_owned()),
                part = upload_stream.next() => part,
            };
            match next {
                Some(Ok(bytes)) => {
                    let mut bytes = Bytes::from(bytes);
                    while !bytes.is_empty() {
                        let chunk = bytes.split_to(bytes.len().min(CAP_CHUNK_MAX));
                        write_cap_frame(&mut send, &CapClientMsg::Chunk, Some(chunk)).await?;
                    }
                }
                Some(Err(_)) => {
                    upload_stopped = true;
                    break;
                }
                None => break,
            }
        }
        if upload_stopped {
            return Err("upload stopped".to_owned());
        }
        write_cap_frame(&mut send, &CapClientMsg::Eof, None).await?;
        Ok((send, true))
    });

    let mut reader = Box::pin(read_next_server_msg(recv, max_body, budget.clone()));
    let mut upload_done = false;
    let mut send_holder: Option<SendStream> = None;

    let result = loop {
        tokio::select! {
            biased;
            _ = host.cancel.cancelled() => {
                abort_upload.notify_one();
                upload_task.abort();
                break Err("cancelled".into());
            }
            _ = peer_cancel.cancelled() => {
                abort_upload.notify_one();
                upload_task.abort();
                break Err(HostError::coded(
                    "ENODEUNREACH",
                    format!("node {} disconnected during {op}", peer.name),
                ));
            }
            _ = async {
                match &wait_deadline {
                    Some((at, _)) => tokio::time::sleep_until(*at).await,
                    None => std::future::pending().await,
                }
            } => {
                abort_upload.notify_one();
                upload_task.abort();
                break Err(HostError::coded(
                    "ETIMEDOUT",
                    wait_deadline.map_or_else(|| "timeout".to_owned(), |(_, m)| m),
                ));
            }
            res = &mut upload_task, if !upload_done => {
                upload_done = true;
                match res {
                    Ok(Ok((s, _sent_eof))) => {
                        send_holder = Some(s);
                    }
                    Ok(Err(msg)) => {
                        if msg == "upload stopped" || msg == "cancelled" {
                            break Err(HostError::from(msg));
                        }
                        // Early HTTP response (e.g., 413) may stop the upload stream before sending
                        // Reply/HttpHead on `recv`; keep waiting on `&mut reader` for the response
                        // (or `ENODEUNREACH` if the link itself died).
                    }
                    Err(e) => break Err(HostError::from(format!("upload worker failed: {e}"))),
                }
            }
            (next_recv, frame) = &mut reader => {
                recv = next_recv;
                let reclaimed_send = if upload_done {
                    send_holder.take()
                } else {
                    abort_upload.notify_one();
                    match tokio::time::timeout(Duration::from_secs(2), &mut upload_task).await {
                        Ok(Ok(Ok((mut s, sent_eof)))) => {
                            if !sent_eof {
                                let _ = write_cap_frame(&mut s, &CapClientMsg::UploadAbort, None).await;
                            }
                            Some(s)
                        }
                        _ => {
                            upload_task.abort();
                            None
                        }
                    }
                };
                break decode_remote_http_reply(
                    frame,
                    reclaimed_send,
                    recv,
                    slot,
                    body_deadline,
                    &budget,
                    op,
                    &peer.name,
                );
            }
        }
    };

    if result.is_err()
        && let Some(mut s) = send_holder.take()
    {
        let _ = s.reset(1u32.into());
    }
    result
}

#[allow(clippy::too_many_arguments)]
fn decode_remote_http_reply(
    frame: std::result::Result<(CapServerMsg, PermittedBytes), ReadFrameErr>,
    maybe_send: Option<SendStream>,
    mut recv: RecvStream,
    slot: Option<crate::codemode::StreamReservation<'_>>,
    stream_deadline: Option<(tokio::time::Instant, String)>,
    budget: &Arc<Semaphore>,
    op: &str,
    peer_name: &str,
) -> std::result::Result<Reply, HostError> {
    match frame {
        Ok((CapServerMsg::HttpHead { status, headers }, _)) => {
            let slot = slot.expect("stream slot reserved");
            let id = slot.insert_with_deadline(
                StreamResource::Reader(Box::new(RemoteByteReader::new(
                    maybe_send,
                    recv,
                    budget.clone(),
                ))),
                stream_deadline,
            );
            Ok(Reply::value(json!({
                "status": status,
                "headers": headers,
                "body": id,
            })))
        }
        Ok((CapServerMsg::Reply { value, has_data }, body)) => {
            if let Some(mut s) = maybe_send {
                let _ = s.finish();
            }
            Ok(Reply {
                value,
                data: has_data.then(|| body.into_vec().into()),
            })
        }
        Ok((CapServerMsg::Err(e), _)) => {
            if let Some(mut s) = maybe_send {
                let _ = s.finish();
            }
            Err(e.into())
        }
        Ok(_) => {
            if let Some(mut s) = maybe_send {
                let _ = s.reset(1u32.into());
            }
            let _ = recv.stop(1u32.into());
            Err(format!("unexpected remote reply for {op}").into())
        }
        Err(ReadFrameErr::Protocol(e)) => {
            if let Some(mut s) = maybe_send {
                let _ = s.reset(1u32.into());
            }
            let _ = recv.stop(1u32.into());
            Err(e.into())
        }
        Err(ReadFrameErr::Transport(e)) => {
            if let Some(mut s) = maybe_send {
                let _ = s.reset(1u32.into());
            }
            Err(HostError::coded(
                "ENODEUNREACH",
                format!("node {peer_name} disconnected during {op}: {e}"),
            ))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn finish_remote_http_wait(
    host: &Host,
    peer: &PeerInfo,
    op: &str,
    slot: Option<crate::codemode::StreamReservation<'_>>,
    wait_deadline: Option<(tokio::time::Instant, String)>,
    body_deadline: Option<(tokio::time::Instant, String)>,
    peer_cancel: &CancellationToken,
    guard: &mut CapStreamGuard,
    budget: &Arc<Semaphore>,
    max_body: usize,
) -> std::result::Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        _ = peer_cancel.cancelled() => Err(HostError::coded(
            "ENODEUNREACH",
            format!("node {} disconnected during {op}", peer.name),
        )),
        _ = async {
            match &wait_deadline {
                Some((at, _)) => tokio::time::sleep_until(*at).await,
                None => std::future::pending().await,
            }
        } => Err(HostError::coded(
            "ETIMEDOUT",
            wait_deadline.map_or_else(|| "timeout".to_owned(), |(_, m)| m),
        )),
        frame = read_cap_frame::<CapServerMsg>(
            guard.recv.as_mut().unwrap(),
            CAP_RESP_HEADER_MAX,
            max_body,
            budget,
        ) => {
            let (send, recv) = guard.take_halves();
            decode_remote_http_reply(
                frame,
                send,
                recv,
                slot,
                body_deadline,
                budget,
                op,
                &peer.name,
            )
        }
    }
}

pub(crate) struct ProxiedHttpResponse {
    pub status: u16,
    pub headers: Map<String, Value>,
    pub body: axum::body::Body,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn proxy_remote_http(
    app: &App,
    peer: &PeerInfo,
    method: &str,
    path: &str,
    req_headers: Map<String, Value>,
    req_body: axum::body::Body,
) -> std::result::Result<ProxiedHttpResponse, HostError> {
    let mut body_stream = req_body.into_data_stream();
    let mut inline_buf: Vec<u8> = Vec::new();
    let mut overflow_chunk: Option<Bytes> = None;

    while let Some(part) = body_stream.next().await {
        let chunk = part.map_err(|e| HostError::from(format!("read request body: {e}")))?;
        if chunk.is_empty() {
            continue;
        }
        if inline_buf.len() + chunk.len() <= CAP_CHUNK_MAX {
            inline_buf.extend_from_slice(&chunk);
        } else {
            overflow_chunk = Some(chunk);
            break;
        }
    }

    let has_upload = overflow_chunk.is_some();
    let has_data = !has_upload && !inline_buf.is_empty();
    let is_head = method.eq_ignore_ascii_case("HEAD");

    let args = json!({
        "method": method,
        "path": path,
        "headers": req_headers,
    });

    let (_conn, peer_cancel, mut send, mut recv) =
        open_cap_bi(&app.cluster.net, peer, &app.stopping).await?;
    let req = CapReq::HttpStream {
        method: "mygo.request".to_owned(),
        args,
        has_data,
        has_upload,
        stream_response: true,
    };
    let inline_bytes = has_data.then(|| Bytes::from(inline_buf.clone()));
    if let Err(e) = write_cap_frame(&mut send, &req, inline_bytes).await {
        let _ = send.reset(1u32.into());
        let _ = recv.stop(1u32.into());
        return Err(HostError::coded("ENODEUNREACH", e));
    }

    let budget = client_byte_budget();
    let stopping = app.stopping.clone();

    let (status, headers, mut guard, _upload_guard) = if !has_upload {
        let mut guard = CapStreamGuard::new(Some(send), recv);
        let frame = tokio::select! {
            biased;
            _ = stopping.cancelled() => return Err("cancelled".into()),
            _ = peer_cancel.cancelled() => {
                return Err(HostError::coded(
                    "ENODEUNREACH",
                    format!("node {} disconnected during proxy request", peer.name),
                ));
            }
            res = read_cap_frame::<CapServerMsg>(
                guard.recv.as_mut().unwrap(),
                CAP_RESP_HEADER_MAX,
                CAP_CHUNK_MAX,
                &budget,
            ) => res,
        };
        match frame {
            Ok((CapServerMsg::HttpHead { status, headers }, _)) => (status, headers, guard, None),
            Ok((CapServerMsg::Err(e), _)) => {
                guard.mark_finished();
                if let Some(s) = guard.send.as_mut() {
                    let _ = s.finish();
                }
                return Err(e.into());
            }
            Ok(_) => return Err("unexpected remote proxy reply".into()),
            Err(ReadFrameErr::Protocol(e)) => return Err(e.into()),
            Err(ReadFrameErr::Transport(e)) => {
                return Err(HostError::coded(
                    "ENODEUNREACH",
                    format!("node {} disconnected during proxy request: {e}", peer.name),
                ));
            }
        }
    } else {
        let upload_cancel = peer_cancel.child_token();
        let upload_drop_guard = upload_cancel.clone().drop_guard();
        let pump_cancel = upload_cancel.clone();
        let pump_stopping = stopping.clone();
        let abort_upload = Arc::new(tokio::sync::Notify::new());
        let abort_sig = abort_upload.clone();
        let mut upload_task = tokio::spawn(async move {
            let mut send = send;
            let mut initial = Bytes::from(inline_buf);
            while !initial.is_empty() {
                let piece = initial.split_to(initial.len().min(CAP_CHUNK_MAX));
                write_cap_frame(&mut send, &CapClientMsg::Chunk, Some(piece)).await?;
            }
            if let Some(mut extra) = overflow_chunk {
                while !extra.is_empty() {
                    let piece = extra.split_to(extra.len().min(CAP_CHUNK_MAX));
                    write_cap_frame(&mut send, &CapClientMsg::Chunk, Some(piece)).await?;
                }
            }
            loop {
                let next = tokio::select! {
                    biased;
                    _ = abort_sig.notified() => return Ok((send, false)),
                    _ = pump_cancel.cancelled() => return Err("cancelled".to_owned()),
                    _ = pump_stopping.cancelled() => return Err("cancelled".to_owned()),
                    part = body_stream.next() => part,
                };
                match next {
                    Some(Ok(mut bytes)) => {
                        while !bytes.is_empty() {
                            let piece = bytes.split_to(bytes.len().min(CAP_CHUNK_MAX));
                            write_cap_frame(&mut send, &CapClientMsg::Chunk, Some(piece)).await?;
                        }
                    }
                    Some(Err(e)) => {
                        let _ = write_cap_frame(&mut send, &CapClientMsg::UploadAbort, None).await;
                        return Err(format!("read request body: {e}"));
                    }
                    None => break,
                }
            }
            write_cap_frame(&mut send, &CapClientMsg::Eof, None).await?;
            Ok((send, true))
        });

        let mut reader = Box::pin(read_next_server_msg(recv, CAP_CHUNK_MAX, budget.clone()));
        let mut upload_done = false;
        let mut send_holder: Option<SendStream> = None;

        let (status, headers, recv) = loop {
            tokio::select! {
                biased;
                _ = stopping.cancelled() => {
                    abort_upload.notify_one();
                    upload_task.abort();
                    return Err("cancelled".into());
                }
                _ = peer_cancel.cancelled() => {
                    abort_upload.notify_one();
                    upload_task.abort();
                    return Err(HostError::coded(
                        "ENODEUNREACH",
                        format!("node {} disconnected during proxy upload", peer.name),
                    ));
                }
                res = &mut upload_task, if !upload_done => {
                    upload_done = true;
                    match res {
                        Ok(Ok((s, _))) => send_holder = Some(s),
                        Ok(Err(e)) => return Err(HostError::coded("EPIPE", e)),
                        Err(_) => return Err("upload task aborted".into()),
                    }
                }
                (recv, frame) = &mut reader => {
                    if !upload_done {
                        abort_upload.notify_one();
                        if let Ok(Ok((s, _))) = upload_task.await {
                            send_holder = Some(s);
                        }
                    }
                    match frame {
                        Ok((CapServerMsg::HttpHead { status, headers }, _)) => {
                            break (status, headers, recv);
                        }
                        Ok((CapServerMsg::Err(e), _)) => {
                            if let Some(mut s) = send_holder {
                                let _ = s.finish();
                            }
                            return Err(e.into());
                        }
                        Ok(_) => return Err("unexpected remote proxy reply".into()),
                        Err(ReadFrameErr::Protocol(e)) => return Err(e.into()),
                        Err(ReadFrameErr::Transport(e)) => {
                            return Err(HostError::coded(
                                "ENODEUNREACH",
                                format!("node {} disconnected during proxy upload: {e}", peer.name),
                            ));
                        }
                    }
                }
            }
        };
        (
            status,
            headers,
            CapStreamGuard::new(send_holder, recv),
            Some(upload_drop_guard),
        )
    };

    if is_head || matches!(status, 204 | 304) {
        let _ = tokio::time::timeout(
            Duration::from_millis(200),
            next_stream_frame(&mut guard, &budget),
        )
        .await;
        return Ok(ProxiedHttpResponse {
            status,
            headers,
            body: axum::body::Body::empty(),
        });
    }

    let body_stream = futures_util::stream::unfold(
        Some((guard, _upload_guard, stopping, peer_cancel, budget)),
        |state| async move {
            let (mut guard, upload_guard, stopping, peer_cancel, budget) = state?;
            loop {
                let next = tokio::select! {
                    biased;
                    _ = stopping.cancelled() => return None,
                    _ = peer_cancel.cancelled() => return None,
                    res = next_stream_frame(&mut guard, &budget) => res,
                };
                match next {
                    Ok(Some((CapServerMsg::Chunk, data))) => {
                        let bytes: Bytes = data.into_vec().into();
                        if !bytes.is_empty() {
                            return Some((
                                Ok::<Bytes, io::Error>(bytes),
                                Some((guard, upload_guard, stopping, peer_cancel, budget)),
                            ));
                        }
                    }
                    Ok(None) => return None,
                    Ok(Some(_)) => {
                        return Some((Err(io::Error::other("unexpected remote stream frame")), None));
                    }
                    Err(e) => {
                        return Some((Err(io::Error::other(e.message().to_owned())), None));
                    }
                }
            }
        },
    );

    Ok(ProxiedHttpResponse {
        status,
        headers,
        body: axum::body::Body::from_stream(body_stream),
    })
}
