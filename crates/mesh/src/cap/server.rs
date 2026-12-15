use super::wire::{
    CAP_CHUNK_MAX, CAP_REQ_READ_TIMEOUT, CapClientMsg, CapReq, CapServerMsg, DelegatedRequest,
    HostErrorWire, MAX_CAP_BYTE_PERMITS, MAX_GLOBAL_INBOUND_CAP, read_cap_frame, write_cap_frame,
};
use super::wire::{CAP_REQ_BODY_MAX, CAP_REQ_HEADER_MAX};
use super::wire::{sleep_deadline, write_chunked_frames};
use super::{Backend, CapServer};
use crate::{
    Cluster,
    net::{FrameReadErr as ReadFrameErr, PermittedBytes},
};
use bytes::Bytes;
use futures_util::StreamExt;
use iroh::endpoint::{RecvStream, SendStream};
use mygo_engine::MediaActor;
use mygo_host::{
    files,
    http::{BoxUploadStream, collect_http_body},
    live::{CommandPreview, RemoteCommandProgress},
};
use mygo_tools::{HostError, Reply};
use mygo_types::id::{BranchId, MessageId};
use serde_json::Value;
use std::{io, sync::Arc, time::Duration};
use tokio::sync::{Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

fn unzip_permitted(
    data: Option<PermittedBytes>,
) -> (Option<Vec<u8>>, Option<tokio::sync::OwnedSemaphorePermit>) {
    match data {
        Some(pb) => {
            let (v, p) = pb.into_parts();
            (Some(v), p)
        }
        None => (None, None),
    }
}

async fn write_end_and_finish(send: &mut SendStream) {
    if write_cap_frame(send, &CapServerMsg::End, None)
        .await
        .is_ok()
    {
        let _ = send.finish();
    }
}

impl CapServer {
    pub const MAX_INBOUND: usize = MAX_GLOBAL_INBOUND_CAP;

    pub fn new(cluster: Arc<Cluster>, services: Arc<mygo_engine::Capabilities>) -> Self {
        Self {
            workers: cluster.workers.clone(),
            backend: Backend::Repository(cluster, services),
            inbound: Default::default(),
            byte_budget: Arc::new(Semaphore::new(MAX_CAP_BYTE_PERMITS)),
        }
    }

    pub(crate) fn worker(
        runtime: crate::worker::Runtime,
        workers: tokio_util::task::TaskTracker,
    ) -> Self {
        Self {
            workers,
            backend: Backend::Worker(Box::new(runtime)),
            inbound: Default::default(),
            byte_budget: Arc::new(Semaphore::new(MAX_CAP_BYTE_PERMITS)),
        }
    }

    fn home(&self) -> Option<&std::path::Path> {
        match &self.backend {
            Backend::Repository(_, s) => s.home_dir(),
            Backend::Worker(w) => w.native.home_dir(),
        }
    }

    async fn http(
        &self,
        method: &str,
        caller: MediaActor<'_>,
        args: &Value,
        upload: Option<(BoxUploadStream, Option<CancellationToken>)>,
        data: Option<Vec<u8>>,
        stream: bool,
    ) -> Result<mygo_host::http::PreparedHttpResponse, HostError> {
        match &self.backend {
            Backend::Repository(_, s) => {
                s.prepare_http(method, caller, args, upload, data, stream)
                    .await
            }
            Backend::Worker(w) if method == "http.request" => {
                mygo_host::http::execute_http_prepared(&w.native.client, args, upload, data, stream)
                    .await
            }
            _ => Err("Worker has no repository API".into()),
        }
    }

    pub fn inbound_used(&self) -> usize {
        self.inbound.used()
    }

    async fn send_err(send: &mut SendStream, err: impl Into<HostError>) {
        let wire: HostErrorWire = err.into().into();
        let _ = write_cap_frame(send, &CapServerMsg::Err(wire), None).await;
        let _ = send.finish();
    }

    async fn send_reply(send: &mut SendStream, res: std::result::Result<Reply, HostError>) {
        match res {
            Ok(reply) => {
                let msg = CapServerMsg::Reply {
                    value: reply.value,
                    has_data: reply.data.is_some(),
                };
                if write_cap_frame(send, &msg, reply.data).await.is_ok() {
                    let _ = send.finish();
                }
            }
            Err(e) => Self::send_err(send, e).await,
        }
    }

    pub async fn handle_stream(
        &self,
        from_peer: String,
        mut send: SendStream,
        mut recv: RecvStream,
        peer_cancel: CancellationToken,
    ) {
        let Some(_permits) = self
            .inbound
            .admit(
                &from_peer,
                "remote capability global concurrency limit reached",
                "remote capability peer concurrency limit reached",
                |message| Self::send_err(&mut send, message),
            )
            .await
        else {
            return;
        };

        let call_cancel = peer_cancel.child_token();
        let _cancel_on_exit = call_cancel.clone().drop_guard();
        let read = tokio::time::timeout(
            CAP_REQ_READ_TIMEOUT,
            read_cap_frame::<DelegatedRequest<CapReq>>(
                &mut recv,
                CAP_REQ_HEADER_MAX,
                CAP_REQ_BODY_MAX,
                &self.byte_budget,
            ),
        );
        let req = match tokio::select! { biased; _ = peer_cancel.cancelled() => return, res = read => res }
        {
            Ok(Ok(req)) => req,
            Ok(Err(ReadFrameErr::Protocol(msg))) => {
                Self::send_err(&mut send, msg).await;
                return;
            }
            Ok(Err(ReadFrameErr::Transport(_))) | Err(_) => return,
        };

        let (
            DelegatedRequest {
                authority,
                operation: req,
            },
            req_body,
        ) = req;
        let prim = match &req {
            CapReq::Call { method, .. } => mygo_tools::CapPrimitive::from_method(method),
            CapReq::FsReadStream { .. }
            | CapReq::FsWriteStream { .. }
            | CapReq::FsReadDir { .. } => Some(mygo_tools::CapPrimitive::Fs),
            CapReq::HttpStream { method, .. } => mygo_tools::CapPrimitive::from_method(method),
        };
        let Some(prim) = prim else {
            Self::send_err(
                &mut send,
                HostError::coded("EINVAL", "unsupported remote capability"),
            )
            .await;
            return;
        };
        use super::wire::Authority;
        let context = match (&self.backend, authority) {
            (
                Backend::Repository(cluster, _),
                Authority::Repository {
                    target,
                    delegation: ctx,
                },
            ) => {
                match cluster
                    .db
                    .authorize_capability(from_peer.clone(), target, ctx, prim)
                    .await
                {
                    Ok(Some(ctx)) => Some(ctx),
                    _ => {
                        Self::send_err(
                            &mut send,
                            HostError::coded("EACCES", "remote capability denied"),
                        )
                        .await;
                        return;
                    }
                }
            }
            (Backend::Worker(w), Authority::Worker { caps, deadline_ms })
                if deadline_ms.is_none_or(|d| d > mygo_base::utc::now_ms())
                    && caps.allows(prim)
                    && w.caps.allows(prim)
                    && (prim != mygo_tools::CapPrimitive::Mcp || (caps.proc && w.caps.proc)) =>
            {
                None
            }
            _ => {
                Self::send_err(
                    &mut send,
                    HostError::coded("EACCES", "remote capability denied"),
                )
                .await;
                return;
            }
        };
        let dispatch = async {
            match req {
                CapReq::Call {
                    method,
                    args,
                    has_data,
                    bid,
                    origin,
                } => {
                    self.handle_call(
                        method,
                        args,
                        has_data.then_some(req_body),
                        bid,
                        origin,
                        from_peer,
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
                        &from_peer,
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
        };
        if let Some(ctx) = context {
            mygo_state::store::delegation::scope(Arc::new(ctx), dispatch).await
        } else {
            dispatch.await
        }
    }

    fn spawn_passive_cancel_watcher(
        &self,
        send: &SendStream,
        mut recv: RecvStream,
        call_cancel: CancellationToken,
    ) {
        let stopped = send.stopped();
        self.workers.spawn(async move {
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

    #[allow(
        clippy::too_many_arguments,
        reason = "internal capability dispatch handler passing explicit stream and caller metadata"
    )]
    async fn handle_call(
        &self,
        method: String,
        args: Value,
        data: Option<PermittedBytes>,
        bid: Option<String>,
        origin: Option<String>,
        from_peer: String,
        mut send: SendStream,
        recv: RecvStream,
        call_cancel: CancellationToken,
    ) {
        if !args.is_object() {
            Self::send_err(&mut send, format!("{method} expects an options object")).await;
            return;
        }
        if method == "proc.exec" {
            self.handle_proc_call(
                args,
                data,
                MediaActor::Peer(&from_peer).principal(),
                send,
                recv,
                call_cancel,
            )
            .await;
            return;
        }
        let (data_vec, _data_permit) = unzip_permitted(data);
        self.spawn_passive_cancel_watcher(&send, recv, call_cancel.clone());
        let reply = if method.starts_with("fs.") {
            tokio::select! {
                biased;
                _ = call_cancel.cancelled() => Err("cancelled".into()),
                res = files::execute_local(self.home(), &call_cancel, &method, &args, data_vec) => res,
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
            self.handle_mcp_call(&method, args, bid, origin, &mut send, &call_cancel)
                .await
        } else if matches!(method.as_str(), "http.request" | "mygo.request") {
            tokio::select! {
                biased;
                _ = call_cancel.cancelled() => Err("cancelled".into()),
                res = async {
                    let prep = self.http(
                        &method, MediaActor::Peer(&from_peer), &args, None, data_vec, false,
                    ).await?;
                    collect_http_body(&method, prep).await
                } => res,
            }
        } else {
            Err(format!("unsupported remote capability operation {method}").into())
        };

        Self::send_reply(&mut send, reply).await;
    }

    async fn handle_proc_call(
        &self,
        args: Value,
        stdin: Option<PermittedBytes>,
        principal: String,
        mut send: SendStream,
        mut recv: RecvStream,
        call_cancel: CancellationToken,
    ) {
        let (stdin_vec, _stdin_permit) = unzip_permitted(stdin);
        enum Command {
            Host(mygo_host::Command),
            Repo(mygo_engine::PreparedCommand, Arc<mygo_engine::Capabilities>),
        }
        let mount = args.get("vfsMount").is_some_and(|v| !v.is_null());
        let prepared = match &self.backend {
            Backend::Worker(_) if mount => Err("Workers cannot mount a repository".to_owned()),
            Backend::Worker(w) => {
                mygo_host::Command::validate(w.native.home_dir(), args).map(Command::Host)
            }
            Backend::Repository(cluster, s) => {
                if mount {
                    let Ok(ctx) = mygo_state::store::delegation::current() else {
                        return;
                    };
                    let mygo_trust::delegation::OriginPrincipal::RemoteNode { node_id } =
                        &ctx.origin
                    else {
                        return;
                    };
                    if let Err(e) = cluster.sync.catch_up(node_id).await {
                        Self::send_err(&mut send, e.to_string()).await;
                        return;
                    }
                }
                mygo_engine::PreparedCommand::prepare(s, args, &call_cancel)
                    .await
                    .map(|cmd| Command::Repo(cmd, s.clone()))
            }
        };
        let command = match prepared {
            Ok(cmd) => cmd,
            Err(e) => {
                Self::send_err(&mut send, e).await;
                return;
            }
        };
        let cwd_str = match &command {
            Command::Host(c) => c.cwd(),
            Command::Repo(c, _) => c.cwd(),
        }
        .to_string_lossy()
        .into_owned();
        if write_cap_frame(
            &mut send,
            &CapServerMsg::CommandStarted { cwd: cwd_str },
            None,
        )
        .await
        .is_err()
        {
            return;
        }
        // Watch client Cancel message, EOF/Reset, or SendStream STOP_SENDING.
        let cancel_tok = call_cancel.clone();
        let stopped = send.stopped();
        let budget = self.byte_budget.clone();
        self.workers.spawn(async move {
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
        let mut cmd_handle =
            self.workers
                .spawn(mygo_state::store::delegation::inherit(async move {
                    let preview = CommandPreview::Remote(&cmd_progress);
                    match command {
                        Command::Host(c) => c.execute(stdin_vec, cmd_cancel, &preview).await,
                        Command::Repo(c, s) => {
                            c.execute(&s, principal, stdin_vec, cmd_cancel, &preview)
                                .await
                        }
                    }
                }));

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
                let stdout_bytes = val
                    .get("stdout")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .as_bytes();
                let stderr_bytes = val
                    .get("stderr")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .as_bytes();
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
                    vfs_sync: val.get("vfs_sync").cloned(),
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
        bid: Option<String>,
        origin: Option<String>,
        send: &mut SendStream,
        call_cancel: &CancellationToken,
    ) -> std::result::Result<Reply, HostError> {
        let services = match &self.backend {
            Backend::Repository(_, s) => s,
            Backend::Worker(w) => {
                return tokio::select! {
                    _=call_cancel.cancelled()=>Err("cancelled".into()),
                    result=w.mcp(method,args)=>result
                };
            }
        };
        let bid: BranchId = bid
            .as_deref()
            .ok_or_else(|| HostError::from("missing branch id for mcp operation"))?
            .parse()
            .map_err(|_| HostError::from("invalid branch id for mcp operation"))?;
        let origin: MessageId = origin
            .as_deref()
            .ok_or_else(|| HostError::from("missing origin id for mcp operation"))?
            .parse()
            .map_err(|_| HostError::from("invalid origin id for mcp operation"))?;

        let (phase_tx, mut phase_rx) = mpsc::unbounded_channel::<&'static str>();
        let report = |phase| {
            let _ = phase_tx.send(phase);
        };
        let fut = services.execute_mcp(bid, origin, method, args, call_cancel, &report);
        tokio::pin!(fut);

        loop {
            tokio::select! {
                biased;
                res = &mut fut => return res,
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
        let mut file = match files::reader(self.home(), &path, &call_cancel).await {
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
        loop {
            let bytes = tokio::select! {
                biased;
                _ = call_cancel.cancelled() => return,
                next = file.next_chunk() => match next {
                    Ok(Some(bytes)) => bytes,
                    Err(e) => {
                        Self::send_err(&mut send, e.context(format!("fs.read {path}"))).await;
                        return;
                    }
                    Ok(None) => break,
                }
            };
            if write_chunked_frames(&mut send, &CapServerMsg::Chunk, bytes)
                .await
                .is_err()
            {
                return;
            }
        }
        write_end_and_finish(&mut send).await;
    }

    async fn handle_fs_write_stream(
        &self,
        path: String,
        append: bool,
        mut send: SendStream,
        mut recv: RecvStream,
        call_cancel: CancellationToken,
    ) {
        let mut file = match files::writer(self.home(), &path, append, &call_cancel).await {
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
                    if let Err(e) = file.write_chunk(&bytes).await {
                        Self::send_err(&mut send, e.context(format!("fs.write {path}"))).await;
                        let _ = recv.stop(1u32.into());
                        return;
                    }
                }
                Ok((CapClientMsg::Eof, _)) => {
                    if let Err(e) = file.finish().await {
                        Self::send_err(&mut send, e.context(format!("fs.write {path}"))).await;
                        let _ = recv.stop(1u32.into());
                        return;
                    }
                    write_end_and_finish(&mut send).await;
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
        let mut dir = match files::directory(self.home(), &path, &call_cancel).await {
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
                r = dir.next_entry() => match r {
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
                kind: kind.into_owned(),
            };
            if write_cap_frame(&mut send, &msg, None).await.is_err() {
                return;
            }
        }
        write_end_and_finish(&mut send).await;
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "internal HTTP stream capability handler passing explicit stream and caller metadata"
    )]
    async fn handle_http_stream(
        &self,
        from_peer: &str,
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
        let (data_vec, _data_permit) = unzip_permitted(data);
        let upload: Option<(BoxUploadStream, Option<CancellationToken>)> = if has_upload {
            let (tx, rx) = mpsc::channel::<std::result::Result<PermittedBytes, io::Error>>(2);
            let upload_cancel = call_cancel.clone();
            let stopped = send.stopped();
            let budget = self.byte_budget.clone();
            self.workers.spawn(async move {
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
            res = self.http(
                &method, MediaActor::Peer(from_peer), &args, upload, data_vec, stream_response,
            ) => res,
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
                res = collect_http_body(&method, prep) => res,
            };
            Self::send_reply(&mut send, collected).await;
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
                _ = sleep_deadline(&prep.stream_deadline) => {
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
            if write_chunked_frames(&mut send, &CapServerMsg::Chunk, bytes)
                .await
                .is_err()
            {
                return;
            }
        }
        write_end_and_finish(&mut send).await;
    }
}
