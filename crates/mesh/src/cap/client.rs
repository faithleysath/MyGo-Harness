use super::client_http::execute_remote_http_stream;
use super::connection::{open_and_send_cap, open_cap_bi};
use super::streams::{
    CapStreamGuard, RemoteByteReader, RemoteByteWriter, RemoteDirReader, finish_opt_send,
    next_stream_frame, reply_from_wire, reset_opt_send,
};
use super::wire::CAP_REQ_BODY_MAX;
use super::wire::sleep_deadline;
use super::wire::{
    CAP_CHUNK_MAX, CAP_PROC_REAP_TIMEOUT, CAP_RESP_BODY_MAX, CAP_RESP_HEADER_MAX, CapClientMsg,
    CapReq, CapServerMsg, client_byte_budget, read_cap_frame, read_next_server_msg,
    write_cap_frame, write_request,
};
use crate::{
    Cluster,
    net::{ClusterNet, FrameReadErr as ReadFrameErr},
};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use iroh::endpoint::{RecvStream, SendStream};
use mygo_engine::{CapabilityContext, Nodes};
use mygo_host::{
    command_output, files,
    http::{http_timeout_message, http_validate_error},
    live::{CommandGuard, McpGuard, Stream},
    streams::Resource as StreamResource,
    timeout,
};
use mygo_tools::{HostError, Reply};
use mygo_trust::identity::{PeerInfo, RemoteTarget};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

impl Nodes for Cluster {
    fn list_nodes(&self) -> BoxFuture<'_, crate::Result<Vec<Value>>> {
        Box::pin(self.list_nodes())
    }
    fn execute_remote<'a>(
        &'a self,
        call: &'a CapabilityContext,
        peer: RemoteTarget<'a>,
        op: &'a str,
        args: Value,
        data: Option<Vec<u8>>,
    ) -> BoxFuture<'a, Result<Reply, HostError>> {
        Box::pin(execute_remote(&self.net, call, peer, op, args, data))
    }
    fn read_remote_file<'a>(
        &'a self,
        peer: &'a PeerInfo,
        path: &'a str,
        max_bytes: usize,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<u8>, HostError>> {
        Box::pin(read_remote_fs_bytes(
            &self.net,
            cancel,
            RemoteTarget::Repository(peer),
            path,
            max_bytes,
        ))
    }
}
async fn execute_remote(
    net: &Arc<ClusterNet>,
    host: &CapabilityContext,
    peer: RemoteTarget<'_>,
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
                open_remote_fs_stream(net, host, peer, &CapReq::FsReadStream { path }).await?;
            let id = slot.insert(StreamResource::Reader(Box::new(RemoteByteReader::new(
                send, recv, budget,
            ))));
            Ok(Reply::value(json!(id)))
        }
        "fs.write" if files::flag(&args, "stream", false)? => {
            let (path, append) = files::validate_stream_write(&args, data.is_some())?;
            let slot = host.streams.reserve()?;
            let (send, recv, budget) =
                open_remote_fs_stream(net, host, peer, &CapReq::FsWriteStream { path, append })
                    .await?;
            let id = slot.insert(StreamResource::Writer(Box::new(RemoteByteWriter::new(
                send.expect("send present"),
                recv,
                budget,
            ))));
            Ok(Reply::value(json!(id)))
        }
        "fs.readDir" => {
            let path = files::path_arg(&args, "path")?
                .to_string_lossy()
                .into_owned();
            let slot = host.streams.reserve()?;
            let (send, recv, budget) =
                open_remote_fs_stream(net, host, peer, &CapReq::FsReadDir { path }).await?;
            let id = slot.insert(StreamResource::Directory(Box::new(RemoteDirReader::new(
                send, recv, budget,
            ))));
            Ok(Reply::value(json!(id)))
        }
        "http.request" | "mygo.request"
            if args.get("stream").and_then(Value::as_bool) == Some(true)
                || args.get("upload").is_some_and(|v| !v.is_null()) =>
        {
            execute_remote_http_stream(net, host, peer, op, &mut args, data).await
        }
        "proc.exec" => execute_remote_proc(net, host, peer, args, data).await,
        op_name if op_name.starts_with("mcp.") => {
            execute_remote_mcp(net, host, peer, op_name, args).await
        }
        _ => execute_remote_simple_call(net, host, peer, op, args, data).await,
    }
}

async fn open_remote_fs_stream(
    net: &Arc<ClusterNet>,
    host: &CapabilityContext,
    peer: RemoteTarget<'_>,
    req: &CapReq,
) -> std::result::Result<(Option<SendStream>, RecvStream, Arc<Semaphore>), HostError> {
    let (_conn, peer_cancel, send, recv) =
        open_and_send_cap(net, peer, &host.cancel, req, None).await?;
    let mut guard = CapStreamGuard::new(Some(send), recv);
    let budget = client_byte_budget();
    read_opened(
        guard.recv.as_mut().unwrap(),
        &host.cancel,
        &peer_cancel,
        peer.name(),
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
    net: &Arc<ClusterNet>,
    host: &CapabilityContext,
    peer: RemoteTarget<'_>,
    op: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> std::result::Result<Reply, HostError> {
    if data.as_ref().is_some_and(|b| b.len() > CAP_REQ_BODY_MAX) {
        return Err("host data exceeds 8 MiB".into());
    }
    let http_deadline = match op {
        "http.request" | "mygo.request" => timeout(&args)
            .map_err(|e| http_validate_error(op, &e))?
            .map(|d| {
                (
                    tokio::time::Instant::now() + d,
                    http_timeout_message(op, "send", &args),
                )
            }),
        _ => None,
    };
    let req = CapReq::Call {
        method: op.to_owned(),
        args,
        has_data: data.is_some(),
        bid: None,
        origin: None,
    };
    let (_conn, peer_cancel, send, recv) =
        open_and_send_cap(net, peer, &host.cancel, &req, data.map(Bytes::from)).await?;
    let mut guard = CapStreamGuard::new(Some(send), recv);
    let budget = client_byte_budget();
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        _ = peer_cancel.cancelled() => Err(HostError::coded(
            "ENODEUNREACH",
            format!("node {} disconnected during {op}", peer.name()),
        )),
        _ = sleep_deadline(&http_deadline) => Err(HostError::coded(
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
                guard.finish_send();
                Ok(reply_from_wire(value, has_data, body))
            }
            Ok((CapServerMsg::Err(e), _)) => {
                guard.finish_send();
                Err(e.into())
            }
            Ok(_) => Err(format!("unexpected remote reply for {op}").into()),
            Err(ReadFrameErr::Protocol(e)) => Err(e.into()),
            Err(ReadFrameErr::Transport(e)) => Err(HostError::coded(
                "ENODEUNREACH",
                format!("node {} disconnected during {op}: {e}", peer.name()),
            )),
        }
    }
}

async fn execute_remote_mcp(
    net: &Arc<ClusterNet>,
    host: &CapabilityContext,
    peer: RemoteTarget<'_>,
    op: &str,
    args: Value,
) -> std::result::Result<Reply, HostError> {
    let mcp_guard = McpGuard::start(&host.live, peer.name(), op, &args);
    let (_conn, peer_cancel, mut send, mut recv) = open_cap_bi(net, peer, &host.cancel).await?;
    let req = CapReq::Call {
        method: op.to_owned(),
        args,
        has_data: false,
        bid: matches!(peer, RemoteTarget::Repository(_)).then(|| host.bid.as_str().to_owned()),
        origin: matches!(peer, RemoteTarget::Repository(_))
            .then(|| host.origin.as_str().to_owned()),
    };
    if let Err(e) = write_request(&mut send, peer, &req, None).await {
        let _ = send.reset(1u32.into());
        let _ = recv.stop(1u32.into());
        return Err(disconnect_mcp_error(op, peer.name(), &e));
    }
    let mut guard = CapStreamGuard::new(Some(send), recv);
    let budget = client_byte_budget();
    loop {
        let frame = tokio::select! {
            biased;
            _ = host.cancel.cancelled() => return Err("cancelled".into()),
            _ = peer_cancel.cancelled() => {
                return Err(disconnect_mcp_error(op, peer.name(), "connection closed"));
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
                guard.finish_send();
                return Ok(reply_from_wire(value, has_data, body));
            }
            Ok((CapServerMsg::Err(e), _)) => {
                guard.finish_send();
                return Err(e.into());
            }
            Ok(_) => return Err(format!("unexpected remote reply for {op}").into()),
            Err(ReadFrameErr::Protocol(e)) => return Err(e.into()),
            Err(ReadFrameErr::Transport(e)) => {
                return Err(disconnect_mcp_error(op, peer.name(), &e));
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
    net: &Arc<ClusterNet>,
    host: &CapabilityContext,
    peer: RemoteTarget<'_>,
    args: Value,
    stdin: Option<Vec<u8>>,
) -> std::result::Result<Reply, HostError> {
    if stdin.as_ref().is_some_and(|b| b.len() > CAP_REQ_BODY_MAX) {
        return Err("host data exceeds 8 MiB".into());
    }
    let preview = args.get("program").and_then(Value::as_str).map(|program| {
        CommandGuard::start(
            &host.live,
            peer.name(),
            program,
            args.get("cwd").and_then(Value::as_str),
        )
    });

    let req = CapReq::Call {
        method: "proc.exec".to_owned(),
        args,
        has_data: stdin.is_some(),
        bid: None,
        origin: None,
    };
    let (_conn, peer_cancel, mut send, mut recv) =
        open_and_send_cap(net, peer, &host.cancel, &req, stdin.map(Bytes::from)).await?;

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
    let mut reader = Box::pin(read_next_server_msg(
        recv,
        CAP_RESP_BODY_MAX,
        budget.clone(),
    ));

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
                        format!("node {} disconnected during proc.exec", peer.name()),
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
                            vfs_sync,
                        },
                        body,
                    )) => {
                        finish_opt_send(send.take());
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
                        let mut out_val = command_output(
                            exit_code, signal, timed_out, stdout, stderr, truncated,
                        );
                        if let Some(report)=vfs_sync {out_val["vfs_sync"]=report;}
                        return Ok(Reply::value(out_val));
                    }
                    Ok((CapServerMsg::Reply { value, has_data }, body)) => {
                        finish_opt_send(send.take());
                        if host.cancel.is_cancelled() {
                            return Err("cancelled".into());
                        }
                        return Ok(reply_from_wire(value, has_data, body));
                    }
                    Ok((CapServerMsg::Err(e), _)) => {
                        finish_opt_send(send.take());
                        return Err(e.into());
                    }
                    Ok(_) => {
                        reset_opt_send(send.take());
                        let _ = recv.stop(1u32.into());
                        return Err("unexpected remote proc.exec response".into());
                    }
                    Err(ReadFrameErr::Protocol(e)) => {
                        reset_opt_send(send.take());
                        let _ = recv.stop(1u32.into());
                        return Err(e.into());
                    }
                    Err(ReadFrameErr::Transport(e)) => {
                        reset_opt_send(send.take());
                        return Err(if cancel_armed {
                            HostError::coded(
                                "ENODEUNREACH",
                                format!("node {} disconnected during proc.exec: {e}", peer.name()),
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

/// Reads bounded raw bytes of a file from a remote cluster peer's host filesystem using
/// `CapReq::FsReadStream`, enforcing remote `CapPrimitive::Fs` switch and `LocalCapCeiling`.
/// Never persists host bytes into SQLite.
async fn read_remote_fs_bytes(
    net: &Arc<ClusterNet>,
    stopping: &CancellationToken,
    peer: RemoteTarget<'_>,
    path: &str,
    max_bytes: usize,
) -> std::result::Result<Vec<u8>, HostError> {
    let req = CapReq::FsReadStream {
        path: path.to_owned(),
    };
    let (_conn, peer_cancel, send, recv) =
        open_and_send_cap(net, peer, stopping, &req, None).await?;
    let mut guard = CapStreamGuard::new(Some(send), recv);
    let budget = client_byte_budget();
    read_opened(
        guard.recv.as_mut().unwrap(),
        stopping,
        &peer_cancel,
        peer.name(),
        &budget,
    )
    .await?;

    let mut out = Vec::new();
    loop {
        let next = tokio::select! {
            biased;
            _ = stopping.cancelled() => return Err("cancelled".into()),
            _ = peer_cancel.cancelled() => {
                return Err(HostError::coded(
                    "ENODEUNREACH",
                    format!("node {} disconnected during file read", peer.name()),
                ));
            }
            res = next_stream_frame(&mut guard, &budget) => res?,
        };
        match next {
            None => break,
            Some((CapServerMsg::Chunk, data)) => {
                let slice = data.as_ref();
                if out.len().saturating_add(slice.len()) > max_bytes {
                    return Err(HostError::coded(
                        "EFBIG",
                        format!("remote file exceeds {max_bytes} byte limit"),
                    ));
                }
                out.extend_from_slice(slice);
            }
            Some(_) => return Err("unexpected remote fs stream frame".into()),
        }
    }
    Ok(out)
}
