use super::connection::open_and_send_cap;
use super::streams::{
    CapStreamGuard, RemoteByteReader, finish_opt_send, reply_from_wire, reset_opt_send,
};
use super::wire::CAP_REQ_BODY_MAX;
use super::wire::{
    CAP_CHUNK_MAX, CAP_RESP_BODY_MAX, CAP_RESP_HEADER_MAX, CapClientMsg, CapReq, CapServerMsg,
    client_byte_budget, read_cap_frame, read_next_server_msg, write_cap_frame,
};
use super::wire::{sleep_deadline, write_chunked_frames};
use crate::{
    cluster::{
        identity::PeerInfo,
        net::{FrameReadErr as ReadFrameErr, PermittedBytes},
    },
    native_ops::{
        self as ops, CapabilityContext, HostError, Reply, streams::Resource as StreamResource,
    },
};
use axum::body::Bytes;
use futures_util::StreamExt;
use iroh::endpoint::{RecvStream, SendStream};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

pub(super) async fn execute_remote_http_stream(
    host: &CapabilityContext,
    peer: &PeerInfo,
    op: &str,
    args: &mut Value,
    data: Option<Vec<u8>>,
) -> std::result::Result<Reply, HostError> {
    let stream_response = match args.get("stream") {
        None => false,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| ops::http_validate_error(op, "stream must be a boolean"))?,
    };
    let duration = ops::timeout(args).map_err(|e| ops::http_validate_error(op, &e))?;
    let deadline_at = duration.map(|d| tokio::time::Instant::now() + d);
    let wait_deadline = deadline_at.map(|at| (at, ops::http_timeout_message(op, "send", args)));
    let body_deadline = deadline_at.map(|at| (at, ops::http_timeout_message(op, "body", args)));

    let upload_id = args
        .as_object_mut()
        .and_then(|m| m.remove("upload"))
        .filter(|v| !v.is_null());
    let has_upload = upload_id.is_some();
    if has_upload && data.is_some() {
        return Err(ops::http_validate_error(
            op,
            "cannot pass both upload and body",
        ));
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

    let inline = (!has_upload).then_some(data).flatten();
    let req = CapReq::HttpStream {
        method: op.to_owned(),
        args: args.clone(),
        has_data: inline.is_some(),
        has_upload,
        stream_response,
    };
    let (_conn, peer_cancel, send, mut recv) = open_and_send_cap(
        &host.app.cluster.net,
        peer,
        &host.cancel,
        &req,
        inline.map(Bytes::from),
    )
    .await?;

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
                    write_chunked_frames(&mut send, &CapClientMsg::Chunk, Bytes::from(bytes))
                        .await?;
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
            _ = sleep_deadline(&wait_deadline) => {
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

#[allow(
    clippy::too_many_arguments,
    reason = "internal helper unpacking remote HTTP reply frame, stream halves, and accounting handles"
)]
fn decode_remote_http_reply(
    frame: std::result::Result<(CapServerMsg, PermittedBytes), ReadFrameErr>,
    maybe_send: Option<SendStream>,
    mut recv: RecvStream,
    slot: Option<crate::native_ops::streams::Reservation<'_>>,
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
            finish_opt_send(maybe_send);
            Ok(reply_from_wire(value, has_data, body))
        }
        Ok((CapServerMsg::Err(e), _)) => {
            finish_opt_send(maybe_send);
            Err(e.into())
        }
        Ok(_) => {
            reset_opt_send(maybe_send);
            let _ = recv.stop(1u32.into());
            Err(format!("unexpected remote reply for {op}").into())
        }
        Err(ReadFrameErr::Protocol(e)) => {
            reset_opt_send(maybe_send);
            let _ = recv.stop(1u32.into());
            Err(e.into())
        }
        Err(ReadFrameErr::Transport(e)) => {
            reset_opt_send(maybe_send);
            Err(HostError::coded(
                "ENODEUNREACH",
                format!("node {peer_name} disconnected during {op}: {e}"),
            ))
        }
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "internal remote HTTP completion helper passing host, peer, cancellation, and stream state"
)]
async fn finish_remote_http_wait(
    host: &CapabilityContext,
    peer: &PeerInfo,
    op: &str,
    slot: Option<crate::native_ops::streams::Reservation<'_>>,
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
        _ = sleep_deadline(&wait_deadline) => Err(HostError::coded(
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
