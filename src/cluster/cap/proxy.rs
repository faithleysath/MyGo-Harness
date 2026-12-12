use super::connection::open_and_send_cap;
use super::streams::{CapStreamGuard, next_stream_frame};
use super::wire::write_chunked_frames;
use super::wire::{
    CAP_CHUNK_MAX, CAP_RESP_HEADER_MAX, CapClientMsg, CapReq, CapServerMsg, client_byte_budget,
    read_cap_frame, read_next_server_msg, write_cap_frame,
};
use crate::{App, cluster::net::FrameReadErr as ReadFrameErr};
use axum::body::Bytes;
use futures_util::StreamExt;
use iroh::endpoint::SendStream;
use mygo_tools::HostError;
use mygo_trust::identity::PeerInfo;
use serde_json::{Map, Value, json};
use std::{io, sync::Arc, time::Duration};

pub(crate) struct ProxiedHttpResponse {
    pub status: u16,
    pub headers: Map<String, Value>,
    pub body: axum::body::Body,
}

#[allow(
    clippy::too_many_arguments,
    reason = "internal HTTP proxy entry forwarding peer, request parts, and streaming parameters"
)]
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

    let req = CapReq::HttpStream {
        method: "mygo.request".to_owned(),
        args,
        has_data,
        has_upload,
        stream_response: true,
    };
    let inline_bytes = has_data.then(|| Bytes::from(inline_buf.clone()));
    let (_conn, peer_cancel, send, recv) =
        open_and_send_cap(&app.cluster.net, peer, &app.stopping, &req, inline_bytes).await?;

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
                guard.finish_send();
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
            write_chunked_frames(&mut send, &CapClientMsg::Chunk, Bytes::from(inline_buf)).await?;
            if let Some(extra) = overflow_chunk {
                write_chunked_frames(&mut send, &CapClientMsg::Chunk, extra).await?;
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
                    Some(Ok(bytes)) => {
                        write_chunked_frames(&mut send, &CapClientMsg::Chunk, bytes).await?;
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
                        return Some((
                            Err(io::Error::other("unexpected remote stream frame")),
                            None,
                        ));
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
