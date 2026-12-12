use super::connection::open_and_send_cap;
use super::streams::{CapStreamGuard, next_stream_frame};
use super::wire::{
    CAP_CHUNK_MAX, CAP_RESP_HEADER_MAX, CapClientMsg, CapReq, CapServerMsg, client_byte_budget,
    read_cap_frame, write_cap_frame, write_chunked_frames,
};
use crate::net::{ClusterNet, FrameReadErr as ReadFrameErr};
use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use iroh::endpoint::SendStream;
use mygo_tools::HostError;
use mygo_trust::identity::PeerInfo;
use serde_json::{Map, Value, json};
use std::{io, sync::Arc, time::Duration};

pub type ProxyBody = BoxStream<'static, io::Result<Bytes>>;

pub struct ProxiedHttpResponse {
    pub status: u16,
    pub headers: Map<String, Value>,
    pub body: Option<ProxyBody>,
}

async fn upload(
    send: &mut SendStream,
    prefix: Bytes,
    overflow: Bytes,
    mut body: ProxyBody,
) -> Result<(), String> {
    write_chunked_frames(send, &CapClientMsg::Chunk, prefix).await?;
    write_chunked_frames(send, &CapClientMsg::Chunk, overflow).await?;
    while let Some(part) = body.next().await {
        match part {
            Ok(bytes) => write_chunked_frames(send, &CapClientMsg::Chunk, bytes).await?,
            Err(e) => {
                let _ = write_cap_frame(send, &CapClientMsg::UploadAbort, None).await;
                return Err(format!("read request body: {e}"));
            }
        }
    }
    write_cap_frame(send, &CapClientMsg::Eof, None).await
}

impl ClusterNet {
    pub async fn proxy_remote_http(
        self: &Arc<Self>,
        peer: &PeerInfo,
        method: &str,
        path: &str,
        req_headers: Map<String, Value>,
        mut body: ProxyBody,
    ) -> Result<ProxiedHttpResponse, HostError> {
        let stopping = &self.stopping;
        let mut prefix = Vec::new();
        let overflow = loop {
            let part = tokio::select! {
                biased;
                _ = stopping.cancelled() => return Err("cancelled".into()),
                part = body.next() => part,
            };
            let Some(part) = part else { break None };
            let chunk = part.map_err(|e| HostError::from(format!("read request body: {e}")))?;
            if chunk.len() > CAP_CHUNK_MAX - prefix.len() {
                break Some(chunk);
            }
            prefix.extend_from_slice(&chunk);
        };
        let has_data = overflow.is_none() && !prefix.is_empty();
        let req = CapReq::HttpStream {
            method: "mygo.request".to_owned(),
            args: json!({"method": method, "path": path, "headers": req_headers}),
            has_data,
            has_upload: overflow.is_some(),
            stream_response: true,
        };
        let inline = has_data.then(|| Bytes::from(std::mem::take(&mut prefix)));
        let (_conn, peer_cancel, send, recv) =
            open_and_send_cap(self, peer, stopping, &req, inline).await?;
        let budget = client_byte_budget();
        let mut guard = CapStreamGuard::new(Some(send), recv);
        let phase = if overflow.is_some() {
            "upload"
        } else {
            "request"
        };
        let disconnected = || format!("node {} disconnected during proxy {phase}", peer.name);
        // Poll both halves in the caller. An early reply or a dropped request stops
        // even a backpressured upload. Keep the send half open for response cancellation.
        let frame = {
            let reader = read_cap_frame::<CapServerMsg>(
                guard.recv.as_mut().unwrap(),
                CAP_RESP_HEADER_MAX,
                CAP_CHUNK_MAX,
                &budget,
            );
            let mut uploading = overflow.is_some();
            let writer = upload(
                guard.send.as_mut().unwrap(),
                prefix.into(),
                overflow.unwrap_or_default(),
                body,
            );
            tokio::pin!(reader, writer);
            loop {
                tokio::select! {
                    biased;
                    _ = stopping.cancelled() => return Err("cancelled".into()),
                    _ = peer_cancel.cancelled() => return Err(HostError::coded("ENODEUNREACH", disconnected())),
                    result = &mut writer, if uploading => {
                        result.map_err(|e| HostError::coded("EPIPE", e))?;
                        uploading = false;
                    }
                    frame = &mut reader => break frame,
                }
            }
        };
        let (status, headers) = match frame {
            Ok((CapServerMsg::HttpHead { status, headers }, _)) => (status, headers),
            Ok((CapServerMsg::Err(e), _)) => {
                guard.finish_send();
                return Err(e.into());
            }
            Ok(_) => return Err("unexpected remote proxy reply".into()),
            Err(ReadFrameErr::Protocol(e)) => return Err(e.into()),
            Err(ReadFrameErr::Transport(e)) => {
                return Err(HostError::coded(
                    "ENODEUNREACH",
                    format!("{}: {e}", disconnected()),
                ));
            }
        };

        if method.eq_ignore_ascii_case("HEAD") || matches!(status, 204 | 304) {
            let _ = tokio::time::timeout(
                Duration::from_millis(200),
                next_stream_frame(&mut guard, &budget),
            )
            .await;
            return Ok(ProxiedHttpResponse {
                status,
                headers,
                body: None,
            });
        }

        let body_stream = futures_util::stream::unfold(
            Some((guard, stopping.clone(), peer_cancel, budget)),
            |state| async move {
                let (mut guard, stopping, peer_cancel, budget) = state?;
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
                                    Some((guard, stopping, peer_cancel, budget)),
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
            body: Some(body_stream.boxed()),
        })
    }
}
