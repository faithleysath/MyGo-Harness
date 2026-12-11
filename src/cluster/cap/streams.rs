use super::wire::{
    CAP_CHUNK_MAX, CAP_ERROR_PEEK_TIMEOUT, CAP_RESP_HEADER_MAX, CapClientMsg, CapServerMsg,
    read_cap_frame, write_cap_frame,
};
use crate::{
    cluster::net::{FrameReadErr as ReadFrameErr, PermittedBytes},
    native_ops::{
        HostError, Reply,
        streams::{BoxFuture, ByteReader, ByteWriter, DirReader},
    },
};
use axum::body::Bytes;
use iroh::endpoint::{RecvStream, SendStream};
use serde_json::Value;
use std::{borrow::Cow, sync::Arc};
use tokio::sync::Semaphore;

pub(super) struct CapStreamGuard {
    send: Option<SendStream>,
    pub(super) recv: Option<RecvStream>,
    finished: bool,
}

impl CapStreamGuard {
    pub(super) fn new(send: Option<SendStream>, recv: RecvStream) -> Self {
        Self {
            send,
            recv: Some(recv),
            finished: false,
        }
    }

    pub(super) fn finish_send(&mut self) {
        self.finished = true;
        if let Some(s) = self.send.as_mut() {
            let _ = s.finish();
        }
    }

    pub(super) fn take_halves(&mut self) -> (Option<SendStream>, RecvStream) {
        self.finished = true;
        (self.send.take(), self.recv.take().expect("recv present"))
    }
}

pub(super) fn finish_opt_send(send: Option<SendStream>) {
    if let Some(mut s) = send {
        let _ = s.finish();
    }
}

pub(super) fn reset_opt_send(send: Option<SendStream>) {
    if let Some(mut s) = send {
        let _ = s.reset(1u32.into());
    }
}

pub(super) fn reply_from_wire(value: Value, has_data: bool, body: PermittedBytes) -> Reply {
    Reply {
        value,
        data: has_data.then(|| body.into_vec().into()),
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

pub(super) async fn next_stream_frame(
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
            guard.finish_send();
            Ok(None)
        }
        Ok((CapServerMsg::Err(e), _)) => {
            guard.finish_send();
            Err(e.into())
        }
        Ok(frame) => Ok(Some(frame)),
        Err(ReadFrameErr::Protocol(e)) => Err(e.into()),
        Err(ReadFrameErr::Transport(e)) => Err(HostError::coded("ENODEUNREACH", e)),
    }
}

pub(super) struct RemoteByteReader {
    guard: CapStreamGuard,
    byte_budget: Arc<Semaphore>,
}

impl RemoteByteReader {
    pub(super) fn new(
        send: Option<SendStream>,
        recv: RecvStream,
        byte_budget: Arc<Semaphore>,
    ) -> Self {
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

pub(super) struct RemoteDirReader {
    guard: CapStreamGuard,
    byte_budget: Arc<Semaphore>,
}

impl RemoteDirReader {
    pub(super) fn new(
        send: Option<SendStream>,
        recv: RecvStream,
        byte_budget: Arc<Semaphore>,
    ) -> Self {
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

pub(super) struct RemoteByteWriter {
    guard: CapStreamGuard,
    byte_budget: Arc<Semaphore>,
}

impl RemoteByteWriter {
    pub(super) fn new(send: SendStream, recv: RecvStream, byte_budget: Arc<Semaphore>) -> Self {
        Self {
            guard: CapStreamGuard::new(Some(send), recv),
            byte_budget,
        }
    }

    async fn read_error_or_unreach(&mut self, write_err: String) -> HostError {
        let recv = self.guard.recv.as_mut().expect("recv present");
        if let Ok(Ok((CapServerMsg::Err(e), _))) = tokio::time::timeout(
            CAP_ERROR_PEEK_TIMEOUT,
            read_cap_frame::<CapServerMsg>(
                recv,
                CAP_RESP_HEADER_MAX,
                CAP_CHUNK_MAX,
                &self.byte_budget,
            ),
        )
        .await
        {
            self.guard.finished = true;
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
                    self.guard.finished = true;
                    Ok(())
                }
                Ok((CapServerMsg::Err(e), _)) => {
                    self.guard.finished = true;
                    Err(e.into())
                }
                Ok(_) => Err("unexpected remote stream finish response".into()),
                Err(ReadFrameErr::Protocol(e)) => Err(e.into()),
                Err(ReadFrameErr::Transport(e)) => Err(HostError::coded("ENODEUNREACH", e)),
            }
        })
    }
}
