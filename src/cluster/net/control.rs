use super::transport::write_framed_chunks;
use super::transport::{read_frame_bounded, write_frame_timed};
use super::{ClusterNet, RPC_READ_DEADLINE, RPC_WRITE_DEADLINE};
use crate::{
    Error, Result,
    cluster::{
        punch::{PunchAnswer, PunchOffer},
        stun::{WitnessEchoReq, WitnessEchoResp, WitnessOpenReq, WitnessOpenResp},
    },
};
use axum::body::Bytes;
use iroh::{
    EndpointId,
    endpoint::{RecvStream, SendStream},
};
use serde::{Deserialize, Serialize};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const SYNC: u8 = 0;
const CONTROL: u8 = 1;
const CONTROL_LIMIT: usize = 64 * 1024;

pub(in crate::cluster) struct PeerStream {
    pub from_peer: String,
    pub send: SendStream,
    pub recv: RecvStream,
    pub conn_gen: i64,
    pub gen_cancel: CancellationToken,
}

pub(in crate::cluster) trait SyncHandler: Send + Sync {
    fn handle(self: Arc<Self>, stream: PeerStream) -> futures_util::future::BoxFuture<'static, ()>;
}

#[derive(Serialize, Deserialize)]
enum ControlRequest {
    PunchOffer(PunchOffer),
    WitnessOpen(WitnessOpenReq),
    WitnessEcho(WitnessEchoReq),
    JoinProxy { joiner_iroh_id: String },
}

// Each request has exactly one legal response type. JoinProxy switches to join frames.
fn encode<T: Serialize>(value: &T) -> Result<Bytes> {
    let bytes = postcard::to_allocvec(value).map_err(|e| Error::internal(e.to_string()))?;
    if bytes.len() > CONTROL_LIMIT {
        return Err(Error::bad("network control message too large"));
    }
    Ok(bytes.into())
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let (value, rest) = postcard::take_from_bytes(bytes).map_err(|e| Error::bad(e.to_string()))?;
    if !rest.is_empty() {
        return Err(Error::bad("trailing network control bytes"));
    }
    Ok(value)
}

async fn write_request(send: &mut SendStream, kind: u8, header: Bytes) -> Result<()> {
    send.write_all(&[kind])
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
    write_framed_chunks(send, header, Bytes::new(), "cluster request")
        .await
        .map_err(Error::internal)
}

pub(in crate::cluster) async fn write_sync_request(
    send: &mut SendStream,
    header: Bytes,
) -> Result<()> {
    tokio::time::timeout(RPC_WRITE_DEADLINE, write_request(send, SYNC, header))
        .await
        .map_err(|_| Error::internal("cluster write timed out"))??;
    send.finish().map_err(|e| Error::internal(e.to_string()))
}

pub(super) async fn write_join_proxy(send: &mut SendStream, id: EndpointId) -> Result<()> {
    write_request(
        send,
        CONTROL,
        encode(&ControlRequest::JoinProxy {
            joiner_iroh_id: id.to_string(),
        })?,
    )
    .await
}

impl ClusterNet {
    pub(super) async fn handle_peer_stream(self: Arc<Self>, stream: PeerStream) {
        let peer_slots = self.peer_rpc_sem(&stream.from_peer);
        let Ok(Ok(_global)) =
            tokio::time::timeout(Duration::from_secs(2), self.global_rpc_sem.acquire()).await
        else {
            return;
        };
        let Ok(Ok(_peer)) =
            tokio::time::timeout(Duration::from_secs(2), peer_slots.acquire()).await
        else {
            return;
        };
        let cancel = stream.gen_cancel.clone();
        cancel
            .run_until_cancelled(self.dispatch_peer_stream(stream))
            .await;
    }

    async fn dispatch_peer_stream(self: &Arc<Self>, mut stream: PeerStream) {
        if self.membership_gen() != stream.conn_gen {
            return;
        }
        let mut tag = [0];
        if !matches!(
            tokio::time::timeout(RPC_READ_DEADLINE, stream.recv.read_exact(&mut tag)).await,
            Ok(Ok(()))
        ) {
            return;
        }
        match tag[0] {
            SYNC => {
                let handler = self
                    .handler
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(Weak::upgrade);
                if let Some(handler) = handler {
                    handler.handle(stream).await;
                }
            }
            CONTROL => {
                let _ = self.serve_control(stream).await;
            }
            _ => (),
        }
    }

    async fn serve_control(self: &Arc<Self>, mut stream: PeerStream) -> Result<()> {
        let (header, _, permits) = read_frame_bounded(
            &mut stream.recv,
            CONTROL_LIMIT,
            0,
            self.rpc_byte_budget(),
            RPC_READ_DEADLINE,
        )
        .await?;
        let req = decode(&header)?;
        drop(header);
        drop(permits);
        // An authenticated connection may survive a revocation or expiry until its close arrives.
        let peer_id = stream.from_peer.clone();
        let generation = stream.conn_gen;
        self.db
            .call(move |store| {
                crate::cluster::identity::assert_membership_gen(&store.conn, generation)?;
                crate::cluster::gov::active_peer(&store.conn, &peer_id)?;
                Ok(())
            })
            .await?;
        let peer = &stream.from_peer;
        let reply = match req {
            ControlRequest::PunchOffer(req) => encode(&self.handle_punch_offer(peer, req).await)?,
            ControlRequest::WitnessOpen(req) => encode(&self.handle_witness_open(peer, req).await)?,
            ControlRequest::WitnessEcho(req) => encode(&self.handle_witness_echo(peer, req).await)?,
            ControlRequest::JoinProxy { joiner_iroh_id } => {
                self.admit_proxied_join(&mut stream.send, &mut stream.recv, joiner_iroh_id)
                    .await;
                return Ok(());
            }
        };
        write_frame_timed(&mut stream.send, reply, None, RPC_WRITE_DEADLINE).await
    }

    async fn control_rpc<T: serde::de::DeserializeOwned>(
        &self,
        peer: &str,
        req: ControlRequest,
        timeout: Duration,
    ) -> Result<T> {
        let (generation, _, _, cancel) = self.auth_context();
        let conn = self
            .get_connection(peer, generation)
            .ok_or_else(|| Error::conflict("network control peer offline"))?;
        let exchange = async {
            let (mut send, mut recv) = conn
                .open_bi()
                .await
                .map_err(|e| Error::internal(e.to_string()))?;
            write_request(&mut send, CONTROL, encode(&req)?).await?;
            send.finish().map_err(|e| Error::internal(e.to_string()))?;
            let (bytes, _, _permits) =
                read_frame_bounded(&mut recv, CONTROL_LIMIT, 0, self.rpc_byte_budget(), timeout)
                    .await?;
            decode(&bytes)
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::conflict("membership changed")),
            reply = tokio::time::timeout(timeout, exchange) => reply.map_err(|_| Error::internal("network control timed out"))?,
        }
    }

    pub(super) async fn send_punch_offer_rpc(
        &self,
        peer: &str,
        req: PunchOffer,
    ) -> Result<PunchAnswer> {
        self.control_rpc(
            peer,
            ControlRequest::PunchOffer(req),
            Duration::from_secs(10),
        )
        .await
    }
    pub(super) async fn send_witness_open_rpc(
        &self,
        peer: &str,
        req: WitnessOpenReq,
    ) -> Result<WitnessOpenResp> {
        self.control_rpc(
            peer,
            ControlRequest::WitnessOpen(req),
            Duration::from_secs(3),
        )
        .await
    }
    pub(super) async fn send_witness_echo_rpc(
        &self,
        peer: &str,
        req: WitnessEchoReq,
    ) -> Result<WitnessEchoResp> {
        self.control_rpc(
            peer,
            ControlRequest::WitnessEcho(req),
            Duration::from_secs(3),
        )
        .await
    }
}
