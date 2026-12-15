use super::transport::write_framed_chunks;
use super::{ClusterNet, RPC_WRITE_DEADLINE};
use crate::{Error, Result};
use bytes::Bytes;
use iroh::endpoint::{RecvStream, SendStream};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

pub(crate) struct PeerStream {
    pub from_peer: String,
    pub send: SendStream,
    pub recv: RecvStream,
    pub conn_gen: i64,
    pub gen_cancel: CancellationToken,
}

pub(crate) trait SyncHandler: Send + Sync {
    fn handle(self: Arc<Self>, stream: PeerStream) -> futures_util::future::BoxFuture<'static, ()>;
}

pub(crate) async fn write_sync_request(send: &mut SendStream, header: Bytes) -> Result<()> {
    tokio::time::timeout(
        RPC_WRITE_DEADLINE,
        write_framed_chunks(send, header, Bytes::new(), "cluster request"),
    )
    .await
    .map_err(|_| Error::internal("cluster write timed out"))?
    .map_err(Error::internal)?;
    send.finish().map_err(|e| Error::internal(e.to_string()))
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

    async fn dispatch_peer_stream(self: &Arc<Self>, stream: PeerStream) {
        if self.membership_gen() != stream.conn_gen {
            return;
        }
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
}
