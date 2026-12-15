use super::wire::{CapReq, write_request};
use crate::net::ClusterNet;
use bytes::Bytes;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use mygo_tools::HostError;
use mygo_trust::identity::RemoteTarget;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
pub(super) async fn open_cap_bi(
    net: &Arc<ClusterNet>,
    peer: RemoteTarget<'_>,
    cancel: &CancellationToken,
) -> std::result::Result<(Connection, CancellationToken, SendStream, RecvStream), HostError> {
    match peer {
        RemoteTarget::Worker(w) => crate::worker::open(net, &w.node_id, w.addr, cancel).await,
        RemoteTarget::Repository(peer) => net
            .open_aux_stream(crate::net::AuxKind::Cap, peer, cancel)
            .await
            .map_err(|msg| {
                if cancel.is_cancelled() {
                    HostError::from("cancelled")
                } else {
                    HostError::coded("ENODEUNREACH", msg)
                }
            }),
    }
}

pub(super) async fn open_and_send_cap(
    net: &Arc<ClusterNet>,
    peer: RemoteTarget<'_>,
    cancel: &CancellationToken,
    req: &CapReq,
    body: Option<Bytes>,
) -> std::result::Result<(Connection, CancellationToken, SendStream, RecvStream), HostError> {
    let (conn, peer_cancel, mut send, mut recv) = open_cap_bi(net, peer, cancel).await?;
    if let Err(e) = write_request(&mut send, peer, req, body).await {
        let _ = send.reset(1u32.into());
        let _ = recv.stop(1u32.into());
        return Err(HostError::coded("ENODEUNREACH", e));
    }
    Ok((conn, peer_cancel, send, recv))
}
