use super::wire::{CapReq, write_request};
use crate::{
    cluster::{identity::PeerInfo, net::ClusterNet},
    native_ops::HostError,
};
use axum::body::Bytes;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
pub(super) async fn open_cap_bi(
    net: &Arc<ClusterNet>,
    peer: &PeerInfo,
    cancel: &CancellationToken,
) -> std::result::Result<(Connection, CancellationToken, SendStream, RecvStream), HostError> {
    for attempt in 0..2 {
        let (conn, peer_cancel) =
            net.get_or_dial_cap_connection(peer, cancel)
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

pub(super) async fn open_and_send_cap(
    net: &Arc<ClusterNet>,
    peer: &PeerInfo,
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
