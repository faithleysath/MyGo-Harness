use super::auth::close_auth_failure;
use super::{AuxKind, CAP_ALPN, CLUSTER_ALPN, ClusterNet, EXEC_ALPN, HANDSHAKE_TIMEOUT, JOIN_ALPN};
use iroh::endpoint::Connection;
use std::sync::Arc;

impl ClusterNet {
    pub(super) async fn handle_incoming_conn(self: Arc<Self>, conn: Connection) {
        let alpn = conn.alpn().to_vec();
        if alpn == JOIN_ALPN {
            self.admit_joining_peer(conn).await;
            return;
        }
        let (srv_label, cli_label, aux) = if alpn == CLUSTER_ALPN {
            (
                b"mygo-auth-srv".as_slice(),
                b"mygo-auth-cli".as_slice(),
                None,
            )
        } else if alpn == CAP_ALPN {
            let (s, c) = AuxKind::Cap.auth_labels();
            (s, c, Some(AuxKind::Cap))
        } else if alpn == EXEC_ALPN {
            let (s, c) = AuxKind::Exec.auth_labels();
            (s, c, Some(AuxKind::Exec))
        } else {
            conn.close(1u32.into(), b"unsupported alpn");
            return;
        };
        let (mgen, cluster_id, root_pubkey, gen_cancel) = self.auth_context();
        let Some(root_pk) = root_pubkey else {
            conn.close(2u32.into(), b"standalone node");
            return;
        };
        let res = tokio::select! {
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return;
            }
            r = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_inbound(&conn, &alpn, &cluster_id, &root_pk, srv_label, cli_label),
            ) => r,
        };
        let (remote_peer, observed) = match res {
            Ok(Ok(info)) => info,
            Ok(Err(e)) => {
                close_auth_failure(&conn, &e);
                return;
            }
            Err(_) => {
                conn.close(1u32.into(), b"auth timeout");
                return;
            }
        };
        self.record_observed_addr(observed.as_deref()).await;
        if let Some(kind) = aux {
            if remote_peer.node_id == self.local.node_id {
                conn.close(1u32.into(), b"self connection");
                return;
            }
            let _ = self.register_aux_conn(kind, conn, remote_peer.node_id, mgen, gen_cancel);
        } else {
            self.register_peer_conn(conn, remote_peer, false, mgen, gen_cancel)
                .await;
        }
    }
}
