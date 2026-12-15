use super::report::conn_global_remote_addr;
use super::{CLUSTER_WIRE_VERSION, ClusterNet, HANDSHAKE_MAX_BYTES, INCOMPATIBLE_WIRE};
use crate::{Error, Result};
use iroh::endpoint::{Connection, RecvStream, SendStream};
use mygo_state::cluster::{
    gov::Change,
    identity::{OccupiedNames, self_peer_info},
};
use mygo_trust::{
    crypto::{ED25519, TaggedPubKey},
    gov::{Membership, Verified},
    identity::PeerInfo,
};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub(super) enum AuthMsg {
    Hello {
        peer: PeerInfo,
        observed_addr: Option<String>,
        membership: Membership,
    },
    JoinProxyInit {
        cluster_id: String,
        target_node_id: String,
    },
    JoinInit {
        cluster_id: String,
        ticket_id: String,
        nonce: [u8; 32],
        peer: PeerInfo,
        observed_addr: Option<String>,
    },
    JoinChallenge {
        nonce: [u8; 32],
        ticket_mac: [u8; 32],
        peer: PeerInfo,
        observed_addr: Option<String>,
    },
    JoinProve {
        ticket_mac: [u8; 32],
        device_sig: iroh::Signature,
    },
    JoinAdmission {
        ok: bool,
        reason: Option<String>,
        membership: Option<Membership>,
        occupied: Option<OccupiedNames>,
        bootstrap_peers: Vec<PeerInfo>,
    },
}

pub(super) fn encode_auth(msg: &AuthMsg) -> Result<Vec<u8>> {
    let body = postcard::to_allocvec(msg).map_err(|e| Error::internal(e.to_string()))?;
    let total_len = 3usize
        .checked_add(body.len())
        .ok_or_else(|| Error::internal("auth frame too large"))?;
    let len = u32::try_from(total_len).map_err(|_| Error::internal("auth frame too large"))?;
    let mut buf = Vec::with_capacity(4 + total_len);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&CLUSTER_WIRE_VERSION.to_be_bytes());
    buf.push(ED25519);
    buf.extend_from_slice(&body);
    Ok(buf)
}

pub(super) async fn write_auth(send: &mut SendStream, msg: &AuthMsg) -> Result<()> {
    send.write_all(&encode_auth(msg)?)
        .await
        .map_err(|e| Error::internal(format!("auth write failed: {e}")))?;
    Ok(())
}

pub(super) async fn read_auth(recv: &mut RecvStream) -> Result<AuthMsg> {
    read_auth_limit(recv, HANDSHAKE_MAX_BYTES).await
}

pub(super) async fn read_auth_limit(recv: &mut RecvStream, max_bytes: usize) -> Result<AuthMsg> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .map_err(|e| Error::internal(format!("auth read failed: {e}")))?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len < 3 || len > max_bytes {
        return Err(Error::bad("auth frame exceeds limit"));
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .map_err(|e| Error::internal(format!("auth body read failed: {e}")))?;
    let wire_version = u16::from_be_bytes([buf[0], buf[1]]);
    if wire_version != CLUSTER_WIRE_VERSION {
        return Err(Error::bad(INCOMPATIBLE_WIRE));
    }
    if buf[2] != ED25519 {
        return Err(Error::bad("unsupported endpoint algorithm"));
    }
    let (msg, rest): (AuthMsg, &[u8]) =
        postcard::take_from_bytes(&buf[3..]).map_err(|_| Error::bad("invalid auth message"))?;
    if !rest.is_empty() {
        return Err(Error::bad("trailing bytes in auth message"));
    }
    Ok(msg)
}

pub(super) async fn read_raw_auth_frame(
    recv: &mut RecvStream,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .map_err(|e| Error::internal(format!("auth proxy read failed: {e}")))?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len < 3 || len > max_bytes {
        return Err(Error::bad("auth frame exceeds limit"));
    }
    let mut frame = vec![0u8; 4 + len];
    frame[..4].copy_from_slice(&len_buf);
    recv.read_exact(&mut frame[4..])
        .await
        .map_err(|e| Error::internal(format!("auth proxy body read failed: {e}")))?;
    Ok(frame)
}

pub(super) fn close_auth_failure(conn: &Connection, err: &Error) {
    let reason = if err.1 == INCOMPATIBLE_WIRE {
        tracing::warn!(peer = %conn.remote_id(), alpn = %String::from_utf8_lossy(conn.alpn()), "{INCOMPATIBLE_WIRE}");
        INCOMPATIBLE_WIRE.as_bytes()
    } else {
        b"auth failed"
    };
    conn.close(1u32.into(), reason);
}

impl ClusterNet {
    pub(crate) fn apply_change(&self, change: Change) -> Result<bool> {
        if change.changed {
            self.active_tickets.lock().unwrap().clear();
            for id in change.disconnected {
                self.disconnect_peer(&id)
            }
            self.wake_dialer();
        }
        if change.paused {
            self.disconnect_all_peers(b"membership suspended");
            return Err(Error::conflict(
                "device removed, expired or membership in conflict",
            ));
        }
        Ok(change.changed)
    }
    pub(crate) async fn receive_list(&self, generation: i64, verified: Verified) -> Result<bool> {
        let change = self.db.merge_membership(generation, verified).await?;
        self.apply_change(change)
    }

    async fn hello(&self, conn: &Connection, generation: i64) -> Result<AuthMsg> {
        let local = self.db.local_node().await?;
        let membership = self
            .db
            .membership(generation, Some(conn.remote_id().to_string()))
            .await?;
        Ok(AuthMsg::Hello {
            peer: PeerInfo {
                access: self.local.ceiling.remote.clone(),
                ..self_peer_info(&local, &self.endpoint_addr())
            },
            observed_addr: conn_global_remote_addr(conn).map(|a| a.to_string()),
            membership,
        })
    }

    async fn accept_hello(
        &self,
        conn: &Connection,
        recv: &mut RecvStream,
        cluster_id: &str,
        owner: TaggedPubKey,
        generation: i64,
    ) -> Result<(PeerInfo, Option<String>)> {
        let AuthMsg::Hello {
            peer,
            observed_addr,
            membership,
        } = read_auth(recv).await?
        else {
            return Err(Error::bad("expected membership hello"));
        };
        if peer.node_id != conn.remote_id().to_string() || peer.node_id == self.local.node_id {
            return Err(Error::forbidden("endpoint identity mismatch"));
        }
        mygo_trust::identity::validate_peer_fields(&peer)?;
        let verified = crate::run_crypto(move || Ok(membership.verify(owner)?)).await?;
        let local = self.db.local_node().await?;
        if local.cluster_id != cluster_id || local.membership_gen != generation {
            return Err(Error::conflict("cluster switched"));
        }
        // An older peer can catch up, but its old list never grants access.
        if verified.list().version >= local.version {
            self.receive_list(generation, verified).await?;
        }
        self.db
            .check_control_peer(generation, peer.node_id.clone())
            .await?;
        Ok((peer, observed_addr))
    }
    pub(super) async fn authenticate_outbound(
        &self,
        conn: &Connection,
        cluster_id: &str,
        owner: &TaggedPubKey,
        expected: &str,
        generation: i64,
    ) -> Result<(PeerInfo, Option<String>)> {
        if expected != conn.remote_id().to_string() {
            return Err(Error::bad("unexpected endpoint"));
        }
        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|_| Error::internal("auth stream open failed"))?;
        write_auth(&mut send, &self.hello(conn, generation).await?).await?;
        let _ = send.finish();
        self.accept_hello(conn, &mut recv, cluster_id, *owner, generation)
            .await
    }
    pub(super) async fn authenticate_inbound(
        &self,
        conn: &Connection,
        cluster_id: &str,
        owner: &TaggedPubKey,
        generation: i64,
    ) -> Result<(PeerInfo, Option<String>)> {
        let (mut send, mut recv) = conn
            .accept_bi()
            .await
            .map_err(|_| Error::internal("auth accept failed"))?;
        let peer = self
            .accept_hello(conn, &mut recv, cluster_id, *owner, generation)
            .await?;
        write_auth(&mut send, &self.hello(conn, generation).await?).await?;
        let _ = send.finish();
        Ok(peer)
    }
}
