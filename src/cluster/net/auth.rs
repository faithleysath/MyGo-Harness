use super::report::conn_global_remote_addr;
use super::{
    CLUSTER_WIRE_VERSION, ClusterNet, HANDSHAKE_MAX_BYTES, INCOMPATIBLE_WIRE,
    MAX_ADMISSION_PROOF_EVENTS,
};
use crate::{
    Error, Result,
    cluster::{
        crypto::{
            TaggedPubKey, TaggedSig, auth_transcript, generate_random_32, is_valid_node_id,
            verify_tagged,
        },
        gov::{self, SignedGovEvent},
        identity::{LocalNode, OccupiedNames, PeerInfo, load_local_node, self_peer_info},
    },
};
use iroh::endpoint::{Connection, RecvStream, SendStream};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub(super) enum AuthMsg {
    Init {
        cluster_id: String,
        node_id: String,
        nonce: [u8; 32],
        peer: PeerInfo,
        observed_addr: Option<String>,
        admission_proof: Vec<SignedGovEvent>,
    },
    Challenge {
        server_node_id: String,
        nonce: [u8; 32],
        server_sig: TaggedSig,
        peer: PeerInfo,
        observed_addr: Option<String>,
        admission_proof: Vec<SignedGovEvent>,
    },
    Finish {
        client_sig: TaggedSig,
    },
    Ok,
    JoinProxyInit {
        cluster_id: String,
        target_node_id: String,
    },
    JoinInit {
        cluster_id: String,
        ticket_id: String,
        node_id: String,
        node_pq_pubkey: TaggedPubKey,
        iroh_endpoint_id: String,
        nonce: [u8; 32],
        peer: PeerInfo,
        observed_addr: Option<String>,
    },
    JoinChallenge {
        server_node_id: String,
        server_node_pq_pubkey: TaggedPubKey,
        nonce: [u8; 32],
        server_sig: TaggedSig,
        peer: PeerInfo,
        observed_addr: Option<String>,
    },
    JoinProve {
        client_sig: TaggedSig,
        ticket_mac: [u8; 32],
    },
    JoinAdmission {
        ok: bool,
        reason: Option<String>,
        gov_events: Vec<SignedGovEvent>,
        occupied: Option<OccupiedNames>,
        bootstrap_peers: Vec<PeerInfo>,
    },
}

pub(super) fn encode_auth(msg: &AuthMsg) -> Result<Vec<u8>> {
    let body = postcard::to_allocvec(msg).map_err(|e| Error::internal(e.to_string()))?;
    let total_len = 2usize
        .checked_add(body.len())
        .ok_or_else(|| Error::internal("auth frame too large"))?;
    let len = u32::try_from(total_len).map_err(|_| Error::internal("auth frame too large"))?;
    let mut buf = Vec::with_capacity(4 + total_len);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&CLUSTER_WIRE_VERSION.to_be_bytes());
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
    if len < 2 || len > max_bytes {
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
    let (msg, rest): (AuthMsg, &[u8]) =
        postcard::take_from_bytes(&buf[2..]).map_err(|_| Error::bad("invalid auth message"))?;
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
    if len < 2 || len > max_bytes {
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
    async fn resolve_verified_peer_gov(
        &self,
        cluster_id: &str,
        root_pk: &TaggedPubKey,
        peer_node_id: &str,
        remote_ep: &str,
        proof: Vec<SignedGovEvent>,
    ) -> Result<gov::GovNodeRecord> {
        if !is_valid_node_id(peer_node_id) {
            return Err(Error::bad("invalid peer node_id"));
        }
        if proof.len() > MAX_ADMISSION_PROOF_EVENTS {
            return Err(Error::bad("too many admission proof events"));
        }
        let cid = cluster_id.to_owned();
        let rpk = root_pk.clone();
        let nid = peer_node_id.to_owned();
        let ep = remote_ep.to_owned();
        let generation = self.membership_gen();
        let check_id = nid.clone();
        let check_ep = ep.clone();
        let needs_proof = !proof.is_empty()
            && self
                .db
                .call(move |s| {
                    Ok(gov::load_gov_node(&s.conn, &check_id)?
                        .is_none_or(|n| !n.is_active() || n.iroh_endpoint_id != check_ep))
                })
                .await?;
        let verified = if needs_proof {
            Some(gov::verify_events(&self.db, &cid, &rpk, proof).await?)
        } else {
            None
        };
        self.db
            .call(move |s| {
                crate::cluster::identity::assert_membership_gen(&s.conn, generation)?;
                if let Some(batch) = verified {
                    s.transaction(|tx| gov::insert_verified(tx, batch).map(|_| ()))?;
                }
                let node = gov::load_gov_node(&s.conn, &nid)?
                    .ok_or_else(|| Error::bad("unknown cluster peer"))?;
                if !node.is_active() {
                    return Err(Error::forbidden("peer revoked or expired"));
                }
                if node.iroh_endpoint_id != ep {
                    return Err(Error::bad("peer iroh_endpoint_id mismatch with governance"));
                }
                Ok(node)
            })
            .await
    }

    pub(super) async fn sign_node_transcript(
        &self,
        label: &'static [u8],
        transcript: [u8; 32],
    ) -> Result<TaggedSig> {
        let key = self.db.node_key.clone();
        crate::cluster::crypto::run_crypto(move || key.sign(label, &transcript)).await
    }

    pub(super) async fn verify_transcript(
        key: TaggedPubKey,
        label: &'static [u8],
        transcript: [u8; 32],
        sig: TaggedSig,
    ) -> Result<()> {
        crate::cluster::crypto::run_crypto(move || verify_tagged(&key, label, &transcript, &sig))
            .await
    }

    async fn load_local_with_proof(
        &self,
        require_active: bool,
    ) -> Result<(LocalNode, Vec<SignedGovEvent>)> {
        self.db
            .call(move |s| {
                let local = load_local_node(&s.conn)?;
                if require_active
                    && !gov::load_gov_node(&s.conn, &local.node_id)?
                        .as_ref()
                        .is_some_and(gov::GovNodeRecord::is_active)
                {
                    return Err(Error::forbidden("local node is not active in governance"));
                }
                let proof = gov::admission_proof(&s.conn, &local.cluster_id, &[&local.node_id])?;
                Ok((local, proof))
            })
            .await
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "outbound authentication binds connection, ALPN, peer expectations, and timeouts explicitly"
    )]
    pub(super) async fn authenticate_outbound(
        &self,
        conn: &Connection,
        alpn: &[u8],
        cluster_id: &str,
        root_pk: &TaggedPubKey,
        expected_node_id: Option<&str>,
        srv_label: &'static [u8],
        cli_label: &'static [u8],
    ) -> Result<(PeerInfo, Option<String>)> {
        let (local, proof) = self.load_local_with_proof(false).await?;
        let self_info = self_peer_info(&local, &self.endpoint_addr());
        let observed_remote = conn_global_remote_addr(conn).map(|a| a.to_string());
        let client_nonce = *generate_random_32()?;
        let remote_ep = conn.remote_id().to_string();

        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| Error::internal(format!("auth stream open failed: {e}")))?;
        write_auth(
            &mut send,
            &AuthMsg::Init {
                cluster_id: cluster_id.to_owned(),
                node_id: local.node_id.clone(),
                nonce: client_nonce,
                peer: self_info,
                observed_addr: observed_remote,
                admission_proof: proof,
            },
        )
        .await?;

        let AuthMsg::Challenge {
            server_node_id,
            nonce: server_nonce,
            server_sig,
            peer: mut remote_peer,
            observed_addr: observed_self,
            admission_proof: srv_proof,
        } = read_auth(&mut recv).await?
        else {
            return Err(Error::bad("unexpected auth challenge"));
        };
        if expected_node_id.is_some_and(|exp| server_node_id != exp) {
            return Err(Error::bad("remote peer node_id mismatch"));
        }
        if remote_peer.node_id != server_node_id {
            return Err(Error::bad("remote peer identity mismatch"));
        }
        remote_peer.iroh_endpoint_id = remote_ep.clone();

        let remote_gov = self
            .resolve_verified_peer_gov(cluster_id, root_pk, &server_node_id, &remote_ep, srv_proof)
            .await?;
        let srv_transcript = auth_transcript(
            srv_label,
            CLUSTER_WIRE_VERSION,
            alpn,
            cluster_id,
            &server_node_id,
            &remote_ep,
            &local.node_id,
            &local.iroh_endpoint_id,
            &client_nonce,
            &server_nonce,
        );
        Self::verify_transcript(
            remote_gov.node_pq_pubkey,
            srv_label,
            srv_transcript,
            server_sig,
        )
        .await?;

        let cli_transcript = auth_transcript(
            cli_label,
            CLUSTER_WIRE_VERSION,
            alpn,
            cluster_id,
            &local.node_id,
            &local.iroh_endpoint_id,
            &server_node_id,
            &remote_ep,
            &server_nonce,
            &client_nonce,
        );
        let client_sig = self.sign_node_transcript(cli_label, cli_transcript).await?;
        write_auth(&mut send, &AuthMsg::Finish { client_sig }).await?;
        let _ = send.finish();
        match read_auth(&mut recv).await? {
            AuthMsg::Ok => Ok((remote_peer, observed_self)),
            _ => Err(Error::bad("cluster authentication rejected")),
        }
    }

    pub(super) async fn authenticate_inbound(
        &self,
        conn: &Connection,
        alpn: &[u8],
        cluster_id: &str,
        root_pk: &TaggedPubKey,
        srv_label: &'static [u8],
        cli_label: &'static [u8],
    ) -> Result<(PeerInfo, Option<String>)> {
        let (local, self_proof) = self.load_local_with_proof(true).await?;
        let remote_ep = conn.remote_id().to_string();
        let (mut send, mut recv) = conn
            .accept_bi()
            .await
            .map_err(|e| Error::internal(format!("auth accept failed: {e}")))?;
        let AuthMsg::Init {
            cluster_id: peer_cluster_id,
            node_id: client_node_id,
            nonce: client_nonce,
            peer: mut remote_peer,
            observed_addr: observed_self,
            admission_proof: cli_proof,
        } = read_auth(&mut recv).await?
        else {
            return Err(Error::bad("expected auth init"));
        };
        if peer_cluster_id != cluster_id {
            return Err(Error::bad("cluster_id mismatch"));
        }
        if remote_peer.node_id != client_node_id || client_node_id == local.node_id {
            return Err(Error::bad("remote peer identity mismatch"));
        }
        remote_peer.iroh_endpoint_id = remote_ep.clone();

        let remote_gov = self
            .resolve_verified_peer_gov(cluster_id, root_pk, &client_node_id, &remote_ep, cli_proof)
            .await?;

        let server_nonce = *generate_random_32()?;
        let srv_transcript = auth_transcript(
            srv_label,
            CLUSTER_WIRE_VERSION,
            alpn,
            cluster_id,
            &local.node_id,
            &local.iroh_endpoint_id,
            &client_node_id,
            &remote_ep,
            &client_nonce,
            &server_nonce,
        );
        let server_sig = self.sign_node_transcript(srv_label, srv_transcript).await?;
        let self_info = self_peer_info(&local, &self.endpoint_addr());
        let observed_remote = conn_global_remote_addr(conn).map(|a| a.to_string());
        write_auth(
            &mut send,
            &AuthMsg::Challenge {
                server_node_id: local.node_id.clone(),
                nonce: server_nonce,
                server_sig,
                peer: self_info,
                observed_addr: observed_remote,
                admission_proof: self_proof,
            },
        )
        .await?;

        let AuthMsg::Finish { client_sig } = read_auth(&mut recv).await? else {
            return Err(Error::bad("expected auth finish"));
        };
        let cli_transcript = auth_transcript(
            cli_label,
            CLUSTER_WIRE_VERSION,
            alpn,
            cluster_id,
            &client_node_id,
            &remote_ep,
            &local.node_id,
            &local.iroh_endpoint_id,
            &server_nonce,
            &client_nonce,
        );
        Self::verify_transcript(
            remote_gov.node_pq_pubkey,
            cli_label,
            cli_transcript,
            client_sig,
        )
        .await?;
        write_auth(&mut send, &AuthMsg::Ok).await?;
        let _ = send.finish();
        Ok((remote_peer, observed_self))
    }
}
