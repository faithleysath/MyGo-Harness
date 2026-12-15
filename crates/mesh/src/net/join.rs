use super::auth::{
    AuthMsg, close_auth_failure, encode_auth, read_auth, read_auth_limit, write_auth,
};
use super::report::{conn_direct_remote_addr, conn_global_remote_addr, conn_selected_rtt_ms};
use super::{ADMISSION_MAX_BYTES, ClusterNet, DIAL_TIMEOUT, HANDSHAKE_TIMEOUT, JOIN_ALPN};
use crate::{Error, Result};
use iroh::{
    EndpointId,
    endpoint::{Connection, RecvStream, SendStream},
};
use mygo_base::net_addr::is_global_ip;
use mygo_state::cluster::net::BootstrapPath;
use mygo_state::{
    cluster::gov::{self, MAX_GRANT_BOOTSTRAP_PEERS, MAX_TICKET_ADDRS_PER_PEER, TicketWire},
    cluster::identity::{
        LocalNode, OccupiedNames, has_direct_ip, sanitize_addrs, self_peer_info, usable_direct_addr,
    },
};
use mygo_trust::crypto::{generate_random_32, ticket_mac, verify_ticket_mac};
use mygo_trust::gov::Membership;
use mygo_trust::identity::PeerInfo;
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};

// The target signs this domain-separated challenge, including both endpoints and fresh nonces.
fn pairing_challenge(
    cluster: &str,
    issuer: &str,
    client: &str,
    a: [u8; 32],
    b: [u8; 32],
) -> Result<[u8; 32]> {
    let raw = postcard::to_allocvec(&(super::CLUSTER_WIRE_VERSION, cluster, issuer, client, a, b))
        .map_err(|_| Error::bad("invalid ticket challenge"))?;
    Ok(mygo_trust::crypto::pairing_digest(&raw))
}

fn encode_admission(
    membership: Membership,
    occupied: OccupiedNames,
    bootstrap_peers: Vec<PeerInfo>,
) -> Result<Vec<u8>> {
    let reply = AuthMsg::JoinAdmission {
        ok: true,
        reason: None,
        membership: Some(membership),
        occupied: Some(occupied),
        bootstrap_peers,
    };
    let frame = encode_auth(&reply)?;
    if frame.len() - 4 > ADMISSION_MAX_BYTES {
        return Err(Error::conflict("admission reply exceeds frame budget"));
    }
    Ok(frame)
}

impl ClusterNet {
    pub(crate) async fn ticket_addrs(self: &Arc<Self>) -> Result<Vec<String>> {
        let endpoint = self.ensure_endpoint().await?;
        if !self.config.local_only && endpoint.addr().relay_urls().next().is_none() {
            let _ = tokio::time::timeout(Duration::from_secs(2), endpoint.online()).await;
        }
        let addr = endpoint.addr();
        let ips: Vec<_> = self
            .config
            .public_addrs
            .iter()
            .chain(addr.ip_addrs())
            .copied()
            .filter(|sa| usable_direct_addr(*sa))
            .collect();
        let mut out = Vec::with_capacity(MAX_TICKET_ADDRS_PER_PEER);
        if !self.config.local_only
            && let Some(url) = addr.relay_urls().next()
        {
            out.push(format!("relay:{url}"));
        }
        let preferred = [
            ips.iter().find(|sa| is_global_ip(sa.ip())),
            ips.iter().find(|sa| !is_global_ip(sa.ip())),
            ips.iter().find(|sa| sa.is_ipv6()),
            ips.iter().find(|sa| sa.is_ipv4()),
        ];
        for sa in preferred.into_iter().flatten().chain(&ips) {
            let entry = format!("ip:{sa}");
            if !out.contains(&entry) {
                out.push(entry);
            }
            if out.len() == MAX_TICKET_ADDRS_PER_PEER {
                break;
            }
        }
        if self.config.local_only && out.is_empty() {
            return Err(Error::bad("no usable direct IP for local-only ticket"));
        }
        Ok(out)
    }
    pub(crate) async fn collect_bootstrap_peer_infos(&self, limit: usize) -> Vec<PeerInfo> {
        if limit == 0 {
            return Vec::new();
        }
        let current_gen = self.membership_gen();
        let local_only = self.config.local_only;
        let online_snapshot: HashMap<String, BootstrapPath> = {
            let peers = self.peers.lock().unwrap();
            peers
                .iter()
                .filter(|(nid, e)| {
                    *nid != &self.local.node_id
                        && e.membership_gen == current_gen
                        && e.conn.close_reason().is_none()
                })
                .map(|(nid, e)| {
                    (
                        nid.clone(),
                        BootstrapPath {
                            addr: if local_only {
                                conn_direct_remote_addr(&e.conn)
                            } else {
                                conn_global_remote_addr(&e.conn)
                            },
                            rtt_ms: conn_selected_rtt_ms(&e.conn),
                        },
                    )
                })
                .collect()
        };
        if online_snapshot.is_empty() {
            return Vec::new();
        }
        let Ok(rows) = self.db.bootstrap_candidates(online_snapshot).await else {
            return Vec::new();
        };
        let mut rows = rows;
        rows.sort_by(|a, b| a.1.rtt_ms.total_cmp(&b.1.rtt_ms));
        rows.into_iter()
            .filter_map(|(mut peer, path)| {
                if let Some(sa) = path.addr
                    && usable_direct_addr(sa)
                {
                    peer.addrs.insert(0, format!("ip:{sa}"));
                }
                peer.addrs = sanitize_addrs(&peer.addrs);
                (has_direct_ip(&peer.addrs)
                    || (!local_only && peer.addrs.iter().any(|a| a.starts_with("relay:"))))
                .then_some(peer)
            })
            .take(limit.min(MAX_GRANT_BOOTSTRAP_PEERS))
            .collect()
    }

    pub(crate) async fn request_ticket_admission(
        self: &Arc<Self>,
        ticket: &TicketWire,
    ) -> Result<(PeerInfo, Vec<PeerInfo>, Membership, OccupiedNames)> {
        let cluster_id = ticket.cluster_id()?;
        let issuer_ep = ticket.issuer_endpoint_id()?;
        let issuer_ep_str = issuer_ep.to_string();
        let endpoint = self.ensure_endpoint().await?;
        let local = self.db.local_node().await?;
        let self_info = self_peer_info(&local, &self.endpoint_addr());

        let addr = self.dial_addr(&ticket.issuer_node_id, &ticket.issuer_addrs)?;
        let unavailable =
            |msg: &str| Error::new(http::StatusCode::SERVICE_UNAVAILABLE, msg.to_owned());
        let conn = tokio::time::timeout(DIAL_TIMEOUT, endpoint.connect(addr, JOIN_ALPN))
            .await
            .map_err(|_| unavailable("timed out reaching ticket issuer"))?
            .map_err(|_| unavailable("ticket issuer unreachable"))?;
        if conn.remote_id() != issuer_ep {
            conn.close(1u32.into(), b"endpoint id mismatch");
            return Err(Error::bad("issuer transport identity mismatch"));
        }
        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|_| unavailable("join stream open failed"))?;
        self.run_join_client_handshake(
            &mut send,
            &mut recv,
            &conn,
            ticket,
            &cluster_id,
            &issuer_ep_str,
            &local,
            &self_info,
        )
        .await
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "join client handshake binds streams, credentials, and target peer identity explicitly"
    )]
    async fn run_join_client_handshake(
        self: &Arc<Self>,
        send: &mut SendStream,
        recv: &mut RecvStream,
        conn: &Connection,
        ticket: &TicketWire,
        cluster_id: &str,
        issuer_ep_str: &str,
        local: &LocalNode,
        self_info: &PeerInfo,
    ) -> Result<(PeerInfo, Vec<PeerInfo>, Membership, OccupiedNames)> {
        let client_nonce = *generate_random_32()?;
        write_auth(
            send,
            &AuthMsg::JoinInit {
                cluster_id: cluster_id.to_owned(),
                ticket_id: ticket.ticket_id.clone(),
                nonce: client_nonce,
                peer: self_info.clone(),
            },
        )
        .await?;

        let challenge = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_auth(recv))
            .await
            .map_err(|_| {
                Error::new(
                    http::StatusCode::SERVICE_UNAVAILABLE,
                    "join handshake timed out".into(),
                )
            })??;
        let (server_nonce, server_mac, issuer_peer) = match challenge {
            AuthMsg::JoinChallenge {
                nonce,
                ticket_mac,
                peer,
            } => (nonce, ticket_mac, peer),
            AuthMsg::JoinAdmission { reason, .. } => {
                conn.close(1u32.into(), b"join rejected");
                let msg = reason.unwrap_or_else(|| "ticket rejected by issuer".into());
                return Err(Error::conflict(msg));
            }
            _ => {
                conn.close(1u32.into(), b"unexpected join challenge");
                return Err(Error::bad("unexpected join challenge"));
            }
        };
        let challenge = pairing_challenge(
            cluster_id,
            issuer_ep_str,
            &local.node_id,
            client_nonce,
            server_nonce,
        )?;
        if issuer_peer.node_id != ticket.issuer_node_id
            || !verify_ticket_mac(
                &ticket.ticket_secret,
                &ticket.ticket_id,
                &challenge,
                &server_mac,
            )
        {
            return Err(Error::forbidden("invalid ticket issuer"));
        }
        mygo_trust::identity::validate_peer_fields(&issuer_peer)?;
        let mac = ticket_mac(&ticket.ticket_secret, &ticket.ticket_id, &server_mac);
        let device_sig = self.secret_key.sign(&challenge);
        write_auth(
            send,
            &AuthMsg::JoinProve {
                ticket_mac: mac,
                device_sig,
            },
        )
        .await?;
        let _ = send.finish();

        let reply = tokio::time::timeout(
            HANDSHAKE_TIMEOUT,
            read_auth_limit(recv, ADMISSION_MAX_BYTES),
        )
        .await;
        if let Ok(Err(e)) = &reply {
            close_auth_failure(conn, e);
        } else {
            conn.close(0u32.into(), b"admission complete");
        }
        match reply {
            Ok(Ok(AuthMsg::JoinAdmission {
                ok: true,
                membership: Some(membership),
                occupied,
                bootstrap_peers,
                ..
            })) if bootstrap_peers.len() <= MAX_GRANT_BOOTSTRAP_PEERS => Ok((
                issuer_peer,
                bootstrap_peers,
                membership,
                occupied.unwrap_or_default(),
            )),
            Ok(Ok(AuthMsg::JoinAdmission { reason, .. })) => {
                Err(Error::conflict(reason.unwrap_or_else(|| {
                    "ticket issuer could not admit this peer".into()
                })))
            }
            Ok(Ok(_)) => Err(Error::new(
                http::StatusCode::SERVICE_UNAVAILABLE,
                "unexpected admission response".into(),
            )),
            Ok(Err(e)) => Err(if e.0 == http::StatusCode::BAD_REQUEST {
                Error::conflict(e.1)
            } else {
                Error::new(http::StatusCode::SERVICE_UNAVAILABLE, e.1)
            }),
            Err(_) => Err(Error::new(
                http::StatusCode::SERVICE_UNAVAILABLE,
                "cluster admission timed out".into(),
            )),
        }
    }
}

impl ClusterNet {
    pub(super) async fn admit_joining_peer(self: Arc<Self>, conn: Connection) {
        let (_, _, owner_pubkey, gen_cancel) = self.auth_context();
        if owner_pubkey.is_none() {
            conn.close(2u32.into(), b"not in a cluster");
            return;
        }
        let remote_ep = conn.remote_id().to_string();
        let (mut send, mut recv) = match tokio::select! {
            _ = gen_cancel.cancelled() => return,
            r = tokio::time::timeout(HANDSHAKE_TIMEOUT, conn.accept_bi()) => r,
        } {
            Ok(Ok(pair)) => pair,
            _ => {
                conn.close(1u32.into(), b"join accept failed");
                return;
            }
        };

        match tokio::time::timeout(HANDSHAKE_TIMEOUT, read_auth(&mut recv)).await {
            Ok(Ok(init @ AuthMsg::JoinInit { .. })) => {
                let live_direct = conn_direct_remote_addr(&conn);
                let ok = self
                    .admit_joining_peer_from_init(
                        &mut send,
                        &mut recv,
                        remote_ep,
                        live_direct,
                        init,
                    )
                    .await;
                if ok {
                    conn.close(0u32.into(), b"admission complete");
                } else {
                    conn.close(1u32.into(), b"join rejected");
                }
            }
            _ => {
                let _ = write_auth(
                    &mut send,
                    &AuthMsg::JoinAdmission {
                        ok: false,
                        reason: Some("invalid join request".into()),
                        membership: None,
                        occupied: None,
                        bootstrap_peers: Vec::new(),
                    },
                )
                .await;
                let _ = send.finish();
                let _ = tokio::time::timeout(Duration::from_secs(1), send.stopped()).await;
                conn.close(1u32.into(), b"join rejected");
            }
        }
    }

    async fn admit_joining_peer_from_init(
        &self,
        send: &mut SendStream,
        recv: &mut RecvStream,
        remote_ep: String,
        live_direct: Option<SocketAddr>,
        init_msg: AuthMsg,
    ) -> bool {
        let (mgen, cluster_id, owner_pubkey, _) = self.auth_context();
        let Some(_) = owner_pubkey else {
            return false;
        };

        async fn reject(s: &mut SendStream, reason: &str) -> bool {
            let _ = write_auth(
                s,
                &AuthMsg::JoinAdmission {
                    ok: false,
                    reason: Some(reason.to_owned()),
                    membership: None,
                    occupied: None,
                    bootstrap_peers: Vec::new(),
                },
            )
            .await;
            let _ = s.finish();
            let _ = tokio::time::timeout(Duration::from_secs(1), s.stopped()).await;
            false
        }

        let AuthMsg::JoinInit {
            cluster_id: peer_cid,
            ticket_id,
            nonce: client_nonce,
            peer: remote_peer,
        } = init_msg
        else {
            return reject(send, "invalid join request").await;
        };
        if peer_cid != cluster_id
            || remote_peer.node_id != remote_ep
            || remote_ep == self.local.node_id
            || mygo_trust::identity::validate_peer_fields(&remote_peer).is_err()
        {
            return reject(send, "invalid joining endpoint").await;
        }
        let now_ms = mygo_base::utc::now_ms();
        let ticket_preview = {
            let mut map = self.active_tickets.lock().unwrap();
            map.retain(|_, t| t.ticket_expires_at > now_ms);
            map.get(&ticket_id).and_then(|t| {
                (t.cluster_id == cluster_id
                    && t.membership_gen == mgen
                    && t.member.node_id == remote_ep)
                    .then(|| t.ticket_secret.clone())
            })
        };
        let Some(expected_ticket_secret) = ticket_preview else {
            return reject(
                send,
                "enrollment ticket is invalid, expired, or already used",
            )
            .await;
        };

        let local = match self.db.local_node().await {
            Ok(l) => l,
            Err(_) => return reject(send, "internal error loading local node").await,
        };
        let Ok(server_nonce) = generate_random_32().map(|v| *v) else {
            return reject(send, "entropy unavailable").await;
        };
        let Ok(challenge) = pairing_challenge(
            &cluster_id,
            &local.node_id,
            &remote_ep,
            client_nonce,
            server_nonce,
        ) else {
            return false;
        };
        let server_mac = ticket_mac(&expected_ticket_secret, &ticket_id, &challenge);
        let self_info = self_peer_info(&local, &self.endpoint_addr());
        if write_auth(
            send,
            &AuthMsg::JoinChallenge {
                nonce: server_nonce,
                ticket_mac: server_mac,
                peer: self_info,
            },
        )
        .await
        .is_err()
        {
            return false;
        }

        let Ok(Ok(AuthMsg::JoinProve {
            ticket_mac: proof,
            device_sig,
        })) = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_auth(recv)).await
        else {
            return reject(send, "missing ticket proof").await;
        };
        if !verify_ticket_mac(&expected_ticket_secret, &ticket_id, &server_mac, &proof) {
            return reject(send, "invalid ticket proof").await;
        }
        if !remote_ep
            .parse::<EndpointId>()
            .is_ok_and(|id| id.verify(&challenge, &device_sig).is_ok())
        {
            return reject(send, "invalid target device proof").await;
        }
        let consumed = {
            let now = mygo_base::utc::now_ms();
            let mut map = self.active_tickets.lock().unwrap();
            map.remove(&ticket_id)
                .filter(|t| t.ticket_expires_at > now && t.membership_gen == mgen)
        };
        let Some(ticket) = consumed else {
            return reject(send, "enrollment ticket expired or already consumed").await;
        };

        let bootstrap_peers = self
            .collect_bootstrap_peer_infos(MAX_GRANT_BOOTSTRAP_PEERS)
            .await;
        let admission = self
            .db
            .admit_ticket(
                gov::TicketAdmission {
                    generation: mgen,
                    version: ticket.version,
                    deadline: ticket.ticket_expires_at,
                    next_sig: ticket.next_sig,
                    member: ticket.member,
                    peer: remote_peer,
                    live_direct,
                },
                move |list, names| encode_admission(list, names, bootstrap_peers),
            )
            .await;
        match admission {
            Ok(frame) => {
                self.active_tickets
                    .lock()
                    .unwrap()
                    .retain(|_, t| t.version > ticket.version);
                if send.write_all(&frame).await.is_err() {
                    return false;
                }
                let _ = send.finish();
                let _ = tokio::time::timeout(Duration::from_secs(1), send.stopped()).await;
                true
            }
            Err(err) => {
                reject(
                    send,
                    if err.0 == http::StatusCode::CONFLICT {
                        &err.1
                    } else {
                        "issuer could not admit this peer"
                    },
                )
                .await
            }
        }
    }
}
