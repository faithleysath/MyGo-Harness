use super::auth::{
    AuthMsg, close_auth_failure, encode_auth, read_auth, read_auth_limit, read_raw_auth_frame,
    write_auth,
};
use super::report::{conn_direct_remote_addr, conn_global_remote_addr, conn_selected_rtt_ms};
use super::{
    ADMISSION_MAX_BYTES, CLUSTER_WIRE_VERSION, ClusterNet, DIAL_TIMEOUT, HANDSHAKE_MAX_BYTES,
    HANDSHAKE_TIMEOUT, JOIN_ALPN, control,
};
use crate::{
    Error, Result,
    cluster::{
        crypto::{
            MlDsaKeyPair, auth_transcript, derive_node_id, generate_random_32, is_valid_node_id,
            ticket_mac, verify_ticket_mac,
        },
        gov::{
            self, BootstrapPeer, GovAction, MAX_GRANT_BOOTSTRAP_PEERS, MAX_TICKET_ADDRS_PER_PEER,
            MAX_TICKET_BOOTSTRAP_PEERS, SignedGovEvent, TicketWire, sign_gov_event_ticket,
        },
        identity::{
            LocalNode, OccupiedNames, PeerInfo, collect_occupied_names, list_peers,
            load_local_node, self_peer_info, upsert_peer_if_gen_with_live,
        },
    },
};
use iroh::{
    EndpointId,
    endpoint::{Connection, RecvStream, SendStream},
};
use mygo_netpath::is_global_ip;
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

impl ClusterNet {
    fn compact_addrs_for_ticket(
        addrs: &[String],
        live_direct: Option<SocketAddr>,
        allow_relay_url: bool,
        allow_local_ips: bool,
    ) -> Vec<String> {
        let mut global_v4 = Vec::new();
        let mut global_v6 = Vec::new();
        let mut local_ips = Vec::new();
        let mut relay_url: Option<String> = None;

        let mut push_sa = |sa: SocketAddr| {
            let s = format!("ip:{sa}");
            if is_global_ip(sa.ip()) {
                if sa.is_ipv4() {
                    if !global_v4.contains(&s) {
                        global_v4.push(s);
                    }
                } else if !global_v6.contains(&s) {
                    global_v6.push(s);
                }
            } else if allow_local_ips && !local_ips.contains(&s) {
                local_ips.push(s);
            }
        };

        if let Some(sa) = live_direct {
            push_sa(sa);
        }
        for raw in addrs {
            if let Some(rest) = raw.strip_prefix("ip:")
                && let Ok(sa) = rest.parse::<SocketAddr>()
            {
                push_sa(sa);
            } else if allow_relay_url && relay_url.is_none() && raw.starts_with("relay:") {
                relay_url = Some(raw.clone());
            }
        }

        let mut out = Vec::with_capacity(MAX_TICKET_ADDRS_PER_PEER);
        for s in global_v4.into_iter().take(2) {
            out.push(s);
        }
        if let Some(v6) = global_v6.into_iter().next()
            && out.len() < MAX_TICKET_ADDRS_PER_PEER
        {
            out.push(v6);
        }
        if out.is_empty() && allow_local_ips {
            for s in local_ips.into_iter().take(2) {
                if out.len() < MAX_TICKET_ADDRS_PER_PEER {
                    out.push(s);
                }
            }
        }
        if let Some(r) = relay_url
            && out.len() < MAX_TICKET_ADDRS_PER_PEER
        {
            out.push(r);
        }
        out
    }

    /// Collect live reachable cluster anchors (prioritizing active witness-capable / allow_relay
    /// / DDNS / public-IP peers) for embedding into tickets, offline grants, and JoinAdmission.
    pub(crate) async fn collect_bootstrap_peer_infos(&self, limit: usize) -> Vec<PeerInfo> {
        if limit == 0 {
            return Vec::new();
        }
        let current_gen = self.membership_gen();
        let known_witnesses: HashSet<String> =
            self.known_public_witness_peers.lock().unwrap().clone();
        let online_snapshot: HashMap<String, (Option<SocketAddr>, Option<SocketAddr>, f64)> = {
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
                        (
                            conn_global_remote_addr(&e.conn),
                            conn_direct_remote_addr(&e.conn),
                            conn_selected_rtt_ms(&e.conn),
                        ),
                    )
                })
                .collect()
        };
        if online_snapshot.is_empty() {
            return Vec::new();
        }
        let local_only = self.config.local_only;
        let Ok(rows) = self
            .db
            .call(move |s| {
                let peers = list_peers(&s.conn)?;
                let mut out = Vec::new();
                for p in peers {
                    if let Some(&(live_global, live_direct, rtt_ms)) =
                        online_snapshot.get(&p.node_id)
                    {
                        let allow_relay = gov::load_gov_node(&s.conn, &p.node_id)?
                            .is_some_and(|g| g.is_active() && g.acl.allow_relay);
                        out.push((p, allow_relay, live_global, live_direct, rtt_ms));
                    }
                }
                Ok(out)
            })
            .await
        else {
            return Vec::new();
        };

        let mut ranked: Vec<(u8, f64, PeerInfo)> = Vec::new();
        for (mut p, allow_relay, live_global, live_direct, rtt_ms) in rows {
            let live_addr = if local_only { live_direct } else { live_global };
            let compact = Self::compact_addrs_for_ticket(&p.addrs, live_addr, false, local_only);
            let has_direct_reach = !p.domain.is_empty() || !compact.is_empty();
            if !has_direct_reach {
                continue;
            }
            let mut merged = compact;
            for a in &p.addrs {
                if !merged.contains(a) && merged.len() < 8 {
                    merged.push(a.clone());
                }
            }
            p.addrs = merged;
            let is_witness = known_witnesses.contains(&p.node_id);
            let tier = match (is_witness, allow_relay) {
                (true, true) => 0,
                (false, true) => 1,
                (true, false) => 2,
                (false, false) => 3,
            };
            ranked.push((tier, rtt_ms, p));
        }
        ranked.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.total_cmp(&b.1)));
        ranked.into_iter().take(limit).map(|(_, _, p)| p).collect()
    }

    pub(crate) async fn collect_ticket_bootstrap(
        &self,
        raw_issuer_addrs: &[String],
    ) -> (Vec<String>, Vec<BootstrapPeer>) {
        let local_only = self.config.local_only;
        let compact_issuer =
            Self::compact_addrs_for_ticket(raw_issuer_addrs, None, !local_only, local_only);
        let peer_infos = self
            .collect_bootstrap_peer_infos(MAX_TICKET_BOOTSTRAP_PEERS)
            .await;
        let mut out = Vec::with_capacity(peer_infos.len());
        for p in peer_infos {
            let Ok(ep) = p.iroh_endpoint_id.parse::<EndpointId>() else {
                continue;
            };
            let addrs = Self::compact_addrs_for_ticket(&p.addrs, None, false, local_only);
            if p.domain.is_empty() && addrs.is_empty() {
                continue;
            }
            out.push(BootstrapPeer {
                iroh_id: *ep.as_bytes(),
                domain: p.domain,
                addrs,
            });
        }
        (compact_issuer, out)
    }

    pub(in crate::cluster) async fn request_ticket_admission(
        self: &Arc<Self>,
        ticket: &TicketWire,
    ) -> Result<(PeerInfo, Vec<PeerInfo>, Vec<SignedGovEvent>, OccupiedNames)> {
        let cluster_id = ticket.cluster_id()?;
        let issuer_ep = ticket.issuer_endpoint_id()?;
        let issuer_ep_str = issuer_ep.to_string();
        let issuer_stub = PeerInfo {
            node_id: ticket.issuer_node_id.clone(),
            iroh_endpoint_id: issuer_ep_str.clone(),
            name: ticket.issuer_name.clone(),
            description: String::new(),
            domain: ticket.issuer_domain.clone(),
            os: String::new(),
            arch: String::new(),
            meta_seq: 0,
            addrs: ticket.issuer_addrs.clone(),
            addrs_ts: 0,
            last_seen_at: 0,
        };
        let endpoint = self.ensure_endpoint().await?;
        let local = self.db.call(|s| load_local_node(&s.conn)).await?;
        let self_info = self_peer_info(&local, &self.endpoint_addr());

        // 1. Try dialing the ticket issuer directly first (shorter timeout when bootstrap relays exist).
        let direct_timeout = if ticket.bootstrap_peers.is_empty() {
            DIAL_TIMEOUT
        } else {
            Duration::from_secs(4)
        };
        let mut last_err: Option<Error> = None;
        if let Ok(addr) = self.build_dial_addr(&issuer_stub, false).await {
            match tokio::time::timeout(direct_timeout, endpoint.connect(addr, JOIN_ALPN)).await {
                Ok(Ok(conn)) => {
                    let remote_ep = conn.remote_id().to_string();
                    if remote_ep != issuer_ep_str {
                        conn.close(1u32.into(), b"endpoint id mismatch");
                        last_err = Some(Error::bad("issuer transport identity mismatch"));
                    } else {
                        let observed_remote = conn_global_remote_addr(&conn).map(|a| a.to_string());
                        match conn.open_bi().await {
                            Ok((mut send, mut recv)) => {
                                return self
                                    .run_join_client_handshake(
                                        &mut send,
                                        &mut recv,
                                        &conn,
                                        ticket,
                                        &cluster_id,
                                        &issuer_ep_str,
                                        &local,
                                        &self_info,
                                        observed_remote,
                                    )
                                    .await;
                            }
                            Err(e) => {
                                conn.close(1u32.into(), b"stream open failed");
                                last_err = Some(Error::new(
                                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                                    format!("join stream open failed: {e}"),
                                ));
                            }
                        }
                    }
                }
                Ok(Err(e)) => {
                    self.dns.invalidate(&issuer_stub.domain);
                    last_err = Some(Error::new(
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        format!("ticket issuer unreachable: {e}"),
                    ));
                }
                Err(_) => {
                    self.dns.invalidate(&issuer_stub.domain);
                    last_err = Some(Error::new(
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        "timed out reaching ticket issuer".into(),
                    ));
                }
            }
        }

        // 2. Fallback: 1-hop zero-iroh proxied join via live bootstrap anchors embedded in the ticket.
        for bp in &ticket.bootstrap_peers {
            let Ok(bp_ep) = bp.endpoint_id() else {
                continue;
            };
            let bp_stub = PeerInfo {
                node_id: String::new(),
                iroh_endpoint_id: bp_ep.to_string(),
                name: String::new(),
                description: String::new(),
                domain: bp.domain.clone(),
                os: String::new(),
                arch: String::new(),
                meta_seq: 0,
                addrs: bp.addrs.clone(),
                addrs_ts: 0,
                last_seen_at: 0,
            };
            let Ok(addr) = self.build_dial_addr(&bp_stub, false).await else {
                continue;
            };
            let conn = match tokio::time::timeout(
                Duration::from_secs(4),
                endpoint.connect(addr, JOIN_ALPN),
            )
            .await
            {
                Ok(Ok(c)) => c,
                Ok(Err(e)) => {
                    self.dns.invalidate(&bp.domain);
                    last_err = Some(Error::new(
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        format!("bootstrap peer unreachable: {e}"),
                    ));
                    continue;
                }
                Err(_) => {
                    self.dns.invalidate(&bp.domain);
                    last_err = Some(Error::new(
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        "timed out reaching bootstrap peer".into(),
                    ));
                    continue;
                }
            };
            if conn.remote_id() != bp_ep {
                conn.close(1u32.into(), b"bootstrap identity mismatch");
                continue;
            }
            let Ok((mut send, mut recv)) = conn.open_bi().await else {
                conn.close(1u32.into(), b"join proxy stream failed");
                continue;
            };
            if write_auth(
                &mut send,
                &AuthMsg::JoinProxyInit {
                    cluster_id: cluster_id.clone(),
                    target_node_id: ticket.issuer_node_id.clone(),
                },
            )
            .await
            .is_err()
            {
                conn.close(1u32.into(), b"join proxy init write failed");
                continue;
            }
            tracing::info!(
                bootstrap = %bp_ep,
                issuer = %ticket.issuer_node_id,
                "requesting 1-hop proxied ticket admission via bootstrap peer"
            );
            match self
                .run_join_client_handshake(
                    &mut send,
                    &mut recv,
                    &conn,
                    ticket,
                    &cluster_id,
                    &issuer_ep_str,
                    &local,
                    &self_info,
                    None,
                )
                .await
            {
                Ok(ok) => return Ok(ok),
                Err(err)
                    if err.0 == axum::http::StatusCode::CONFLICT
                        || err.0 == axum::http::StatusCode::BAD_REQUEST =>
                {
                    return Err(err);
                }
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            Error::new(
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "ticket issuer and all bootstrap peers unreachable".into(),
            )
        }))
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
        observed_remote: Option<String>,
    ) -> Result<(PeerInfo, Vec<PeerInfo>, Vec<SignedGovEvent>, OccupiedNames)> {
        let client_nonce = *generate_random_32()?;
        write_auth(
            send,
            &AuthMsg::JoinInit {
                cluster_id: cluster_id.to_owned(),
                ticket_id: ticket.ticket_id.clone(),
                node_id: local.node_id.clone(),
                node_pq_pubkey: local.node_pq_pubkey.clone(),
                iroh_endpoint_id: local.iroh_endpoint_id.clone(),
                nonce: client_nonce,
                peer: self_info.clone(),
                observed_addr: observed_remote,
            },
        )
        .await?;

        let challenge = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_auth(recv))
            .await
            .map_err(|_| {
                Error::new(
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "join handshake timed out".into(),
                )
            })??;
        let (
            server_node_id,
            server_pq_pk,
            server_nonce,
            server_sig,
            mut issuer_peer,
            observed_self,
        ) = match challenge {
            AuthMsg::JoinChallenge {
                server_node_id,
                server_node_pq_pubkey,
                nonce,
                server_sig,
                peer,
                observed_addr,
            } => (
                server_node_id,
                server_node_pq_pubkey,
                nonce,
                server_sig,
                peer,
                observed_addr,
            ),
            AuthMsg::JoinAdmission { reason, .. } => {
                conn.close(1u32.into(), b"join rejected");
                let msg = reason.unwrap_or_else(|| "ticket rejected by issuer".into());
                if msg.starts_with("proxy:") {
                    return Err(Error::new(axum::http::StatusCode::SERVICE_UNAVAILABLE, msg));
                }
                return Err(Error::conflict(msg));
            }
            _ => {
                conn.close(1u32.into(), b"unexpected join challenge");
                return Err(Error::bad("unexpected join challenge"));
            }
        };
        server_pq_pk.validate_ml_dsa()?;
        if derive_node_id(&server_pq_pk)? != server_node_id
            || server_node_id != ticket.issuer_node_id
            || issuer_peer.node_id != server_node_id
        {
            conn.close(1u32.into(), b"issuer identity mismatch");
            return Err(Error::bad("issuer PQ identity mismatch"));
        }
        issuer_peer.iroh_endpoint_id = issuer_ep_str.to_owned();
        let srv_transcript = auth_transcript(
            b"mygo-join-srv",
            CLUSTER_WIRE_VERSION,
            JOIN_ALPN,
            cluster_id,
            &server_node_id,
            issuer_ep_str,
            &local.node_id,
            &local.iroh_endpoint_id,
            &client_nonce,
            &server_nonce,
        );
        Self::verify_transcript(server_pq_pk, b"mygo-join-srv", srv_transcript, server_sig).await?;
        self.record_observed_addr(observed_self.as_deref()).await;

        let cli_transcript = auth_transcript(
            b"mygo-join-cli",
            CLUSTER_WIRE_VERSION,
            JOIN_ALPN,
            cluster_id,
            &local.node_id,
            &local.iroh_endpoint_id,
            &server_node_id,
            issuer_ep_str,
            &server_nonce,
            &client_nonce,
        );
        let client_sig = self
            .sign_node_transcript(b"mygo-join-cli", cli_transcript)
            .await?;
        let mac = ticket_mac(
            &ticket.ticket_secret,
            &ticket_mac_input(&ticket.ticket_id, &cli_transcript),
        );
        write_auth(
            send,
            &AuthMsg::JoinProve {
                client_sig,
                ticket_mac: mac,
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
                gov_events,
                occupied,
                bootstrap_peers,
                ..
            })) => Ok((
                issuer_peer,
                bootstrap_peers,
                gov_events,
                occupied.unwrap_or_default(),
            )),
            Ok(Ok(AuthMsg::JoinAdmission { reason, .. })) => {
                Err(Error::conflict(reason.unwrap_or_else(|| {
                    "ticket issuer could not admit this peer".into()
                })))
            }
            Ok(Ok(_)) => Err(Error::new(
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "unexpected admission response".into(),
            )),
            Ok(Err(e)) => Err(if e.0 == axum::http::StatusCode::BAD_REQUEST {
                Error::conflict(e.1)
            } else {
                Error::new(axum::http::StatusCode::SERVICE_UNAVAILABLE, e.1)
            }),
            Err(_) => Err(Error::new(
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "cluster admission timed out".into(),
            )),
        }
    }
}

impl ClusterNet {
    pub(super) async fn admit_joining_peer(self: Arc<Self>, conn: Connection) {
        let (_, _, root_pubkey, gen_cancel) = self.auth_context();
        if root_pubkey.is_none() {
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
            Ok(Ok(AuthMsg::JoinProxyInit {
                cluster_id: peer_cid,
                target_node_id,
            })) => {
                self.proxy_join_to_target(&conn, &mut send, &mut recv, peer_cid, target_node_id)
                    .await;
                conn.close(0u32.into(), b"join proxy complete");
            }
            Ok(Ok(init @ AuthMsg::JoinInit { .. })) => {
                let observed_remote = conn_global_remote_addr(&conn).map(|a| a.to_string());
                let live_direct = conn_direct_remote_addr(&conn);
                let ok = self
                    .admit_joining_peer_from_init(
                        &mut send,
                        &mut recv,
                        remote_ep,
                        observed_remote,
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
                        gov_events: Vec::new(),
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

    async fn proxy_join_to_target(
        &self,
        joiner_conn: &Connection,
        send: &mut SendStream,
        recv: &mut RecvStream,
        peer_cid: String,
        target_node_id: String,
    ) {
        async fn reject_proxy(s: &mut SendStream, reason: &str) {
            let _ = write_auth(
                s,
                &AuthMsg::JoinAdmission {
                    ok: false,
                    reason: Some(format!("proxy: {reason}")),
                    gov_events: Vec::new(),
                    occupied: None,
                    bootstrap_peers: Vec::new(),
                },
            )
            .await;
            let _ = s.finish();
            let _ = tokio::time::timeout(Duration::from_secs(1), s.stopped()).await;
        }

        let (mgen, cluster_id, root_pubkey, gen_cancel) = self.auth_context();
        if root_pubkey.is_none()
            || peer_cid != cluster_id
            || target_node_id == self.local.node_id
            || !is_valid_node_id(&target_node_id)
        {
            reject_proxy(send, "invalid join proxy target").await;
            return;
        }
        let ceiling = self.local.ceiling.clone();
        let allow_relay = self
            .db
            .call(move |s| Ok(gov::self_effective_acl(&s.conn, &ceiling)?.allow_relay))
            .await
            .unwrap_or(false);
        if !allow_relay {
            reject_proxy(send, "relay disabled on bootstrap node").await;
            return;
        }
        let Ok(_permit) = self.join_proxy_sem.clone().try_acquire_owned() else {
            reject_proxy(send, "join proxy busy").await;
            return;
        };
        let Some(target_conn) = self.get_connection(&target_node_id, mgen) else {
            reject_proxy(send, "ticket issuer not connected to bootstrap node").await;
            return;
        };
        let Ok((mut up_send, mut up_recv)) = target_conn.open_bi().await else {
            reject_proxy(send, "failed opening stream to ticket issuer").await;
            return;
        };
        if !matches!(
            tokio::time::timeout(
                Duration::from_secs(3),
                control::write_join_proxy(&mut up_send, joiner_conn.remote_id())
            )
            .await,
            Ok(Ok(()))
        ) {
            reject_proxy(send, "failed writing join proxy header").await;
            return;
        }

        // Lockstep 4-frame bounded forwarding (JoinInit -> JoinChallenge -> JoinProve -> JoinAdmission).
        let _ = tokio::select! {
            _ = gen_cancel.cancelled() => Err(Error::conflict("membership changed")),
            r = tokio::time::timeout(HANDSHAKE_TIMEOUT * 2, async {
                let f1 = read_raw_auth_frame(recv, HANDSHAKE_MAX_BYTES).await?;
                up_send.write_all(&f1).await.map_err(|e| Error::internal(e.to_string()))?;
                let f2 = read_raw_auth_frame(&mut up_recv, HANDSHAKE_MAX_BYTES).await?;
                send.write_all(&f2).await.map_err(|e| Error::internal(e.to_string()))?;
                if let Ok(f3) = read_raw_auth_frame(recv, HANDSHAKE_MAX_BYTES).await {
                    up_send.write_all(&f3).await.map_err(|e| Error::internal(e.to_string()))?;
                    let _ = up_send.finish();
                    let f4 = read_raw_auth_frame(&mut up_recv, ADMISSION_MAX_BYTES).await?;
                    send.write_all(&f4).await.map_err(|e| Error::internal(e.to_string()))?;
                }
                let _ = send.finish();
                let _ = tokio::time::timeout(Duration::from_secs(1), send.stopped()).await;
                Ok::<(), Error>(())
            }) => match r {
                Ok(inner) => inner,
                Err(_) => Err(Error::internal("join proxy timed out")),
            }
        };
    }

    pub(crate) async fn admit_proxied_join(
        &self,
        send: &mut SendStream,
        recv: &mut RecvStream,
        joiner_iroh_id: String,
    ) {
        if joiner_iroh_id.parse::<EndpointId>().is_err() {
            let _ = write_auth(
                send,
                &AuthMsg::JoinAdmission {
                    ok: false,
                    reason: Some("invalid proxied joiner identity".into()),
                    gov_events: Vec::new(),
                    occupied: None,
                    bootstrap_peers: Vec::new(),
                },
            )
            .await;
            let _ = send.finish();
            return;
        }
        match tokio::time::timeout(HANDSHAKE_TIMEOUT, read_auth(recv)).await {
            Ok(Ok(init @ AuthMsg::JoinInit { .. })) => {
                let _ = self
                    .admit_joining_peer_from_init(send, recv, joiner_iroh_id, None, None, init)
                    .await;
            }
            _ => {
                let _ = write_auth(
                    send,
                    &AuthMsg::JoinAdmission {
                        ok: false,
                        reason: Some("invalid proxied join request".into()),
                        gov_events: Vec::new(),
                        occupied: None,
                        bootstrap_peers: Vec::new(),
                    },
                )
                .await;
                let _ = send.finish();
            }
        }
    }

    async fn admit_joining_peer_from_init(
        &self,
        send: &mut SendStream,
        recv: &mut RecvStream,
        remote_ep: String,
        observed_remote: Option<String>,
        live_direct: Option<SocketAddr>,
        init_msg: AuthMsg,
    ) -> bool {
        let (mgen, cluster_id, root_pubkey, _) = self.auth_context();
        let Some(root_pk) = root_pubkey else {
            return false;
        };

        async fn reject(s: &mut SendStream, reason: &str) -> bool {
            let _ = write_auth(
                s,
                &AuthMsg::JoinAdmission {
                    ok: false,
                    reason: Some(reason.to_owned()),
                    gov_events: Vec::new(),
                    occupied: None,
                    bootstrap_peers: Vec::new(),
                },
            )
            .await;
            let _ = s.finish();
            let _ = tokio::time::timeout(Duration::from_secs(1), s.stopped()).await;
            false
        }

        let (
            peer_cid,
            ticket_id,
            client_node_id,
            client_pq_pk,
            claimed_ep,
            client_nonce,
            mut remote_peer,
            observed_self,
        ) = match init_msg {
            AuthMsg::JoinInit {
                cluster_id: cid,
                ticket_id,
                node_id,
                node_pq_pubkey,
                iroh_endpoint_id,
                nonce,
                peer,
                observed_addr,
            } => (
                cid,
                ticket_id,
                node_id,
                node_pq_pubkey,
                iroh_endpoint_id,
                nonce,
                peer,
                observed_addr,
            ),
            _ => return reject(send, "invalid join request").await,
        };
        remote_peer.iroh_endpoint_id = remote_ep.clone();
        if peer_cid != cluster_id
            || claimed_ep != remote_ep
            || remote_peer.node_id != client_node_id
            || client_node_id == self.local.node_id
            || client_pq_pk.validate_ml_dsa().is_err()
            || derive_node_id(&client_pq_pk).ok().as_deref() != Some(client_node_id.as_str())
        {
            return reject(send, "invalid joining peer identity").await;
        }

        let now_ms = crate::utc::now_ms();
        let ticket_preview = {
            let mut map = self.active_tickets.lock().unwrap();
            map.retain(|_, t| t.ticket_expires_at > now_ms);
            map.get(&ticket_id).and_then(|t| {
                (t.cluster_id == cluster_id && t.membership_gen == mgen)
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

        let local = match self.db.call(|s| load_local_node(&s.conn)).await {
            Ok(l) => l,
            Err(_) => return reject(send, "internal error loading local node").await,
        };
        let Ok(server_nonce) = generate_random_32().map(|v| *v) else {
            return reject(send, "entropy unavailable").await;
        };
        let srv_transcript = auth_transcript(
            b"mygo-join-srv",
            CLUSTER_WIRE_VERSION,
            JOIN_ALPN,
            &cluster_id,
            &local.node_id,
            &local.iroh_endpoint_id,
            &client_node_id,
            &remote_ep,
            &client_nonce,
            &server_nonce,
        );
        let Ok(server_sig) = self
            .sign_node_transcript(b"mygo-join-srv", srv_transcript)
            .await
        else {
            return reject(send, "signing failed").await;
        };
        let self_info = self_peer_info(&local, &self.endpoint_addr());
        if write_auth(
            send,
            &AuthMsg::JoinChallenge {
                server_node_id: local.node_id.clone(),
                server_node_pq_pubkey: local.node_pq_pubkey.clone(),
                nonce: server_nonce,
                server_sig,
                peer: self_info,
                observed_addr: observed_remote,
            },
        )
        .await
        .is_err()
        {
            return false;
        }

        let (client_sig, supplied_mac) =
            match tokio::time::timeout(HANDSHAKE_TIMEOUT, read_auth(recv)).await {
                Ok(Ok(AuthMsg::JoinProve {
                    client_sig,
                    ticket_mac,
                })) => (client_sig, ticket_mac),
                _ => return reject(send, "missing join proof").await,
            };
        let cli_transcript = auth_transcript(
            b"mygo-join-cli",
            CLUSTER_WIRE_VERSION,
            JOIN_ALPN,
            &cluster_id,
            &client_node_id,
            &remote_ep,
            &local.node_id,
            &local.iroh_endpoint_id,
            &server_nonce,
            &client_nonce,
        );
        let mac_input = ticket_mac_input(&ticket_id, &cli_transcript);
        if !verify_ticket_mac(&expected_ticket_secret, &mac_input, &supplied_mac) {
            return reject(send, "invalid enrollment ticket secret").await;
        }
        if Self::verify_transcript(
            client_pq_pk.clone(),
            b"mygo-join-cli",
            cli_transcript,
            client_sig,
        )
        .await
        .is_err()
        {
            return reject(send, "invalid joining peer PQ signature").await;
        }

        let consumed = {
            let now = crate::utc::now_ms();
            let mut map = self.active_tickets.lock().unwrap();
            map.remove(&ticket_id)
                .filter(|t| t.ticket_expires_at > now && t.membership_gen == mgen)
        };
        let Some(ticket) = consumed else {
            return reject(send, "enrollment ticket expired or already consumed").await;
        };

        self.record_observed_addr(observed_self.as_deref()).await;
        let cid_for_db = cluster_id.clone();
        let acl = ticket.acl.clone();
        let target = client_node_id.clone();
        let cid = cluster_id.clone();
        let admission = async {
            let hlc_ts = self
                .db
                .call(move |s| {
                    s.transaction(|tx| {
                        crate::cluster::identity::assert_membership_gen(tx, mgen)?;
                        tx.tick_hlc()
                    })
                })
                .await?;
            let admit_ev = crate::cluster::crypto::run_crypto(move || {
                let enroll_kp = MlDsaKeyPair::from_seed(&ticket.enroll_seed)?;
                sign_gov_event_ticket(
                    &enroll_kp,
                    ticket.auth_body_bytes,
                    ticket.admin_sig,
                    cid,
                    hlc_ts,
                    GovAction::AdmitNode {
                        node_id: target,
                        node_pq_pubkey: client_pq_pk,
                        iroh_endpoint_id: remote_ep,
                        preset: ticket.preset,
                        acl: ticket.acl.clone(),
                        expires_at: ticket.node_expires_at,
                        ticket_id: Some(ticket.ticket_id),
                    },
                )
            })
            .await?;
            let event_id = admit_ev.event_id.clone();
            let verified =
                gov::verify_events(&self.db, &cluster_id, &root_pk, vec![admit_ev]).await?;
            let bootstrap_peers = self
                .collect_bootstrap_peer_infos(MAX_GRANT_BOOTSTRAP_PEERS)
                .await;
            let ceiling = self.local.ceiling.clone();
            self.db
                .call(move |s| {
                    s.transaction(|tx| {
                        let cur = load_local_node(tx.conn)?;
                        if cur.membership_gen != mgen || cur.cluster_id != cid_for_db {
                            return Err(Error::conflict("membership changed during admission"));
                        }
                        gov::insert_verified(tx, verified)?;
                        let member = gov::load_gov_node(tx, &client_node_id)?
                            .filter(|n| {
                                n.is_active()
                                    && n.last_event_id == event_id
                                    && n.iroh_endpoint_id == remote_peer.iroh_endpoint_id
                            })
                            .ok_or_else(|| Error::forbidden("ticket did not admit this peer"))?;
                        let recipient = member.acl.data.intersect(&acl.data);
                        let issuer = gov::self_effective_acl(tx, &ceiling)?.data;
                        let occupied = collect_occupied_names(
                            tx.conn,
                            &remote_peer.node_id,
                            recipient.catalog_read && issuer.catalog_read && issuer.catalog_write,
                            recipient.secrets_read && issuer.secrets_read && issuer.secrets_write,
                        )?;
                        let now = crate::utc::now_ms();
                        upsert_peer_if_gen_with_live(
                            tx,
                            &cur.node_id,
                            &remote_peer,
                            now,
                            true,
                            live_direct,
                            mgen,
                        )?;
                        let gov_events = gov::admission_proof(
                            tx,
                            &cid_for_db,
                            &[&cur.node_id, &client_node_id],
                        )?;
                        let reply = AuthMsg::JoinAdmission {
                            ok: true,
                            reason: None,
                            gov_events,
                            occupied: Some(occupied),
                            bootstrap_peers,
                        };
                        let frame = encode_auth(&reply)?;
                        if frame.len() - 4 > ADMISSION_MAX_BYTES {
                            return Err(Error::conflict("admission reply exceeds frame budget"));
                        }
                        Ok(frame)
                    })
                })
                .await
        }
        .await;
        match admission {
            Ok(frame) => {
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
                    if err.0 == axum::http::StatusCode::CONFLICT {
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

fn ticket_mac_input(ticket_id: &str, transcript: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + ticket_id.len());
    out.extend_from_slice(ticket_id.as_bytes());
    out.push(0);
    out.extend_from_slice(transcript);
    out
}
