use super::{CAP_ALPN, CLUSTER_ALPN, ClusterNet, EXEC_ALPN, JOIN_ALPN, RPC_BYTE_UNIT};
use crate::{
    Error, Result,
    cluster::{
        DEFAULT_P2P_PORT, DEFAULT_P2P_PORT_ATTEMPTS,
        identity::load_local_node,
        punch::Nat4DirectTransport,
        relay::{ClusterPathSelector, PeerRelayTransport},
    },
};
use axum::body::Bytes;
use iroh::{
    Endpoint, RelayMode,
    endpoint::{BindOpts, IdleTimeout, QuicTransportConfig, RecvStream, SendStream, presets},
};
use serde::Serialize;
use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(in crate::cluster) async fn write_framed_chunks(
    send: &mut SendStream,
    header: Bytes,
    body: Bytes,
    label: &str,
) -> std::result::Result<(), String> {
    let h_len = u32::try_from(header.len()).map_err(|_| format!("{label} header too large"))?;
    let b_len = u32::try_from(body.len()).map_err(|_| format!("{label} body too large"))?;
    let mut chunks = [
        Bytes::copy_from_slice(&h_len.to_be_bytes()),
        header,
        if b_len == 0 {
            Bytes::from_static(&[0; 4])
        } else {
            Bytes::copy_from_slice(&b_len.to_be_bytes())
        },
        body,
    ];
    send.write_all_chunks(&mut chunks)
        .await
        .map_err(|e| format!("{label} stream write failed: {e}"))
}

pub async fn write_frame_timed(
    send: &mut SendStream,
    header: Bytes,
    body: Option<Bytes>,
    deadline: Duration,
) -> Result<()> {
    tokio::time::timeout(
        deadline,
        write_framed_chunks(send, header, body.unwrap_or_default(), "cluster"),
    )
    .await
    .map_err(|_| Error::internal("cluster stream write timed out"))?
    .map_err(Error::internal)?;
    send.finish()
        .map_err(|e| Error::internal(format!("cluster stream finish failed: {e}")))?;
    Ok(())
}

pub enum FrameReadErr {
    Protocol(String),
    Transport(String),
}

pub struct PermittedBytes {
    bytes: Vec<u8>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl PermittedBytes {
    pub fn into_parts(self) -> (Vec<u8>, Option<OwnedSemaphorePermit>) {
        (self.bytes, self._permit)
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.bytes
    }
}

impl std::ops::Deref for PermittedBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

pub struct FramePermits {
    _hdr: OwnedSemaphorePermit,
    _body: Option<OwnedSemaphorePermit>,
}

pub async fn write_json_frame(
    send: &mut SendStream,
    header: &impl Serialize,
    body: Option<Bytes>,
    label: &str,
) -> std::result::Result<(), String> {
    let hdr_bytes =
        serde_json::to_vec(header).map_err(|e| format!("{label} encode failed: {e}"))?;
    let body_bytes = body.unwrap_or_default();
    write_framed_chunks(send, Bytes::from(hdr_bytes), body_bytes, label).await
}

async fn read_frame_section(
    recv: &mut RecvStream,
    max_len: usize,
    byte_budget: &Arc<Semaphore>,
    byte_unit: usize,
    min_one_permit: bool,
    label: &str,
    part: &str,
) -> std::result::Result<(Vec<u8>, Option<OwnedSemaphorePermit>), FrameReadErr> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .map_err(|e| FrameReadErr::Transport(format!("{label} read {part} length failed: {e}")))?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > max_len {
        return Err(FrameReadErr::Protocol(format!(
            "{label} frame {part} exceeds limit"
        )));
    }
    if len == 0 && !min_one_permit {
        return Ok((Vec::new(), None));
    }
    let count = len.div_ceil(byte_unit);
    let permits = u32::try_from(if min_one_permit { count.max(1) } else { count })
        .map_err(|_| FrameReadErr::Protocol(format!("{label} {part} permit overflow")))?;
    let permit = byte_budget
        .clone()
        .acquire_many_owned(permits)
        .await
        .map_err(|_| FrameReadErr::Transport(format!("{label} byte budget closed")))?;
    let mut buf = vec![0u8; len];
    if len > 0 {
        recv.read_exact(&mut buf)
            .await
            .map_err(|e| FrameReadErr::Transport(format!("{label} read {part} failed: {e}")))?;
    }
    Ok((buf, Some(permit)))
}

pub async fn read_json_frame<T: serde::de::DeserializeOwned>(
    recv: &mut RecvStream,
    max_header: usize,
    max_body: usize,
    byte_budget: &Arc<Semaphore>,
    byte_unit: usize,
    label: &str,
) -> std::result::Result<(T, PermittedBytes), FrameReadErr> {
    let (header, hdr_permit) = read_frame_section(
        recv,
        max_header,
        byte_budget,
        byte_unit,
        true,
        label,
        "header",
    )
    .await?;
    let parsed: T = serde_json::from_slice(&header)
        .map_err(|e| FrameReadErr::Protocol(format!("invalid {label} frame header: {e}")))?;
    drop(header);
    drop(hdr_permit);

    let (body, body_permit) =
        read_frame_section(recv, max_body, byte_budget, byte_unit, false, label, "body").await?;
    Ok((
        parsed,
        PermittedBytes {
            bytes: body,
            _permit: body_permit,
        },
    ))
}

pub async fn read_frame_bounded(
    recv: &mut RecvStream,
    max_header: usize,
    max_body: usize,
    byte_budget: &Arc<Semaphore>,
    deadline: Duration,
) -> Result<(Vec<u8>, Vec<u8>, FramePermits)> {
    tokio::time::timeout(deadline, async {
        let (header, hdr_permit) = read_frame_section(
            recv,
            max_header,
            byte_budget,
            RPC_BYTE_UNIT,
            true,
            "cluster",
            "header",
        )
        .await
        .map_err(|e| match e {
            FrameReadErr::Protocol(m) => Error::bad(m),
            FrameReadErr::Transport(m) => Error::internal(m),
        })?;
        let (body, body_permit) = read_frame_section(
            recv,
            max_body,
            byte_budget,
            RPC_BYTE_UNIT,
            false,
            "cluster",
            "body",
        )
        .await
        .map_err(|e| match e {
            FrameReadErr::Protocol(m) => Error::bad(m),
            FrameReadErr::Transport(m) => Error::internal(m),
        })?;
        Ok((
            header,
            body,
            FramePermits {
                _hdr: hdr_permit.expect("header allocates >= 1 permit"),
                _body: body_permit,
            },
        ))
    })
    .await
    .map_err(|_| Error::internal("cluster frame read timed out"))?
}

impl ClusterNet {
    fn make_endpoint_builder(
        &self,
        transport: QuicTransportConfig,
        extra_external: &[SocketAddr],
    ) -> iroh::endpoint::Builder {
        let mut builder = if self.config.local_only {
            Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled)
        } else {
            Endpoint::builder(presets::N0)
        }
        .secret_key(self.secret_key.clone())
        .transport_config(transport)
        .add_custom_transport(PeerRelayTransport::new(self.relay_hub.clone()))
        .add_custom_transport(Nat4DirectTransport::new(self.punch_hub.clone()))
        .path_selector(Arc::new(ClusterPathSelector))
        .alpns(vec![
            CLUSTER_ALPN.to_vec(),
            CAP_ALPN.to_vec(),
            EXEC_ALPN.to_vec(),
            JOIN_ALPN.to_vec(),
        ]);
        for &sa in &self.config.public_addrs {
            builder = builder.external_addr(sa);
        }
        for &sa in extra_external {
            if !self.config.public_addrs.contains(&sa) {
                builder = builder.external_addr(sa);
            }
        }
        builder
    }

    async fn bind_endpoint(&self) -> Result<(Endpoint, Vec<SocketAddr>)> {
        let transport = QuicTransportConfig::builder()
            .keep_alive_interval(Duration::from_secs(2))
            .max_idle_timeout(Some(
                IdleTimeout::try_from(Duration::from_secs(6))
                    .map_err(|e| Error::internal(format!("invalid QUIC idle timeout: {e}")))?,
            ))
            .build();
        let saved_public = self
            .db
            .call(|s| load_local_node(&s.conn))
            .await
            .map(|l| l.last_public_addrs)
            .unwrap_or_default();

        if let Some(addr) = self.config.bind_addr {
            let matching: Vec<SocketAddr> = saved_public
                .iter()
                .copied()
                .filter(|sa| {
                    addr.port() != 0 && sa.port() == addr.port() && sa.is_ipv4() == addr.is_ipv4()
                })
                .collect();
            let ep = self
                .make_endpoint_builder(transport, &matching)
                .clear_ip_transports()
                .bind_addr(addr)
                .map_err(|e| Error::internal(format!("invalid cluster bind addr {addr}: {e}")))?
                .bind()
                .await
                .map_err(|e| Error::internal(format!("failed to bind iroh endpoint: {e}")))?;
            return Ok((ep, matching));
        }

        for offset in 0..DEFAULT_P2P_PORT_ATTEMPTS {
            let Some(port) = DEFAULT_P2P_PORT.checked_add(offset) else {
                break;
            };
            let matching: Vec<SocketAddr> = saved_public
                .iter()
                .copied()
                .filter(|sa| sa.port() == port)
                .collect();
            let v4 = SocketAddr::from((Ipv4Addr::UNSPECIFIED, port));
            let v6 = SocketAddr::from((Ipv6Addr::UNSPECIFIED, port));
            let builder = self
                .make_endpoint_builder(transport.clone(), &matching)
                .clear_ip_transports()
                .bind_addr(v4)
                .map_err(|e| Error::internal(format!("invalid cluster bind addr {v4}: {e}")))?
                .bind_addr_with_opts(v6, BindOpts::default().set_is_required(false))
                .map_err(|e| Error::internal(format!("invalid cluster bind addr {v6}: {e}")))?;
            match builder.bind().await {
                Ok(ep) => return Ok((ep, matching)),
                Err(err) => {
                    tracing::debug!(port, error = %err, "default P2P UDP port busy, trying next");
                }
            }
        }

        // Fall back to OS-assigned ephemeral dual-stack ports if all candidate ports are busy.
        let ep = self
            .make_endpoint_builder(transport, &[])
            .bind()
            .await
            .map_err(|e| Error::internal(format!("failed to bind iroh endpoint: {e}")))?;
        Ok((ep, Vec::new()))
    }

    pub(in crate::cluster) async fn ensure_endpoint(self: &Arc<Self>) -> Result<&Endpoint> {
        let mut starting_loops = None;
        let init = self.endpoint.get_or_try_init(|| async {
            let (endpoint, restored) = self.bind_endpoint().await?;
            if !restored.is_empty() {
                self.external_addrs.lock().unwrap().persisted = restored;
            }
            starting_loops = Some(self.tasks.token());
            Ok::<_, Error>(Some(endpoint))
        });
        let stopped = || Error::internal("cluster is shutting down");
        let endpoint = tokio::select! {
            biased;
            _ = self.stopping.cancelled() => return Err(stopped()),
            result = init => result?,
        }
        .as_ref()
        .ok_or_else(stopped)?;
        // Only the initializer starts the loops, after publication. Hold its tracker
        // token until all loops are registered so shutdown can await them.
        if starting_loops.is_some() {
            self.tasks.spawn(self.clone().accept_loop(endpoint.clone()));
            self.tasks.spawn(self.clone().dial_loop(endpoint.clone()));
            self.tasks
                .spawn(self.clone().addr_watch_loop(endpoint.clone()));
            self.tasks
                .spawn(self.clone().net_report_watch_loop(endpoint.clone()));
            if !self.config.local_only {
                self.tasks
                    .spawn(self.clone().portmap_loop(endpoint.clone()));
                self.tasks
                    .spawn(self.clone().stun_fallback_loop(endpoint.clone()));
                self.tasks
                    .spawn(self.clone().nat1_self_probe_loop(endpoint.clone()));
                self.tasks
                    .spawn(self.clone().punch_upgrade_loop(endpoint.clone()));
            }
        }
        Ok(endpoint)
    }
}
