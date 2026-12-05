use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::body::Bytes;
use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, SecretKey, TransportAddr,
    endpoint::{
        BindOpts, Connection, IdleTimeout, LocalTransportAddr, QuicTransportConfig, RecvStream,
        SendStream, presets,
    },
    unstable_net_report::NetReport,
};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::sync::{Notify, OnceCell, OwnedSemaphorePermit, Semaphore};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    Error, Result,
    cluster::{
        ClusterSignal, DEFAULT_P2P_PORT, DEFAULT_P2P_PORT_ATTEMPTS, WeakMap,
        cap::CapServer,
        dns::DomainResolver,
        exec::{ExecPlane, ExecServer, PeerNetSummary, PresenceState},
        identity::{
            LocalNode, OccupiedNames, PeerInfo, collect_occupied_names, decode_endpoint_addr,
            encode_endpoint_addrs, extract_known_ports, is_global_ip, list_peers, load_local_node,
            sanitize_addrs, save_local_public_addrs, self_peer_info, upsert_peer_if_gen_with_live,
        },
        relay::{ClusterPathSelector, PeerRelayHub, PeerRelayTransport, format_peer_relay_addr},
        stun::probe_public_ips,
        sync::SyncEngine,
    },
    store::Db,
};

pub const CLUSTER_ALPN: &[u8] = b"mygo/cluster/1";
pub const CAP_ALPN: &[u8] = b"mygo/cap/1";
pub const EXEC_ALPN: &[u8] = b"mygo/exec/1";
const JOIN_ALPN: &[u8] = b"mygo/join/1";
pub const CLUSTER_WIRE_VERSION: u16 = 4;
const INCOMPATIBLE_WIRE: &str = "incompatible wire version; upgrade all nodes";
const MAX_CAP_CONNS_PER_PEER: usize = 4;
const MAX_EXEC_CONNS_PER_PEER: usize = 2;
const HANDSHAKE_MAX_BYTES: usize = 64 * 1024;
const ADMISSION_MAX_BYTES: usize = 1024 * 1024;
pub const RPC_REQ_HEADER_MAX: usize = 2 * 1024 * 1024;
pub const RPC_RESP_HEADER_MAX: usize = 12 * 1024 * 1024;
pub const RPC_BODY_MAX: usize = 2 * 1024 * 1024;
pub const RPC_BYTE_UNIT: usize = 64 * 1024;
pub const MAX_RPC_BYTE_PERMITS: usize = 512; // 32 MiB global RPC frame budget
pub const MAX_GLOBAL_INFLIGHT_RPC: usize = 64;
pub const MAX_PEER_INFLIGHT_RPC: usize = 16;

const DIAL_TIMEOUT: Duration = Duration::from_secs(10);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const RECONNECT_INTERVAL: Duration = Duration::from_secs(15);
pub const RPC_READ_DEADLINE: Duration = Duration::from_secs(15);
pub const RPC_WRITE_DEADLINE: Duration = Duration::from_secs(20);

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum AuthMsg {
    Init {
        #[serde(default)] // A missing version decodes as zero and fails the handshake guard.
        wire_version: u16,
        nonce: [u8; 32],
        peer: PeerInfo,
        #[serde(default)]
        observed_addr: Option<String>,
    },
    Challenge {
        #[serde(default)] // A missing version decodes as zero and fails the handshake guard.
        wire_version: u16,
        nonce: [u8; 32],
        mac: [u8; 32],
        peer: PeerInfo,
        #[serde(default)]
        observed_addr: Option<String>,
    },
    Finish {
        mac: [u8; 32],
    },
    Ok,
    Admission {
        #[serde(default)] // A missing version decodes as zero and fails the handshake guard.
        wire_version: u16,
        ok: bool,
        #[serde(default)]
        reason: Option<String>,
        #[serde(default)]
        occupied: Option<OccupiedNames>,
    },
}

#[derive(Clone, Debug, Serialize)]
pub struct RelayLatencyView {
    pub url: String,
    pub rtt_ms: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct SelfNetReport {
    pub udp_v4: bool,
    pub udp_v6: bool,
    pub nat_v4: &'static str,
    pub nat_v6: &'static str,
    pub mapping_varies_by_dest_ipv4: Option<bool>,
    pub mapping_varies_by_dest_ipv6: Option<bool>,
    pub global_v4: Option<String>,
    pub global_v6: Option<String>,
    pub preferred_relay: Option<String>,
    pub relay_latencies: Vec<RelayLatencyView>,
    pub captive_portal: Option<bool>,
}

#[derive(Clone, Debug, Serialize)]
pub struct IrohMetricsSnapshot {
    pub holepunch_attempts: u64,
    pub num_conns_opened: u64,
    pub num_conns_closed: u64,
    pub num_conns_direct: u64,
    pub send_ipv4: u64,
    pub send_ipv6: u64,
    pub send_relay: u64,
    pub recv_data_ipv4: u64,
    pub recv_data_ipv6: u64,
    pub recv_data_relay: u64,
    pub recv_datagrams: u64,
    pub recv_gro_datagrams: u64,
    pub relay_home_change: u64,
    pub relay_conns_success: u64,
    pub relay_conns_failed: u64,
    pub relay_conns_ratelimited: u64,
    pub actor_link_change: u64,
    pub actor_tick_portmap_changed: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct PeerPathView {
    pub kind: &'static str,
    pub addr: String,
    pub local_addr: Option<String>,
    pub selected: bool,
    pub rtt_ms: f64,
    pub cwnd_bytes: u64,
    pub mtu: u16,
    pub bandwidth_bps: Option<u64>,
    pub sent_packets: u64,
    pub lost_packets: u64,
    pub tx_bytes: u64,
    pub rx_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct PeerConnectionInfo {
    pub path_type: &'static str,
    pub selected_addr: Option<String>,
    pub selected_local_addr: Option<String>,
    pub rtt_ms: Option<f64>,
    pub bandwidth_bps: Option<u64>,
    pub cwnd_bytes: Option<u64>,
    pub mtu: Option<u16>,
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub sent_packets: u64,
    pub lost_packets: u64,
    pub loss_rate: f64,
    pub congestion_events: u64,
    pub spurious_congestion_events: u64,
    pub connected_since: i64,
    pub paths: Vec<PeerPathView>,
}

fn nat_label(varies: Option<bool>) -> &'static str {
    match varies {
        Some(true) => "symmetric",
        Some(false) => "cone",
        None => "unknown",
    }
}

fn round2(ms: f64) -> f64 {
    (ms * 100.0).round() / 100.0
}

fn format_transport_addr(addr: &TransportAddr) -> (&'static str, String) {
    match addr {
        TransportAddr::Ip(sa) => ("direct", sa.to_string()),
        TransportAddr::Relay(url) => ("relay", url.to_string()),
        TransportAddr::Custom(c) => {
            if let Some(via) = format_peer_relay_addr(c) {
                ("peer_relay", via)
            } else {
                ("custom", format!("{c:?}"))
            }
        }
        _ => ("other", format!("{addr:?}")),
    }
}

fn conn_direct_remote_addr(conn: &Connection) -> Option<SocketAddr> {
    let mut fallback = None;
    for p in conn.paths().iter() {
        if let TransportAddr::Ip(sa) = p.remote_addr() {
            if p.is_selected() {
                return Some(*sa);
            }
            if fallback.is_none() {
                fallback = Some(*sa);
            }
        }
    }
    fallback
}

fn conn_global_remote_addr(conn: &Connection) -> Option<SocketAddr> {
    let mut fallback = None;
    for p in conn.paths().iter() {
        if let TransportAddr::Ip(sa) = p.remote_addr()
            && is_global_ip(sa.ip())
        {
            if p.is_selected() {
                return Some(*sa);
            }
            if fallback.is_none() {
                fallback = Some(*sa);
            }
        }
    }
    fallback
}

fn conn_direct_rtt_ms(conn: &Connection) -> Option<f64> {
    let mut best: Option<f64> = None;
    for p in conn.paths().iter() {
        if p.is_ip() {
            let ms = round2(p.stats().rtt.as_secs_f64() * 1000.0);
            if p.is_selected() {
                return Some(ms);
            }
            best = Some(best.map_or(ms, |cur| cur.min(ms)));
        }
    }
    best
}

fn endpoint_udp_ports(endpoint: &Endpoint) -> (Option<u16>, Option<u16>) {
    let mut v4 = None;
    let mut v6 = None;
    for sa in endpoint.bound_sockets() {
        if sa.is_ipv4() && v4.is_none() {
            v4 = Some(sa.port());
        } else if sa.is_ipv6() && v6.is_none() {
            v6 = Some(sa.port());
        }
    }
    (v4, v6)
}

fn format_local_addr(addr: &LocalTransportAddr) -> Option<String> {
    match addr {
        LocalTransportAddr::Ip(ip) => ip.map(|i| i.to_string()),
        LocalTransportAddr::Relay(url) => Some(url.to_string()),
        LocalTransportAddr::Custom(c) => c.as_ref().map(|v| format!("{v:?}")),
        _ => None,
    }
}

fn summarize_net_report(r: &NetReport) -> PeerNetSummary {
    PeerNetSummary {
        udp_v4: r.udp_v4,
        udp_v6: r.udp_v6,
        nat_v4: nat_label(r.mapping_varies_by_dest_ipv4).to_owned(),
        nat_v6: nat_label(r.mapping_varies_by_dest_ipv6).to_owned(),
        preferred_relay: r.preferred_relay.as_ref().map(ToString::to_string),
        captive_portal: r.captive_portal,
    }
}

fn format_self_net_report(r: &NetReport) -> SelfNetReport {
    let mut best: BTreeMap<String, Duration> = BTreeMap::new();
    for (_, url, lat) in r.relay_latency.iter() {
        let key = url.to_string();
        best.entry(key)
            .and_modify(|cur| {
                if lat < *cur {
                    *cur = lat;
                }
            })
            .or_insert(lat);
    }
    let mut relay_latencies: Vec<RelayLatencyView> = best
        .into_iter()
        .map(|(url, d)| RelayLatencyView {
            url,
            rtt_ms: round2(d.as_secs_f64() * 1000.0),
        })
        .collect();
    relay_latencies.sort_by(|a, b| a.rtt_ms.total_cmp(&b.rtt_ms));
    SelfNetReport {
        udp_v4: r.udp_v4,
        udp_v6: r.udp_v6,
        nat_v4: nat_label(r.mapping_varies_by_dest_ipv4),
        nat_v6: nat_label(r.mapping_varies_by_dest_ipv6),
        mapping_varies_by_dest_ipv4: r.mapping_varies_by_dest_ipv4,
        mapping_varies_by_dest_ipv6: r.mapping_varies_by_dest_ipv6,
        global_v4: r.global_v4.map(|a| a.to_string()),
        global_v6: r.global_v6.map(|a| a.to_string()),
        preferred_relay: r.preferred_relay.as_ref().map(ToString::to_string),
        relay_latencies,
        captive_portal: r.captive_portal,
    }
}

#[derive(Clone)]
struct PeerEntry {
    conn_id: u64,
    membership_gen: i64,
    conn: Connection,
    is_outbound: bool,
    connected_since: i64,
}

#[derive(Clone)]
struct AuxPeerEntry {
    conn_id: u64,
    membership_gen: i64,
    conn: Connection,
    peer_cancel: CancellationToken,
}

type AuxConnMap = Mutex<HashMap<String, Vec<AuxPeerEntry>>>;
type AuxLockMap = WeakMap<String, tokio::sync::Mutex<()>>;

struct NetAuthState {
    secret: [u8; 32],
    membership_gen: i64,
    gen_cancel: CancellationToken,
}

#[derive(Default)]
struct PeerConnectState {
    peers: HashSet<String>,
}

#[derive(Clone, Copy)]
enum AuxKind {
    Cap,
    Exec,
}

impl AuxKind {
    fn alpn(self) -> &'static [u8] {
        match self {
            Self::Cap => CAP_ALPN,
            Self::Exec => EXEC_ALPN,
        }
    }

    fn auth_labels(self) -> (&'static [u8], &'static [u8]) {
        match self {
            Self::Cap => (b"mygo-cap-srv", b"mygo-cap-cli"),
            Self::Exec => (b"mygo-exec-srv", b"mygo-exec-cli"),
        }
    }

    fn max_conns(self) -> usize {
        match self {
            Self::Cap => MAX_CAP_CONNS_PER_PEER,
            Self::Exec => MAX_EXEC_CONNS_PER_PEER,
        }
    }

    fn tag(self) -> &'static str {
        match self {
            Self::Cap => "cap",
            Self::Exec => "exec",
        }
    }
}

#[derive(Default)]
struct ExternalAddrState {
    persisted: Vec<SocketAddr>,
    stun_v4: Option<SocketAddr>,
    stun_v6: Option<SocketAddr>,
    peer_v4: Option<SocketAddr>,
    peer_v6: Option<SocketAddr>,
}

pub struct ClusterNet {
    db: Db,
    // Shutdown stores None if it wins the race with the first bind.
    endpoint: OnceCell<Option<Endpoint>>,
    secret_key: SecretKey,
    config: crate::cluster::ClusterConfig,
    auth: Mutex<NetAuthState>,
    membership_gen_fast: AtomicI64,
    local_node_id: String,
    relay_hub: Arc<PeerRelayHub>,
    dns: Arc<DomainResolver>,
    external_addrs: Mutex<ExternalAddrState>,
    peers: Mutex<HashMap<String, PeerEntry>>,
    cap_peers: AuxConnMap,
    cap_dial_locks: AuxLockMap,
    exec_peers: AuxConnMap,
    exec_dial_locks: AuxLockMap,
    dialing: Mutex<HashSet<String>>,
    next_conn_id: AtomicU64,
    handler: Mutex<Option<Weak<SyncEngine>>>,
    cap_handler: Mutex<Option<Weak<CapServer>>>,
    exec_handler: Mutex<Option<Weak<ExecServer>>>,
    exec_plane: Mutex<Option<Weak<ExecPlane>>>,
    connected_peers: Mutex<PeerConnectState>,
    connect_notify: Notify,
    dial_wake: Notify,
    signal: Arc<ClusterSignal>,
    presence: Arc<PresenceState>,
    stopping: CancellationToken,
    tasks: TaskTracker,
    global_rpc_sem: Arc<Semaphore>,
    peer_rpc_sems: WeakMap<String, Semaphore>,
    rpc_byte_budget: Arc<Semaphore>,
}

fn auth_mac(
    cluster_secret: &[u8; 32],
    wire_version: u16,
    label: &[u8],
    first_id: &str,
    second_id: &str,
    first_nonce: &[u8; 32],
    second_nonce: &[u8; 32],
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(cluster_secret);
    hasher.update(label);
    hasher.update(&wire_version.to_be_bytes());
    hasher.update(first_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(second_id.as_bytes());
    hasher.update(first_nonce);
    hasher.update(second_nonce);
    *hasher.finalize().as_bytes()
}

pub(super) async fn write_framed_chunks(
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
        recv, max_header, byte_budget, byte_unit, true, label, "header",
    )
    .await?;
    let parsed: T = serde_json::from_slice(&header)
        .map_err(|e| FrameReadErr::Protocol(format!("invalid {label} frame header: {e}")))?;
    drop(header);
    drop(hdr_permit);

    let (body, body_permit) = read_frame_section(
        recv, max_body, byte_budget, byte_unit, false, label, "body",
    )
    .await?;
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
            recv, max_header, byte_budget, RPC_BYTE_UNIT, true, "cluster", "header",
        )
        .await
        .map_err(|e| match e {
            FrameReadErr::Protocol(m) => Error::bad(m),
            FrameReadErr::Transport(m) => Error::internal(m),
        })?;
        let (body, body_permit) = read_frame_section(
            recv, max_body, byte_budget, RPC_BYTE_UNIT, false, "cluster", "body",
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

async fn write_auth(send: &mut SendStream, msg: &AuthMsg) -> Result<()> {
    let bytes = serde_json::to_vec(msg).map_err(|e| Error::internal(e.to_string()))?;
    let len = u32::try_from(bytes.len()).map_err(|_| Error::internal("auth frame too large"))?;
    let mut buf = Vec::with_capacity(4 + bytes.len());
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&bytes);
    send.write_all(&buf)
        .await
        .map_err(|e| Error::internal(format!("auth write failed: {e}")))?;
    Ok(())
}

async fn read_auth(recv: &mut RecvStream) -> Result<AuthMsg> {
    read_auth_limit(recv, HANDSHAKE_MAX_BYTES).await
}

async fn read_auth_limit(recv: &mut RecvStream, max_bytes: usize) -> Result<AuthMsg> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .map_err(|e| Error::internal(format!("auth read failed: {e}")))?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > max_bytes {
        return Err(Error::bad("auth frame exceeds limit"));
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .map_err(|e| Error::internal(format!("auth body read failed: {e}")))?;
    let msg = serde_json::from_slice(&buf).map_err(|_| Error::bad("invalid auth message"))?;
    match &msg {
        AuthMsg::Init { wire_version, .. }
        | AuthMsg::Challenge { wire_version, .. }
        | AuthMsg::Admission { wire_version, .. }
            if *wire_version != CLUSTER_WIRE_VERSION =>
        {
            Err(Error::bad(INCOMPATIBLE_WIRE))
        }
        _ => Ok(msg),
    }
}

fn close_auth_failure(conn: &Connection, err: &Error) {
    let reason = if err.1 == INCOMPATIBLE_WIRE {
        tracing::warn!(peer = %conn.remote_id(), alpn = %String::from_utf8_lossy(conn.alpn()), "{INCOMPATIBLE_WIRE}");
        INCOMPATIBLE_WIRE.as_bytes()
    } else {
        b"auth failed"
    };
    conn.close(1u32.into(), reason);
}

struct DialGuard {
    net: Arc<ClusterNet>,
    peer_id: String,
}

impl Drop for DialGuard {
    fn drop(&mut self) {
        self.net.dialing.lock().unwrap().remove(&self.peer_id);
    }
}

impl ClusterNet {
    pub fn new(
        db: Db,
        local: LocalNode,
        config: crate::cluster::ClusterConfig,
        signal: Arc<ClusterSignal>,
        presence: Arc<PresenceState>,
        stopping: CancellationToken,
    ) -> Arc<Self> {
        let gen_cancel = stopping.child_token();
        let secret_key = SecretKey::from_bytes(&local.secret_key);
        let relay_hub = PeerRelayHub::new(secret_key.public());
        Arc::new(Self {
            db,
            endpoint: OnceCell::new(),
            secret_key,
            config,
            membership_gen_fast: AtomicI64::new(local.membership_gen),
            auth: Mutex::new(NetAuthState {
                secret: local.cluster_secret,
                membership_gen: local.membership_gen,
                gen_cancel,
            }),
            local_node_id: local.node_id,
            relay_hub,
            dns: Arc::new(DomainResolver::default()),
            external_addrs: Mutex::default(),
            peers: Mutex::default(),
            cap_peers: Mutex::default(),
            cap_dial_locks: WeakMap::default(),
            exec_peers: Mutex::default(),
            exec_dial_locks: WeakMap::default(),
            dialing: Mutex::default(),
            next_conn_id: AtomicU64::new(1),
            handler: Mutex::default(),
            cap_handler: Mutex::default(),
            exec_handler: Mutex::default(),
            exec_plane: Mutex::default(),
            connected_peers: Mutex::default(),
            connect_notify: Notify::new(),
            dial_wake: Notify::new(),
            signal,
            presence,
            stopping,
            tasks: TaskTracker::new(),
            global_rpc_sem: Arc::new(Semaphore::new(MAX_GLOBAL_INFLIGHT_RPC)),
            peer_rpc_sems: WeakMap::default(),
            rpc_byte_budget: Arc::new(Semaphore::new(MAX_RPC_BYTE_PERMITS)),
        })
    }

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
                .filter(|sa| addr.port() != 0 && sa.port() == addr.port() && sa.is_ipv4() == addr.is_ipv4())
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

    pub(super) async fn ensure_endpoint(self: &Arc<Self>) -> Result<&Endpoint> {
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
                    .spawn(self.clone().stun_fallback_loop(endpoint.clone()));
            }
        }
        Ok(endpoint)
    }

    async fn persist_public_addr_if_matching_port(&self, endpoint: &Endpoint, sa: SocketAddr) {
        if !is_global_ip(sa.ip()) || sa.port() == 0 {
            return;
        }
        let (v4_port, v6_port) = endpoint_udp_ports(endpoint);
        let matches_bound = match sa {
            SocketAddr::V4(_) => v4_port == Some(sa.port()),
            SocketAddr::V6(_) => v6_port == Some(sa.port()),
        };
        if !matches_bound {
            return;
        }
        let next_list = {
            let mut st = self.external_addrs.lock().unwrap();
            st.persisted.retain(|old| old.is_ipv4() != sa.is_ipv4());
            st.persisted.push(sa);
            st.persisted.clone()
        };
        let _ = self
            .db
            .call(move |s| save_local_public_addrs(&s.conn, &next_list))
            .await;
    }

    async fn clear_stun_addr(&self, endpoint: &Endpoint, is_v4: bool) {
        let prev = {
            let mut st = self.external_addrs.lock().unwrap();
            if is_v4 {
                st.stun_v4.take()
            } else {
                st.stun_v6.take()
            }
        };
        if let Some(old) = prev {
            let _ = endpoint.remove_external_addr(&old).await;
        }
    }

    pub async fn record_observed_addr(&self, raw: Option<&str>) {
        let Some(raw) = raw else {
            return;
        };
        let Ok(sa) = raw.parse::<SocketAddr>() else {
            return;
        };
        if sa.port() == 0 || !is_global_ip(sa.ip()) {
            return;
        }
        let Some(endpoint) = self.endpoint().cloned() else {
            return;
        };
        let (prev_peer, prev_stun, unchanged) = {
            let mut st = self.external_addrs.lock().unwrap();
            if sa.is_ipv4() {
                if st.peer_v4 == Some(sa) {
                    (None, None, true)
                } else {
                    let old_p = st.peer_v4.replace(sa);
                    let old_s = st.stun_v4.take();
                    (old_p, old_s, false)
                }
            } else if st.peer_v6 == Some(sa) {
                (None, None, true)
            } else {
                let old_p = st.peer_v6.replace(sa);
                let old_s = st.stun_v6.take();
                (old_p, old_s, false)
            }
        };
        if unchanged {
            return;
        }
        if let Some(old) = prev_stun
            && old != sa
        {
            let _ = endpoint.remove_external_addr(&old).await;
        }
        if let Some(old) = prev_peer
            && old != sa
        {
            let _ = endpoint.remove_external_addr(&old).await;
        }
        endpoint.add_external_addr(sa).await;
        self.persist_public_addr_if_matching_port(&endpoint, sa)
            .await;
    }

    async fn stun_fallback_loop(self: Arc<Self>, endpoint: Endpoint) {
        // Give iroh's built-in QAD/net_report a short head start before hitting public STUN.
        let mut delay = Duration::from_secs(5);
        loop {
            tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            delay = Duration::from_secs(300);

            let (v4_port, v6_port) = endpoint_udp_ports(&endpoint);
            let cur_addr = endpoint.addr();
            let has_global_v4 = cur_addr
                .ip_addrs()
                .any(|sa| sa.is_ipv4() && is_global_ip(sa.ip()));
            let has_global_v6 = cur_addr
                .ip_addrs()
                .any(|sa| sa.is_ipv6() && is_global_ip(sa.ip()));
            let need_v4 = v4_port.is_some() && !has_global_v4;
            let need_v6 = v6_port.is_some() && !has_global_v6;
            if !need_v4 && !need_v6 {
                continue;
            }

            let (found_v4, found_v6) = tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                res = probe_public_ips(need_v4, need_v6) => res,
            };

            if let (Some(ip), Some(port)) = (found_v4, v4_port) {
                let sa = SocketAddr::new(ip.into(), port);
                let prev = {
                    let mut st = self.external_addrs.lock().unwrap();
                    if st.peer_v4.is_some() || st.stun_v4 == Some(sa) {
                        None
                    } else {
                        Some(st.stun_v4.replace(sa))
                    }
                };
                if let Some(old_opt) = prev {
                    if let Some(old) = old_opt {
                        let _ = endpoint.remove_external_addr(&old).await;
                    }
                    endpoint.add_external_addr(sa).await;
                    let has_persisted_v4 = self
                        .external_addrs
                        .lock()
                        .unwrap()
                        .persisted
                        .iter()
                        .any(|a| a.is_ipv4());
                    if !has_persisted_v4 {
                        self.persist_public_addr_if_matching_port(&endpoint, sa)
                            .await;
                    }
                }
            }
            if let (Some(ip), Some(port)) = (found_v6, v6_port) {
                let sa = SocketAddr::new(ip.into(), port);
                let prev = {
                    let mut st = self.external_addrs.lock().unwrap();
                    if st.peer_v6.is_some() || st.stun_v6 == Some(sa) {
                        None
                    } else {
                        Some(st.stun_v6.replace(sa))
                    }
                };
                if let Some(old_opt) = prev {
                    if let Some(old) = old_opt {
                        let _ = endpoint.remove_external_addr(&old).await;
                    }
                    endpoint.add_external_addr(sa).await;
                    let has_persisted_v6 = self
                        .external_addrs
                        .lock()
                        .unwrap()
                        .persisted
                        .iter()
                        .any(|a| a.is_ipv6());
                    if !has_persisted_v6 {
                        self.persist_public_addr_if_matching_port(&endpoint, sa)
                            .await;
                    }
                }
            }
        }
    }

    async fn net_report_watch_loop(self: Arc<Self>, endpoint: Endpoint) {
        use iroh::Watcher as _;
        let mut watcher = endpoint.net_report();
        if let Some(ref rep) = watcher.get() {
            self.presence.set_local_net(Some(summarize_net_report(rep)));
            self.on_net_report_addrs(&endpoint, rep).await;
        }
        loop {
            let next = tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                res = watcher.updated() => match res {
                    Ok(rep) => rep,
                    Err(_) => return,
                },
            };
            self.presence
                .set_local_net(next.as_ref().map(summarize_net_report));
            if let Some(ref rep) = next {
                self.on_net_report_addrs(&endpoint, rep).await;
            }
        }
    }

    async fn on_net_report_addrs(&self, endpoint: &Endpoint, rep: &NetReport) {
        if let Some(v4) = rep.global_v4 {
            let sa = SocketAddr::V4(v4);
            self.clear_stun_addr(endpoint, true).await;
            self.persist_public_addr_if_matching_port(endpoint, sa)
                .await;
        }
        if let Some(v6) = rep.global_v6 {
            let sa = SocketAddr::V6(v6);
            self.clear_stun_addr(endpoint, false).await;
            self.persist_public_addr_if_matching_port(endpoint, sa)
                .await;
        }
    }

    pub fn self_net_report(&self) -> Option<SelfNetReport> {
        use iroh::Watcher as _;
        let ep = self.endpoint.get().and_then(|e| e.as_ref())?;
        let rep = ep.net_report().get()?;
        Some(format_self_net_report(&rep))
    }

    pub fn iroh_metrics(&self) -> Option<IrohMetricsSnapshot> {
        let ep = self.endpoint.get().and_then(|e| e.as_ref())?;
        let s = &ep.metrics().socket;
        Some(IrohMetricsSnapshot {
            holepunch_attempts: s.holepunch_attempts.get(),
            num_conns_opened: s.num_conns_opened.get(),
            num_conns_closed: s.num_conns_closed.get(),
            num_conns_direct: s.num_conns_direct.get(),
            send_ipv4: s.send_ipv4.get(),
            send_ipv6: s.send_ipv6.get(),
            send_relay: s.send_relay.get(),
            recv_data_ipv4: s.recv_data_ipv4.get(),
            recv_data_ipv6: s.recv_data_ipv6.get(),
            recv_data_relay: s.recv_data_relay.get(),
            recv_datagrams: s.recv_datagrams.get(),
            recv_gro_datagrams: s.recv_gro_datagrams.get(),
            relay_home_change: s.relay_home_change.get(),
            relay_conns_success: s.relay_conns_success.get(),
            relay_conns_failed: s.relay_conns_failed.get(),
            relay_conns_ratelimited: s.relay_conns_ratelimited.get(),
            actor_link_change: s.actor_link_change.get(),
            actor_tick_portmap_changed: s.actor_tick_portmap_changed.get(),
        })
    }

    pub fn peer_connection_info(&self, node_id: &str) -> Option<PeerConnectionInfo> {
        let current_gen = self.membership_gen();
        let entry = {
            let peers = self.peers.lock().unwrap();
            peers
                .get(node_id)
                .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
                .cloned()
        }?;
        let path_list = entry.conn.paths();
        let mut paths = Vec::new();
        let mut selected_kind: Option<&'static str> = None;
        let mut selected_addr: Option<String> = None;
        let mut selected_local_addr: Option<String> = None;
        let mut rtt_ms: Option<f64> = None;
        let mut bandwidth_bps: Option<u64> = None;
        let mut cwnd_bytes: Option<u64> = None;
        let mut mtu: Option<u16> = None;
        let mut has_direct = false;
        let mut has_relay = false;
        let mut has_peer_relay = false;
        let mut tx_bytes = 0u64;
        let mut rx_bytes = 0u64;
        let mut sent_packets = 0u64;
        let mut lost_packets = 0u64;
        let mut congestion_events = 0u64;
        let mut spurious_congestion_events = 0u64;
        for p in path_list.iter() {
            let st = p.stats();
            let (kind, addr) = format_transport_addr(p.remote_addr());
            let local_addr = format_local_addr(p.local_addr());
            let p_rtt = round2(st.rtt.as_secs_f64() * 1000.0);
            let p_tx = st.udp_tx.bytes;
            let p_rx = st.udp_rx.bytes;
            tx_bytes = tx_bytes.saturating_add(p_tx);
            rx_bytes = rx_bytes.saturating_add(p_rx);
            sent_packets = sent_packets.saturating_add(st.sent_packets);
            lost_packets = lost_packets.saturating_add(st.lost_packets);
            congestion_events = congestion_events.saturating_add(st.congestion_events);
            spurious_congestion_events =
                spurious_congestion_events.saturating_add(st.spurious_congestion_events);
            if kind == "direct" {
                has_direct = true;
            } else if kind == "relay" {
                has_relay = true;
            } else if kind == "peer_relay" {
                has_peer_relay = true;
            }
            let selected = p.is_selected();
            if selected {
                selected_kind = Some(kind);
                selected_addr = Some(addr.clone());
                selected_local_addr = local_addr.clone();
                rtt_ms = Some(p_rtt);
                bandwidth_bps = st.bandwidth_estimate;
                cwnd_bytes = Some(st.cwnd);
                mtu = Some(st.current_mtu);
            }
            paths.push(PeerPathView {
                kind,
                addr,
                local_addr,
                selected,
                rtt_ms: p_rtt,
                cwnd_bytes: st.cwnd,
                mtu: st.current_mtu,
                bandwidth_bps: st.bandwidth_estimate,
                sent_packets: st.sent_packets,
                lost_packets: st.lost_packets,
                tx_bytes: p_tx,
                rx_bytes: p_rx,
            });
        }
        let path_type = match selected_kind {
            Some("direct") => "direct",
            Some("relay") => "relay",
            Some("peer_relay") => "peer_relay",
            _ if has_direct && (has_relay || has_peer_relay) => "mixed",
            _ if has_direct => "direct",
            _ if has_relay => "relay",
            _ if has_peer_relay => "peer_relay",
            _ => "unknown",
        };
        let loss_rate = if sent_packets > 0 {
            ((lost_packets as f64 / sent_packets as f64) * 10000.0).round() / 10000.0
        } else {
            0.0
        };
        Some(PeerConnectionInfo {
            path_type,
            selected_addr,
            selected_local_addr,
            rtt_ms,
            bandwidth_bps,
            cwnd_bytes,
            mtu,
            tx_bytes,
            rx_bytes,
            sent_packets,
            lost_packets,
            loss_rate,
            congestion_events,
            spurious_congestion_events,
            connected_since: entry.connected_since,
            paths,
        })
    }

    pub fn rpc_outbound_used(&self) -> usize {
        MAX_GLOBAL_INFLIGHT_RPC.saturating_sub(self.global_rpc_sem.available_permits())
    }

    pub fn cap_inbound_used(&self) -> usize {
        self.cap_handler
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
            .map_or(0, |h| h.inbound_used())
    }

    pub fn exec_inbound_used(&self) -> usize {
        self.exec_handler
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
            .map_or(0, |h| h.inbound_used())
    }

    pub fn remote_sse_used(&self) -> usize {
        self.exec_handler
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
            .map_or(0, |h| h.remote_sse_used())
    }

    async fn addr_watch_loop(self: Arc<Self>, endpoint: Endpoint) {
        use iroh::Watcher as _;
        fn norm_addrs(addr: &EndpointAddr) -> Vec<String> {
            let mut addrs = sanitize_addrs(&encode_endpoint_addrs(addr));
            addrs.sort();
            addrs
        }
        let mut watcher = endpoint.watch_addr();
        let mut last_addrs = norm_addrs(&watcher.get());
        loop {
            let next_addr = tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                res = watcher.updated() => match res {
                    Ok(addr) => addr,
                    Err(_) => return,
                },
            };
            let mut latest = norm_addrs(&next_addr);
            if latest == last_addrs || latest.is_empty() {
                continue;
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                tokio::select! {
                    biased;
                    _ = self.stopping.cancelled() => return,
                    _ = endpoint.closed() => return,
                    _ = tokio::time::sleep_until(deadline) => break,
                    res = watcher.updated() => match res {
                        Ok(addr) => {
                            let cand = norm_addrs(&addr);
                            if !cand.is_empty() {
                                latest = cand;
                            }
                        }
                        Err(_) => return,
                    },
                }
            }
            if latest != last_addrs && !latest.is_empty() {
                last_addrs = latest;
                self.wake_dialer();
                if !self.online_peer_ids().is_empty() {
                    self.signal.notify_self_meta();
                }
            }
        }
    }

    fn endpoint(&self) -> Option<&Endpoint> {
        self.endpoint.get().and_then(Option::as_ref)
    }

    pub fn attach_handler(&self, handler: Weak<SyncEngine>) {
        *self.handler.lock().unwrap() = Some(handler);
    }

    pub fn attach_cap_handler(&self, handler: Weak<CapServer>) {
        *self.cap_handler.lock().unwrap() = Some(handler);
    }

    pub fn attach_exec_handler(&self, handler: Weak<ExecServer>) {
        *self.exec_handler.lock().unwrap() = Some(handler);
    }

    pub fn attach_exec_plane(&self, plane: Weak<ExecPlane>) {
        *self.exec_plane.lock().unwrap() = Some(plane);
    }

    pub fn endpoint_addr(&self) -> EndpointAddr {
        self.endpoint()
            .map_or_else(|| EndpointAddr::new(self.secret_key.public()), Endpoint::addr)
    }

    pub fn bound_p2p_port(&self) -> Option<u16> {
        let ep = self.endpoint()?;
        let (v4, v6) = endpoint_udp_ports(ep);
        v4.or(v6)
    }

    pub fn default_p2p_port(&self) -> u16 {
        self.config
            .bind_addr
            .map(|a| a.port())
            .filter(|&p| p > 0)
            .unwrap_or(DEFAULT_P2P_PORT)
    }

    pub fn bound_addrs(&self) -> Vec<String> {
        let Some(ep) = self.endpoint() else {
            return Vec::new();
        };
        let mut out: Vec<String> = ep.bound_sockets().into_iter().map(|s| s.to_string()).collect();
        out.sort();
        out
    }

    pub fn public_addrs(&self) -> Vec<String> {
        let mut out: Vec<SocketAddr> = self
            .endpoint_addr()
            .ip_addrs()
            .copied()
            .filter(|sa| is_global_ip(sa.ip()))
            .collect();
        if out.is_empty() {
            out.extend(self.config.public_addrs.iter().copied());
        }
        out.sort();
        out.dedup();
        out.into_iter().map(|s| s.to_string()).collect()
    }

    pub fn direct_peer_ids(&self, exclude: Option<&str>) -> Vec<String> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        let mut ids: Vec<String> = peers
            .iter()
            .filter(|(id, entry)| {
                exclude != Some(id.as_str())
                    && entry.membership_gen == current_gen
                    && entry.conn.close_reason().is_none()
                    && conn_direct_rtt_ms(&entry.conn).is_some()
            })
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    }

    pub fn peer_direct_rtt(&self, node_id: &str) -> Option<f64> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        let entry = peers
            .get(node_id)
            .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())?;
        conn_direct_rtt_ms(&entry.conn)
    }

    pub fn peer_direct_remote_addr(&self, node_id: &str) -> Option<SocketAddr> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        let entry = peers
            .get(node_id)
            .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())?;
        conn_direct_remote_addr(&entry.conn)
    }

    pub fn peer_global_remote_addr(&self, node_id: &str) -> Option<SocketAddr> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        let entry = peers
            .get(node_id)
            .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())?;
        conn_global_remote_addr(&entry.conn)
    }

    pub fn update_peer_helpers(&self, helper_id: &str, direct_peers: Vec<String>) -> bool {
        if self.peer_direct_rtt(helper_id).is_none() {
            self.relay_hub.remove_helper(helper_id);
            return false;
        }
        let has_offline_target = direct_peers
            .iter()
            .any(|id| id != &self.local_node_id && !self.is_peer_online(id));
        self.relay_hub.update_helper_targets(helper_id, direct_peers);
        has_offline_target
    }

    async fn build_dial_addr(
        &self,
        peer: &PeerInfo,
        include_peer_relay: bool,
    ) -> Result<EndpointAddr> {
        let mut addr = decode_endpoint_addr(&peer.node_id, &peer.addrs)?;
        if !peer.domain.is_empty() {
            let known_ports = extract_known_ports(&peer.addrs);
            let resolved = self
                .dns
                .resolve(
                    &peer.domain,
                    &known_ports,
                    DEFAULT_P2P_PORT,
                    self.config.local_only,
                )
                .await;
            for sa in resolved {
                addr = addr.with_ip_addr(sa);
            }
        }
        if include_peer_relay {
            let relay_addrs = self
                .relay_hub
                .pick_relay_addrs(&peer.node_id, |h| self.peer_direct_rtt(h));
            if !relay_addrs.is_empty() {
                addr = addr.with_addrs(relay_addrs.into_iter().map(TransportAddr::Custom));
            }
        }
        Ok(addr)
    }

    pub fn local_node_id(&self) -> &str {
        &self.local_node_id
    }

    pub fn is_local_only(&self) -> bool {
        self.config.local_only
    }

    pub fn membership_gen(&self) -> i64 {
        self.membership_gen_fast.load(Ordering::Acquire)
    }

    fn auth_context(&self) -> (i64, [u8; 32], CancellationToken) {
        let st = self.auth.lock().unwrap();
        (st.membership_gen, st.secret, st.gen_cancel.clone())
    }

    pub fn rpc_byte_budget(&self) -> &Arc<Semaphore> {
        &self.rpc_byte_budget
    }

    pub fn global_rpc_sem(&self) -> &Arc<Semaphore> {
        &self.global_rpc_sem
    }

    pub fn peer_rpc_sem(&self, node_id: &str) -> Arc<Semaphore> {
        self.peer_rpc_sems
            .get_or_insert_with(node_id, || Semaphore::new(MAX_PEER_INFLIGHT_RPC))
    }

    pub fn take_connected_peers(&self) -> Vec<String> {
        self.connected_peers.lock().unwrap().peers.drain().collect()
    }

    pub async fn wait_peer_connected(&self) {
        self.connect_notify.notified().await;
    }

    pub fn online_peer_ids(&self) -> Vec<String> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        let mut ids: Vec<String> = peers
            .iter()
            .filter(|(_, entry)| {
                entry.membership_gen == current_gen && entry.conn.close_reason().is_none()
            })
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    }

    pub fn is_peer_online(&self, node_id: &str) -> bool {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        peers
            .get(node_id)
            .is_some_and(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
    }

    pub fn get_connection(&self, node_id: &str, current_gen: i64) -> Option<Connection> {
        let peers = self.peers.lock().unwrap();
        if self.membership_gen() != current_gen {
            return None;
        }
        peers
            .get(node_id)
            .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
            .map(|e| e.conn.clone())
    }

    fn notify_peer_offline(&self, node_id: &str) {
        self.clear_aux_for_peer(AuxKind::Cap, node_id, 3, b"peer offline");
        self.clear_aux_for_peer(AuxKind::Exec, node_id, 3, b"peer offline");
        self.relay_hub.unregister_peer(node_id);
        self.connected_peers.lock().unwrap().peers.remove(node_id);
        self.peer_rpc_sems.remove(node_id);
        let plane = self.exec_plane.lock().unwrap().as_ref().and_then(Weak::upgrade);
        if let Some(plane) = plane {
            plane.on_peer_offline(node_id);
        }
    }

    pub fn wake_dialer(&self) {
        if self.endpoint().is_some() {
            self.dial_wake.notify_one();
        }
    }

    pub fn switch_membership(&self, new_gen: i64, new_secret: [u8; 32]) {
        let old_cancel = {
            let mut st = self.auth.lock().unwrap();
            st.secret = new_secret;
            st.membership_gen = new_gen;
            self.membership_gen_fast.store(new_gen, Ordering::Release);
            std::mem::replace(&mut st.gen_cancel, self.stopping.child_token())
        };
        old_cancel.cancel();
        let entries: Vec<PeerEntry> = self.peers.lock().unwrap().drain().map(|(_, v)| v).collect();
        for entry in entries {
            entry.conn.close(2u32.into(), b"cluster changed");
        }
        self.drain_aux_all(AuxKind::Cap, 2, b"cluster changed");
        self.drain_aux_all(AuxKind::Exec, 2, b"cluster changed");
        self.relay_hub.clear_all();
        self.dialing.lock().unwrap().clear();
        self.peer_rpc_sems.clear();
        self.connected_peers.lock().unwrap().peers.clear();
        let plane = self.exec_plane.lock().unwrap().as_ref().and_then(Weak::upgrade);
        if let Some(plane) = plane {
            plane.on_membership_switched();
        }
        self.dial_wake.notify_one();
    }

    pub fn disconnect_peer(&self, node_id: &str) {
        if let Some(entry) = self.peers.lock().unwrap().remove(node_id) {
            entry.conn.close(3u32.into(), b"peer removed");
        }
        self.notify_peer_offline(node_id);
    }

    pub async fn shutdown(&self) {
        self.stopping.cancel();
        self.auth.lock().unwrap().gen_cancel.cancel();
        *self.handler.lock().unwrap() = None;
        *self.cap_handler.lock().unwrap() = None;
        *self.exec_handler.lock().unwrap() = None;
        *self.exec_plane.lock().unwrap() = None;
        let entries: Vec<PeerEntry> = self.peers.lock().unwrap().drain().map(|(_, v)| v).collect();
        for entry in entries {
            entry.conn.close(0u32.into(), b"shutdown");
        }
        self.drain_aux_all(AuxKind::Cap, 0, b"shutdown");
        self.drain_aux_all(AuxKind::Exec, 0, b"shutdown");
        self.relay_hub.clear_all();
        if let Some(endpoint) = self.endpoint.get_or_init(|| async { None }).await {
            endpoint.close().await;
        }
        self.tasks.close();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.tasks.wait()).await;
    }

    async fn accept_loop(self: Arc<Self>, endpoint: Endpoint) {
        loop {
            let incoming = tokio::select! {
                _ = self.stopping.cancelled() => break,
                inc = endpoint.accept() => match inc {
                    Some(inc) => inc,
                    None => break,
                },
            };
            let net = self.clone();
            self.tasks.spawn(async move {
                let stop = net.stopping.clone();
                let res = tokio::select! {
                    _ = stop.cancelled() => return,
                    conn_res = async {
                        let connecting = incoming.accept().map_err(|_| ())?;
                        connecting.await.map_err(|_| ())
                    } => conn_res,
                };
                if let Ok(conn) = res {
                    net.handle_incoming_conn(conn).await;
                }
            });
        }
    }

    async fn dial_loop(self: Arc<Self>, endpoint: Endpoint) {
        loop {
            if self.stopping.is_cancelled() || endpoint.is_closed() {
                return;
            }
            let (mgen, _, gen_cancel) = self.auth_context();
            let peers = match self.db.call(|s| list_peers(&s.conn)).await {
                Ok(p) => p,
                Err(_) => break,
            };
            if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
                continue;
            }
            for peer in peers {
                if self.stopping.is_cancelled() || endpoint.is_closed() {
                    return;
                }
                if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
                    break;
                }
                if peer.node_id == self.local_node_id || self.is_peer_online(&peer.node_id) {
                    continue;
                }
                {
                    let mut dialing = self.dialing.lock().unwrap();
                    if !dialing.insert(peer.node_id.clone()) {
                        continue;
                    }
                }
                let guard = DialGuard {
                    net: self.clone(),
                    peer_id: peer.node_id.clone(),
                };
                let net = self.clone();
                let endpoint = endpoint.clone();
                self.tasks.spawn(async move {
                    let _guard = guard;
                    let _ = net.dial_peer(&endpoint, &peer).await;
                });
            }
            tokio::select! {
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = self.dial_wake.notified() => (),
                _ = tokio::time::sleep(RECONNECT_INTERVAL) => (),
            }
        }
    }

    async fn dial_peer(self: &Arc<Self>, endpoint: &Endpoint, peer: &PeerInfo) -> Result<()> {
        if peer.node_id == self.local_node_id || self.is_peer_online(&peer.node_id) {
            return Ok(());
        }
        let (mgen, cluster_secret, gen_cancel) = self.auth_context();
        let addr = self.build_dial_addr(peer, true).await?;
        let conn = tokio::select! {
            _ = gen_cancel.cancelled() => return Err(Error::conflict("membership changed during dial")),
            res = tokio::time::timeout(DIAL_TIMEOUT, endpoint.connect(addr, CLUSTER_ALPN)) => {
                match res {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(e)) => {
                        self.dns.invalidate(&peer.domain);
                        return Err(Error::internal(format!("dial failed: {e}")));
                    }
                    Err(_) => {
                        self.dns.invalidate(&peer.domain);
                        return Err(Error::internal("dial timed out"));
                    }
                }
            }
        };
        let remote_id = conn.remote_id().to_string();
        if remote_id != peer.node_id {
            conn.close(1u32.into(), b"node id mismatch");
            return Err(Error::bad("peer node id mismatch"));
        }
        let res = tokio::select! {
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return Err(Error::conflict("membership changed during handshake"));
            }
            r = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_outbound(&conn, &cluster_secret, b"mygo-auth-srv", b"mygo-auth-cli"),
            ) => r,
        };
        let (remote_peer, observed) = match res {
            Ok(Ok(info)) => info,
            Ok(Err(e)) => {
                close_auth_failure(&conn, &e);
                return Err(e);
            }
            Err(_) => {
                conn.close(1u32.into(), b"auth timeout");
                return Err(Error::internal("cluster auth timed out"));
            }
        };
        self.record_observed_addr(observed.as_deref()).await;
        self.register_peer_conn(conn, remote_peer, true, mgen, gen_cancel)
            .await;
        Ok(())
    }

    pub(super) async fn request_admission(
        self: &Arc<Self>,
        secret: &[u8; 32],
        peer: &PeerInfo,
    ) -> Result<OccupiedNames> {
        let endpoint = self.ensure_endpoint().await?;
        let addr = self.build_dial_addr(peer, false).await?;
        let conn = match tokio::time::timeout(
            DIAL_TIMEOUT,
            endpoint.connect(addr, JOIN_ALPN),
        )
        .await
        {
            Ok(Ok(conn)) => conn,
            Ok(Err(e)) => {
                self.dns.invalidate(&peer.domain);
                return Err(Error(
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    format!("invite peer unreachable: {e}"),
                ));
            }
            Err(_) => {
                self.dns.invalidate(&peer.domain);
                return Err(Error(
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "timed out reaching invite peer".into(),
                ));
            }
        };
        let remote_id = conn.remote_id().to_string();
        if remote_id != peer.node_id {
            conn.close(1u32.into(), b"node id mismatch");
            return Err(Error::bad("peer node id mismatch"));
        }
        let auth = tokio::time::timeout(
            HANDSHAKE_TIMEOUT,
            self.authenticate_outbound_stream(
                &conn,
                secret,
                b"mygo-join-srv",
                b"mygo-join-cli",
            ),
        )
        .await;
        let (_peer, observed, _send, mut recv) = match auth {
            Ok(Ok(ok)) => ok,
            Ok(Err(e)) => {
                close_auth_failure(&conn, &e);
                return Err(if e.0 == axum::http::StatusCode::BAD_REQUEST {
                    Error::conflict(e.1)
                } else {
                    Error(axum::http::StatusCode::SERVICE_UNAVAILABLE, e.1)
                });
            }
            Err(_) => {
                conn.close(1u32.into(), b"auth timeout");
                return Err(Error(
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "cluster admission timed out".into(),
                ));
            }
        };
        self.record_observed_addr(observed.as_deref()).await;
        let reply = tokio::time::timeout(
            HANDSHAKE_TIMEOUT,
            read_auth_limit(&mut recv, ADMISSION_MAX_BYTES),
        )
        .await;
        if let Ok(Err(e)) = &reply {
            close_auth_failure(&conn, e);
        } else {
            conn.close(0u32.into(), b"admission complete");
        }
        match reply {
            Ok(Ok(AuthMsg::Admission {
                ok: true, occupied, ..
            })) => Ok(occupied.unwrap_or_default()),
            Ok(Ok(AuthMsg::Admission { reason, .. })) => Err(Error::conflict(
                reason.unwrap_or_else(|| "invite peer cannot accept cluster joins".into()),
            )),
            Ok(Ok(_)) => Err(Error(
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "unexpected admission response".into(),
            )),
            Ok(Err(e)) => Err(if e.0 == axum::http::StatusCode::BAD_REQUEST {
                Error::conflict(e.1)
            } else {
                Error(axum::http::StatusCode::SERVICE_UNAVAILABLE, e.1)
            }),
            Err(_) => Err(Error(
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "cluster admission timed out".into(),
            )),
        }
    }

    async fn handle_incoming_conn(self: Arc<Self>, conn: Connection) {
        let alpn = conn.alpn();
        if alpn == JOIN_ALPN {
            self.admit_joining_peer(conn).await;
            return;
        }
        let (srv_label, cli_label, aux) = if alpn == CLUSTER_ALPN {
            (b"mygo-auth-srv".as_slice(), b"mygo-auth-cli".as_slice(), None)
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
        let remote_id = conn.remote_id().to_string();
        let revoked = self
            .db
            .call(move |s| crate::cluster::identity::is_peer_revoked(&s.conn, &remote_id))
            .await
            .unwrap_or(false);
        if revoked {
            conn.close(3u32.into(), b"peer revoked");
            return;
        }
        let (mgen, cluster_secret, gen_cancel) = self.auth_context();
        let res = tokio::select! {
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return;
            }
            r = tokio::time::timeout(HANDSHAKE_TIMEOUT, self.authenticate_inbound(&conn, &cluster_secret, srv_label, cli_label)) => r,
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
            if remote_peer.node_id == self.local_node_id {
                conn.close(1u32.into(), b"self connection");
                return;
            }
            let _ = self.register_aux_conn(kind, conn, remote_peer.node_id, mgen, gen_cancel);
        } else {
            self.register_peer_conn(conn, remote_peer, false, mgen, gen_cancel)
                .await;
        }
    }

    async fn authenticate_outbound(
        &self,
        conn: &Connection,
        cluster_secret: &[u8; 32],
        srv_label: &[u8],
        cli_label: &[u8],
    ) -> Result<(PeerInfo, Option<String>)> {
        let (peer, observed, _, _) = self
            .authenticate_outbound_stream(conn, cluster_secret, srv_label, cli_label)
            .await?;
        Ok((peer, observed))
    }

    async fn authenticate_outbound_stream(
        &self,
        conn: &Connection,
        cluster_secret: &[u8; 32],
        srv_label: &[u8],
        cli_label: &[u8],
    ) -> Result<(PeerInfo, Option<String>, SendStream, RecvStream)> {
        let local = self.db.call(|s| load_local_node(&s.conn)).await?;
        let self_info = self_peer_info(&local, &self.endpoint_addr());
        let observed_remote = conn_global_remote_addr(conn).map(|a| a.to_string());
        let mut client_nonce = [0u8; 32];
        getrandom::fill(&mut client_nonce).map_err(|_| Error::internal("entropy unavailable"))?;

        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| Error::internal(format!("auth stream open failed: {e}")))?;
        write_auth(
            &mut send,
            &AuthMsg::Init {
                wire_version: CLUSTER_WIRE_VERSION,
                nonce: client_nonce,
                peer: self_info,
                observed_addr: observed_remote,
            },
        )
        .await?;

        let (wire_version, server_nonce, server_mac, remote_peer, observed_self) =
            match read_auth(&mut recv).await? {
                AuthMsg::Challenge {
                    wire_version,
                    nonce,
                    mac,
                    peer,
                    observed_addr,
                } => (wire_version, nonce, mac, peer, observed_addr),
                _ => return Err(Error::bad("unexpected auth challenge")),
            };
        let remote_id = conn.remote_id().to_string();
        if remote_peer.node_id != remote_id {
            return Err(Error::bad("remote peer identity mismatch"));
        }
        let expected_server_mac = auth_mac(
            cluster_secret,
            wire_version,
            srv_label,
            &remote_id,
            &local.node_id,
            &client_nonce,
            &server_nonce,
        );
        if !bool::from(server_mac.ct_eq(&expected_server_mac)) {
            return Err(Error::bad("cluster authentication failed"));
        }
        let client_mac = auth_mac(
            cluster_secret,
            wire_version,
            cli_label,
            &local.node_id,
            &remote_id,
            &server_nonce,
            &client_nonce,
        );
        write_auth(&mut send, &AuthMsg::Finish { mac: client_mac }).await?;
        let _ = send.finish();
        match read_auth(&mut recv).await? {
            AuthMsg::Ok => Ok((remote_peer, observed_self, send, recv)),
            _ => Err(Error::bad("cluster authentication rejected")),
        }
    }

    async fn authenticate_inbound(
        &self,
        conn: &Connection,
        cluster_secret: &[u8; 32],
        srv_label: &[u8],
        cli_label: &[u8],
    ) -> Result<(PeerInfo, Option<String>)> {
        let (remote_peer, observed, mut send, _) = self
            .authenticate_inbound_stream(conn, cluster_secret, srv_label, cli_label)
            .await?;
        let _ = send.finish();
        Ok((remote_peer, observed))
    }

    async fn authenticate_inbound_stream(
        &self,
        conn: &Connection,
        cluster_secret: &[u8; 32],
        srv_label: &[u8],
        cli_label: &[u8],
    ) -> Result<(PeerInfo, Option<String>, SendStream, RecvStream)> {
        let local = self.db.call(|s| load_local_node(&s.conn)).await?;
        let remote_id = conn.remote_id().to_string();
        let (mut send, mut recv) = conn
            .accept_bi()
            .await
            .map_err(|e| Error::internal(format!("auth accept failed: {e}")))?;
        let (wire_version, client_nonce, remote_peer, observed_self) =
            match read_auth(&mut recv).await? {
                AuthMsg::Init {
                    wire_version,
                    nonce,
                    peer,
                    observed_addr,
                } => (wire_version, nonce, peer, observed_addr),
                _ => return Err(Error::bad("expected auth init")),
            };
        if remote_peer.node_id != remote_id {
            return Err(Error::bad("remote peer identity mismatch"));
        }
        let mut server_nonce = [0u8; 32];
        getrandom::fill(&mut server_nonce).map_err(|_| Error::internal("entropy unavailable"))?;
        let server_mac = auth_mac(
            cluster_secret,
            wire_version,
            srv_label,
            &local.node_id,
            &remote_id,
            &client_nonce,
            &server_nonce,
        );
        let self_info = self_peer_info(&local, &self.endpoint_addr());
        let observed_remote = conn_global_remote_addr(conn).map(|a| a.to_string());
        write_auth(
            &mut send,
            &AuthMsg::Challenge {
                wire_version,
                nonce: server_nonce,
                mac: server_mac,
                peer: self_info,
                observed_addr: observed_remote,
            },
        )
        .await?;
        let client_mac = match read_auth(&mut recv).await? {
            AuthMsg::Finish { mac } => mac,
            _ => return Err(Error::bad("expected auth finish")),
        };
        let expected_client_mac = auth_mac(
            cluster_secret,
            wire_version,
            cli_label,
            &remote_id,
            &local.node_id,
            &server_nonce,
            &client_nonce,
        );
        if !bool::from(client_mac.ct_eq(&expected_client_mac)) {
            return Err(Error::bad("cluster client authentication failed"));
        }
        write_auth(&mut send, &AuthMsg::Ok).await?;
        Ok((remote_peer, observed_self, send, recv))
    }

    async fn admit_joining_peer(self: Arc<Self>, conn: Connection) {
        let (mgen, cluster_secret, gen_cancel) = self.auth_context();
        let res = tokio::select! {
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return;
            }
            r = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_inbound_stream(
                    &conn,
                    &cluster_secret,
                    b"mygo-join-srv",
                    b"mygo-join-cli",
                ),
            ) => r,
        };
        let (remote_peer, observed, mut send, _recv) = match res {
            Ok(Ok(ok)) => ok,
            Ok(Err(e)) => {
                close_auth_failure(&conn, &e);
                return;
            }
            Err(_) => {
                conn.close(1u32.into(), b"auth timeout");
                return;
            }
        };
        if remote_peer.node_id == self.local_node_id {
            conn.close(1u32.into(), b"self connection");
            return;
        }
        self.record_observed_addr(observed.as_deref()).await;
        let live_direct = conn_direct_remote_addr(&conn);
        // Register before acknowledging so immediate reconnects recognize the joining peer.
        let admission = self
            .db
            .call(move |s| {
                s.transaction(|tx| {
                    let local = load_local_node(tx.conn)?;
                    if local.membership_gen != mgen {
                        return Err(Error::conflict("membership changed during admission"));
                    }
                    let now = chrono::Utc::now().timestamp_millis();
                    let occupied = collect_occupied_names(tx.conn, &remote_peer.node_id)?;
                    crate::cluster::identity::admit_peer_state(tx, &remote_peer.node_id)?;
                    upsert_peer_if_gen_with_live(
                        tx,
                        &local.node_id,
                        &remote_peer,
                        now,
                        true,
                        live_direct,
                        mgen,
                    )?;
                    if crate::cluster::identity::get_peer(tx.conn, &remote_peer.node_id)?.is_none()
                    {
                        return Err(Error::bad("invalid joining peer"));
                    }
                    Ok(occupied)
                })
            })
            .await;
        let msg = match admission {
            Ok(occupied) => AuthMsg::Admission {
                wire_version: CLUSTER_WIRE_VERSION,
                ok: true,
                reason: None,
                occupied: Some(occupied),
            },
            Err(err) => AuthMsg::Admission {
                wire_version: CLUSTER_WIRE_VERSION,
                ok: false,
                reason: Some(if err.0 == axum::http::StatusCode::CONFLICT {
                    err.1
                } else {
                    "invite source could not admit this peer".into()
                }),
                occupied: None,
            },
        };
        if write_auth(&mut send, &msg).await.is_ok() {
            let _ = send.finish();
            let _ = tokio::time::timeout(Duration::from_secs(1), send.stopped()).await;
        }
        conn.close(0u32.into(), b"admission complete");
    }

    fn aux_maps(&self, kind: AuxKind) -> (&AuxConnMap, &AuxLockMap) {
        match kind {
            AuxKind::Cap => (&self.cap_peers, &self.cap_dial_locks),
            AuxKind::Exec => (&self.exec_peers, &self.exec_dial_locks),
        }
    }

    fn clear_aux_for_peer(&self, kind: AuxKind, node_id: &str, code: u32, reason: &[u8]) {
        let (peers_map, locks_map) = self.aux_maps(kind);
        if let Some(entries) = peers_map.lock().unwrap().remove(node_id) {
            for entry in entries {
                entry.peer_cancel.cancel();
                entry.conn.close(code.into(), reason);
            }
        }
        locks_map.remove(node_id);
    }

    fn drain_aux_all(&self, kind: AuxKind, code: u32, reason: &[u8]) {
        let (peers_map, locks_map) = self.aux_maps(kind);
        let entries: Vec<AuxPeerEntry> = peers_map
            .lock()
            .unwrap()
            .drain()
            .flat_map(|(_, v)| v)
            .collect();
        for entry in entries {
            entry.peer_cancel.cancel();
            entry.conn.close(code.into(), reason);
        }
        locks_map.clear();
    }

    fn aux_dial_lock(&self, kind: AuxKind, node_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let (_, locks_map) = self.aux_maps(kind);
        locks_map.get_or_insert_with(node_id, || tokio::sync::Mutex::new(()))
    }

    fn pick_aux_conn(
        &self,
        kind: AuxKind,
        node_id: &str,
        mgen: i64,
    ) -> Option<(Connection, CancellationToken)> {
        let (peers_map, _) = self.aux_maps(kind);
        let mut peers = peers_map.lock().unwrap();
        let list = peers.get_mut(node_id)?;
        list.retain(|e| {
            e.membership_gen == mgen
                && !e.peer_cancel.is_cancelled()
                && e.conn.close_reason().is_none()
        });
        if list.is_empty() {
            peers.remove(node_id);
            return None;
        }
        let entry = list.last()?;
        Some((entry.conn.clone(), entry.peer_cancel.clone()))
    }

    fn evict_aux_conn(&self, kind: AuxKind, node_id: &str, conn: &Connection) {
        let (peers_map, _) = self.aux_maps(kind);
        let mut peers = peers_map.lock().unwrap();
        if let Some(list) = peers.get_mut(node_id) {
            let sid = conn.stable_id();
            list.retain(|e| {
                if e.conn.stable_id() == sid {
                    e.peer_cancel.cancel();
                    false
                } else {
                    true
                }
            });
            if list.is_empty() {
                peers.remove(node_id);
            }
        }
    }

    pub fn evict_cap_conn(&self, node_id: &str, conn: &Connection) {
        self.evict_aux_conn(AuxKind::Cap, node_id, conn);
    }

    pub fn evict_exec_conn(&self, node_id: &str, conn: &Connection) {
        self.evict_aux_conn(AuxKind::Exec, node_id, conn);
    }

    pub async fn get_or_dial_cap_connection(
        self: &Arc<Self>,
        peer: &PeerInfo,
        cancel: &CancellationToken,
    ) -> std::result::Result<(Connection, CancellationToken), String> {
        self.get_or_dial_aux_connection(AuxKind::Cap, peer, cancel)
            .await
    }

    pub async fn get_or_dial_exec_connection(
        self: &Arc<Self>,
        peer: &PeerInfo,
        cancel: &CancellationToken,
    ) -> std::result::Result<(Connection, CancellationToken), String> {
        self.get_or_dial_aux_connection(AuxKind::Exec, peer, cancel)
            .await
    }

    async fn get_or_dial_aux_connection(
        self: &Arc<Self>,
        kind: AuxKind,
        peer: &PeerInfo,
        cancel: &CancellationToken,
    ) -> std::result::Result<(Connection, CancellationToken), String> {
        let tag = kind.tag();
        if cancel.is_cancelled() || self.stopping.is_cancelled() {
            return Err("cancelled".into());
        }
        if !self.is_peer_online(&peer.node_id) {
            return Err(format!("peer {} is offline", peer.node_id));
        }
        let (mgen, _, gen_cancel) = self.auth_context();
        if let Some(found) = self.pick_aux_conn(kind, &peer.node_id, mgen) {
            return Ok(found);
        }
        let lock = self.aux_dial_lock(kind, &peer.node_id);
        let _guard = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("cancelled".into()),
            _ = gen_cancel.cancelled() => return Err(format!("membership changed during {tag} dial")),
            g = lock.lock() => g,
        };
        if !self.is_peer_online(&peer.node_id) {
            return Err(format!("peer {} is offline", peer.node_id));
        }
        let (mgen, cluster_secret, gen_cancel) = self.auth_context();
        if let Some(found) = self.pick_aux_conn(kind, &peer.node_id, mgen) {
            return Ok(found);
        }
        let endpoint = self.endpoint().ok_or("cluster endpoint is offline")?;
        let addr = self
            .build_dial_addr(peer, true)
            .await
            .map_err(|e| e.to_string())?;
        let conn = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("cancelled".into()),
            _ = gen_cancel.cancelled() => return Err(format!("membership changed during {tag} dial")),
            res = tokio::time::timeout(DIAL_TIMEOUT, endpoint.connect(addr, kind.alpn())) => {
                match res {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(e)) => {
                        self.dns.invalidate(&peer.domain);
                        return Err(format!("{tag} dial to {} failed: {e}", peer.node_id));
                    }
                    Err(_) => {
                        self.dns.invalidate(&peer.domain);
                        return Err(format!("{tag} dial to {} timed out", peer.node_id));
                    }
                }
            }
        };
        if conn.remote_id().to_string() != peer.node_id {
            conn.close(1u32.into(), b"node id mismatch");
            return Err("peer node id mismatch".into());
        }
        let (srv_label, cli_label) = kind.auth_labels();
        let auth = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                conn.close(1u32.into(), b"cancelled");
                return Err("cancelled".into());
            }
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return Err(format!("membership changed during {tag} handshake"));
            }
            r = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_outbound(&conn, &cluster_secret, srv_label, cli_label),
            ) => r,
        };
        match auth {
            Ok(Ok((_, observed))) => {
                self.record_observed_addr(observed.as_deref()).await;
            }
            Ok(Err(e)) => {
                close_auth_failure(&conn, &e);
                return Err(e.to_string());
            }
            Err(_) => {
                conn.close(1u32.into(), b"auth timeout");
                return Err(format!("{tag} auth timed out"));
            }
        }
        let peer_cancel = self
            .register_aux_conn(kind, conn.clone(), peer.node_id.clone(), mgen, gen_cancel)
            .ok_or_else(|| format!("membership changed during {tag} register"))?;
        Ok((conn, peer_cancel))
    }

    fn register_aux_conn(
        self: &Arc<Self>,
        kind: AuxKind,
        conn: Connection,
        remote_id: String,
        mgen: i64,
        gen_cancel: CancellationToken,
    ) -> Option<CancellationToken> {
        if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
            conn.close(2u32.into(), b"cluster changed");
            return None;
        }
        let conn_id = self.next_conn_id.fetch_add(1, Ordering::AcqRel);
        let peer_cancel = gen_cancel.child_token();
        let evicted: Vec<AuxPeerEntry> = {
            if self.membership_gen() != mgen || gen_cancel.is_cancelled() {
                conn.close(2u32.into(), b"cluster changed");
                return None;
            }
            let (peers_map, _) = self.aux_maps(kind);
            let mut peers = peers_map.lock().unwrap();
            let list = peers.entry(remote_id.clone()).or_default();
            list.retain(|e| {
                e.membership_gen == mgen
                    && !e.peer_cancel.is_cancelled()
                    && e.conn.close_reason().is_none()
            });
            list.push(AuxPeerEntry {
                conn_id,
                membership_gen: mgen,
                conn: conn.clone(),
                peer_cancel: peer_cancel.clone(),
            });
            let excess = list.len().saturating_sub(kind.max_conns());
            if excess > 0 {
                list.drain(..excess).collect()
            } else {
                Vec::new()
            }
        };
        for old in evicted {
            old.peer_cancel.cancel();
            old.conn.close(4u32.into(), b"connection pool limit");
        }
        let net = self.clone();
        let pc = peer_cancel.clone();
        self.tasks.spawn(async move {
            loop {
                tokio::select! {
                    _ = net.stopping.cancelled() => break,
                    _ = pc.cancelled() => break,
                    _ = conn.closed() => break,
                    bi = conn.accept_bi() => {
                        match bi {
                            Ok((send, recv)) => {
                                let from = remote_id.clone();
                                let stream_cancel = pc.clone();
                                match kind {
                                    AuxKind::Cap => {
                                        let handler = net.cap_handler.lock().unwrap().as_ref().and_then(Weak::upgrade);
                                        net.tasks.spawn(async move {
                                            if let Some(handler) = handler {
                                                handler.handle_stream(from, send, recv, stream_cancel).await;
                                            }
                                        });
                                    }
                                    AuxKind::Exec => {
                                        let handler = net.exec_handler.lock().unwrap().as_ref().and_then(Weak::upgrade);
                                        net.tasks.spawn(async move {
                                            if let Some(handler) = handler {
                                                handler.handle_stream(from, send, recv, stream_cancel).await;
                                            }
                                        });
                                    }
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
            pc.cancel();
            let (peers_map, _) = net.aux_maps(kind);
            let mut peers = peers_map.lock().unwrap();
            if let Some(list) = peers.get_mut(&remote_id) {
                list.retain(|e| e.conn_id != conn_id);
                if list.is_empty() {
                    peers.remove(&remote_id);
                }
            }
        });
        Some(peer_cancel)
    }

    async fn register_peer_conn(
        self: &Arc<Self>,
        conn: Connection,
        remote_peer: PeerInfo,
        is_outbound: bool,
        mgen: i64,
        gen_cancel: CancellationToken,
    ) {
        if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
            conn.close(2u32.into(), b"cluster changed");
            return;
        }
        let remote_id = remote_peer.node_id.clone();
        let remote_ep: EndpointId = match remote_id.parse() {
            Ok(id) => id,
            Err(_) => {
                conn.close(1u32.into(), b"invalid node id");
                return;
            }
        };
        let self_id = self.local_node_id.clone();
        let live_direct = conn_direct_remote_addr(&conn);
        let registered = self
            .db
            .call(move |s| {
                s.transaction(|tx| {
                    let local = load_local_node(tx.conn)?;
                    if local.membership_gen != mgen {
                        return Err(Error::conflict("membership changed during register"));
                    }
                    if crate::cluster::identity::is_peer_revoked(tx.conn, &remote_peer.node_id)? {
                        return Err(Error::bad("peer revoked"));
                    }
                    let now = chrono::Utc::now().timestamp_millis();
                    upsert_peer_if_gen_with_live(
                        tx,
                        &self_id,
                        &remote_peer,
                        now,
                        true,
                        live_direct,
                        mgen,
                    )?;
                    Ok(())
                })
            })
            .await;
        if let Err(err) = registered {
            if err.1 == "peer revoked" {
                conn.close(3u32.into(), b"peer revoked");
            } else {
                conn.close(2u32.into(), b"cluster changed");
            }
            return;
        }
        if gen_cancel.is_cancelled() || self.membership_gen() != mgen {
            conn.close(2u32.into(), b"cluster changed");
            return;
        }

        let conn_id = self.next_conn_id.fetch_add(1, Ordering::AcqRel);
        let old = {
            if self.membership_gen() != mgen || gen_cancel.is_cancelled() {
                conn.close(2u32.into(), b"cluster changed");
                return;
            }
            let mut peers = self.peers.lock().unwrap();
            if let Some(prev) = peers.get(&remote_id)
                && prev.membership_gen == mgen
                && prev.conn.close_reason().is_none()
            {
                if prev.is_outbound != is_outbound {
                    let keep_prev = (self.local_node_id < remote_id) == prev.is_outbound;
                    if keep_prev {
                        conn.close(4u32.into(), b"duplicate connection");
                        return;
                    }
                }
            }
            peers.insert(
                remote_id.clone(),
                PeerEntry {
                    conn_id,
                    membership_gen: mgen,
                    conn: conn.clone(),
                    is_outbound,
                    connected_since: chrono::Utc::now().timestamp_millis(),
                },
            )
        };
        if let Some(prev) = old {
            prev.conn.close(4u32.into(), b"superseded connection");
        }
        let relay_cancel = gen_cancel.child_token();
        self.relay_hub.register_peer_link(
            remote_ep,
            conn_id,
            conn.clone(),
            relay_cancel.clone(),
            &self.tasks,
        );
        let peer_count_now = {
            self.connected_peers
                .lock()
                .unwrap()
                .peers
                .insert(remote_id.clone());
            self.peers.lock().unwrap().len()
        };
        self.connect_notify.notify_one();
        // Refresh PEX with already-online peers so they learn about new direct peer-relay routes.
        if peer_count_now > 1 {
            self.signal.notify_self_meta();
        }

        let net = self.clone();
        let reader_remote = remote_id.clone();
        self.tasks.spawn(async move {
            loop {
                tokio::select! {
                    _ = net.stopping.cancelled() => break,
                    _ = gen_cancel.cancelled() => break,
                    _ = conn.closed() => break,
                    bi = conn.accept_bi() => {
                        match bi {
                            Ok((send, recv)) => {
                                let handler = net.handler.lock().unwrap().as_ref().and_then(Weak::upgrade);
                                let from = reader_remote.clone();
                                let n = net.clone();
                                let gc = gen_cancel.clone();
                                net.tasks.spawn(async move {
                                    if let Some(handler) = handler {
                                        handler.handle_rpc(from, send, recv, mgen, gc, n).await;
                                    }
                                });
                            }
                            Err(_) => break,
                        }
                    }
                    uni = conn.accept_uni() => {
                        match uni {
                            Ok(recv) => {
                                let hub = net.relay_hub.clone();
                                let rc = relay_cancel.clone();
                                let n = net.clone();
                                net.tasks.spawn(async move {
                                    hub.handle_incoming_uni(remote_ep, recv, rc, move |target| {
                                        n.peer_direct_rtt(target).is_some()
                                    })
                                    .await;
                                });
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
            relay_cancel.cancel();
            let removed = {
                let mut peers = net.peers.lock().unwrap();
                if peers.get(&reader_remote).is_some_and(|e| e.conn_id == conn_id) {
                    peers.remove(&reader_remote).is_some()
                } else {
                    false
                }
            };
            if removed {
                net.notify_peer_offline(&reader_remote);
            }
        });

        let plane = self.exec_plane.lock().unwrap().as_ref().and_then(Weak::upgrade);
        if let Some(plane) = plane {
            plane.on_peer_connected(remote_id).await;
        }
    }
}
