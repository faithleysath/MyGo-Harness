use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4},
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
use tokio::sync::{Notify, OnceCell, OwnedSemaphorePermit, Semaphore};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use zeroize::Zeroizing;

use crate::{
    Error, Result,
    cluster::{
        ClusterSignal, DEFAULT_P2P_PORT, DEFAULT_P2P_PORT_ATTEMPTS, WeakMap,
        cap::CapServer,
        crypto::{
            MlDsaKeyPair, TaggedPubKey, TaggedSig, auth_transcript, derive_node_id,
            generate_random_32, is_valid_node_id, ticket_mac, verify_tagged, verify_ticket_mac,
        },
        dns::DomainResolver,
        exec::{ExecPlane, ExecServer, PeerNetSummary, PresenceState},
        gov::{
            self, AclPreset, BootstrapPeer, GovAction, LocalCapCeiling, MAX_GRANT_BOOTSTRAP_PEERS,
            MAX_TICKET_ADDRS_PER_PEER, MAX_TICKET_BOOTSTRAP_PEERS, NodeAcl, SignedGovEvent,
            TicketWire, sign_gov_event_ticket,
        },
        identity::{
            LocalNode, OccupiedNames, PeerInfo, collect_occupied_names, decode_endpoint_addr,
            encode_endpoint_addrs, extract_known_ports, is_global_ip, list_peers, load_local_node,
            sanitize_addrs, save_local_public_addrs, self_peer_info, upsert_peer_if_gen_with_live,
        },
        portmap::{
            PortMapLease, PortMapView, acquire_port_mapping, release_port_mapping,
            renew_port_mapping,
        },
        punch::{
            Nat4DirectHub, Nat4DirectTransport, NatFilterLevel, PunchAnswer, PunchOffer,
            is_nat4_addr,
        },
        relay::{ClusterPathSelector, PeerRelayHub, PeerRelayTransport, format_peer_relay_addr},
        stun::{
            PrivateWitness, WitnessBindMode, WitnessEchoReq, WitnessEchoResp, WitnessKind,
            WitnessOpenReq, WitnessOpenResp, await_cross_ip_witness_echo,
            probe_filter_port_change_v4, probe_public_ips, probe_single_private_witness_v4,
            send_cross_ip_witness_echo, serve_dual_port_witness,
        },
        sync::SyncEngine,
    },
    store::Db,
};

pub const CLUSTER_ALPN: &[u8] = b"mygo/cluster/1";
pub const CAP_ALPN: &[u8] = b"mygo/cap/1";
pub const EXEC_ALPN: &[u8] = b"mygo/exec/1";
const JOIN_ALPN: &[u8] = b"mygo/join/1";
pub const CLUSTER_WIRE_VERSION: u16 = 18;
const MAX_WITNESS_SESSIONS: usize = 4;
const MAX_JOIN_PROXY_SESSIONS: usize = 4;
const INCOMPATIBLE_WIRE: &str = "incompatible wire version; upgrade all nodes";
const MAX_CAP_CONNS_PER_PEER: usize = 4;
const MAX_EXEC_CONNS_PER_PEER: usize = 2;
const HANDSHAKE_MAX_BYTES: usize = 512 * 1024;
const ADMISSION_MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_ACTIVE_TICKETS: usize = 64;
const MAX_ADMISSION_PROOF_EVENTS: usize = 32;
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
enum AuthMsg {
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

pub struct ActiveTicket {
    pub ticket_id: String,
    pub cluster_id: String,
    pub membership_gen: i64,
    pub ticket_secret: Zeroizing<[u8; 32]>,
    pub enroll_seed: Zeroizing<[u8; 32]>,
    pub auth_body_bytes: Vec<u8>,
    pub admin_sig: TaggedSig,
    pub preset: AclPreset,
    pub acl: NodeAcl,
    pub node_expires_at: Option<i64>,
    pub ticket_expires_at: i64,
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
    pub nat4_profile: Option<String>,
    pub nat_filter: Option<&'static str>,
    pub witness_capable: bool,
    pub port_map: Option<PortMapView>,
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
    pub nat4_strategy: Option<String>,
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

fn path_is_nat4(addr: &TransportAddr) -> bool {
    matches!(addr, TransportAddr::Custom(c) if is_nat4_addr(c))
}

fn format_transport_addr(
    addr: &TransportAddr,
    punch_hub: &Nat4DirectHub,
) -> (&'static str, String) {
    match addr {
        TransportAddr::Ip(sa) => ("direct", sa.to_string()),
        TransportAddr::Relay(url) => ("relay", url.to_string()),
        TransportAddr::Custom(c) => {
            if let Some(via) = format_peer_relay_addr(c) {
                ("peer_relay", via)
            } else if is_nat4_addr(c) {
                (
                    "direct_nat4",
                    punch_hub
                        .format_addr(c)
                        .unwrap_or_else(|| format!("nat4:{c:?}")),
                )
            } else {
                ("custom", format!("{c:?}"))
            }
        }
        _ => ("other", format!("{addr:?}")),
    }
}

fn conn_ip_remote_addr(conn: &Connection, global_only: bool) -> Option<SocketAddr> {
    let mut fallback = None;
    for p in conn.paths().iter() {
        if let TransportAddr::Ip(sa) = p.remote_addr()
            && (!global_only || is_global_ip(sa.ip()))
        {
            if p.is_selected() {
                return Some(*sa);
            }
            fallback.get_or_insert(*sa);
        }
    }
    fallback
}

fn conn_direct_remote_addr(conn: &Connection) -> Option<SocketAddr> {
    conn_ip_remote_addr(conn, false)
}

fn conn_global_remote_addr(conn: &Connection) -> Option<SocketAddr> {
    conn_ip_remote_addr(conn, true)
}

fn ticket_mac_input(ticket_id: &str, transcript: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + ticket_id.len());
    out.extend_from_slice(ticket_id.as_bytes());
    out.push(0);
    out.extend_from_slice(transcript);
    out
}

fn conn_direct_rtt_ms(conn: &Connection) -> Option<f64> {
    let mut best: Option<f64> = None;
    for p in conn.paths().iter() {
        if p.is_ip() || path_is_nat4(p.remote_addr()) {
            let ms = round2(p.stats().rtt.as_secs_f64() * 1000.0);
            if p.is_selected() {
                return Some(ms);
            }
            best = Some(best.map_or(ms, |cur| cur.min(ms)));
        }
    }
    best
}

fn conn_selected_rtt_ms(conn: &Connection) -> f64 {
    for p in conn.paths().iter() {
        if p.is_selected() {
            return p.stats().rtt.as_secs_f64() * 1000.0;
        }
    }
    let min_ms = conn
        .paths()
        .iter()
        .map(|p| p.stats().rtt.as_secs_f64() * 1000.0)
        .fold(f64::INFINITY, f64::min);
    if min_ms.is_finite() { min_ms } else { 150.0 }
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

fn format_self_net_report(
    r: &NetReport,
    nat4_profile: Option<String>,
    nat_filter: Option<&'static str>,
    witness_capable: bool,
    port_map: Option<PortMapView>,
) -> SelfNetReport {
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
        nat4_profile,
        nat_filter,
        witness_capable,
        port_map,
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
    cluster_id: String,
    root_pubkey: Option<TaggedPubKey>,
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
    portmap_v4: Option<SocketAddr>,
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
    local_iroh_id: String,
    config: crate::cluster::ClusterConfig,
    auth: Mutex<NetAuthState>,
    active_tickets: Mutex<HashMap<String, ActiveTicket>>,
    membership_gen_fast: AtomicI64,
    local_node_id: String,
    relay_hub: Arc<PeerRelayHub>,
    punch_hub: Arc<Nat4DirectHub>,
    portmap_lease: Mutex<Option<PortMapLease>>,
    portmap_wake: Notify,
    nat1_probe_wake: Notify,
    direct_public_v4: Mutex<Option<Ipv4Addr>>,
    verified_nat1_ip: Mutex<Option<Ipv4Addr>>,
    known_public_witness_peers: Mutex<HashSet<String>>,
    witness_sem: Arc<Semaphore>,
    join_proxy_sem: Arc<Semaphore>,
    echo_rate: Mutex<HashMap<String, std::time::Instant>>,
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

fn encode_auth(msg: &AuthMsg) -> Result<Vec<u8>> {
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

async fn write_auth(send: &mut SendStream, msg: &AuthMsg) -> Result<()> {
    send.write_all(&encode_auth(msg)?)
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

async fn read_raw_auth_frame(recv: &mut RecvStream, max_bytes: usize) -> Result<Vec<u8>> {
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
        let secret_key = local.iroh_secret_key_obj();
        let local_iroh_id = secret_key.public().to_string();
        let relay_hub = PeerRelayHub::new(secret_key.public());
        let punch_hub = Nat4DirectHub::new();
        Arc::new(Self {
            db,
            endpoint: OnceCell::new(),
            secret_key,
            local_iroh_id,
            config,
            membership_gen_fast: AtomicI64::new(local.membership_gen),
            auth: Mutex::new(NetAuthState {
                cluster_id: local.cluster_id,
                root_pubkey: local.root_pubkey,
                membership_gen: local.membership_gen,
                gen_cancel,
            }),
            active_tickets: Mutex::default(),
            local_node_id: local.node_id,
            relay_hub,
            punch_hub,
            portmap_lease: Mutex::default(),
            portmap_wake: Notify::new(),
            nat1_probe_wake: Notify::new(),
            direct_public_v4: Mutex::default(),
            verified_nat1_ip: Mutex::default(),
            known_public_witness_peers: Mutex::default(),
            witness_sem: Arc::new(Semaphore::new(MAX_WITNESS_SESSIONS)),
            join_proxy_sem: Arc::new(Semaphore::new(MAX_JOIN_PROXY_SESSIONS)),
            echo_rate: Mutex::default(),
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

    async fn apply_stun_addr(&self, endpoint: &Endpoint, sa: SocketAddr) {
        let is_v4 = sa.is_ipv4();
        let prev = {
            let mut st = self.external_addrs.lock().unwrap();
            let has_peer = if is_v4 {
                st.peer_v4.is_some()
            } else {
                st.peer_v6.is_some()
            };
            let stun_slot = if is_v4 {
                &mut st.stun_v4
            } else {
                &mut st.stun_v6
            };
            if has_peer || *stun_slot == Some(sa) {
                None
            } else {
                Some(stun_slot.replace(sa))
            }
        };
        if let Some(old_opt) = prev {
            if let Some(old) = old_opt {
                let _ = endpoint.remove_external_addr(&old).await;
            }
            endpoint.add_external_addr(sa).await;
            let has_persisted = self
                .external_addrs
                .lock()
                .unwrap()
                .persisted
                .iter()
                .any(|a| a.is_ipv4() == is_v4);
            if !has_persisted {
                self.persist_public_addr_if_matching_port(endpoint, sa)
                    .await;
            }
        }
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
            let has_global = |want_v4: bool| {
                cur_addr
                    .ip_addrs()
                    .any(|sa| sa.is_ipv4() == want_v4 && is_global_ip(sa.ip()))
            };
            let need_v4 = v4_port.is_some() && !has_global(true);
            let need_v6 = v6_port.is_some() && !has_global(false);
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
                self.apply_stun_addr(&endpoint, SocketAddr::new(ip.into(), port))
                    .await;
            }
            if let (Some(ip), Some(port)) = (found_v6, v6_port) {
                self.apply_stun_addr(&endpoint, SocketAddr::new(ip.into(), port))
                    .await;
            }
        }
    }

    async fn net_report_watch_loop(self: Arc<Self>, endpoint: Endpoint) {
        use iroh::Watcher as _;
        let mut watcher = endpoint.net_report();
        let mut last_v4 = None;
        let mut last_varies = None;
        if let Some(ref rep) = watcher.get() {
            last_v4 = rep.global_v4.map(|a| *a.ip());
            last_varies = rep.mapping_varies_by_dest_ipv4;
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
                let cur_v4 = rep.global_v4.map(|a| *a.ip());
                let cur_varies = rep.mapping_varies_by_dest_ipv4;
                if cur_v4 != last_v4 || cur_varies != last_varies {
                    last_v4 = cur_v4;
                    last_varies = cur_varies;
                    *self.verified_nat1_ip.lock().unwrap() = None;
                    self.punch_hub.on_network_change();
                    self.portmap_wake.notify_one();
                    self.nat1_probe_wake.notify_one();
                }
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
        let port_map = self
            .portmap_lease
            .lock()
            .unwrap()
            .as_ref()
            .map(PortMapLease::view);
        Some(format_self_net_report(
            &rep,
            self.punch_hub.cached_profile_label(),
            self.punch_hub.filter_level().map(NatFilterLevel::as_str),
            self.witness_capability().is_some(),
            port_map,
        ))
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
        let mut has_nat4 = false;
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
            let (kind, addr) = format_transport_addr(p.remote_addr(), &self.punch_hub);
            let local_addr = format_local_addr(p.local_addr()).or_else(|| match p.remote_addr() {
                TransportAddr::Custom(c) if is_nat4_addr(c) => self.punch_hub.local_addr_for(c),
                _ => None,
            });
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
            } else if kind == "direct_nat4" {
                has_nat4 = true;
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
            Some("direct_nat4") => "direct_nat4",
            Some("relay") => "relay",
            Some("peer_relay") => "peer_relay",
            _ if (has_direct || has_nat4) && (has_relay || has_peer_relay) => "mixed",
            _ if has_direct => "direct",
            _ if has_nat4 => "direct_nat4",
            _ if has_relay => "relay",
            _ if has_peer_relay => "peer_relay",
            _ => "unknown",
        };
        let nat4_strategy = if has_nat4 {
            self.punch_hub
                .peer_strategy(entry.conn.remote_id())
                .map(ToOwned::to_owned)
        } else {
            None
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
            nat4_strategy,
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
        self.endpoint().map_or_else(
            || EndpointAddr::new(self.secret_key.public()),
            Endpoint::addr,
        )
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
        let mut out: Vec<String> = ep
            .bound_sockets()
            .into_iter()
            .map(|s| s.to_string())
            .collect();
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

    pub fn local_cap_ceiling(&self) -> &LocalCapCeiling {
        &self.config.cap_ceiling
    }

    pub fn register_active_ticket(&self, ticket: ActiveTicket) -> Result<()> {
        let now = crate::utc::now_ms();
        let mut map = self.active_tickets.lock().unwrap();
        map.retain(|_, t| t.ticket_expires_at > now);
        if map.len() >= MAX_ACTIVE_TICKETS {
            return Err(Error::conflict("too many active enrollment tickets"));
        }
        map.insert(ticket.ticket_id.clone(), ticket);
        Ok(())
    }

    pub fn active_ticket_count(&self) -> usize {
        let now = crate::utc::now_ms();
        let mut map = self.active_tickets.lock().unwrap();
        map.retain(|_, t| t.ticket_expires_at > now);
        map.len()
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
            .map(|(_, entry)| entry.conn.remote_id().to_string())
            .collect();
        ids.sort();
        ids
    }

    fn with_active_peer<R>(&self, node_id: &str, f: impl FnOnce(&PeerEntry) -> R) -> Option<R> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        peers
            .get(node_id)
            .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
            .map(f)
    }

    pub fn peer_direct_rtt(&self, node_id: &str) -> Option<f64> {
        self.with_active_peer(node_id, |e| conn_direct_rtt_ms(&e.conn))
            .flatten()
    }

    fn peer_direct_rtt_by_iroh(&self, iroh_id: &str) -> Option<f64> {
        let current_gen = self.membership_gen();
        let peers = self.peers.lock().unwrap();
        let entry = peers.values().find(|e| {
            e.membership_gen == current_gen
                && e.conn.close_reason().is_none()
                && e.conn.remote_id().to_string() == iroh_id
        })?;
        conn_direct_rtt_ms(&entry.conn)
    }

    fn peer_iroh_id(&self, node_id: &str) -> Option<String> {
        self.with_active_peer(node_id, |e| e.conn.remote_id().to_string())
    }

    pub fn peer_direct_remote_addr(&self, node_id: &str) -> Option<SocketAddr> {
        self.with_active_peer(node_id, |e| conn_direct_remote_addr(&e.conn))
            .flatten()
    }

    pub fn peer_global_remote_addr(&self, node_id: &str) -> Option<SocketAddr> {
        self.with_active_peer(node_id, |e| conn_global_remote_addr(&e.conn))
            .flatten()
    }

    pub fn update_peer_helpers(
        &self,
        helper_node_id: &str,
        direct_iroh_peers: Vec<String>,
    ) -> bool {
        let Some(helper_iroh_id) = self.peer_iroh_id(helper_node_id) else {
            return false;
        };
        if self.peer_direct_rtt(helper_node_id).is_none() {
            self.relay_hub.remove_helper(&helper_iroh_id);
            return false;
        }
        let online_irohs: HashSet<String> = {
            let current_gen = self.membership_gen();
            let peers = self.peers.lock().unwrap();
            peers
                .values()
                .filter(|e| e.membership_gen == current_gen && e.conn.close_reason().is_none())
                .map(|e| e.conn.remote_id().to_string())
                .collect()
        };
        let has_offline_target = direct_iroh_peers
            .iter()
            .any(|id| id != &self.local_iroh_id && !online_irohs.contains(id));
        self.relay_hub
            .update_helper_targets(&helper_iroh_id, direct_iroh_peers);
        has_offline_target
    }

    async fn build_dial_addr(
        &self,
        peer: &PeerInfo,
        include_peer_relay: bool,
    ) -> Result<EndpointAddr> {
        let mut addr = decode_endpoint_addr(&peer.iroh_endpoint_id, &peer.addrs)?;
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
            if let Ok(peer_ep) = peer.iroh_endpoint_id.parse::<EndpointId>()
                && let Some(nat4_addr) = self.punch_hub.active_addr_for_peer(peer_ep)
            {
                addr = addr.with_addrs([TransportAddr::Custom(nat4_addr)]);
            }
            let relay_addrs = self
                .relay_hub
                .pick_relay_addrs(&peer.iroh_endpoint_id, |h| self.peer_direct_rtt_by_iroh(h));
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

    pub(super) fn auth_context(&self) -> (i64, String, Option<TaggedPubKey>, CancellationToken) {
        let st = self.auth.lock().unwrap();
        (
            st.membership_gen,
            st.cluster_id.clone(),
            st.root_pubkey.clone(),
            st.gen_cancel.clone(),
        )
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
        self.with_active_peer(node_id, |_| ()).is_some()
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

    fn notify_peer_offline(&self, node_id: &str, remote_ep: Option<EndpointId>) {
        self.clear_aux_for_peer(AuxKind::Cap, node_id, 3, b"peer offline");
        self.clear_aux_for_peer(AuxKind::Exec, node_id, 3, b"peer offline");
        if let Some(ep) = remote_ep {
            self.relay_hub.unregister_peer(&ep.to_string());
        }
        self.punch_hub.unregister_peer(node_id, remote_ep);
        self.known_public_witness_peers
            .lock()
            .unwrap()
            .remove(node_id);
        self.connected_peers.lock().unwrap().peers.remove(node_id);
        self.peer_rpc_sems.remove(node_id);
        let plane = self
            .exec_plane
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade);
        if let Some(plane) = plane {
            plane.on_peer_offline(node_id);
        }
    }

    pub fn wake_dialer(&self) {
        if self.endpoint().is_some() {
            self.dial_wake.notify_one();
        }
    }

    pub fn switch_membership(
        &self,
        new_gen: i64,
        cluster_id: String,
        root_pubkey: Option<TaggedPubKey>,
    ) {
        let old_cancel = {
            let mut st = self.auth.lock().unwrap();
            st.cluster_id = cluster_id;
            st.root_pubkey = root_pubkey;
            st.membership_gen = new_gen;
            self.membership_gen_fast.store(new_gen, Ordering::Release);
            std::mem::replace(&mut st.gen_cancel, self.stopping.child_token())
        };
        old_cancel.cancel();
        self.active_tickets.lock().unwrap().clear();
        let entries: Vec<PeerEntry> = self.peers.lock().unwrap().drain().map(|(_, v)| v).collect();
        for entry in entries {
            entry.conn.close(2u32.into(), b"cluster changed");
        }
        self.drain_aux_all(AuxKind::Cap, 2, b"cluster changed");
        self.drain_aux_all(AuxKind::Exec, 2, b"cluster changed");
        self.relay_hub.clear_all();
        self.punch_hub.clear_all();
        self.known_public_witness_peers.lock().unwrap().clear();
        *self.verified_nat1_ip.lock().unwrap() = None;
        self.dialing.lock().unwrap().clear();
        self.peer_rpc_sems.clear();
        self.connected_peers.lock().unwrap().peers.clear();
        let plane = self
            .exec_plane
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade);
        if let Some(plane) = plane {
            plane.on_membership_switched();
        }
        self.dial_wake.notify_one();
    }

    pub fn disconnect_peer(&self, node_id: &str) {
        let ep = if let Some(entry) = self.peers.lock().unwrap().remove(node_id) {
            let ep = entry.conn.remote_id();
            entry.conn.close(3u32.into(), b"peer removed");
            Some(ep)
        } else {
            None
        };
        self.notify_peer_offline(node_id, ep);
    }

    pub fn disconnect_all_peers(&self, reason: &[u8]) {
        let entries: Vec<(String, PeerEntry)> = self.peers.lock().unwrap().drain().collect();
        for (nid, entry) in entries {
            let ep = entry.conn.remote_id();
            entry.conn.close(3u32.into(), reason);
            self.notify_peer_offline(&nid, Some(ep));
        }
        self.drain_aux_all(AuxKind::Cap, 3, reason);
        self.drain_aux_all(AuxKind::Exec, 3, reason);
    }

    pub async fn shutdown(&self) {
        self.stopping.cancel();
        self.auth.lock().unwrap().gen_cancel.cancel();
        self.active_tickets.lock().unwrap().clear();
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
        self.punch_hub.clear_all();
        self.known_public_witness_peers.lock().unwrap().clear();
        *self.verified_nat1_ip.lock().unwrap() = None;
        let active_lease = self.portmap_lease.lock().unwrap().take();
        if let Some(lease) = active_lease {
            release_port_mapping(&lease).await;
        }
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
            let (mgen, cluster_id, _, gen_cancel) = self.auth_context();
            if cluster_id.is_empty() {
                tokio::select! {
                    _ = self.stopping.cancelled() => return,
                    _ = endpoint.closed() => return,
                    _ = self.dial_wake.notified() => (),
                    _ = tokio::time::sleep(RECONNECT_INTERVAL) => (),
                }
                continue;
            }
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
                if peer.node_id == self.local_node_id
                    || peer.iroh_endpoint_id.is_empty()
                    || self.is_peer_online(&peer.node_id)
                {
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
        if peer.node_id == self.local_node_id
            || peer.iroh_endpoint_id.is_empty()
            || self.is_peer_online(&peer.node_id)
        {
            return Ok(());
        }
        let (mgen, cluster_id, root_pubkey, gen_cancel) = self.auth_context();
        let Some(root_pk) = root_pubkey else {
            return Ok(());
        };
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
        let remote_ep = conn.remote_id().to_string();
        if remote_ep != peer.iroh_endpoint_id {
            conn.close(1u32.into(), b"endpoint id mismatch");
            return Err(Error::bad("peer transport identity mismatch"));
        }
        let res = tokio::select! {
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return Err(Error::conflict("membership changed during handshake"));
            }
            r = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_outbound(
                    &conn,
                    CLUSTER_ALPN,
                    &cluster_id,
                    &root_pk,
                    Some(&peer.node_id),
                    b"mygo-auth-srv",
                    b"mygo-auth-cli",
                ),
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
                    *nid != &self.local_node_id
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

    pub(super) async fn request_ticket_admission(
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

    async fn handle_incoming_conn(self: Arc<Self>, conn: Connection) {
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
                super::identity::assert_membership_gen(&s.conn, generation)?;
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

    async fn sign_node_transcript(
        &self,
        label: &'static [u8],
        transcript: [u8; 32],
    ) -> Result<TaggedSig> {
        let key = self.db.node_key.clone();
        super::crypto::run_crypto(move || key.sign(label, &transcript)).await
    }

    async fn verify_transcript(
        key: TaggedPubKey,
        label: &'static [u8],
        transcript: [u8; 32],
        sig: TaggedSig,
    ) -> Result<()> {
        super::crypto::run_crypto(move || verify_tagged(&key, label, &transcript, &sig)).await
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
    async fn authenticate_outbound(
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

    async fn authenticate_inbound(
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

    async fn admit_joining_peer(self: Arc<Self>, conn: Connection) {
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
            || target_node_id == self.local_node_id
            || !is_valid_node_id(&target_node_id)
        {
            reject_proxy(send, "invalid join proxy target").await;
            return;
        }
        let ceiling = self.local_cap_ceiling().clone();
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
        let Ok(hdr) = SyncEngine::encode_join_proxy_header(joiner_conn.remote_id().to_string())
        else {
            reject_proxy(send, "failed encoding join proxy header").await;
            return;
        };
        if tokio::time::timeout(
            Duration::from_secs(3),
            write_framed_chunks(&mut up_send, Bytes::from(hdr), Bytes::new(), "join-proxy"),
        )
        .await
        .is_err()
        {
            reject_proxy(send, "timed out writing join proxy header").await;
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
            || client_node_id == self.local_node_id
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
                        super::identity::assert_membership_gen(tx, mgen)?;
                        tx.tick_hlc()
                    })
                })
                .await?;
            let admit_ev = super::crypto::run_crypto(move || {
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
            let ceiling = self.local_cap_ceiling().clone();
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
        let (mgen, _, _, gen_cancel) = self.auth_context();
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
        let (mgen, cluster_id, root_pubkey, gen_cancel) = self.auth_context();
        let Some(root_pk) = root_pubkey else {
            return Err("node is not in a cluster".into());
        };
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
        if conn.remote_id().to_string() != peer.iroh_endpoint_id {
            conn.close(1u32.into(), b"endpoint id mismatch");
            return Err("peer transport identity mismatch".into());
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
                self.authenticate_outbound(
                    &conn,
                    kind.alpn(),
                    &cluster_id,
                    &root_pk,
                    Some(&peer.node_id),
                    srv_label,
                    cli_label,
                ),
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
        let remote_ep = conn.remote_id();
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
                    if !crate::cluster::identity::is_peer_active_in_gov(
                        tx.conn,
                        &remote_peer.node_id,
                    )? {
                        return Err(Error::bad("peer revoked"));
                    }
                    let now = crate::utc::now_ms();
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
                let upgrades_to_direct =
                    conn_direct_rtt_ms(&prev.conn).is_none() && conn_direct_rtt_ms(&conn).is_some();
                if !upgrades_to_direct && prev.is_outbound != is_outbound {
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
                    connected_since: crate::utc::now_ms(),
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
                                    let ceiling = n.local_cap_ceiling().clone();
                                    let allow_relay = n
                                        .db
                                        .call(move |s| {
                                            Ok(gov::self_effective_acl(&s.conn, &ceiling)?.allow_relay)
                                        })
                                        .await
                                        .unwrap_or(false);
                                    if !allow_relay {
                                        return;
                                    }
                                    hub.handle_incoming_uni(remote_ep, recv, rc, move |target| {
                                        n.peer_direct_rtt_by_iroh(target).is_some()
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
                net.notify_peer_offline(&reader_remote, Some(remote_ep));
            }
        });

        let plane = self
            .exec_plane
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade);
        if let Some(plane) = plane {
            plane.on_peer_connected(remote_id).await;
        }
    }

    async fn punch_upgrade_loop(self: Arc<Self>, endpoint: Endpoint) {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = tick.tick() => {}
            }
            let current_gen = self.membership_gen();
            let now_ms = crate::utc::now_ms();
            let candidates: Vec<(String, EndpointId, f64, u16)> = {
                let peers = self.peers.lock().unwrap();
                let mut out = Vec::new();
                for (node_id, entry) in peers.iter() {
                    if entry.membership_gen != current_gen
                        || entry.conn.close_reason().is_some()
                        || self.local_node_id >= *node_id
                        || now_ms.saturating_sub(entry.connected_since) < 5_000
                    {
                        continue;
                    }
                    if conn_direct_rtt_ms(&entry.conn).is_some() {
                        continue;
                    }
                    let peer_ep = entry.conn.remote_id();
                    if let Some(round) = self.punch_hub.can_attempt_peer(node_id, peer_ep) {
                        out.push((
                            node_id.clone(),
                            peer_ep,
                            conn_selected_rtt_ms(&entry.conn),
                            round,
                        ));
                    }
                }
                out
            };
            for (peer_node_id, peer_ep, rtt_ms, round) in candidates {
                let net = self.clone();
                let ep = endpoint.clone();
                self.tasks.spawn(async move {
                    net.initiate_nat4_punch(&ep, peer_node_id, peer_ep, rtt_ms, round)
                        .await;
                });
            }
        }
    }

    async fn initiate_nat4_punch(
        self: &Arc<Self>,
        endpoint: &Endpoint,
        peer_node_id: String,
        peer_ep: EndpointId,
        current_rtt_ms: f64,
        round: u16,
    ) {
        let Some(sync) = self
            .handler
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
        else {
            return;
        };
        let (_, _, _, gen_cancel) = self.auth_context();
        let private_witnesses = self
            .gather_private_witnesses(Some(&peer_node_id), false)
            .await;
        let Some((own_sock, mut own_profile, sampled_at)) = self
            .punch_hub
            .sample_fresh_for_punch(peer_ep, round, &private_witnesses)
            .await
        else {
            self.punch_hub
                .record_attempt_result(&peer_node_id, false, None);
            return;
        };

        let mut rand_buf = [0u8; 28];
        if getrandom::fill(&mut rand_buf).is_err() {
            self.punch_hub
                .record_attempt_result(&peer_node_id, false, None);
            return;
        }
        let mut session_id = u64::from_be_bytes(rand_buf[0..8].try_into().unwrap());
        if session_id == 0 {
            session_id = 1;
        }
        let punch_token: [u8; 16] = rand_buf[8..24].try_into().unwrap();
        let seed = u32::from_be_bytes(rand_buf[24..28].try_into().unwrap());

        let half_rtt_ms = ((current_rtt_ms / 2.0).round() as u64).clamp(15, 350);
        let lead_ms = 60u64;
        let start_delay_ms = (half_rtt_ms + lead_ms) as u16;
        own_profile.sample_age_ms =
            sampled_at.elapsed().as_millis().min(u128::from(u16::MAX)) as u16;
        own_profile.cgnat_wan = self.local_cgnat_wan();

        let offer = PunchOffer {
            session_id,
            punch_token,
            round,
            seed,
            start_delay_ms,
            profile: own_profile.clone(),
        };

        let ans = match sync.send_punch_offer_rpc(&peer_node_id, offer).await {
            Ok(a) => a,
            Err(err) => {
                tracing::debug!(peer = %peer_node_id, error = %err, "NAT4 PunchOffer RPC failed");
                self.punch_hub
                    .record_attempt_result(&peer_node_id, false, None);
                return;
            }
        };
        if !ans.accepted {
            tracing::debug!(
                peer = %peer_node_id,
                reason = ans.reject_reason.as_deref().unwrap_or("rejected"),
                "NAT4 PunchOffer declined by peer"
            );
            self.punch_hub
                .record_attempt_result(&peer_node_id, false, None);
            return;
        }
        let Some(mut peer_profile) = ans.profile.filter(|p| p.validate()) else {
            self.punch_hub
                .record_attempt_result(&peer_node_id, false, None);
            return;
        };
        peer_profile.sample_age_ms = peer_profile
            .sample_age_ms
            .saturating_add(half_rtt_ms as u16);

        let peer_learned_at = std::time::Instant::now();
        let start_at = tokio::time::Instant::now() + Duration::from_millis(lead_ms);
        let sidecar_target = if own_profile.cgnat_wan.is_some() {
            peer_profile.cgnat_wan_addr()
        } else {
            None
        };
        tracing::info!(
            peer = %peer_node_id,
            own = %own_profile.label(),
            remote = %peer_profile.label(),
            cgnat_sidecar = ?sidecar_target,
            round,
            "starting coordinated NAT4 UDP hole punch"
        );

        let race_cancel = gen_cancel.child_token();
        let punch_cancel = race_cancel.clone();
        let punch_fut = async {
            let outcome = self
                .punch_hub
                .clone()
                .run_punch(
                    peer_ep,
                    session_id,
                    punch_token,
                    true,
                    round,
                    seed,
                    start_at,
                    own_sock,
                    own_profile,
                    peer_profile,
                    peer_learned_at,
                    punch_cancel,
                    &self.tasks,
                )
                .await?;
            tracing::info!(
                peer = %peer_node_id,
                remote = %outcome.remote,
                local = %outcome.local,
                strategy = outcome.strategy,
                "NAT4 UDP hole punched; upgrading QUIC connection"
            );
            match self
                .upgrade_peer_to_addr(
                    endpoint,
                    &peer_node_id,
                    peer_ep,
                    TransportAddr::Custom(outcome.nat4_addr),
                    "NAT4",
                )
                .await
            {
                Ok(()) => Some(outcome.strategy),
                Err(err) => {
                    tracing::debug!(
                        peer = %peer_node_id,
                        strategy = outcome.strategy,
                        error = %err,
                        "NAT4 QUIC upgrade dial failed; keeping existing relay connection"
                    );
                    None
                }
            }
        };

        // Same-CGNAT-pool 100.64.0.0/10 sidecar race: deliberately delayed +50ms after punch start
        // so it never perturbs public +1 port prediction; if the ISP permits intra-pool traffic,
        // whoever connects first wins and cancels the other branch immediately.
        let sidecar_fut = async {
            let Some(cgnat_sa) = sidecar_target else {
                std::future::pending::<()>().await;
                return false;
            };
            tokio::select! {
                _ = race_cancel.cancelled() => return false,
                _ = tokio::time::sleep_until(start_at + Duration::from_millis(50)) => {}
            }
            match self
                .upgrade_peer_to_addr(
                    endpoint,
                    &peer_node_id,
                    peer_ep,
                    TransportAddr::Ip(SocketAddr::V4(cgnat_sa)),
                    "CGNAT sidecar",
                )
                .await
            {
                Ok(()) => {
                    tracing::info!(
                        peer = %peer_node_id,
                        cgnat = %cgnat_sa,
                        "CGNAT 100.64.0.0/10 intra-pool sidecar direct connection succeeded"
                    );
                    true
                }
                Err(err) => {
                    tracing::debug!(
                        peer = %peer_node_id,
                        cgnat = %cgnat_sa,
                        error = %err,
                        "CGNAT 100.64.0.0/10 sidecar did not connect; continuing public NAT4 punch"
                    );
                    // Yield forever so the public NAT4 punch branch completes without interruption.
                    std::future::pending::<()>().await;
                    false
                }
            }
        };

        tokio::pin!(punch_fut);
        tokio::pin!(sidecar_fut);
        let winner = tokio::select! {
            biased;
            ok = &mut sidecar_fut => {
                if ok {
                    race_cancel.cancel();
                    Some("cgnat_sidecar")
                } else {
                    None
                }
            }
            res = &mut punch_fut => {
                race_cancel.cancel();
                res
            }
        };

        match winner {
            Some(strat) => {
                self.punch_hub
                    .record_attempt_result(&peer_node_id, true, Some(strat));
            }
            None => {
                tracing::debug!(peer = %peer_node_id, round, "NAT4 UDP hole punch round did not lock");
                self.punch_hub
                    .record_attempt_result(&peer_node_id, false, None);
            }
        }
    }

    pub(crate) async fn handle_punch_offer(
        self: &Arc<Self>,
        from_peer: &str,
        offer: PunchOffer,
    ) -> PunchAnswer {
        let reject = |reason: &str| PunchAnswer {
            accepted: false,
            profile: None,
            reject_reason: Some(reason.to_owned()),
        };
        if self.config.local_only {
            return reject("local_only");
        }
        if offer.session_id == 0 || offer.start_delay_ms > 2000 || !offer.profile.validate() {
            return reject("invalid_offer");
        }
        let offer_rx_at = std::time::Instant::now();
        let (_, _, _, gen_cancel) = self.auth_context();
        let Some((peer_ep, already_direct)) = self.with_active_peer(from_peer, |e| {
            (e.conn.remote_id(), conn_direct_rtt_ms(&e.conn).is_some())
        }) else {
            return reject("peer_not_active");
        };
        if already_direct {
            return reject("already_direct");
        }
        let private_witnesses = self.gather_private_witnesses(Some(from_peer), false).await;
        let Some((own_sock, mut own_profile, sampled_at)) = self
            .punch_hub
            .sample_fresh_for_punch(peer_ep, offer.round, &private_witnesses)
            .await
        else {
            return reject("stun_unavailable");
        };
        own_profile.sample_age_ms =
            sampled_at.elapsed().as_millis().min(u128::from(u16::MAX)) as u16;
        own_profile.cgnat_wan = self.local_cgnat_wan();
        let reply_profile = own_profile.clone();

        let start_at =
            tokio::time::Instant::now() + Duration::from_millis(u64::from(offer.start_delay_ms));
        let hub = self.punch_hub.clone();
        let tasks = self.tasks.clone();
        let peer_label = from_peer.to_owned();
        self.tasks.spawn(async move {
            if let Some(outcome) = hub
                .run_punch(
                    peer_ep,
                    offer.session_id,
                    offer.punch_token,
                    false,
                    offer.round,
                    offer.seed,
                    start_at,
                    own_sock,
                    own_profile,
                    offer.profile,
                    offer_rx_at,
                    gen_cancel,
                    &tasks,
                )
                .await
            {
                tracing::info!(
                    peer = %peer_label,
                    remote = %outcome.remote,
                    local = %outcome.local,
                    strategy = outcome.strategy,
                    "NAT4 UDP hole punched (responder ready for QUIC upgrade)"
                );
            }
        });

        PunchAnswer {
            accepted: true,
            profile: Some(reply_profile),
            reject_reason: None,
        }
    }

    fn local_cgnat_wan(&self) -> Option<([u8; 4], u16)> {
        self.portmap_lease
            .lock()
            .unwrap()
            .as_ref()
            .and_then(PortMapLease::cgnat_v4_addr)
            .map(|a| (a.ip().octets(), a.port()))
    }

    async fn upgrade_peer_to_addr(
        self: &Arc<Self>,
        endpoint: &Endpoint,
        peer_node_id: &str,
        peer_ep: EndpointId,
        target_addr: TransportAddr,
        label: &str,
    ) -> Result<()> {
        let (mgen, cluster_id, root_pubkey, gen_cancel) = self.auth_context();
        let Some(root_pk) = root_pubkey else {
            return Err(Error::bad("node not in cluster"));
        };
        let addr = EndpointAddr::new(peer_ep).with_addrs([target_addr]);
        let conn = tokio::select! {
            _ = gen_cancel.cancelled() => return Err(Error::conflict(format!("membership changed during {label} upgrade"))),
            res = tokio::time::timeout(Duration::from_secs(5), endpoint.connect(addr, CLUSTER_ALPN)) => {
                match res {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(e)) => return Err(Error::internal(format!("{label} connect failed: {e}"))),
                    Err(_) => return Err(Error::internal(format!("{label} connect timed out"))),
                }
            }
        };
        if conn.remote_id() != peer_ep {
            conn.close(1u32.into(), b"endpoint id mismatch");
            return Err(Error::bad("peer transport identity mismatch"));
        }
        let res = tokio::select! {
            _ = gen_cancel.cancelled() => {
                conn.close(2u32.into(), b"cluster changed");
                return Err(Error::conflict(format!("membership changed during {label} handshake")));
            }
            r = tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                self.authenticate_outbound(
                    &conn,
                    CLUSTER_ALPN,
                    &cluster_id,
                    &root_pk,
                    Some(peer_node_id),
                    b"mygo-auth-srv",
                    b"mygo-auth-cli",
                ),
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
                return Err(Error::internal(format!("{label} auth timed out")));
            }
        };
        self.record_observed_addr(observed.as_deref()).await;
        self.register_peer_conn(conn, remote_peer, true, mgen, gen_cancel)
            .await;
        Ok(())
    }

    async fn apply_portmap_addr(&self, endpoint: &Endpoint, sa: Option<SocketAddr>) {
        let prev = {
            let mut st = self.external_addrs.lock().unwrap();
            if st.portmap_v4 == sa {
                return;
            }
            let old = st.portmap_v4;
            st.portmap_v4 = sa;
            old
        };
        if let Some(old) = prev {
            let _ = endpoint.remove_external_addr(&old).await;
        }
        if let Some(new_sa) = sa {
            endpoint.add_external_addr(new_sa).await;
            self.persist_public_addr_if_matching_port(endpoint, new_sa)
                .await;
        }
    }

    async fn portmap_loop(self: Arc<Self>, endpoint: Endpoint) {
        // Brief settle so bound_sockets() and initial NIC routes are ready.
        tokio::select! {
            biased;
            _ = self.stopping.cancelled() => return,
            _ = endpoint.closed() => return,
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
        }

        loop {
            let (v4_port, v6_port) = endpoint_udp_ports(&endpoint);
            let current = self.portmap_lease.lock().unwrap().clone();
            let next = match current {
                Some(ref lease)
                    if lease.internal_v4_port == v4_port && lease.internal_v6_port == v6_port =>
                {
                    tokio::select! {
                        biased;
                        _ = self.stopping.cancelled() => return,
                        _ = endpoint.closed() => return,
                        res = renew_port_mapping(lease) => res,
                    }
                }
                _ => {
                    tokio::select! {
                        biased;
                        _ = self.stopping.cancelled() => return,
                        _ = endpoint.closed() => return,
                        res = acquire_port_mapping(v4_port, v6_port) => res,
                    }
                }
            };

            let wait = if let Some(lease) = next {
                let changed = self
                    .portmap_lease
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_none_or(|old| old.view() != lease.view());
                if changed {
                    tracing::info!(
                        protocol = lease.protocol,
                        external_v4 = ?lease.external_v4,
                        v4_global = lease.global_v4_addr().is_some(),
                        ipv6_pinhole = lease.ipv6_pinhole,
                        "router port mapping updated"
                    );
                }
                let global_v4 = lease.global_v4_addr();
                let wait = lease.renew_after;
                *self.portmap_lease.lock().unwrap() = Some(lease);
                self.apply_portmap_addr(&endpoint, global_v4).await;
                wait
            } else {
                *self.portmap_lease.lock().unwrap() = None;
                self.apply_portmap_addr(&endpoint, None).await;
                Duration::from_secs(300)
            };

            tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = self.portmap_wake.notified() => {
                    // Network changed: clear stale lease and re-acquire immediately.
                    *self.portmap_lease.lock().unwrap() = None;
                }
                _ = tokio::time::sleep(wait) => {}
            }
        }
    }

    async fn detect_direct_public_v4() -> Option<Ipv4Addr> {
        let sock = tokio::net::UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
            .await
            .ok()?;
        if sock
            .connect(SocketAddrV4::new(Ipv4Addr::new(223, 5, 5, 5), 53))
            .await
            .is_err()
            && sock
                .connect(SocketAddrV4::new(Ipv4Addr::new(1, 1, 1, 1), 53))
                .await
                .is_err()
        {
            return None;
        }
        match sock.local_addr().ok()?.ip() {
            IpAddr::V4(ip) if is_global_ip(IpAddr::V4(ip)) => Some(ip),
            _ => None,
        }
    }

    fn witness_capability(&self) -> Option<WitnessBindMode> {
        if self.config.local_only {
            return None;
        }
        let preferred_ports = self
            .bound_p2p_port()
            .and_then(|p| Some((p.checked_add(1)?, p.checked_add(2)?)));

        // 1. Explicit --cluster-public-addr global IPv4 (ideal for cloud VPSes with 1:1 EIP).
        for sa in &self.config.public_addrs {
            if let SocketAddr::V4(v4) = sa
                && is_global_ip(IpAddr::V4(*v4.ip()))
            {
                return Some(WitnessBindMode::PublicDirect {
                    ip: *v4.ip(),
                    preferred_ports,
                });
            }
        }
        // 2. Host NIC directly carries a global IPv4 (no NAT layer; dynamically refreshed every 60s).
        if let Some(ip) = *self.direct_public_v4.lock().unwrap()
            && is_global_ip(IpAddr::V4(ip))
        {
            return Some(WitnessBindMode::PublicDirect {
                ip,
                preferred_ports,
            });
        }
        // 3. Home/office router with genuine global IPv4 and mapped dual witness ports (PCP/NAT-PMP/UPnP).
        if let Some((ip, mapped)) = self
            .portmap_lease
            .lock()
            .unwrap()
            .as_ref()
            .and_then(PortMapLease::global_witness_v4)
        {
            return Some(WitnessBindMode::PortMapped {
                ip,
                local_ports: mapped.local,
                external_ports: mapped.external,
            });
        }
        // 4. Verified NAT1 (Full Cone: EIM + cross-IP EIF proven via cluster witnesses).
        //    Works even when iroh net_report is unavailable by falling back to verified_nat1_ip / peer_v4.
        if self.punch_hub.is_verified_nat1() {
            let mut nat1_ip = *self.verified_nat1_ip.lock().unwrap();
            if nat1_ip.is_none()
                && let Some(ep) = self.endpoint()
            {
                use iroh::Watcher as _;
                if let Some(rep) = ep.net_report().get()
                    && let Some(v4) = rep.global_v4
                    && is_global_ip(IpAddr::V4(*v4.ip()))
                {
                    nat1_ip = Some(*v4.ip());
                }
            }
            if nat1_ip.is_none()
                && let Some(SocketAddr::V4(v4)) = self.external_addrs.lock().unwrap().peer_v4
                && is_global_ip(IpAddr::V4(*v4.ip()))
            {
                nat1_ip = Some(*v4.ip());
            }
            if let Some(ip) = nat1_ip {
                return Some(WitnessBindMode::Nat1FullCone {
                    ip,
                    preferred_ports,
                });
            }
        }
        None
    }

    /// Ask up to 1 known `PublicIp` cluster peer for a short-lived witness socket so a verified
    /// `Nat1FullCone` node can open its own Full Cone mappings even when all public STUN servers are down.
    /// Strictly 1-hop DAG (`Nat1FullCone -> PublicIp`), so recursion is impossible.
    async fn gather_public_witness_helpers(
        &self,
        exclude_peer: Option<&str>,
    ) -> Vec<PrivateWitness> {
        let Some(sync) = self
            .handler
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
        else {
            return Vec::new();
        };
        let pub_peers: Vec<String> = {
            let known = self.known_public_witness_peers.lock().unwrap();
            let peers = self.peers.lock().unwrap();
            let current_gen = self.membership_gen();
            let mut list: Vec<(String, f64)> = known
                .iter()
                .filter(|nid| exclude_peer != Some(nid.as_str()))
                .filter_map(|nid| {
                    let e = peers.get(nid)?;
                    if e.membership_gen != current_gen || e.conn.close_reason().is_some() {
                        return None;
                    }
                    Some((nid.clone(), conn_selected_rtt_ms(&e.conn)))
                })
                .collect();
            list.sort_by(|a, b| a.1.total_cmp(&b.1));
            list.into_iter().take(2).map(|(nid, _)| nid).collect()
        };
        if pub_peers.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for pid in pub_peers {
            let mut token = [0u8; 16];
            if getrandom::fill(&mut token).is_err() {
                continue;
            }
            let req = WitnessOpenReq {
                token,
                ttl_ms: 2000,
                want_port_change_probe: false,
            };
            let Ok(Ok(resp)) = tokio::time::timeout(
                Duration::from_millis(650),
                sync.send_witness_open_rpc(&pid, req),
            )
            .await
            else {
                continue;
            };
            if resp.accepted
                && resp.witness_kind == WitnessKind::PublicIp
                && resp.port1 != 0
                && resp.port2 != 0
            {
                let ip = Ipv4Addr::from(resp.public_ip);
                if is_global_ip(IpAddr::V4(ip)) {
                    out.push(PrivateWitness {
                        peer_node_id: pid,
                        public_ip: ip,
                        port1: resp.port1,
                        port2: resp.port2,
                        token,
                        kind: WitnessKind::PublicIp,
                    });
                    break;
                }
            }
        }
        out
    }

    pub(crate) async fn handle_witness_open(
        &self,
        from_peer: &str,
        req: WitnessOpenReq,
    ) -> WitnessOpenResp {
        let reject = || WitnessOpenResp {
            accepted: false,
            public_ip: [0; 4],
            port1: 0,
            port2: 0,
            witness_kind: WitnessKind::PublicIp,
        };
        if self.config.local_only || !self.is_peer_online(from_peer) {
            return reject();
        }
        let Some(mode) = self.witness_capability() else {
            return reject();
        };
        let Ok(permit) = self.witness_sem.clone().try_acquire_owned() else {
            return reject();
        };
        let nat1_helpers = if matches!(mode, WitnessBindMode::Nat1FullCone { .. }) {
            self.gather_public_witness_helpers(Some(from_peer)).await
        } else {
            Vec::new()
        };
        let (_, _, _, gen_cancel) = self.auth_context();
        serve_dual_port_witness(mode, &nat1_helpers, req, permit, gen_cancel, &self.tasks).await
    }

    pub(crate) async fn handle_witness_echo(
        &self,
        from_peer: &str,
        req: WitnessEchoReq,
    ) -> WitnessEchoResp {
        let target_ip = Ipv4Addr::from(req.target_ip);
        if self.config.local_only
            || req.target_port == 0
            || !is_global_ip(IpAddr::V4(target_ip))
            || self.witness_capability().is_none()
        {
            return WitnessEchoResp { sent: false };
        }
        // Verify caller is an online peer and check its live direct IPv4 first.
        let Some(live_ip) = self.with_active_peer(from_peer, |e| {
            conn_ip_remote_addr(&e.conn, true).and_then(|sa| match sa {
                SocketAddr::V4(v4) => Some(*v4.ip()),
                SocketAddr::V6(_) => None,
            })
        }) else {
            return WitnessEchoResp { sent: false };
        };

        // Per-peer rate limit (1 echo / 3s).
        {
            let now = std::time::Instant::now();
            let mut map = self.echo_rate.lock().unwrap();
            if map.len() > 256 {
                map.retain(|_, ts| now.saturating_duration_since(*ts) < Duration::from_secs(30));
            }
            if let Some(&prev) = map.get(from_peer)
                && now.saturating_duration_since(prev) < Duration::from_secs(3)
            {
                return WitnessEchoResp { sent: false };
            }
            map.insert(from_peer.to_owned(), now);
        }

        // Anti-spoofing / anti-DDoS guard: `target_ip` MUST belong to `from_peer`.
        let ip_verified = if live_ip == Some(target_ip) {
            true
        } else {
            let pid = from_peer.to_owned();
            self.db
                .call(move |s| {
                    let peers = list_peers(&s.conn)?;
                    Ok(peers.into_iter().any(|p| {
                        p.node_id == pid
                            && p.addrs.iter().any(|a| {
                                a.strip_prefix("ip:")
                                    .and_then(|raw| raw.parse::<SocketAddr>().ok())
                                    .is_some_and(|sa| sa.ip() == IpAddr::V4(target_ip))
                            })
                    }))
                })
                .await
                .unwrap_or(false)
        };
        if !ip_verified {
            return WitnessEchoResp { sent: false };
        }

        let sent = send_cross_ip_witness_echo(
            SocketAddrV4::new(target_ip, req.target_port),
            req.token,
            req.req_id,
        )
        .await;
        WitnessEchoResp { sent }
    }

    async fn gather_private_witnesses(
        &self,
        exclude_peer: Option<&str>,
        want_port_change_probe: bool,
    ) -> Vec<PrivateWitness> {
        let Some(sync) = self
            .handler
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
        else {
            return Vec::new();
        };
        let current_gen = self.membership_gen();
        let mut candidates: Vec<(String, bool, f64)> = {
            let peers = self.peers.lock().unwrap();
            peers
                .iter()
                .filter(|(nid, e)| {
                    e.membership_gen == current_gen
                        && e.conn.close_reason().is_none()
                        && exclude_peer != Some(nid.as_str())
                })
                .map(|(nid, e)| {
                    let direct = conn_direct_rtt_ms(&e.conn).is_some();
                    let rtt = conn_selected_rtt_ms(&e.conn);
                    (nid.clone(), direct, rtt)
                })
                .collect()
        };
        if candidates.is_empty() {
            return Vec::new();
        }
        // Prefer direct lowest-RTT peers first (e.g. domestic Tencent Cloud VPS before overseas VPS).
        candidates.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.2.total_cmp(&b.2)));
        candidates.truncate(5);

        let futs = candidates.into_iter().map(|(pid, _, _)| {
            let sync = sync.clone();
            async move {
                let mut token = [0u8; 16];
                if getrandom::fill(&mut token).is_err() {
                    return None;
                }
                let req = WitnessOpenReq {
                    token,
                    ttl_ms: 5500,
                    want_port_change_probe,
                };
                let resp = tokio::time::timeout(
                    Duration::from_millis(1000),
                    sync.send_witness_open_rpc(&pid, req),
                )
                .await
                .ok()?
                .ok()?;
                if !resp.accepted || resp.port1 == 0 || resp.port2 == 0 || resp.port1 == resp.port2
                {
                    return None;
                }
                let pub_ip = Ipv4Addr::from(resp.public_ip);
                if !is_global_ip(IpAddr::V4(pub_ip)) {
                    return None;
                }
                Some(PrivateWitness {
                    peer_node_id: pid,
                    public_ip: pub_ip,
                    port1: resp.port1,
                    port2: resp.port2,
                    token,
                    kind: resp.witness_kind,
                })
            }
        });

        let results = futures_util::future::join_all(futs).await;
        let mut seen_ips = HashSet::new();
        let mut out = Vec::new();
        {
            let mut known_pub = self.known_public_witness_peers.lock().unwrap();
            for w in results.into_iter().flatten() {
                if w.kind == WitnessKind::PublicIp {
                    known_pub.insert(w.peer_node_id.clone());
                } else {
                    known_pub.remove(&w.peer_node_id);
                }
                if seen_ips.insert(w.public_ip) {
                    out.push(w);
                }
            }
        }
        // Prefer direct PublicIp peers ahead of Nat1FullCone peers, preserving RTT ordering within each tier.
        out.sort_by_key(|w| u8::from(w.kind != WitnessKind::PublicIp));
        out.truncate(3);
        out
    }

    async fn nat1_self_probe_loop(self: Arc<Self>, endpoint: Endpoint) {
        use iroh::Watcher as _;
        // Immediately detect if the host NIC itself holds a global IPv4 (zero packets sent).
        let direct = Self::detect_direct_public_v4().await;
        *self.direct_public_v4.lock().unwrap() = direct;

        let mut initial_delay = Duration::from_secs(6);
        loop {
            let woken_by_net_change = tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                _ = self.nat1_probe_wake.notified() => true,
                _ = tokio::time::sleep(initial_delay) => false,
            };

            // Always refresh direct NIC public IPv4 on every wake cycle so dynamic public IPs
            // stay accurate even when iroh net_report is completely offline.
            let fresh_direct = Self::detect_direct_public_v4().await;
            let direct_changed = {
                let mut cur = self.direct_public_v4.lock().unwrap();
                let changed = *cur != fresh_direct;
                *cur = fresh_direct;
                changed
            };
            if direct_changed {
                *self.verified_nat1_ip.lock().unwrap() = None;
                self.punch_hub.on_network_change();
                self.portmap_wake.notify_one();
            }
            if woken_by_net_change {
                initial_delay = Duration::from_secs(3);
                continue;
            }

            // Direct public IP / router-mapped global IPv4 nodes already have WitnessKind::PublicIp.
            // Recheck local NIC IP every 60s in case of dynamic public IP redial while offline from iroh.
            if matches!(
                self.witness_capability(),
                Some(WitnessBindMode::PublicDirect { .. } | WitnessBindMode::PortMapped { .. })
            ) {
                initial_delay = Duration::from_secs(60);
                continue;
            }
            // Already classified on the current network; recheck NIC IP every 60s.
            if self.punch_hub.filter_level().is_some() {
                initial_delay = Duration::from_secs(60);
                continue;
            }
            // Skip NAT1 probe only when iroh explicitly proved symmetric mapping; if iroh net_report
            // is unavailable (`None`), still probe via private cluster witnesses (zero external infra!).
            let known_symmetric = endpoint
                .net_report()
                .get()
                .is_some_and(|r| r.mapping_varies_by_dest_ipv4 == Some(true));
            let iroh_confirmed_cone = endpoint
                .net_report()
                .get()
                .is_some_and(|r| r.mapping_varies_by_dest_ipv4 == Some(false));
            if known_symmetric || self.online_peer_ids().is_empty() {
                initial_delay = Duration::from_secs(20);
                continue;
            }

            let witnesses = self.gather_private_witnesses(None, true).await;
            if witnesses.is_empty() {
                initial_delay = Duration::from_secs(60);
                continue;
            }

            let w1 = &witnesses[0];
            let Some((virgin_sock, mapped, saw_alt)) =
                probe_filter_port_change_v4(w1, Duration::from_millis(850)).await
            else {
                initial_delay = Duration::from_secs(60);
                continue;
            };

            let sync_opt = self
                .handler
                .lock()
                .unwrap()
                .as_ref()
                .and_then(Weak::upgrade);
            let level = if !saw_alt {
                NatFilterLevel::PortRestricted
            } else if let Some(w2) = witnesses.iter().find(|w| w.public_ip != w1.public_ip)
                && let Some(sync) = sync_opt
            {
                let mut token = [0u8; 16];
                let mut req_id = [0u8; 4];
                if getrandom::fill(&mut token).is_ok() && getrandom::fill(&mut req_id).is_ok() {
                    let echo_req = WitnessEchoReq {
                        target_ip: mapped.ip().octets(),
                        target_port: mapped.port(),
                        token,
                        req_id,
                    };
                    let echo_ok = tokio::time::timeout(
                        Duration::from_millis(900),
                        sync.send_witness_echo_rpc(&w2.peer_node_id, echo_req),
                    )
                    .await
                    .ok()
                    .and_then(|r| r.ok())
                    .is_some_and(|r| r.sent);
                    if echo_ok
                        && await_cross_ip_witness_echo(
                            &virgin_sock,
                            token,
                            req_id,
                            w1.public_ip,
                            Duration::from_millis(750),
                        )
                        .await
                    {
                        // Also confirm Endpoint-Independent Mapping (EIM) across w1 & w2 when iroh
                        // net_report hasn't confirmed Cone, so zero-iroh Full Cone proof is airtight.
                        let eim_ok = if iroh_confirmed_cone {
                            true
                        } else {
                            probe_single_private_witness_v4(
                                &virgin_sock,
                                w2,
                                Duration::from_millis(700),
                            )
                            .await
                            .is_some_and(|m2| m2 == mapped)
                        };
                        if eim_ok {
                            NatFilterLevel::FullCone
                        } else {
                            NatFilterLevel::AddrRestricted
                        }
                    } else {
                        NatFilterLevel::AddrRestricted
                    }
                } else {
                    NatFilterLevel::AddrRestricted
                }
            } else {
                NatFilterLevel::AddrRestricted
            };
            drop(virgin_sock);

            if level == NatFilterLevel::FullCone {
                *self.verified_nat1_ip.lock().unwrap() = Some(*mapped.ip());
            }
            self.punch_hub.set_filter_level(Some(level));
            tracing::info!(
                nat_filter = level.as_str(),
                witness_capable = self.witness_capability().is_some(),
                witnesses = witnesses.len(),
                "NAT filtering behavior classified via private cluster witnesses"
            );
            initial_delay = Duration::from_secs(60);
        }
    }
}
