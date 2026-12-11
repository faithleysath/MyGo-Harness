mod classify;
use classify::{
    classify_catalog, classify_step_sequence, estimate_theil_sen_rate, own_port_jumped,
    own_rate_update, port_fwd_diff, port_min_dist, port_wrap_add, punch_port_keep,
};
mod strategy;
use strategy::{desired_candidate_sockets, run_strategy_tx, select_strategy};
mod transport;
pub use transport::Nat4DirectTransport;

use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, Instant},
};

use iroh::EndpointId;
use iroh_base::CustomAddr;
use n0_watcher::Watchable;
use serde::{Deserialize, Serialize};
use tokio::{
    net::UdpSocket,
    sync::{Semaphore, mpsc},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::cluster::{
    identity::is_global_ip,
    net_addr::is_cgnat_v4,
    stun::{
        PrivateWitness, WitnessSet, probe_alloc_sequence_private_v4, probe_alloc_sequence_v4,
        probe_batch_v4, probe_batch_v4_with_private, resolve_nat4_witnesses,
    },
};

/// Custom transport ID for MyGo UDP NAT4 direct hole-punched paths ("MYGONAT4").
pub const MYGO_NAT4_DIRECT_TRANSPORT_ID: u64 = 0x4D59_474F_4E41_5434;

/// First 3 bytes of UDP punch control frames.
/// Byte 0 = 0x19 has top two bits `00` (RFC 9443 non-QUIC multiplexing), so it can
/// never collide with QUIC long headers (top bit 1) or 1-RTT short headers (fixed bit 0x40).
const PUNCH_MAGIC: [u8; 3] = [0x19, 0x4E, 0x34];
const PUNCH_SUB_PROBE: u8 = 0;
const PUNCH_SUB_ACK: u8 = 1;
const PUNCH_SUB_NOMINATE: u8 = 2;
const PUNCH_FRAME_LEN: usize = 28;

const INBOUND_QUEUE_CAP: usize = 256;
const MAX_CONCURRENT_PUNCHES: usize = 2;
const MAX_TUNNELS_PER_PEER: usize = 2;
const TUNNEL_IDLE_TIMEOUT: Duration = Duration::from_secs(90);
const CATALOG_TTL: Duration = Duration::from_secs(3600);
const QUEUE_MEMORY_TTL: Duration = Duration::from_secs(90);
const BLADE_AFFINITY_TTL: Duration = Duration::from_secs(300);

const MAX_QUEUES: usize = 6;
const MAX_STATIC_PORTS: usize = 4;
const MAX_PBA_BLOCKS: usize = 4;
const MAX_BLADES: usize = 8;
const MAX_PBA_SPAN: u32 = 4096;
const MAX_DRIFT_RATE_PPS: u16 = 1500;
const BLADE_SUBPOOL_JUMP: u16 = 8192;
const EASY_SYM_ESCALATE_RATE_PPS: u16 = 50;
const MAX_PINNED_PORTS: usize = 32;
const MAX_PINNED_ROUNDS: u8 = 3;

const PUNCH_TOTAL_TIMEOUT: Duration = Duration::from_millis(6500);
const CONFIRM_WAIT: Duration = Duration::from_millis(220);
const NOMINATE_WAIT: Duration = Duration::from_millis(160);
const MICRO_BURST_PACKETS: usize = 32;
const MICRO_BURST_GAP: Duration = Duration::from_millis(2);
const CROSS_HALF: u16 = 64;
const BLADE_STRIDE: u32 = 32;
const BLADE_AFFINITY_STRIDE: u32 = 10;

pub fn make_nat4_addr(peer: EndpointId, session_id: u64) -> CustomAddr {
    let mut data = [0u8; 40];
    data[..32].copy_from_slice(peer.as_bytes());
    data[32..40].copy_from_slice(&session_id.to_be_bytes());
    CustomAddr::from_parts(MYGO_NAT4_DIRECT_TRANSPORT_ID, &data)
}

pub fn parse_nat4_addr(addr: &CustomAddr) -> Option<(EndpointId, u64)> {
    if addr.id() != MYGO_NAT4_DIRECT_TRANSPORT_ID {
        return None;
    }
    let data = addr.data();
    if data.len() != 40 {
        return None;
    }
    let peer_bytes: [u8; 32] = data[..32].try_into().ok()?;
    let sid_bytes: [u8; 8] = data[32..40].try_into().ok()?;
    let peer = EndpointId::from_bytes(&peer_bytes).ok()?;
    let session_id = u64::from_be_bytes(sid_bytes);
    if session_id == 0 {
        return None;
    }
    Some((peer, session_id))
}

pub fn is_nat4_addr(addr: &CustomAddr) -> bool {
    parse_nat4_addr(addr).is_some()
}

// ---------------------------------------------------------------------------
// Wire protocol types (postcard-encoded; no skip_serializing_if / tagged enum)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Nat4WireKind {
    Cone,
    QuasiCone,
    SplitEim,
    Stepped,
    MultiQueue,
    PbaBlock,
    MultiPba,
    MultiBlade,
    DestHashed,
    Random,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WrapMode {
    Full,
    LowHalf,
    DualHalfCard,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BladeInfo {
    pub ip: [u8; 4],
    pub port: u16,
    pub rate_pps: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PbaRange {
    pub lo: u16,
    pub hi: u16,
}

impl PbaRange {
    pub fn span(self) -> u32 {
        if self.hi >= self.lo {
            u32::from(self.hi) - u32::from(self.lo) + 1
        } else {
            0
        }
    }

    pub fn is_compact(self) -> bool {
        let s = self.span();
        self.lo >= 1024 && (64..=512).contains(&s)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Nat4WireProfile {
    pub kind: Nat4WireKind,
    pub primary_ip: [u8; 4],
    pub base_port: u16,
    pub addr_only_dep: bool,
    pub step: i16,
    pub drift_rate_pps: u16,
    pub wrap_mode: WrapMode,
    pub queues: Vec<u16>,
    pub static_ports: Vec<u16>,
    pub pba_blocks: Vec<PbaRange>,
    pub blades: Vec<BladeInfo>,
    pub mod_step: u8,
    pub mod_rem: u8,
    pub sample_age_ms: u16,
    /// Optional router-mapped `100.64.0.0/10` CGNAT WAN endpoint for intra-pool sidecar racing.
    pub cgnat_wan: Option<([u8; 4], u16)>,
}

impl Nat4WireProfile {
    pub fn primary_ipv4(&self) -> Ipv4Addr {
        Ipv4Addr::from(self.primary_ip)
    }

    pub fn cgnat_wan_addr(&self) -> Option<SocketAddrV4> {
        let (ip, port) = self.cgnat_wan?;
        let v4 = Ipv4Addr::from(ip);
        (port != 0 && is_cgnat_v4(v4)).then_some(SocketAddrV4::new(v4, port))
    }

    pub fn is_cone_like(&self) -> bool {
        matches!(self.kind, Nat4WireKind::Cone | Nat4WireKind::QuasiCone)
    }

    pub fn is_predictable_seq(&self) -> bool {
        match self.kind {
            Nat4WireKind::Stepped => self.drift_rate_pps < EASY_SYM_ESCALATE_RATE_PPS,
            Nat4WireKind::MultiQueue => true,
            _ => false,
        }
    }

    pub fn single_pba(&self) -> Option<PbaRange> {
        if self.pba_blocks.len() == 1 {
            let b = self.pba_blocks[0];
            if b.lo >= 1024 && b.hi > b.lo && b.span() <= MAX_PBA_SPAN {
                return Some(b);
            }
        }
        None
    }

    pub fn compact_pba_span(&self) -> Option<u32> {
        self.single_pba()
            .filter(|b| b.is_compact())
            .map(PbaRange::span)
    }

    pub fn validate(&self) -> bool {
        if self.base_port == 0 || !is_global_ip(IpAddr::V4(self.primary_ipv4())) {
            return false;
        }
        if self.queues.len() > MAX_QUEUES
            || self.static_ports.len() > MAX_STATIC_PORTS
            || self.pba_blocks.len() > MAX_PBA_BLOCKS
            || self.blades.len() > MAX_BLADES
        {
            return false;
        }
        if self.mod_step == 1
            || self.mod_step > 64
            || (self.mod_step == 0 && self.mod_rem != 0)
            || (self.mod_step >= 2 && self.mod_rem >= self.mod_step)
        {
            return false;
        }
        for b in &self.pba_blocks {
            if b.lo < 1024 || b.hi <= b.lo || b.span() > MAX_PBA_SPAN {
                return false;
            }
        }
        for bl in &self.blades {
            if bl.port == 0 || !is_global_ip(IpAddr::V4(Ipv4Addr::from(bl.ip))) {
                return false;
            }
        }
        if let Some((ip, port)) = self.cgnat_wan
            && (port == 0 || !is_cgnat_v4(Ipv4Addr::from(ip)))
        {
            return false;
        }
        true
    }

    pub fn label(&self) -> String {
        let adm = if self.addr_only_dep { ",adm" } else { "" };
        let mod_tag = if self.mod_step >= 2 {
            format!(",mod{}=={}", self.mod_step, self.mod_rem)
        } else {
            String::new()
        };
        match self.kind {
            Nat4WireKind::Cone => "cone".to_owned(),
            Nat4WireKind::QuasiCone => "quasi_cone".to_owned(),
            Nat4WireKind::SplitEim => format!("split_eim({})", self.static_ports.len().max(1)),
            Nat4WireKind::Stepped => {
                if self.drift_rate_pps > 0 {
                    format!(
                        "step({:+},{}pps{adm}{mod_tag})",
                        self.step, self.drift_rate_pps
                    )
                } else {
                    format!("step({:+}{adm}{mod_tag})", self.step)
                }
            }
            Nat4WireKind::MultiQueue => {
                let wrap = match self.wrap_mode {
                    WrapMode::Full => "",
                    WrapMode::LowHalf => ",low_half",
                    WrapMode::DualHalfCard => ",half_card",
                };
                format!(
                    "multi_queue({}{wrap},{}pps{adm})",
                    self.queues.len().max(1),
                    self.drift_rate_pps
                )
            }
            Nat4WireKind::PbaBlock => {
                if let Some(b) = self.single_pba() {
                    format!("pba[{}..={}{adm}]", b.lo, b.hi)
                } else {
                    format!("pba{adm}")
                }
            }
            Nat4WireKind::MultiPba => format!("multi_pba({}{adm})", self.pba_blocks.len()),
            Nat4WireKind::MultiBlade => format!("multi_blade({})", self.blades.len()),
            Nat4WireKind::DestHashed => format!("dest_hashed({adm}{mod_tag})")
                .replace("(,", "(")
                .replace("()", ""),
            Nat4WireKind::Random => {
                if mod_tag.is_empty() && adm.is_empty() {
                    "random".to_owned()
                } else {
                    format!("random({adm}{mod_tag})").replace("(,", "(")
                }
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PunchOffer {
    pub session_id: u64,
    pub punch_token: [u8; 16],
    pub round: u16,
    pub seed: u32,
    pub start_delay_ms: u16,
    pub profile: Nat4WireProfile,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PunchAnswer {
    pub accepted: bool,
    pub profile: Option<Nat4WireProfile>,
    pub reject_reason: Option<String>,
}

#[derive(Clone, Debug)]
struct CachedBlade {
    ip: Ipv4Addr,
    port: u16,
    rate_pps: u16,
    witness: SocketAddrV4,
    at: Instant,
}

#[derive(Clone, Debug)]
struct QueueTip {
    port: u16,
    at: Instant,
}

#[derive(Clone, Debug)]
struct Nat4Catalog {
    measured_at: Instant,
    witnesses: WitnessSet,
    profile: Nat4WireProfile,
    blades: Vec<CachedBlade>,
    split_eim_witnesses: Vec<SocketAddrV4>,
}

#[derive(Clone, Debug)]
struct BladeAffinityEntry {
    ip: Ipv4Addr,
    port_half: u8, // 1 = low (<32768), 2 = high (>=32768)
    seen_at: Instant,
}

#[derive(Clone, Debug)]
struct PeerBackoff {
    failures: u32,
    next_due: Instant,
    round: u16,
    last_strategy: Option<String>,
}

#[derive(Clone, Copy, Debug)]
struct PinnedLocalPort {
    port: u16,
    rounds: u8,
}

#[derive(Debug, Default)]
struct QueueMemory {
    ip: Option<Ipv4Addr>,
    tips: Vec<QueueTip>,
    rate_pps: u16,
    wrap_mode: Option<WrapMode>,
    prev_self_pkts: u32,
    prev_port: u16,
    prev_at: Option<Instant>,
    easy_bg_rate_pps: u16,
    easy_escalated: bool,
    easy_fail_streak: u8,
}

impl QueueMemory {
    fn reset_for_ip(&mut self, ip: Ipv4Addr) {
        self.ip = Some(ip);
        self.tips.clear();
        self.rate_pps = 0;
        self.wrap_mode = None;
        self.prev_self_pkts = 0;
        self.prev_port = 0;
        self.prev_at = None;
        self.easy_bg_rate_pps = 0;
        self.easy_escalated = false;
        self.easy_fail_streak = 0;
    }

    fn record_stepped_sample(
        &mut self,
        ip: Ipv4Addr,
        cur_port: u16,
        addr_only_dep: bool,
        dir_up: bool,
        now: Instant,
    ) -> (u16, bool, u8) {
        if self.ip != Some(ip) {
            self.reset_for_ip(ip);
        }
        if let Some(prev_at) = self.prev_at {
            let self_pkts = if addr_only_dep {
                self.prev_self_pkts = 0;
                0
            } else {
                std::mem::take(&mut self.prev_self_pkts)
            };
            if own_port_jumped(self.prev_port, prev_at, dir_up, cur_port, now) {
                self.easy_escalated = true;
            } else {
                self.easy_bg_rate_pps = own_rate_update(
                    self.prev_port,
                    prev_at,
                    self_pkts,
                    dir_up,
                    cur_port,
                    now,
                    self.easy_bg_rate_pps,
                );
            }
        }
        self.prev_port = cur_port;
        self.prev_at = Some(now);
        (
            self.easy_bg_rate_pps,
            self.easy_escalated,
            self.easy_fail_streak,
        )
    }

    fn update_and_merge(
        &mut self,
        ip: Ipv4Addr,
        observed_ports: &[u16],
        addr_only_dep: bool,
        dir_up: bool,
        now: Instant,
    ) -> (Vec<u16>, WrapMode, u16) {
        if self.ip != Some(ip) {
            self.reset_for_ip(ip);
        }
        self.tips
            .retain(|t| now.saturating_duration_since(t.at) <= QUEUE_MEMORY_TTL);

        let has_lo = observed_ports.iter().any(|&p| (1024..32768).contains(&p))
            || self.tips.iter().any(|t| (1024..32768).contains(&t.port));
        let has_hi =
            observed_ports.iter().any(|&p| p >= 33000) || self.tips.iter().any(|t| t.port >= 33000);
        let wrap_mode = if has_hi {
            if has_lo && (observed_ports.len() >= 3 || self.tips.len() >= 3) {
                WrapMode::DualHalfCard
            } else {
                WrapMode::Full
            }
        } else {
            WrapMode::LowHalf
        };
        self.wrap_mode = Some(wrap_mode);

        // Cluster newly observed ports into queue tips.
        let mut fresh_tips: Vec<u16> = Vec::new();
        for &p in observed_ports {
            if p < 1024 {
                continue;
            }
            if let Some(slot) = fresh_tips
                .iter_mut()
                .find(|t| port_min_dist(p, **t, wrap_mode) <= 128)
            {
                let fwd = if dir_up {
                    port_fwd_diff(p, *slot, wrap_mode)
                } else {
                    port_fwd_diff(*slot, p, wrap_mode)
                };
                if fwd > 0 && fwd <= 128 {
                    *slot = p;
                }
            } else if fresh_tips.len() < MAX_QUEUES {
                fresh_tips.push(p);
            }
        }

        let self_pkts = std::mem::take(&mut self.prev_self_pkts);
        let eff_rate = if self.rate_pps > 0 { self.rate_pps } else { 16 };
        let dir = if dir_up { 1i32 } else { -1i32 };
        let known_q = self.tips.len().max(fresh_tips.len()).max(1) as u32;

        for &tip in &fresh_tips {
            let mut matched = None;
            for (idx, prev) in self.tips.iter().enumerate() {
                let dt_s = now.saturating_duration_since(prev.at).as_secs_f64();
                let proj = port_wrap_add(
                    prev.port,
                    dir * (f64::from(eff_rate) * dt_s).round() as i32,
                    wrap_mode,
                );
                if port_min_dist(tip, proj, wrap_mode) <= 3072 {
                    matched = Some((idx, dt_s, prev.port));
                    break;
                }
            }
            if let Some((idx, dt_s, prev_port)) = matched {
                if dt_s >= 1.0 {
                    let fwd = if dir_up {
                        port_fwd_diff(tip, prev_port, wrap_mode)
                    } else {
                        port_fwd_diff(prev_port, tip, wrap_mode)
                    };
                    if fwd <= 8192 {
                        let self_q = if addr_only_dep {
                            0
                        } else {
                            self_pkts / known_q.min(2)
                        };
                        let net = u32::from(fwd).saturating_sub(self_q);
                        if net > 0 {
                            let r = ((net as f64 / dt_s).round() as u32)
                                .min(u32::from(MAX_DRIFT_RATE_PPS))
                                as u16;
                            self.rate_pps = if self.rate_pps > 0 {
                                (self.rate_pps + r) / 2
                            } else {
                                r
                            };
                        }
                    }
                }
                self.tips[idx] = QueueTip { port: tip, at: now };
            } else if self.tips.len() < MAX_QUEUES {
                self.tips.push(QueueTip { port: tip, at: now });
            } else if let Some((oldest_idx, _)) =
                self.tips.iter().enumerate().min_by_key(|(_, t)| t.at)
            {
                self.tips[oldest_idx] = QueueTip { port: tip, at: now };
            }
        }

        // Project all remembered queues to `now` and deduplicate.
        let mut out = fresh_tips;
        for prev in &self.tips {
            let dt_s = now.saturating_duration_since(prev.at).as_secs_f64();
            let proj = port_wrap_add(
                prev.port,
                dir * (f64::from(self.rate_pps) * dt_s).round() as i32,
                wrap_mode,
            );
            if !out.iter().any(|&p| port_min_dist(p, proj, wrap_mode) < 256)
                && out.len() < MAX_QUEUES
            {
                out.push(proj);
            }
        }
        out.sort_unstable();
        (out, wrap_mode, self.rate_pps)
    }
}

// ---------------------------------------------------------------------------
// Punch control frame encode/decode
// ---------------------------------------------------------------------------

fn encode_punch_frame(sub: u8, session_id: u64, token: &[u8; 16]) -> [u8; PUNCH_FRAME_LEN] {
    let mut buf = [0u8; PUNCH_FRAME_LEN];
    buf[0..3].copy_from_slice(&PUNCH_MAGIC);
    buf[3] = sub;
    buf[4..12].copy_from_slice(&session_id.to_be_bytes());
    buf[12..28].copy_from_slice(token);
    buf
}

fn decode_punch_frame(buf: &[u8]) -> Option<(u8, u64, [u8; 16])> {
    if buf.len() != PUNCH_FRAME_LEN || buf[0..3] != PUNCH_MAGIC {
        return None;
    }
    let sub = buf[3];
    if sub > PUNCH_SUB_NOMINATE {
        return None;
    }
    let sid = u64::from_be_bytes(buf[4..12].try_into().ok()?);
    let token: [u8; 16] = buf[12..28].try_into().ok()?;
    Some((sub, sid, token))
}

fn is_punch_control(buf: &[u8]) -> bool {
    buf.len() == PUNCH_FRAME_LEN && buf[0..3] == PUNCH_MAGIC && buf[3] <= PUNCH_SUB_NOMINATE
}

// ---------------------------------------------------------------------------
// Active punched tunnel & Nat4DirectHub + iroh CustomTransport
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct ActiveTunnel {
    sock: Arc<UdpSocket>,
    remote: SocketAddr,
    local: SocketAddr,
    strategy: &'static str,
    last_active_ms: AtomicI64,
    cancel: CancellationToken,
}

#[derive(Debug)]
struct InboundNat4Packet {
    from: CustomAddr,
    payload: Vec<u8>,
}

#[derive(Debug)]
pub struct PunchOutcome {
    pub nat4_addr: CustomAddr,
    pub remote: SocketAddr,
    pub local: SocketAddr,
    pub strategy: &'static str,
}

type TunnelKey = ([u8; 32], u64);
type TunnelMap = HashMap<TunnelKey, Arc<ActiveTunnel>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NatFilterLevel {
    FullCone,
    AddrRestricted,
    PortRestricted,
}

impl NatFilterLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullCone => "nat1_full_cone",
            Self::AddrRestricted => "nat2_addr_restricted",
            Self::PortRestricted => "nat3_port_restricted",
        }
    }
}

#[derive(Debug)]
pub struct Nat4DirectHub {
    /// Active punched tunnels keyed by `(remote_ep_bytes, session_id)`.
    tunnels: Mutex<TunnelMap>,
    /// Latest session_id & strategy per peer `EndpointId` bytes.
    latest_by_peer: Mutex<HashMap<[u8; 32], (u64, &'static str)>>,
    /// Inbound QUIC datagrams pushed to `Nat4DirectEndpoint::poll_recv`.
    inbound_tx: Mutex<Option<mpsc::Sender<InboundNat4Packet>>>,
    local_addrs: Watchable<Vec<CustomAddr>>,
    /// Cached slow NAT4 hardware catalog (invalidated on network change).
    catalog: Mutex<Option<Nat4Catalog>>,
    catalog_lock: tokio::sync::Mutex<()>,
    /// Verified NAT filtering level discovered via private cluster dual-port + cross-IP witnesses.
    filter_level: Mutex<Option<NatFilterLevel>>,
    /// Cross-round multi-queue tip & drift memory (90s TTL).
    queue_mem: Mutex<QueueMemory>,
    /// Per-peer blade/card affinity cache (300s TTL).
    affinity: Mutex<HashMap<[u8; 32], BladeAffinityEntry>>,
    /// Per-peer pinned local UDP port for port-preserving / destination-independent NATs.
    pinned_ports: Mutex<HashMap<[u8; 32], PinnedLocalPort>>,
    /// Per-peer upgrade backoff & last strategy.
    backoffs: Mutex<HashMap<String, PeerBackoff>>,
    /// Peers currently running an active punch session (prevents overlapping punches to same peer).
    in_flight: Mutex<HashSet<[u8; 32]>>,
    /// Global concurrent punch cap (max 2).
    punch_sem: Arc<Semaphore>,
}

impl Nat4DirectHub {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            tunnels: Mutex::default(),
            latest_by_peer: Mutex::default(),
            inbound_tx: Mutex::default(),
            local_addrs: Watchable::new(Vec::new()),
            catalog: Mutex::default(),
            catalog_lock: tokio::sync::Mutex::new(()),
            filter_level: Mutex::default(),
            queue_mem: Mutex::default(),
            affinity: Mutex::default(),
            pinned_ports: Mutex::default(),
            backoffs: Mutex::default(),
            in_flight: Mutex::default(),
            punch_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_PUNCHES)),
        })
    }

    pub fn cached_profile_label(&self) -> Option<String> {
        self.catalog
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.profile.label())
    }

    pub fn filter_level(&self) -> Option<NatFilterLevel> {
        *self.filter_level.lock().unwrap()
    }

    pub fn set_filter_level(&self, level: Option<NatFilterLevel>) {
        *self.filter_level.lock().unwrap() = level;
    }

    pub fn is_verified_nat1(&self) -> bool {
        *self.filter_level.lock().unwrap() == Some(NatFilterLevel::FullCone)
    }

    pub fn peer_strategy(&self, peer_ep: EndpointId) -> Option<&'static str> {
        self.latest_by_peer
            .lock()
            .unwrap()
            .get(peer_ep.as_bytes())
            .map(|(_, st)| *st)
    }

    pub fn active_addr_for_peer(&self, peer_ep: EndpointId) -> Option<CustomAddr> {
        let key = *peer_ep.as_bytes();
        let sid = self
            .latest_by_peer
            .lock()
            .unwrap()
            .get(&key)
            .map(|&(s, _)| s)?;
        if self.tunnels.lock().unwrap().contains_key(&(key, sid)) {
            Some(make_nat4_addr(peer_ep, sid))
        } else {
            None
        }
    }

    pub fn format_addr(&self, addr: &CustomAddr) -> Option<String> {
        let (peer, sid) = parse_nat4_addr(addr)?;
        let map = self.tunnels.lock().unwrap();
        if let Some(t) = map.get(&(*peer.as_bytes(), sid)) {
            Some(format!("nat4:{} ({})", t.remote, t.strategy))
        } else {
            Some(format!("nat4:{peer}#{sid:x}"))
        }
    }

    pub fn local_addr_for(&self, addr: &CustomAddr) -> Option<String> {
        let (peer, sid) = parse_nat4_addr(addr)?;
        let map = self.tunnels.lock().unwrap();
        map.get(&(*peer.as_bytes(), sid))
            .map(|t| t.local.to_string())
    }

    pub fn on_network_change(&self) {
        *self.catalog.lock().unwrap() = None;
        *self.filter_level.lock().unwrap() = None;
        *self.queue_mem.lock().unwrap() = QueueMemory::default();
        self.backoffs.lock().unwrap().clear();
        self.affinity.lock().unwrap().clear();
        self.pinned_ports.lock().unwrap().clear();
    }

    pub fn unregister_peer(&self, node_id: &str, peer_ep: Option<EndpointId>) {
        self.backoffs.lock().unwrap().remove(node_id);
        let Some(ep) = peer_ep else {
            return;
        };
        let key = *ep.as_bytes();
        self.latest_by_peer.lock().unwrap().remove(&key);
        self.pinned_ports.lock().unwrap().remove(&key);
        let removed: Vec<Arc<ActiveTunnel>> = {
            let mut map = self.tunnels.lock().unwrap();
            let keys: Vec<_> = map.keys().copied().filter(|(k, _)| *k == key).collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        for t in removed {
            t.cancel.cancel();
        }
    }

    pub fn clear_all(&self) {
        self.latest_by_peer.lock().unwrap().clear();
        self.backoffs.lock().unwrap().clear();
        self.pinned_ports.lock().unwrap().clear();
        self.in_flight.lock().unwrap().clear();
        let all: Vec<Arc<ActiveTunnel>> = self
            .tunnels
            .lock()
            .unwrap()
            .drain()
            .map(|(_, t)| t)
            .collect();
        for t in all {
            t.cancel.cancel();
        }
    }

    pub fn can_attempt_peer(&self, node_id: &str, peer_ep: EndpointId) -> Option<u16> {
        if self.in_flight.lock().unwrap().contains(peer_ep.as_bytes()) {
            return None;
        }
        let now = Instant::now();
        let map = self.backoffs.lock().unwrap();
        if let Some(b) = map.get(node_id) {
            if now < b.next_due {
                return None;
            }
            Some(b.round)
        } else {
            Some(0)
        }
    }

    pub fn record_attempt_result(&self, node_id: &str, succeeded: bool, strategy: Option<&str>) {
        let now = Instant::now();
        let mut map = self.backoffs.lock().unwrap();
        let entry = map.entry(node_id.to_owned()).or_insert(PeerBackoff {
            failures: 0,
            next_due: now,
            round: 0,
            last_strategy: None,
        });
        entry.last_strategy = strategy.map(ToOwned::to_owned);
        if succeeded {
            entry.failures = 0;
            entry.round = 0;
            entry.next_due = now + Duration::from_secs(30);
        } else {
            entry.failures = entry.failures.saturating_add(1);
            entry.round = entry.round.wrapping_add(1);
            let wait = match entry.failures {
                1 => Duration::from_secs(15),
                2 => Duration::from_secs(60),
                _ => Duration::from_secs(300),
            };
            entry.next_due = now + wait;
        }
    }

    fn note_affinity(&self, peer_ep: EndpointId, remote: SocketAddr) {
        let SocketAddr::V4(v4) = remote else {
            return;
        };
        let half = if v4.port() >= 32768 {
            2
        } else if v4.port() >= 1024 {
            1
        } else {
            0
        };
        self.affinity.lock().unwrap().insert(
            *peer_ep.as_bytes(),
            BladeAffinityEntry {
                ip: *v4.ip(),
                port_half: half,
                seen_at: Instant::now(),
            },
        );
    }

    fn get_affinity(&self, peer_ep: EndpointId) -> Option<BladeAffinityEntry> {
        let map = self.affinity.lock().unwrap();
        let entry = map.get(peer_ep.as_bytes())?;
        if entry.seen_at.elapsed() <= BLADE_AFFINITY_TTL {
            Some(entry.clone())
        } else {
            None
        }
    }

    fn get_pinned_local_port(&self, peer_ep: EndpointId) -> Option<u16> {
        self.pinned_ports
            .lock()
            .unwrap()
            .get(peer_ep.as_bytes())
            .filter(|p| p.port >= 1024)
            .map(|p| p.port)
    }

    fn note_pinned_local_port(
        &self,
        peer_ep: EndpointId,
        local_port: u16,
        mapped_port: u16,
        stable: bool,
    ) {
        let key = *peer_ep.as_bytes();
        let mut map = self.pinned_ports.lock().unwrap();
        if !punch_port_keep(mapped_port, local_port, stable) {
            map.remove(&key);
            return;
        }
        if let Some(entry) = map.get_mut(&key) {
            if entry.port == local_port && entry.rounds >= MAX_PINNED_ROUNDS {
                map.remove(&key);
            } else {
                entry.port = local_port;
                entry.rounds = entry.rounds.saturating_add(1);
            }
            return;
        }
        if map.len() < MAX_PINNED_PORTS {
            map.insert(
                key,
                PinnedLocalPort {
                    port: local_port,
                    rounds: 1,
                },
            );
        }
    }

    fn refresh_pinned_local_port(&self, peer_ep: EndpointId, local_port: u16) {
        if local_port < 1024 {
            return;
        }
        let key = *peer_ep.as_bytes();
        let mut map = self.pinned_ports.lock().unwrap();
        if map.contains_key(&key) || map.len() < MAX_PINNED_PORTS {
            map.insert(
                key,
                PinnedLocalPort {
                    port: local_port,
                    rounds: 0,
                },
            );
        }
    }

    /// Ensure we have a reasonably fresh slow NAT4 hardware catalog (cached up to 1 hour).
    /// Prefers authenticated private cluster dual-port witnesses alongside curated public STUN.
    async fn ensure_catalog(&self, private_witnesses: &[PrivateWitness]) -> Option<Nat4Catalog> {
        if let Some(cached) = self.catalog.lock().unwrap().clone()
            && cached.measured_at.elapsed() <= CATALOG_TTL
        {
            return Some(cached);
        }
        let _guard = self.catalog_lock.lock().await;
        if let Some(cached) = self.catalog.lock().unwrap().clone()
            && cached.measured_at.elapsed() <= CATALOG_TTL
        {
            return Some(cached);
        }
        let witnesses = resolve_nat4_witnesses().await;
        if private_witnesses.is_empty() && witnesses.primary.len() < 2 {
            return None;
        }
        let sock = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
            .await
            .ok()?;
        let mut targets = witnesses.primary.clone();
        for &alt in witnesses.alt_ports.iter().take(2) {
            targets.push(alt);
        }
        let res = probe_batch_v4_with_private(
            &sock,
            private_witnesses,
            &targets,
            Duration::from_millis(850),
            true,
        )
        .await;
        drop(sock);
        let batch = res.samples;
        if batch.is_empty() {
            return None;
        }
        let alloc_seq = if let Some(wi) = res.fastest_private_idx
            && let Some(pw) = private_witnesses.get(wi)
        {
            let priv_seq = probe_alloc_sequence_private_v4(
                pw,
                4,
                Duration::from_millis(55),
                Duration::from_millis(350),
            )
            .await;
            if priv_seq.len() >= 3 {
                priv_seq
            } else {
                probe_alloc_sequence_v4(
                    batch[0].target,
                    4,
                    Duration::from_millis(55),
                    Duration::from_millis(400),
                )
                .await
            }
        } else {
            let fast_target = batch[0].target;
            probe_alloc_sequence_v4(
                fast_target,
                4,
                Duration::from_millis(55),
                Duration::from_millis(400),
            )
            .await
        };

        let prev_blades = self
            .catalog
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.blades.clone())
            .unwrap_or_default();
        let now = Instant::now();
        let mut qmem = self.queue_mem.lock().unwrap();
        // Reset transient rush-hour escalation state on periodic slow-catalog refresh.
        qmem.easy_escalated = false;
        qmem.easy_fail_streak = 0;
        qmem.prev_port = 0;
        qmem.prev_at = None;
        let catalog =
            classify_catalog(witnesses, &batch, &alloc_seq, &prev_blades, &mut qmem, now)?;
        drop(qmem);
        tracing::info!(
            nat4_profile = %catalog.profile.label(),
            primary_ip = %catalog.profile.primary_ipv4(),
            samples = batch.len(),
            private_witnesses = private_witnesses.len(),
            alloc_samples = alloc_seq.len(),
            "NAT4 UDP catalog classified"
        );
        *self.catalog.lock().unwrap() = Some(catalog.clone());
        Some(catalog)
    }

    /// Take a fresh pre-punch STUN sample on the actual primary UDP socket that will punch.
    pub async fn sample_fresh_for_punch(
        &self,
        peer_ep: EndpointId,
        round: u16,
        private_witnesses: &[PrivateWitness],
    ) -> Option<(Arc<UdpSocket>, Nat4WireProfile, Instant)> {
        let catalog = self.ensure_catalog(private_witnesses).await?;
        let sock = if let Some(pinned) = self.get_pinned_local_port(peer_ep) {
            match UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, pinned)).await {
                Ok(s) => Arc::new(s),
                Err(_) => Arc::new(
                    UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
                        .await
                        .ok()?,
                ),
            }
        } else {
            Arc::new(
                UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
                    .await
                    .ok()?,
            )
        };
        let mut profile = catalog.profile.clone();
        let sampled_at;

        match catalog.profile.kind {
            Nat4WireKind::MultiBlade if catalog.blades.len() >= 2 => {
                let targets: Vec<SocketAddrV4> = catalog
                    .blades
                    .iter()
                    .map(|b| b.witness)
                    .take(MAX_BLADES)
                    .collect();
                let fresh =
                    probe_batch_v4(&sock, &targets, Duration::from_millis(420), false).await;
                sampled_at = Instant::now();
                let mut updated = Vec::new();
                for prev in &catalog.blades {
                    if let Some(hit) = fresh.iter().find(|s| *s.mapped.ip() == prev.ip) {
                        let mut rate = prev.rate_pps;
                        if hit.at > prev.at {
                            let dt = hit.at.duration_since(prev.at);
                            if dt >= Duration::from_millis(500) && dt <= Duration::from_secs(150) {
                                let diff =
                                    port_fwd_diff(hit.mapped.port(), prev.port, WrapMode::Full);
                                if diff <= BLADE_SUBPOOL_JUMP {
                                    let r = ((f64::from(diff) / dt.as_secs_f64()).round() as u32)
                                        .min(u32::from(MAX_DRIFT_RATE_PPS))
                                        as u16;
                                    rate = if rate > 0 && r > 0 { (rate + r) / 2 } else { r };
                                } else {
                                    rate = 0;
                                }
                            }
                        }
                        updated.push(BladeInfo {
                            ip: prev.ip.octets(),
                            port: hit.mapped.port(),
                            rate_pps: rate,
                        });
                    } else {
                        // Extrapolate stale blade if its witness timed out.
                        let dt_s = sampled_at.saturating_duration_since(prev.at).as_secs_f64();
                        let drift = if prev.rate_pps > 0 && dt_s <= 60.0 {
                            (f64::from(prev.rate_pps) * dt_s).round() as i32
                        } else {
                            0
                        };
                        updated.push(BladeInfo {
                            ip: prev.ip.octets(),
                            port: port_wrap_add(prev.port, drift, WrapMode::Full),
                            rate_pps: prev.rate_pps,
                        });
                    }
                }
                if let Some(first) = updated.first() {
                    profile.primary_ip = first.ip;
                    profile.base_port = first.port;
                }
                profile.blades = updated;
            }
            Nat4WireKind::SplitEim if !catalog.split_eim_witnesses.is_empty() => {
                let fresh = probe_batch_v4(
                    &sock,
                    &catalog.split_eim_witnesses,
                    Duration::from_millis(320),
                    false,
                )
                .await;
                sampled_at = Instant::now();
                let mut sp: Vec<u16> = fresh
                    .iter()
                    .filter(|s| s.mapped.port() >= 1024)
                    .map(|s| s.mapped.port())
                    .collect();
                sp.sort_unstable();
                sp.dedup();
                sp.truncate(MAX_STATIC_PORTS);
                if !sp.is_empty() {
                    profile.primary_ip = fresh[0].mapped.ip().octets();
                    profile.base_port = sp[0];
                    profile.static_ports = sp;
                }
            }
            _ => {
                let targets: Vec<SocketAddrV4> =
                    catalog.witnesses.primary.iter().copied().take(4).collect();
                let res = probe_batch_v4_with_private(
                    &sock,
                    private_witnesses,
                    &targets,
                    Duration::from_millis(320),
                    false,
                )
                .await;
                let fresh = res.samples;
                sampled_at = Instant::now();
                let last = fresh.last()?;
                profile.primary_ip = last.mapped.ip().octets();
                profile.base_port = last.mapped.port();
                let fports: Vec<u16> = fresh.iter().map(|s| s.mapped.port()).collect();
                if matches!(profile.kind, Nat4WireKind::MultiQueue) {
                    let dir_up = profile.step >= 0;
                    let mut qmem = self.queue_mem.lock().unwrap();
                    let (queues, q_wrap, q_rate) = qmem.update_and_merge(
                        profile.primary_ipv4(),
                        &fports,
                        profile.addr_only_dep,
                        dir_up,
                        sampled_at,
                    );
                    profile.queues = queues;
                    profile.wrap_mode = q_wrap;
                    if q_rate > 0 {
                        profile.drift_rate_pps = profile.drift_rate_pps.max(q_rate);
                    }
                } else if matches!(profile.kind, Nat4WireKind::Stepped) {
                    if let Some(st) = classify_step_sequence(&fports) {
                        profile.step = st;
                        let r = estimate_theil_sen_rate(&fresh, st, profile.wrap_mode);
                        if r > 0 {
                            profile.drift_rate_pps = r;
                        }
                    }
                    let dir_up = profile.step >= 0;
                    let (bg_rate, jumped, fail_streak) =
                        self.queue_mem.lock().unwrap().record_stepped_sample(
                            profile.primary_ipv4(),
                            profile.base_port,
                            profile.addr_only_dep,
                            dir_up,
                            sampled_at,
                        );
                    if bg_rate > 0 {
                        profile.drift_rate_pps = profile.drift_rate_pps.max(bg_rate);
                    }
                    let should_escalate = jumped
                        || profile.drift_rate_pps >= EASY_SYM_ESCALATE_RATE_PPS
                        || fail_streak >= 2
                        || (round >= 1 && fail_streak >= 1);
                    if should_escalate {
                        profile.kind = if profile.pba_blocks.len() == 1 {
                            Nat4WireKind::PbaBlock
                        } else if profile.pba_blocks.len() >= 2 {
                            Nat4WireKind::MultiPba
                        } else {
                            Nat4WireKind::Random
                        };
                        tracing::debug!(
                            bg_rate_pps = profile.drift_rate_pps,
                            jumped,
                            fail_streak,
                            round,
                            demoted_to = %profile.label(),
                            "escalating noisy or subpool-jumped Stepped NAT4 profile"
                        );
                    }
                }
                // Re-anchor PBA bounds if the fresh sample shifted into a sibling block.
                if let Some(pba) = profile.single_pba() {
                    let bp = profile.base_port;
                    if bp < pba.lo || bp > pba.hi {
                        let span = pba.span();
                        if span.is_power_of_two() && span <= MAX_PBA_SPAN {
                            let lo = u32::from(bp) & !(span - 1);
                            let hi = lo + span - 1;
                            if lo >= 1024 && hi <= 65535 {
                                profile.pba_blocks = vec![PbaRange {
                                    lo: lo as u16,
                                    hi: hi as u16,
                                }];
                            }
                        }
                    }
                }
            }
        }

        profile.sample_age_ms = 0;
        if !profile.validate() {
            return None;
        }
        let local_port = sock.local_addr().map(|a| a.port()).unwrap_or(0);
        let stable = profile.is_cone_like() || profile.kind == Nat4WireKind::SplitEim;
        self.note_pinned_local_port(peer_ep, local_port, profile.base_port, stable);
        Some((sock, profile, sampled_at))
    }

    /// Execute the coordinated UDP NAT4 hole-punching state machine and, on success, register
    /// the locked direct UDP tunnel into `self` for `iroh`'s `Nat4DirectTransport`.
    #[allow(
        clippy::too_many_arguments,
        reason = "NAT punch orchestrator takes peer, session, strategy parameters, and cancellation handles explicitly"
    )]
    pub async fn run_punch(
        self: Arc<Self>,
        peer_ep: EndpointId,
        session_id: u64,
        punch_token: [u8; 16],
        initiator: bool,
        round: u16,
        seed: u32,
        start_at: tokio::time::Instant,
        primary_sock: Arc<UdpSocket>,
        own: Nat4WireProfile,
        peer: Nat4WireProfile,
        peer_learned_at: Instant,
        cancel: CancellationToken,
        tasks: &TaskTracker,
    ) -> Option<PunchOutcome> {
        let permit = match self.punch_sem.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => return None,
        };
        {
            let mut inflight = self.in_flight.lock().unwrap();
            if !inflight.insert(*peer_ep.as_bytes()) {
                drop(permit);
                return None;
            }
        }
        struct InFlightGuard {
            hub: Arc<Nat4DirectHub>,
            key: [u8; 32],
            _permit: tokio::sync::OwnedSemaphorePermit,
        }
        impl Drop for InFlightGuard {
            fn drop(&mut self) {
                self.hub.in_flight.lock().unwrap().remove(&self.key);
            }
        }
        let _guard = InFlightGuard {
            hub: self.clone(),
            key: *peer_ep.as_bytes(),
            _permit: permit,
        };

        let strategy = select_strategy(&own, &peer);
        let affinity = self.get_affinity(peer_ep);

        // Determine how many candidate sockets we need (strictly bounded + PBA quota-safe!).
        let want_extra = desired_candidate_sockets(strategy, &own, &peer, initiator);
        let mut sockets: Vec<Arc<UdpSocket>> = Vec::with_capacity(1 + want_extra);
        sockets.push(primary_sock);
        for _ in 0..want_extra {
            match UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).await {
                Ok(s) => sockets.push(Arc::new(s)),
                Err(_) => break,
            }
        }

        // Wait until synchronized T_start so both sides launch their first pass simultaneously.
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return None,
            _ = tokio::time::sleep_until(start_at) => {}
        }

        // Spawn lightweight per-socket listeners pushing valid control packets to one bounded channel.
        let punch_cancel = cancel.child_token();
        let mut punch_tasks = tokio::task::JoinSet::new();
        let (hit_tx, mut hit_rx) = mpsc::channel::<(usize, u8, SocketAddr)>(128);
        for (slot, sock) in sockets.iter().enumerate() {
            let s = sock.clone();
            let tx = hit_tx.clone();
            let pc = punch_cancel.clone();
            punch_tasks.spawn(async move {
                let mut buf = [0u8; 64];
                loop {
                    let recv = tokio::select! {
                        biased;
                        _ = pc.cancelled() => break,
                        res = s.recv_from(&mut buf) => res,
                    };
                    let Ok((n, from)) = recv else {
                        break;
                    };
                    if let Some((sub, sid, tok)) = decode_punch_frame(&buf[..n])
                        && sid == session_id
                        && tok == punch_token
                        && tx.try_send((slot, sub, from)).is_err()
                    {
                        // Channel full; drop duplicate punch frame.
                    }
                }
            });
        }
        drop(hit_tx);

        // Spawn paced transmitter task executing the chosen strategy.
        let tx_sockets = sockets.clone();
        let tx_cancel = punch_cancel.clone();
        let tx_own = own.clone();
        let tx_peer = peer.clone();
        let tx_aff = affinity.clone();
        let tx_hub = self.clone();
        punch_tasks.spawn(async move {
            run_strategy_tx(
                &tx_hub,
                strategy,
                &tx_sockets,
                &tx_own,
                &tx_peer,
                initiator,
                round,
                seed,
                session_id,
                &punch_token,
                peer_learned_at,
                tx_aff.as_ref(),
                tx_cancel,
            )
            .await;
        });

        // Confirmation & nomination lock-on state machine (sub=0 -> sub=1 -> sub=2).
        let overall_deadline = tokio::time::Instant::now() + PUNCH_TOTAL_TIMEOUT;
        let mut pending_sub0: Option<(usize, SocketAddr, tokio::time::Instant)> = None;
        let mut pending_sub1: Option<(usize, SocketAddr, tokio::time::Instant)> = None;
        let mut locked: Option<(usize, SocketAddr)> = None;

        let ack_frame = encode_punch_frame(PUNCH_SUB_ACK, session_id, &punch_token);
        let nom_frame = encode_punch_frame(PUNCH_SUB_NOMINATE, session_id, &punch_token);

        loop {
            let fallback_deadline = match (pending_sub1, pending_sub0) {
                (Some((_, _, dl)), _) => dl.min(overall_deadline),
                (None, Some((_, _, dl))) => dl.min(overall_deadline),
                (None, None) => overall_deadline,
            };

            let evt = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep_until(fallback_deadline) => {
                    if let Some((slot, from, dl)) = pending_sub1
                        && tokio::time::Instant::now() >= dl
                    {
                        let _ = sockets[slot].send_to(&nom_frame, from).await;
                        locked = Some((slot, from));
                        break;
                    }
                    if let Some((slot, from, dl)) = pending_sub0
                        && tokio::time::Instant::now() >= dl
                    {
                        let _ = sockets[slot].send_to(&ack_frame, from).await;
                        if initiator {
                            let _ = sockets[slot].send_to(&nom_frame, from).await;
                        }
                        locked = Some((slot, from));
                        break;
                    }
                    break;
                }
                msg = hit_rx.recv() => match msg {
                    Some(m) => m,
                    None => break,
                }
            };

            let (slot, sub, from) = evt;
            self.note_affinity(peer_ep, from);

            match sub {
                PUNCH_SUB_PROBE => {
                    let _ = sockets[slot].send_to(&ack_frame, from).await;
                    if sockets.len() == 1 {
                        // Single socket: wait briefly for sub=1/2 confirmation, or fallback-commit.
                        if pending_sub0.is_none() {
                            pending_sub0 =
                                Some((slot, from, tokio::time::Instant::now() + CONFIRM_WAIT));
                        }
                    } else if pending_sub0.is_none() {
                        pending_sub0 =
                            Some((slot, from, tokio::time::Instant::now() + CONFIRM_WAIT));
                    }
                }
                PUNCH_SUB_ACK => {
                    if initiator {
                        for _ in 0..3 {
                            let _ = sockets[slot].send_to(&nom_frame, from).await;
                        }
                        locked = Some((slot, from));
                        break;
                    } else {
                        let _ = sockets[slot].send_to(&ack_frame, from).await;
                        pending_sub1 =
                            Some((slot, from, tokio::time::Instant::now() + NOMINATE_WAIT));
                    }
                }
                PUNCH_SUB_NOMINATE => {
                    for _ in 0..2 {
                        let _ = sockets[slot].send_to(&nom_frame, from).await;
                    }
                    locked = Some((slot, from));
                    break;
                }
                _ => {}
            }
        }

        // Stop all temporary listener & transmitter tasks immediately.
        punch_cancel.cancel();
        punch_tasks.shutdown().await;

        let Some((win_slot, remote)) = locked else {
            if !cancel.is_cancelled() && own.kind == Nat4WireKind::Stepped {
                let mut qmem = self.queue_mem.lock().unwrap();
                qmem.easy_fail_streak = qmem.easy_fail_streak.saturating_add(1).min(16);
            }
            return None;
        };
        let win_sock = sockets.swap_remove(win_slot);
        // Drop every non-winning socket immediately to free FDs and NAT mappings!
        drop(sockets);

        let local = win_sock
            .local_addr()
            .unwrap_or_else(|_| SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)));
        self.queue_mem.lock().unwrap().easy_fail_streak = 0;
        let stable = own.is_cone_like() || own.kind == Nat4WireKind::SplitEim;
        if win_slot == 0 && punch_port_keep(own.base_port, local.port(), stable) {
            self.refresh_pinned_local_port(peer_ep, local.port());
        }
        let nat4_addr = make_nat4_addr(peer_ep, session_id);

        self.install_tunnel(
            peer_ep,
            session_id,
            punch_token,
            win_sock,
            remote,
            local,
            strategy.name(),
            cancel,
            tasks,
        );

        Some(PunchOutcome {
            nat4_addr,
            remote,
            local,
            strategy: strategy.name(),
        })
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "tunnel installer registers peer endpoint, session, socket, and telemetry fields together"
    )]
    fn install_tunnel(
        self: &Arc<Self>,
        peer_ep: EndpointId,
        session_id: u64,
        punch_token: [u8; 16],
        sock: Arc<UdpSocket>,
        remote: SocketAddr,
        local: SocketAddr,
        strategy: &'static str,
        parent_cancel: CancellationToken,
        tasks: &TaskTracker,
    ) {
        let key = (*peer_ep.as_bytes(), session_id);
        let tunnel_cancel = parent_cancel.child_token();
        let entry = Arc::new(ActiveTunnel {
            sock: sock.clone(),
            remote,
            local,
            strategy,
            last_active_ms: AtomicI64::new(crate::utc::now_ms()),
            cancel: tunnel_cancel.clone(),
        });

        let evicted: Vec<Arc<ActiveTunnel>> = {
            let mut map = self.tunnels.lock().unwrap();
            map.insert(key, entry.clone());
            // Keep at most MAX_TUNNELS_PER_PEER sessions per remote EndpointId.
            let mut peer_sids: Vec<(u64, i64)> = map
                .iter()
                .filter(|&((k, _), _)| *k == *peer_ep.as_bytes())
                .map(|(&(_, sid), t)| (sid, t.last_active_ms.load(Ordering::Relaxed)))
                .collect();
            let mut ev = Vec::new();
            if peer_sids.len() > MAX_TUNNELS_PER_PEER {
                peer_sids.sort_by_key(|&(_, ts)| ts);
                let drop_n = peer_sids.len() - MAX_TUNNELS_PER_PEER;
                for (old_sid, _) in peer_sids.into_iter().take(drop_n) {
                    if old_sid != session_id
                        && let Some(old) = map.remove(&(*peer_ep.as_bytes(), old_sid))
                    {
                        ev.push(old);
                    }
                }
            }
            ev
        };
        for old in evicted {
            old.cancel.cancel();
        }
        self.latest_by_peer
            .lock()
            .unwrap()
            .insert(*peer_ep.as_bytes(), (session_id, strategy));

        // Long-lived RX pump forwarding QUIC packets from `sock` into iroh's CustomEndpoint.
        let hub = self.clone();
        let from_addr = make_nat4_addr(peer_ep, session_id);
        let ack_grace_until = Instant::now() + Duration::from_secs(2);
        let nom_frame = encode_punch_frame(PUNCH_SUB_NOMINATE, session_id, &punch_token);

        tasks.spawn(async move {
            let mut buf = vec![0u8; 4096];
            let mut idle_tick = tokio::time::interval(Duration::from_secs(15));
            idle_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            idle_tick.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = tunnel_cancel.cancelled() => break,
                    _ = idle_tick.tick() => {
                        let last = entry.last_active_ms.load(Ordering::Relaxed);
                        if crate::utc::now_ms().saturating_sub(last) > TUNNEL_IDLE_TIMEOUT.as_millis() as i64 {
                            break;
                        }
                    }
                    res = sock.recv_from(&mut buf) => {
                        let Ok((n, src)) = res else {
                            break;
                        };
                        if n == 0 || src != remote {
                            continue;
                        }
                        entry.last_active_ms.store(crate::utc::now_ms(), Ordering::Relaxed);
                        if is_punch_control(&buf[..n]) {
                            if Instant::now() <= ack_grace_until
                                && let Some((sub, sid, tok)) = decode_punch_frame(&buf[..n])
                                && sid == session_id
                                && tok == punch_token
                                && sub < PUNCH_SUB_NOMINATE
                            {
                                let _ = sock.send_to(&nom_frame, remote).await;
                            }
                            continue;
                        }
                        let tx = hub.inbound_tx.lock().unwrap().clone();
                        if let Some(tx) = tx {
                            let _ = tx.try_send(InboundNat4Packet {
                                from: from_addr.clone(),
                                payload: buf[..n].to_vec(),
                            });
                        }
                    }
                }
            }
            let mut map = hub.tunnels.lock().unwrap();
            if map.get(&key).is_some_and(|cur| Arc::ptr_eq(cur, &entry)) {
                map.remove(&key);
            }
        });
    }

    fn lookup_tunnel(&self, dst: &CustomAddr) -> Option<Arc<ActiveTunnel>> {
        let (peer, sid) = parse_nat4_addr(dst)?;
        self.tunnels
            .lock()
            .unwrap()
            .get(&(*peer.as_bytes(), sid))
            .cloned()
    }
}
