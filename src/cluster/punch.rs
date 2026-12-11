use std::{
    collections::{HashMap, HashSet},
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use iroh::{
    EndpointId,
    endpoint::transports::{CustomEndpoint, CustomSender, CustomTransport, RecvInfo, Transmit},
};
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
    portmap::is_cgnat_v4,
    stun::{
        PrivateWitness, StunSample, WitnessSet, probe_alloc_sequence_private_v4,
        probe_alloc_sequence_v4, probe_batch_v4, probe_batch_v4_with_private,
        resolve_nat4_witnesses,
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

// ---------------------------------------------------------------------------
// Port arithmetic & Chinese CGNAT hardware classifiers
// ---------------------------------------------------------------------------

fn port_wrap_add(base: u16, delta: i32, mode: WrapMode) -> u16 {
    match mode {
        WrapMode::LowHalf if (1024..32768).contains(&base) => {
            const SPAN: i32 = 31744;
            let off = (i32::from(base) - 1024 + delta).rem_euclid(SPAN);
            (1024 + off) as u16
        }
        WrapMode::DualHalfCard if (1024..32768).contains(&base) => {
            const SPAN: i32 = 31744;
            let off = (i32::from(base) - 1024 + delta).rem_euclid(SPAN);
            (1024 + off) as u16
        }
        WrapMode::DualHalfCard if base >= 32768 => {
            const SPAN: i32 = 32768;
            let off = (i32::from(base) - 32768 + delta).rem_euclid(SPAN);
            (32768 + off) as u16
        }
        _ if base >= 1024 => {
            const SPAN: i32 = 64512;
            let off = (i32::from(base) - 1024 + delta).rem_euclid(SPAN);
            (1024 + off) as u16
        }
        _ => (i32::from(base) + delta).clamp(1, 65535) as u16,
    }
}

fn port_fwd_diff(newer: u16, older: u16, mode: WrapMode) -> u16 {
    match mode {
        WrapMode::LowHalf | WrapMode::DualHalfCard
            if (1024..32768).contains(&newer) && (1024..32768).contains(&older) =>
        {
            ((u32::from(newer) + 31744 - u32::from(older)) % 31744) as u16
        }
        WrapMode::DualHalfCard if newer >= 32768 && older >= 32768 => {
            ((u32::from(newer) + 32768 - u32::from(older)) % 32768) as u16
        }
        _ if newer >= 1024 && older >= 1024 => {
            if newer >= older {
                newer - older
            } else {
                (64512u32 - u32::from(older - newer)) as u16
            }
        }
        _ => newer.saturating_sub(older),
    }
}

fn port_min_dist(a: u16, b: u16, mode: WrapMode) -> u16 {
    if matches!(mode, WrapMode::DualHalfCard) && ((a < 32768) != (b < 32768)) {
        return 32768;
    }
    let d1 = port_fwd_diff(a, b, mode);
    let d2 = port_fwd_diff(b, a, mode);
    d1.min(d2)
}

/// Detect a cross-round subpool jump or queue switch larger than half the port space,
/// while ignoring normal `[32767 -> 1024]` / `[1024 -> 32767]` half-card boundary wraps.
fn own_port_jumped(
    prev_port: u16,
    prev_at: Instant,
    dir_up: bool,
    cur_port: u16,
    now: Instant,
) -> bool {
    if prev_port < 1024 || cur_port < 1024 || now <= prev_at {
        return false;
    }
    let dt = now.duration_since(prev_at);
    if dt < Duration::from_secs(1) || dt > Duration::from_secs(60) {
        return false;
    }
    let diff = if dir_up {
        port_fwd_diff(cur_port, prev_port, WrapMode::Full)
    } else {
        port_fwd_diff(prev_port, cur_port, WrapMode::Full)
    };
    if diff <= 32256 {
        return false;
    }
    if dir_up && (31744..32768).contains(&prev_port) && (1024..2048).contains(&cur_port) {
        return false;
    }
    if !dir_up && (1024..2048).contains(&prev_port) && (31744..32768).contains(&cur_port) {
        return false;
    }
    true
}

/// Exponentially smoothed cross-round background port allocation rate (ports/sec) for a
/// `Stepped` NAT, subtracting our own emitted packets so only competing traffic counts.
fn own_rate_update(
    prev_port: u16,
    prev_at: Instant,
    self_pkts: u32,
    dir_up: bool,
    cur_port: u16,
    now: Instant,
    cur_rate: u16,
) -> u16 {
    if prev_port < 1024 || cur_port < 1024 || now <= prev_at {
        return cur_rate;
    }
    let dt = now.duration_since(prev_at);
    if dt < Duration::from_secs(1) || dt > Duration::from_secs(60) {
        return cur_rate;
    }
    let diff = if dir_up {
        port_fwd_diff(cur_port, prev_port, WrapMode::Full)
    } else {
        port_fwd_diff(prev_port, cur_port, WrapMode::Full)
    };
    if diff > 32256 {
        return cur_rate;
    }
    let net = u32::from(diff).saturating_sub(self_pkts);
    let r = ((f64::from(net) / dt.as_secs_f64()).round() as u32).min(u32::from(MAX_DRIFT_RATE_PPS))
        as u16;
    if r == 0 {
        cur_rate / 2
    } else if cur_rate > 0 {
        (cur_rate + r) / 2
    } else {
        r
    }
}

/// Only pin a local UDP port across punches when the NAT preserves the source port (`mapped ==
/// local`) or the mapping is destination-independent (`stable`, e.g. Cone / Split-EIM).
fn punch_port_keep(mapped: u16, local: u16, stable: bool) -> bool {
    local >= 1024 && (mapped == local || (mapped >= 1024 && stable))
}

fn gcd_u32(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

fn coprime_step(preferred: u32, span: u32) -> u32 {
    if span <= 1 {
        return 1;
    }
    let mut step = (preferred % span) | 1;
    if step == 0 {
        step = 1;
    }
    while gcd_u32(step, span) != 1 {
        step += 2;
        if step >= span {
            step = 1;
        }
    }
    step
}

/// Theil-Sen robust median pairwise slope estimator for CGNAT background drift (ports/sec),
/// subtracting self-consumed allocations `(j - i) * step_mag`.
fn estimate_theil_sen_rate(samples: &[StunSample], step: i16, mode: WrapMode) -> u16 {
    if samples.len() < 3 || step == 0 {
        return 0;
    }
    let dir_up = step > 0;
    let step_mag = step.unsigned_abs() as u32;
    let mut slopes = Vec::new();
    for i in 0..samples.len() {
        let pi = samples[i].mapped.port();
        if pi < 1024 {
            continue;
        }
        for j in (i + 1)..samples.len() {
            let pj = samples[j].mapped.port();
            if pj < 1024 || samples[j].at <= samples[i].at {
                continue;
            }
            let dt = samples[j].at.duration_since(samples[i].at);
            if dt < Duration::from_millis(40) {
                continue;
            }
            let diff = if dir_up {
                port_fwd_diff(pj, pi, mode)
            } else {
                port_fwd_diff(pi, pj, mode)
            };
            if diff == 0 || diff > 16384 {
                continue;
            }
            let self_span = ((j - i) as u32) * step_mag;
            let net = u32::from(diff).saturating_sub(self_span) as f64;
            slopes.push(net / dt.as_secs_f64());
        }
    }
    if slopes.is_empty() {
        return 0;
    }
    slopes.sort_by(f64::total_cmp);
    let med = slopes[(slopes.len() - 1) / 2];
    if med <= 0.0 {
        0
    } else {
        (med.round() as u32).min(u32::from(MAX_DRIFT_RATE_PPS)) as u16
    }
}

/// Detect single PBA port block: binary power-of-2 aligned (64..=4096), carrier decimal 1000-base
/// aligned (<= 512), or tight unaligned 128/256-port subscriber block crossing a binary boundary.
fn detect_single_pba(ports: &[u16]) -> Option<PbaRange> {
    let mut uniq: Vec<u16> = ports.iter().copied().filter(|&p| p >= 1024).collect();
    uniq.sort_unstable();
    uniq.dedup();
    if uniq.len() < 4 {
        return None;
    }
    let min_p = uniq[0];
    let max_p = *uniq.last().unwrap();
    let span = u32::from(max_p) - u32::from(min_p);
    if span >= MAX_PBA_SPAN {
        return None;
    }
    let seq_adj = uniq
        .windows(2)
        .filter(|w| u32::from(w[1]) - u32::from(w[0]) <= 2)
        .count();
    let base_1000 = (u32::from(min_p) / 1000) * 1000;
    const SIZES: &[u16] = &[64, 128, 256, 512, 1024, 2048, 4096];

    for (idx, &size) in SIZES.iter().enumerate() {
        let mut b = size;
        let mut lo = u32::from(min_p) & !(u32::from(b) - 1);
        let mut hi = lo + u32::from(b) - 1;
        let mut fit = lo >= 1024 && hi <= 65535 && u32::from(max_p) <= hi;
        let mut dec_aligned = false;

        if b <= 512 && base_1000 >= 1024 {
            let dlo = base_1000 + ((u32::from(min_p) - base_1000) / u32::from(b)) * u32::from(b);
            let dhi = dlo + u32::from(b) - 1;
            if dlo >= 1024
                && dhi <= 65535
                && u32::from(max_p) <= dhi
                && (!fit || (dlo == base_1000 && lo < base_1000 && u32::from(min_p) - dlo <= 16))
            {
                lo = dlo;
                hi = dhi;
                fit = true;
                dec_aligned = true;
            }
        } else if b == 1024 && base_1000 >= 1024 {
            let dlo = base_1000;
            let dhi = base_1000 + 999;
            if dhi <= 65535
                && u32::from(max_p) <= dhi
                && (!fit || (lo < base_1000 && u32::from(min_p) - dlo <= 64))
            {
                lo = dlo;
                hi = dhi;
                fit = true;
                dec_aligned = true;
            }
        }
        if !fit {
            continue;
        }
        // Avoid under-estimating block size from too few samples covering < 1/3 of B.
        if !dec_aligned
            && uniq.len() < 6
            && span < u32::from(b / 3)
            && !(b == 128 && seq_adj >= 2 && span >= 32)
            && let Some(&b2) = SIZES.get(idx + 1)
        {
            let lo2 = u32::from(min_p) & !(u32::from(b2) - 1);
            let hi2 = lo2 + u32::from(b2) - 1;
            if base_1000 >= 1024
                && b2 == 256
                && u32::from(min_p) >= base_1000
                && u32::from(max_p) <= base_1000 + 255
                && (u32::from(max_p) > hi2 || u32::from(min_p) - base_1000 < 64)
            {
                b = 256;
                lo = base_1000;
                hi = base_1000 + 255;
            } else if lo2 >= 1024 && hi2 <= 65535 && u32::from(max_p) <= hi2 {
                b = b2;
                lo = lo2;
                hi = hi2;
            }
        }
        // Tight unaligned 128/256 subscriber block straddling a binary boundary.
        if b > 128
            && span <= 124
            && (uniq.len() >= 8
                || (seq_adj >= 2 && span >= 48)
                || (b >= 512 && uniq.len() >= 5 && span >= 64))
        {
            let pad = (127 - span) / 2;
            let tlo = u32::from(min_p)
                .saturating_sub(pad)
                .clamp(1024, 65535 - 127);
            lo = tlo;
            hi = tlo + 127;
        } else if b > 256 && (125..=248).contains(&span) && (uniq.len() >= 8 || seq_adj >= 2) {
            let pad = (255 - span) / 2;
            let tlo = u32::from(min_p)
                .saturating_sub(pad)
                .clamp(1024, 65535 - 255);
            lo = tlo;
            hi = tlo + 255;
        }
        return Some(PbaRange {
            lo: lo as u16,
            hi: hi as u16,
        });
    }

    if span <= 2048 {
        let pad = (span / 2).max(64);
        let lo = u32::from(min_p).saturating_sub(pad).max(1024);
        let hi = (u32::from(max_p) + pad).min(65535);
        return Some(PbaRange {
            lo: lo as u16,
            hi: hi as u16,
        });
    }
    None
}

/// Detect 2..=4 aligned PBA blocks (Multi-PBA) for a single-IP subscriber.
fn detect_multi_pba(ports: &[u16]) -> Vec<PbaRange> {
    let mut uniq: Vec<u16> = ports.iter().copied().filter(|&p| p >= 1024).collect();
    uniq.sort_unstable();
    uniq.dedup();
    if uniq.len() < 8 {
        return Vec::new();
    }
    const SIZES: &[u16] = &[64, 128, 256, 512, 1024];
    for &bsz in SIZES {
        if bsz > 256 && uniq.len() < 10 {
            break;
        }
        let mut blocks: Vec<PbaRange> = Vec::new();
        let mut ok = true;
        for &p in &uniq {
            let lo = u32::from(p) & !(u32::from(bsz) - 1);
            let hi = lo + u32::from(bsz) - 1;
            if lo < 1024 || hi > 65535 {
                ok = false;
                break;
            }
            if !blocks.iter().any(|b| u32::from(b.lo) == lo) {
                if blocks.len() >= MAX_PBA_BLOCKS {
                    ok = false;
                    break;
                }
                blocks.push(PbaRange {
                    lo: lo as u16,
                    hi: hi as u16,
                });
            }
        }
        if !ok || !(2..=MAX_PBA_BLOCKS).contains(&blocks.len()) {
            continue;
        }
        blocks.sort_by_key(|b| b.lo);
        // Prefer larger block size if two sub-blocks belong to the same 2*bsz parent and >= 2 parents remain.
        if bsz < 1024 && (bsz < 256 || uniq.len() >= 10) {
            let parent_mask = !(u32::from(bsz * 2) - 1);
            let mut has_sibling = false;
            let mut parents = 1usize;
            for w in blocks.windows(2) {
                if (u32::from(w[0].lo) & parent_mask) == (u32::from(w[1].lo) & parent_mask) {
                    has_sibling = true;
                } else {
                    parents += 1;
                }
            }
            if has_sibling && parents >= 2 {
                continue;
            }
        }
        return blocks;
    }
    Vec::new()
}

/// Discover carrier NPU / core modulo sharding (`port % mod_step == mod_rem`) via pairwise GCD.
fn detect_mod_residue(ports: &[u16], socket_groups: usize) -> Option<(u8, u8)> {
    let mut uniq: Vec<u16> = ports.iter().copied().filter(|&p| p >= 1024).collect();
    uniq.sort_unstable();
    uniq.dedup();
    if uniq.len() < 8 {
        return None;
    }
    let p0 = u32::from(uniq[0]);
    let mut g = 0u32;
    for &p in &uniq[1..] {
        let diff = u32::from(p).abs_diff(p0);
        if diff > 0 {
            g = if g == 0 { diff } else { gcd_u32(g, diff) };
        }
    }
    let g_cap = if socket_groups >= 4 {
        64
    } else if socket_groups >= 3 {
        16
    } else {
        8
    };
    if g > g_cap {
        g = (2..=g_cap)
            .rev()
            .find(|&c| g.is_multiple_of(c))
            .unwrap_or(0);
    }
    if !(2..=g_cap).contains(&g) {
        return None;
    }
    if (g == 2 && uniq.len() < 16) || (g == 3 && uniq.len() < 12) || (g < 8 && uniq.len() < 10) {
        return None;
    }
    Some((g as u8, (p0 % g) as u8))
}

/// Classify a chronological sequence of allocation ports for strict step or noisy monotone drift.
fn classify_step_sequence(ports: &[u16]) -> Option<i16> {
    if ports.len() < 3 {
        return None;
    }
    let mut diffs = Vec::with_capacity(ports.len() - 1);
    let mut all_equal = true;
    let mut pos = 0usize;
    let mut neg = 0usize;
    let mut zero = 0usize;
    let mut max_abs = 0i32;
    for w in ports.windows(2) {
        let d = i32::from(w[1]) - i32::from(w[0]);
        diffs.push(d);
        if d != diffs[0] {
            all_equal = false;
        }
        if d > 0 {
            pos += 1;
        } else if d < 0 {
            neg += 1;
        } else {
            zero += 1;
        }
        max_abs = max_abs.max(d.abs());
    }
    if all_equal && diffs[0] != 0 && (-4096..=4096).contains(&diffs[0]) {
        return Some(diffs[0] as i16);
    }
    let mono_inc = neg == 0 && pos >= 2 && zero <= 1;
    let mono_dec = pos == 0 && neg >= 2 && zero <= 1;
    if (mono_inc || mono_dec) && max_abs <= 256 {
        let mut sorted = diffs;
        sorted.sort_unstable();
        let med = sorted[sorted.len() / 2];
        let abs_med = med.abs();
        let pba_dual_ptr_jump = abs_med <= 2 && max_abs >= 96;
        if abs_med <= 64 && !pba_dual_ptr_jump {
            let step = if med != 0 {
                med
            } else if mono_inc {
                1
            } else {
                -1
            };
            return Some(step as i16);
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Local NAT4 catalog & per-blade / multi-queue memory
// ---------------------------------------------------------------------------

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

fn classify_catalog(
    witnesses: WitnessSet,
    batch: &[StunSample],
    alloc_seq: &[StunSample],
    prev_blades: &[CachedBlade],
    queue_mem: &mut QueueMemory,
    now: Instant,
) -> Option<Nat4Catalog> {
    if batch.is_empty() {
        return None;
    }

    // 1. Detect ADM vs APDM from any same-target-IP different-target-port pair.
    let mut addr_only_dep = false;
    let mut saw_same_ip_pair = false;
    for i in 0..batch.len() {
        for j in (i + 1)..batch.len() {
            if batch[i].target.ip() == batch[j].target.ip()
                && batch[i].target.port() != batch[j].target.port()
            {
                saw_same_ip_pair = true;
                if batch[i].mapped == batch[j].mapped {
                    addr_only_dep = true;
                }
            }
        }
    }

    // 2. Collect unique external IPs.
    let mut ip_order: Vec<Ipv4Addr> = Vec::new();
    for s in batch {
        if !ip_order.contains(s.mapped.ip()) {
            ip_order.push(*s.mapped.ip());
        }
    }
    let primary_ip = ip_order[0];
    let base_port = alloc_seq
        .last()
        .map(|s| s.mapped.port())
        .unwrap_or_else(|| batch[0].mapped.port());

    let distinct_dst_ips: HashSet<Ipv4Addr> = batch.iter().map(|s| *s.target.ip()).collect();

    // 3. Multi-Blade CGNAT (>= 2 distinct public egress IPv4 addresses).
    if ip_order.len() >= 2 {
        let mut blades = Vec::new();
        for &bip in ip_order.iter().take(MAX_BLADES) {
            if let Some(sample) = batch.iter().rev().find(|s| *s.mapped.ip() == bip) {
                let mut rate = 0u16;
                if let Some(prev) = prev_blades.iter().find(|b| b.ip == bip)
                    && sample.at > prev.at
                {
                    let dt = sample.at.duration_since(prev.at);
                    if dt >= Duration::from_millis(500) && dt <= Duration::from_secs(150) {
                        let diff = port_fwd_diff(sample.mapped.port(), prev.port, WrapMode::Full);
                        if diff <= BLADE_SUBPOOL_JUMP {
                            let r = ((f64::from(diff) / dt.as_secs_f64()).round() as u32)
                                .min(u32::from(MAX_DRIFT_RATE_PPS))
                                as u16;
                            rate = if prev.rate_pps > 0 && r > 0 {
                                (prev.rate_pps + r) / 2
                            } else {
                                r
                            };
                        }
                    }
                }
                blades.push(CachedBlade {
                    ip: bip,
                    port: sample.mapped.port(),
                    rate_pps: rate,
                    witness: sample.target,
                    at: sample.at,
                });
            }
        }
        let wire_blades: Vec<BladeInfo> = blades
            .iter()
            .map(|b| BladeInfo {
                ip: b.ip.octets(),
                port: b.port,
                rate_pps: b.rate_pps,
            })
            .collect();
        let profile = Nat4WireProfile {
            kind: Nat4WireKind::MultiBlade,
            primary_ip: primary_ip.octets(),
            base_port,
            addr_only_dep,
            step: 0,
            drift_rate_pps: 0,
            wrap_mode: WrapMode::Full,
            queues: Vec::new(),
            static_ports: Vec::new(),
            pba_blocks: Vec::new(),
            blades: wire_blades,
            mod_step: 0,
            mod_rem: 0,
            sample_age_ms: 0,
            cgnat_wan: None,
        };
        return Some(Nat4Catalog {
            measured_at: now,
            witnesses,
            profile,
            blades,
            split_eim_witnesses: Vec::new(),
        });
    }

    // 4. Single public IP: check Cone / Quasi-Cone first.
    let mut counts: HashMap<u16, usize> = HashMap::new();
    for s in batch {
        *counts.entry(s.mapped.port()).or_default() += 1;
    }
    let (mode_port, mode_cnt) = counts
        .iter()
        .max_by_key(|&(_, &c)| c)
        .map(|(&p, &c)| (p, c))
        .unwrap_or((base_port, 1));
    if batch.len() >= 2 && mode_cnt == batch.len() {
        let profile = Nat4WireProfile {
            kind: Nat4WireKind::Cone,
            primary_ip: primary_ip.octets(),
            base_port: mode_port,
            addr_only_dep: false,
            step: 0,
            drift_rate_pps: 0,
            wrap_mode: WrapMode::Full,
            queues: Vec::new(),
            static_ports: Vec::new(),
            pba_blocks: Vec::new(),
            blades: Vec::new(),
            mod_step: 0,
            mod_rem: 0,
            sample_age_ms: 0,
            cgnat_wan: None,
        };
        return Some(Nat4Catalog {
            measured_at: now,
            witnesses,
            profile,
            blades: Vec::new(),
            split_eim_witnesses: Vec::new(),
        });
    }
    // 5G mobile quasi-cone: >= 2/3 of samples (>= 3 across >= 3 distinct dst IPs) share one exact port.
    if batch.len() >= 4
        && distinct_dst_ips.len() >= 3
        && mode_cnt >= 3
        && mode_cnt * 3 >= batch.len() * 2
    {
        let profile = Nat4WireProfile {
            kind: Nat4WireKind::QuasiCone,
            primary_ip: primary_ip.octets(),
            base_port: mode_port,
            addr_only_dep: false,
            step: 0,
            drift_rate_pps: 0,
            wrap_mode: WrapMode::Full,
            queues: Vec::new(),
            static_ports: Vec::new(),
            pba_blocks: Vec::new(),
            blades: Vec::new(),
            mod_step: 0,
            mod_rem: 0,
            sample_age_ms: 0,
            cgnat_wan: None,
        };
        return Some(Nat4Catalog {
            measured_at: now,
            witnesses,
            profile,
            blades: Vec::new(),
            split_eim_witnesses: Vec::new(),
        });
    }

    // 5. Cluster single-IP witness ports to detect Split-EIM, Multi-Queue, PBA, Dest-Hashed.
    struct Cluster {
        min_p: u16,
        max_p: u16,
        count: usize,
        rep_witness: SocketAddrV4,
    }
    let mut clusters: Vec<Cluster> = Vec::new();
    let mut all_ports: Vec<u16> = Vec::new();
    for s in batch {
        let p = s.mapped.port();
        if p < 1024 {
            continue;
        }
        all_ports.push(p);
        if let Some(cl) = clusters
            .iter_mut()
            .find(|c| p.abs_diff(c.min_p) <= 512 && p.abs_diff(c.max_p) <= 512)
        {
            cl.min_p = cl.min_p.min(p);
            cl.max_p = cl.max_p.max(p);
            cl.count += 1;
        } else {
            clusters.push(Cluster {
                min_p: p,
                max_p: p,
                count: 1,
                rep_witness: s.target,
            });
        }
    }
    let alloc_ports: Vec<u16> = alloc_seq
        .iter()
        .filter(|s| *s.mapped.ip() == primary_ip && s.mapped.port() >= 1024)
        .map(|s| s.mapped.port())
        .collect();
    all_ports.extend_from_slice(&alloc_ports);

    let (mod_step, mod_rem) =
        detect_mod_residue(&all_ports, 1 + alloc_ports.len()).unwrap_or((0, 0));

    // 5a. Split-EIM: 2..=4 static ports (zero stepping within clusters, repeated hits).
    let stepping_cl = clusters
        .iter()
        .filter(|c| c.count >= 2 && c.max_p > c.min_p)
        .count();
    let static_multi_cl = clusters
        .iter()
        .filter(|c| c.count >= 2 && c.max_p == c.min_p)
        .count();
    let singleton_cl = clusters.iter().filter(|c| c.count == 1).count();
    let is_split_eim = (2..=MAX_STATIC_PORTS).contains(&clusters.len())
        && stepping_cl == 0
        && static_multi_cl >= if clusters.len() >= 3 { 2 } else { 1 }
        && singleton_cl <= 1
        && batch.len() >= clusters.len() + 2;

    if is_split_eim {
        let mut static_ports: Vec<u16> = clusters.iter().map(|c| c.min_p).collect();
        static_ports.sort_unstable();
        let split_eim_witnesses: Vec<SocketAddrV4> =
            clusters.iter().map(|c| c.rep_witness).collect();
        let profile = Nat4WireProfile {
            kind: Nat4WireKind::SplitEim,
            primary_ip: primary_ip.octets(),
            base_port: static_ports[0],
            addr_only_dep: true,
            step: 0,
            drift_rate_pps: 0,
            wrap_mode: WrapMode::Full,
            queues: Vec::new(),
            static_ports,
            pba_blocks: Vec::new(),
            blades: Vec::new(),
            mod_step,
            mod_rem,
            sample_age_ms: 0,
            cgnat_wan: None,
        };
        return Some(Nat4Catalog {
            measured_at: now,
            witnesses,
            profile,
            blades: Vec::new(),
            split_eim_witnesses,
        });
    }

    // 5b. Sequential step + Theil-Sen drift rate from alloc sequence (or witness batch if non-ADM).
    let alloc_step = classify_step_sequence(&alloc_ports);
    let batch_ports: Vec<u16> = batch.iter().map(|s| s.mapped.port()).collect();
    let batch_step = if alloc_step.is_none() && !addr_only_dep {
        classify_step_sequence(&batch_ports)
    } else {
        None
    };
    let detected_step = alloc_step.or(batch_step);

    let min_all = all_ports.iter().copied().min().unwrap_or(base_port);
    let max_all = all_ports.iter().copied().max().unwrap_or(base_port);
    let wrap_mode = if max_all < 32768 {
        WrapMode::LowHalf
    } else if min_all < 32768 && clusters.len() >= 3 {
        WrapMode::DualHalfCard
    } else {
        WrapMode::Full
    };

    let drift_rate = detected_step
        .map(|st| {
            let r1 = estimate_theil_sen_rate(alloc_seq, st, wrap_mode);
            if r1 > 0 {
                r1
            } else {
                estimate_theil_sen_rate(batch, st, wrap_mode)
            }
        })
        .unwrap_or(0);

    // 5c. Multi-Queue sequential (2..=6 queues with stepping clusters or ADM + half-range multi-pool).
    let multi_witness_cl = clusters.iter().filter(|c| c.count >= 2).count();
    let is_multi_queue = (2..=MAX_QUEUES).contains(&clusters.len())
        && max_all.saturating_sub(min_all) > 1024
        && ((multi_witness_cl >= 2 && stepping_cl >= 1)
            || (max_all < 33000 && clusters.len() >= 3 && detected_step.is_some()));

    if is_multi_queue {
        let dir_up = detected_step.unwrap_or(1) >= 0;
        let (queues, q_wrap, q_rate) =
            queue_mem.update_and_merge(primary_ip, &all_ports, addr_only_dep, dir_up, now);
        let eff_rate = drift_rate.max(q_rate);
        let profile = Nat4WireProfile {
            kind: Nat4WireKind::MultiQueue,
            primary_ip: primary_ip.octets(),
            base_port,
            addr_only_dep,
            step: detected_step.unwrap_or(if dir_up { 1 } else { -1 }),
            drift_rate_pps: eff_rate,
            wrap_mode: q_wrap,
            queues,
            static_ports: Vec::new(),
            pba_blocks: Vec::new(),
            blades: Vec::new(),
            mod_step,
            mod_rem,
            sample_age_ms: 0,
            cgnat_wan: None,
        };
        return Some(Nat4Catalog {
            measured_at: now,
            witnesses,
            profile,
            blades: Vec::new(),
            split_eim_witnesses: Vec::new(),
        });
    }

    // 5d. Single PBA block (binary, decimal-1000, or unaligned compact 128/256).
    let single_pba = detect_single_pba(&all_ports);
    if let Some(st) = detected_step {
        // Pure stepped/drifting NAT4 (also attach PBA bounds if all samples sit inside a PBA block).
        let pba_blocks = single_pba.into_iter().collect();
        let profile = Nat4WireProfile {
            kind: Nat4WireKind::Stepped,
            primary_ip: primary_ip.octets(),
            base_port,
            addr_only_dep: if saw_same_ip_pair {
                addr_only_dep
            } else {
                false
            },
            step: st,
            drift_rate_pps: drift_rate,
            wrap_mode,
            queues: Vec::new(),
            static_ports: Vec::new(),
            pba_blocks,
            blades: Vec::new(),
            mod_step,
            mod_rem,
            sample_age_ms: 0,
            cgnat_wan: None,
        };
        return Some(Nat4Catalog {
            measured_at: now,
            witnesses,
            profile,
            blades: Vec::new(),
            split_eim_witnesses: Vec::new(),
        });
    }

    if let Some(pba) = single_pba {
        let profile = Nat4WireProfile {
            kind: Nat4WireKind::PbaBlock,
            primary_ip: primary_ip.octets(),
            base_port,
            addr_only_dep,
            step: 0,
            drift_rate_pps: 0,
            wrap_mode: WrapMode::Full,
            queues: Vec::new(),
            static_ports: Vec::new(),
            pba_blocks: vec![pba],
            blades: Vec::new(),
            mod_step,
            mod_rem,
            sample_age_ms: 0,
            cgnat_wan: None,
        };
        return Some(Nat4Catalog {
            measured_at: now,
            witnesses,
            profile,
            blades: Vec::new(),
            split_eim_witnesses: Vec::new(),
        });
    }

    // 5e. Multi-PBA (2..=4 aligned port blocks).
    let multi_pba = detect_multi_pba(&all_ports);
    if !multi_pba.is_empty() {
        let profile = Nat4WireProfile {
            kind: Nat4WireKind::MultiPba,
            primary_ip: primary_ip.octets(),
            base_port,
            addr_only_dep,
            step: 0,
            drift_rate_pps: 0,
            wrap_mode: WrapMode::Full,
            queues: Vec::new(),
            static_ports: Vec::new(),
            pba_blocks: multi_pba,
            blades: Vec::new(),
            mod_step,
            mod_rem,
            sample_age_ms: 0,
            cgnat_wan: None,
        };
        return Some(Nat4Catalog {
            measured_at: now,
            witnesses,
            profile,
            blades: Vec::new(),
            split_eim_witnesses: Vec::new(),
        });
    }

    // 5f. Wide destination-hashed vs random.
    let kind = if clusters.len() >= 3 && max_all.saturating_sub(min_all) > 4096 {
        Nat4WireKind::DestHashed
    } else {
        Nat4WireKind::Random
    };
    let profile = Nat4WireProfile {
        kind,
        primary_ip: primary_ip.octets(),
        base_port,
        addr_only_dep,
        step: 0,
        drift_rate_pps: 0,
        wrap_mode,
        queues: Vec::new(),
        static_ports: Vec::new(),
        pba_blocks: Vec::new(),
        blades: Vec::new(),
        mod_step,
        mod_rem,
        sample_age_ms: 0,
        cgnat_wan: None,
    };
    Some(Nat4Catalog {
        measured_at: now,
        witnesses,
        profile,
        blades: Vec::new(),
        split_eim_witnesses: Vec::new(),
    })
}

// ---------------------------------------------------------------------------
// Punch strategy selection & mathematical port generators
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PunchStrategy {
    DirectCone,
    SplitEim,
    BladeComb,
    CrossStepped,
    PbaGrid,
    PbaVsSeq,
    ConeVsSym,
    DyadicComb,
    SeqVsRandom,
    BirthdayFallback,
}

impl PunchStrategy {
    pub fn name(self) -> &'static str {
        match self {
            Self::DirectCone => "direct_cone",
            Self::SplitEim => "split_eim",
            Self::BladeComb => "blade_comb",
            Self::CrossStepped => "cross_stepped",
            Self::PbaGrid => "pba_grid",
            Self::PbaVsSeq => "pba_vs_seq",
            Self::ConeVsSym => "cone_vs_sym",
            Self::DyadicComb => "dyadic_comb",
            Self::SeqVsRandom => "seq_vs_random",
            Self::BirthdayFallback => "birthday",
        }
    }
}

fn select_strategy(own: &Nat4WireProfile, peer: &Nat4WireProfile) -> PunchStrategy {
    if own.is_cone_like() && peer.is_cone_like() {
        return PunchStrategy::DirectCone;
    }
    if own.kind == Nat4WireKind::SplitEim || peer.kind == Nat4WireKind::SplitEim {
        return PunchStrategy::SplitEim;
    }
    if own.kind == Nat4WireKind::MultiBlade || peer.kind == Nat4WireKind::MultiBlade {
        return PunchStrategy::BladeComb;
    }
    let own_seq = own.is_predictable_seq();
    let peer_seq = peer.is_predictable_seq();
    if own_seq && peer_seq {
        return PunchStrategy::CrossStepped;
    }
    if own.single_pba().is_some()
        && peer.single_pba().is_some()
        && !own.is_cone_like()
        && !peer.is_cone_like()
    {
        return PunchStrategy::PbaGrid;
    }
    if (own.compact_pba_span().is_some() && peer_seq)
        || (peer.compact_pba_span().is_some() && own_seq)
    {
        return PunchStrategy::PbaVsSeq;
    }
    if own.is_cone_like() || peer.is_cone_like() {
        return PunchStrategy::ConeVsSym;
    }
    if own.kind == Nat4WireKind::DestHashed || peer.kind == Nat4WireKind::DestHashed {
        return PunchStrategy::DyadicComb;
    }
    if own_seq || peer_seq {
        return PunchStrategy::SeqVsRandom;
    }
    PunchStrategy::BirthdayFallback
}

/// Anti-parallel cross-diagonal with parity-flipped halves:
/// Initiator scans forward `1..=2H`, Responder scans backward `H..=1` then `3H+1..=2H+2`.
/// Guarantees an exact 4-tuple collision for every `(a, b)` drift with `a + b <= H - 2`
/// regardless of parity, in O(H) packets instead of O(H^2).
fn build_cross_stepped_ports(
    peer: &Nat4WireProfile,
    initiator: bool,
    pass: u32,
    elapsed_s: f64,
    half: u16,
) -> Vec<u16> {
    let h = u32::from(half & !1).max(4);
    let step = if peer.step != 0 {
        i32::from(peer.step)
    } else {
        1
    };
    let step_mag = step.unsigned_abs();
    let dir = if step >= 0 { 1i32 } else { -1i32 };
    let drift_ports = (f64::from(peer.drift_rate_pps) * elapsed_s.clamp(0.0, 6.0)).round() as i32;
    let drift_steps = (drift_ports + (step_mag as i32) / 2) / (step_mag as i32).max(1);
    // ADM peer does not advance its external port when sending packets to our single IP!
    let pass_steps = if peer.addr_only_dep {
        0i32
    } else {
        (pass * h * 2) as i32
    };
    let shifted_base = port_wrap_add(
        peer.base_port,
        step.saturating_mul(drift_steps + pass_steps),
        peer.wrap_mode,
    );

    let mut out = Vec::with_capacity((h * 2) as usize);
    if initiator {
        for i in 1..=(h * 2) {
            out.push(port_wrap_add(
                shifted_base,
                step * (i as i32),
                peer.wrap_mode,
            ));
        }
    } else {
        for j in 1..=h {
            let k = (h + 1 - j) as i32;
            out.push(port_wrap_add(shifted_base, step * k, peer.wrap_mode));
        }
        for j in (h + 1)..=(h * 2) {
            let k = (3 * h + 2 - j) as i32;
            out.push(port_wrap_add(shifted_base, step * k, peer.wrap_mode));
        }
    }
    if peer.addr_only_dep && pass > 0 {
        // For ADM peer, widen concentrically on subsequent passes around drift_ports.
        let shift = if pass % 2 == 1 {
            -(h as i32) * (pass.div_ceil(2) as i32)
        } else {
            (h as i32) * ((pass / 2) as i32)
        };
        for p in &mut out {
            *p = port_wrap_add(*p, dir * shift, peer.wrap_mode);
        }
    }
    out
}

/// Narrow dual-half-card multi-queue tips to the active half-card on primary passes (`pass < 2`),
/// falling back to all queues (active half sorted first) on later passes so a mid-punch half-card
/// switch is still covered.
fn active_half_card_queues(
    qs: &[u16],
    base_port: u16,
    preferred_half: Option<u8>,
    pass: u32,
) -> Vec<u16> {
    let mut lo: Vec<u16> = Vec::with_capacity(qs.len());
    let mut hi: Vec<u16> = Vec::with_capacity(qs.len());
    for &p in qs {
        if p < 32768 {
            lo.push(p);
        } else {
            hi.push(p);
        }
    }
    if lo.is_empty() || hi.is_empty() {
        return qs.to_vec();
    }
    let prefer_hi = match preferred_half {
        Some(1) => false,
        Some(2) => true,
        _ => {
            if base_port >= 32768 {
                true
            } else if base_port >= 1024 {
                false
            } else {
                hi.len() > lo.len()
            }
        }
    };
    if pass < 2 {
        return if prefer_hi { hi } else { lo };
    }
    let mut out = Vec::with_capacity(qs.len());
    if prefer_hi {
        out.extend(hi);
        out.extend(lo);
    } else {
        out.extend(lo);
        out.extend(hi);
    }
    out
}

/// Advance a sequential allocation tip inside a compact PBA block, optionally wrapping within
/// the active half-block when the gateway splits its subscriber block across two half-cards.
fn pba_tip_advance(pba: PbaRange, tip: u16, half_wrap: bool, add: u32) -> u16 {
    let span = pba.span();
    if span <= 1 || tip < pba.lo || tip > pba.hi {
        return port_wrap_add(tip, add as i32, WrapMode::Full);
    }
    if half_wrap && span >= 128 && span.is_multiple_of(2) {
        let half = span / 2;
        let mid = u32::from(pba.lo) + half;
        if u32::from(tip) >= mid {
            return (mid + ((u32::from(tip) - mid + add) % half)) as u16;
        }
        return (u32::from(pba.lo) + ((u32::from(tip) - u32::from(pba.lo) + add) % half)) as u16;
    }
    (u32::from(pba.lo) + ((u32::from(tip) - u32::from(pba.lo) + add) % span)) as u16
}

/// Multi-queue interleaved cross sweep (supports 2..=6 queues and half-card wrap).
fn build_multiqueue_cross_ports(
    peer: &Nat4WireProfile,
    initiator: bool,
    pass: u32,
    elapsed_s: f64,
    total_budget: usize,
    preferred_half: Option<u8>,
) -> Vec<u16> {
    let raw_qs: Vec<u16> = if peer.queues.is_empty() {
        vec![peer.base_port]
    } else {
        peer.queues.clone()
    };
    let qs = active_half_card_queues(&raw_qs, peer.base_port, preferred_half, pass);
    let qn = qs.len().max(1);
    let per_q = (total_budget / qn).max(16);
    let dir = if peer.step >= 0 { 1i32 } else { -1i32 };
    let rate_shift = (f64::from(peer.drift_rate_pps) * elapsed_s.clamp(0.0, 6.0)).round() as i32;
    let self_shift = if peer.addr_only_dep {
        0i32
    } else {
        ((pass as usize * total_budget) / qn) as i32
    };
    let par = (pass & 1) as i32;
    let mut out = Vec::with_capacity(per_q * qn);
    for s in 0..per_q {
        for &qbase in &qs {
            let off = if peer.addr_only_dep {
                match pass {
                    0 => -24 + s as i32,
                    1 => {
                        if s < per_q / 2 {
                            -25 - s as i32
                        } else {
                            -24 + per_q as i32 + (s - per_q / 2) as i32
                        }
                    }
                    _ => -48 + ((pass as usize - 2) * (per_q / 2) + s) as i32,
                }
            } else {
                let step = if initiator {
                    1 + s as i32
                } else {
                    (per_q - s) as i32 + par
                };
                self_shift - 16 + step
            };
            out.push(port_wrap_add(
                qbase,
                dir * (rate_shift + off),
                peer.wrap_mode,
            ));
        }
    }
    out
}

/// Bijective bit-mixed permutation over `0..span` for 2D PBA×PBA collision grids.
fn pba_permute(r: u32, span: u32, seed: u32, step: u32, initiator: bool) -> u32 {
    if span <= 1 {
        return 0;
    }
    let mut pow2 = 1u32;
    let mut bits = 0u32;
    while pow2 < span {
        pow2 <<= 1;
        bits += 1;
    }
    let mask = pow2 - 1;
    let odd1 = ((step.wrapping_mul(2).wrapping_add(1)) & mask) | 1;
    let odd2 = ((if initiator { 0x9e37u32 } else { 0x85ebu32 }) | 1) & mask;
    let c1 = (seed ^ if initiator { 0x1357u32 } else { 0x6429u32 }) & mask;
    let c2 = ((seed >> 5) ^ if initiator { 0x2468u32 } else { 0x7531u32 }) & mask;
    let half_shift = (bits / 2).max(1);
    let mut x = r;
    loop {
        x = (x.wrapping_mul(odd1).wrapping_add(c1)) & mask;
        x ^= x >> half_shift;
        x = (x.wrapping_mul(odd2).wrapping_add(c2)) & mask;
        x ^= x >> 1;
        if x < span {
            return x;
        }
    }
}

/// Coprime birthday / PBA / Multi-PBA / GCD-modulo port generator.
fn birthday_or_focused_port(
    peer: &Nat4WireProfile,
    seed: u32,
    round: u16,
    pass: u32,
    idx: u32,
    initiator: bool,
) -> u16 {
    const PRIMES: &[u32] = &[251, 389, 509, 641, 769, 997, 1223, 1511];
    let salt = if initiator { 0u32 } else { 32256u32 };
    let bseed = seed.wrapping_add(salt) % 64512;
    let pstep = PRIMES[((seed >> 16) as usize) % PRIMES.len()];

    if let Some(pba) = peer.single_pba() {
        let span = pba.span();
        if pass == 0
            && (round & 1) == 0
            && pba.is_compact()
            && (pba.lo..=pba.hi).contains(&peer.base_port)
            && idx < span
        {
            if peer.wrap_mode == WrapMode::DualHalfCard && span >= 128 && span.is_multiple_of(2) {
                let half = span / 2;
                let mid = (u32::from(pba.lo) + half) as u16;
                if idx < half {
                    return pba_tip_advance(pba, peer.base_port, true, idx + 1);
                }
                let alt_tip = if peer.base_port >= mid {
                    peer.base_port - half as u16
                } else {
                    peer.base_port + half as u16
                };
                return pba_tip_advance(pba, alt_tip, true, idx - half + 1);
            }
            return pba_tip_advance(pba, peer.base_port, false, idx + 1);
        }
        let focus = span.min(1024);
        if idx < focus {
            let st = coprime_step(pstep, span);
            let off = (bseed + u32::from(round) * 37 + pass * 131 + idx * st) % span;
            return (u32::from(pba.lo) + off) as u16;
        }
    } else if pass < 2 {
        if (2..=MAX_PBA_BLOCKS).contains(&peer.pba_blocks.len()) {
            let total_span: u32 = peer.pba_blocks.iter().map(|b| b.span()).sum();
            let focus = total_span.min(512);
            if focus > 0 && idx < focus {
                let st = coprime_step(pstep, total_span);
                let mut off = (bseed + u32::from(round) * 41 + pass * 131 + idx * st) % total_span;
                for b in &peer.pba_blocks {
                    let bs = b.span();
                    if off < bs {
                        return (u32::from(b.lo) + off) as u16;
                    }
                    off -= bs;
                }
            }
        } else if (2..=64).contains(&peer.mod_step) && idx < 512 {
            let m = u32::from(peer.mod_step);
            let mut first = 1024u32;
            let rem0 = first % m;
            if rem0 != u32::from(peer.mod_rem) {
                first += (u32::from(peer.mod_rem) + m - rem0) % m;
            }
            if first <= 65535 {
                let count = (65535 - first) / m + 1;
                let st = coprime_step(pstep, count);
                let k = (bseed + u32::from(round) * 43 + pass * 137 + idx * st) % count;
                return (first + k * m) as u16;
            }
        }
    }

    let seq = u32::from(round) * 2048 + pass * 256 + idx;
    (1024 + (bseed + seq.wrapping_mul(pstep)) % 64512) as u16
}

/// Dyadic multi-resolution stride comb (`64512 = 504 * 128`, `gcd(197, 504) == 1`):
/// refines `[1024..65535]` at strides `128 -> 64 -> 32 -> 16` with zero duplicates,
/// honoring GCD modulo cosets and flipping parity cosets across rounds.
fn dyadic_comb_port(peer: &Nat4WireProfile, seed: u32, round: u16, idx: u32) -> u16 {
    if peer.single_pba().is_some() {
        return birthday_or_focused_port(peer, seed, round, 0, idx, true);
    }
    let mut base_r = (seed & 15) + if (round & 1) != 0 { 16 } else { 0 };
    if (2..=64).contains(&peer.mod_step) && round < 3 {
        let m = u32::from(peer.mod_step);
        if (m & (m - 1)) != 0 && idx < 504 {
            let mut first = 1024u32;
            let rem0 = first % m;
            if rem0 != u32::from(peer.mod_rem) {
                first += (u32::from(peer.mod_rem) + m - rem0) % m;
            }
            if first <= 65535 {
                let count = (65535 - first) / m + 1;
                let st = coprime_step(251, count);
                let k = ((seed % count) + u32::from(round) * 43 + idx * st) % count;
                return (first + k * m) as u16;
            }
        }
        let m2 = m.isolate_lowest_one();
        let rem = u32::from(peer.mod_rem);
        base_r = match m2 {
            32.. => rem & 31,
            16 => (rem & 15) + if (round & 1) != 0 { 16 } else { 0 },
            8 => {
                let c0 = (seed >> 3) & 1;
                match round % 3 {
                    0 => (c0 << 3) | (rem & 7),
                    1 => (((c0 ^ 1) << 3) | (rem & 7)) + 16,
                    _ => ((c0 << 3) | (rem & 7)) + 16,
                }
            }
            4 => {
                let coset = ((seed >> 2) + u32::from(round) * 3) & 7;
                (coset << 2) | (rem & 3)
            }
            2 => {
                let coset = ((seed >> 1) + u32::from(round) * 5) & 15;
                (coset << 1) | (rem & 1)
            }
            _ => base_r,
        };
    } else if round >= 2 {
        let r_xor = if (round & 1) != 0 { 3 } else { 1 };
        base_r = ((seed & 15) ^ r_xor) + if (round & 1) != 0 { 16 } else { 0 };
    }

    let seed_b = ((seed >> 4) + u32::from(round) * 73) % 504;
    let sub = ((idx / 504) & 7) as usize;
    let b_idx = idx % 504;
    const SUB_OFF: [u32; 8] = [0, 64, 32, 96, 16, 80, 48, 112];
    let bucket = (seed_b + b_idx * 197) % 504;
    let within = (base_r + SUB_OFF[sub]) & 127;
    (1024 + bucket * 128 + within) as u16
}

fn blade_comb_port(blade: &BladeInfo, elapsed_s: f64, pass: u32, slot: u32, stride: u32) -> u16 {
    let lead = if blade.rate_pps > 0 { -512i32 } else { -128i32 };
    let drift = if blade.rate_pps > 0 {
        (f64::from(blade.rate_pps) * elapsed_s.clamp(0.0, 15.0)).round() as i32
    } else {
        0
    };
    let phase = ((pass * 7) % stride.max(1)) as i32;
    port_wrap_add(
        blade.port,
        drift + lead + phase + (slot * stride.max(1)) as i32,
        WrapMode::Full,
    )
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

fn desired_candidate_sockets(
    strategy: PunchStrategy,
    own: &Nat4WireProfile,
    peer: &Nat4WireProfile,
    initiator: bool,
) -> usize {
    let pba_cap = own
        .compact_pba_span()
        .map(|span| ((span / 3) as usize).clamp(8, 64));
    let raw = match strategy {
        PunchStrategy::DirectCone => 0,
        PunchStrategy::SplitEim => {
            if own.is_cone_like() || own.kind == Nat4WireKind::SplitEim {
                0
            } else {
                16
            }
        }
        PunchStrategy::BladeComb => {
            if own.kind == Nat4WireKind::MultiBlade {
                63
            } else {
                0
            }
        }
        PunchStrategy::CrossStepped => 0,
        PunchStrategy::PbaGrid => {
            let max_span = own
                .single_pba()
                .map(PbaRange::span)
                .unwrap_or(256)
                .max(peer.single_pba().map(PbaRange::span).unwrap_or(256));
            if max_span <= 256 {
                31
            } else if max_span <= 1024 {
                47
            } else {
                63
            }
        }
        // Compact PBA side uses 1 socket to avoid exhausting its subscriber block;
        // sequential side also sprays from its primary socket so every outgoing port stays sequential.
        PunchStrategy::PbaVsSeq => 0,
        PunchStrategy::ConeVsSym => {
            if own.is_cone_like() {
                0
            } else if peer.is_cone_like() {
                if own.is_predictable_seq() { 15 } else { 95 }
            } else {
                15
            }
        }
        PunchStrategy::DyadicComb => {
            if own.kind == Nat4WireKind::DestHashed && !initiator {
                47
            } else if own.kind == Nat4WireKind::DestHashed && peer.kind == Nat4WireKind::DestHashed
            {
                31
            } else {
                0
            }
        }
        PunchStrategy::SeqVsRandom => {
            // Sequential side stays on 1 primary socket so its ports advance predictably through
            // the window; random/large-PBA side opens a dense multi-socket wall aimed at that window.
            if own.is_predictable_seq() { 0 } else { 95 }
        }
        PunchStrategy::BirthdayFallback => 63,
    };
    let capped = pba_cap.map_or(raw, |c| raw.min(c.saturating_sub(1)));
    capped.min(95)
}

async fn send_paced(
    sock: &UdpSocket,
    frame: &[u8],
    targets: impl IntoIterator<Item = SocketAddr>,
    cancel: &CancellationToken,
) -> u32 {
    let mut sent = 0u32;
    for (i, dst) in targets.into_iter().enumerate() {
        if cancel.is_cancelled() {
            break;
        }
        if sock.send_to(frame, dst).await.is_ok() {
            sent += 1;
        }
        if (i + 1) % MICRO_BURST_PACKETS == 0 {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(MICRO_BURST_GAP) => {}
            }
        }
    }
    sent
}

#[allow(
    clippy::too_many_arguments,
    reason = "punch probe transmitter takes hub, strategy, socket pool, peer profile, and timing state explicitly"
)]
async fn run_strategy_tx(
    hub: &Nat4DirectHub,
    strategy: PunchStrategy,
    sockets: &[Arc<UdpSocket>],
    own: &Nat4WireProfile,
    peer: &Nat4WireProfile,
    initiator: bool,
    round: u16,
    seed: u32,
    session_id: u64,
    punch_token: &[u8; 16],
    peer_learned_at: Instant,
    affinity: Option<&BladeAffinityEntry>,
    cancel: CancellationToken,
) {
    let probe = encode_punch_frame(PUNCH_SUB_PROBE, session_id, punch_token);
    let peer_ip = peer.primary_ipv4();
    let base_age_s = f64::from(peer.sample_age_ms) / 1000.0;
    let primary = &sockets[0];
    let preferred_half = affinity.filter(|a| a.ip == peer_ip).map(|a| a.port_half);
    let mut total_sent = 0u32;

    let elapsed_now = || base_age_s + peer_learned_at.elapsed().as_secs_f64();

    match strategy {
        PunchStrategy::DirectCone => {
            let dst = SocketAddr::V4(SocketAddrV4::new(peer_ip, peer.base_port));
            for _ in 0..8 {
                if cancel.is_cancelled() {
                    break;
                }
                let _ = primary.send_to(&probe, dst).await;
                total_sent += 1;
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                }
            }
        }
        PunchStrategy::SplitEim => {
            let peer_ports: Vec<u16> = if !peer.static_ports.is_empty() {
                peer.static_ports.clone()
            } else {
                vec![peer.base_port]
            };
            for pass in 0..6u32 {
                if cancel.is_cancelled() {
                    break;
                }
                if peer.kind == Nat4WireKind::SplitEim {
                    for sock in sockets {
                        for &p in &peer_ports {
                            let dst = SocketAddr::V4(SocketAddrV4::new(peer_ip, p));
                            if sock.send_to(&probe, dst).await.is_ok() {
                                total_sent += 1;
                            }
                        }
                    }
                } else {
                    // Own is Split-EIM, peer is symmetric: spray peer's predicted targets from primary.
                    let targets = build_peer_predicted_targets(
                        peer,
                        seed,
                        round,
                        pass,
                        elapsed_now(),
                        initiator,
                        256,
                        preferred_half,
                    );
                    total_sent += send_paced(primary, &probe, targets, &cancel).await;
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(350)) => {}
                }
            }
        }
        PunchStrategy::BladeComb => {
            let own_is_blade = own.kind == Nat4WireKind::MultiBlade;
            let peer_is_blade = peer.kind == Nat4WireKind::MultiBlade && !peer.blades.is_empty();
            for pass in 0..4u32 {
                if cancel.is_cancelled() {
                    break;
                }
                let el = elapsed_now();
                if peer_is_blade {
                    let nb = peer.blades.len();
                    let aff_idx = affinity.and_then(|a| {
                        peer.blades
                            .iter()
                            .position(|b| Ipv4Addr::from(b.ip) == a.ip)
                    });
                    let total_slots = 256usize;
                    let mut targets = Vec::with_capacity(total_slots);
                    if let Some(ai) = aff_idx
                        && nb >= 2
                    {
                        let aff_slots = (total_slots * 68) / 100;
                        let other_per = ((total_slots - aff_slots) / (nb - 1)).max(1);
                        for s in 0..aff_slots {
                            let b = &peer.blades[ai];
                            let p = blade_comb_port(b, el, pass, s as u32, BLADE_AFFINITY_STRIDE);
                            targets
                                .push(SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::from(b.ip), p)));
                        }
                        for (bi, b) in peer.blades.iter().enumerate() {
                            if bi == ai {
                                continue;
                            }
                            for s in 0..other_per {
                                let p = blade_comb_port(b, el, pass, s as u32, BLADE_STRIDE);
                                targets.push(SocketAddr::V4(SocketAddrV4::new(
                                    Ipv4Addr::from(b.ip),
                                    p,
                                )));
                            }
                        }
                    } else {
                        let per_b = (total_slots / nb).max(16);
                        for s in 0..per_b {
                            for b in &peer.blades {
                                let p = blade_comb_port(b, el, pass, s as u32, BLADE_STRIDE);
                                targets.push(SocketAddr::V4(SocketAddrV4::new(
                                    Ipv4Addr::from(b.ip),
                                    p,
                                )));
                            }
                        }
                    }
                    total_sent += send_paced(primary, &probe, targets, &cancel).await;
                }
                if own_is_blade {
                    // Open contiguous source wall across our blades aimed at peer's endpoint(s).
                    let dsts = if peer_is_blade {
                        peer.blades
                            .iter()
                            .map(|b| {
                                let p = blade_comb_port(b, el, pass, 0, 1);
                                SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::from(b.ip), p))
                            })
                            .collect::<Vec<_>>()
                    } else if peer.is_cone_like() {
                        vec![SocketAddr::V4(SocketAddrV4::new(peer_ip, peer.base_port))]
                    } else {
                        build_peer_predicted_targets(
                            peer,
                            seed,
                            round,
                            pass,
                            el,
                            initiator,
                            64,
                            preferred_half,
                        )
                    };
                    for (si, sock) in sockets.iter().enumerate() {
                        if cancel.is_cancelled() {
                            break;
                        }
                        if let Some(&dst) = dsts.get(si % dsts.len().max(1))
                            && sock.send_to(&probe, dst).await.is_ok()
                        {
                            total_sent += 1;
                        }
                        if (si + 1) % MICRO_BURST_PACKETS == 0 {
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => break,
                                _ = tokio::time::sleep(MICRO_BURST_GAP) => {}
                            }
                        }
                    }
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(450)) => {}
                }
            }
        }
        PunchStrategy::CrossStepped => {
            let multi_q = own.kind == Nat4WireKind::MultiQueue
                || peer.kind == Nat4WireKind::MultiQueue
                || peer.queues.len() >= 2;
            for pass in 0..4u32 {
                if cancel.is_cancelled() {
                    break;
                }
                let el = elapsed_now();
                let ports = if multi_q {
                    build_multiqueue_cross_ports(peer, initiator, pass, el, 256, preferred_half)
                } else {
                    build_cross_stepped_ports(peer, initiator, pass, el, CROSS_HALF)
                };
                let targets = ports
                    .into_iter()
                    .map(|p| SocketAddr::V4(SocketAddrV4::new(peer_ip, p)));
                total_sent += send_paced(primary, &probe, targets, &cancel).await;
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(380)) => {}
                }
            }
        }
        PunchStrategy::PbaGrid => {
            let Some(peer_pba) = peer.single_pba() else {
                return;
            };
            let peer_span = peer_pba.span();
            let own_span = own.single_pba().map(PbaRange::span).unwrap_or(peer_span);
            let max_span = peer_span.max(own_span);
            // Respect subscriber PBA port quota: total_socks * ports_per_sock kept well below block size.
            let ports_per_sock: u32 = if own_span <= 128 {
                4
            } else if max_span <= 256 {
                12
            } else if max_span <= 512 {
                16
            } else {
                18
            };
            let rounds: u32 = if max_span <= 512 { 2 } else { 3 };
            let total_socks = sockets.len() as u32;
            let perm_seed = seed.wrapping_add(u32::from(round) * 53);
            let perm_step = coprime_step(251 + (seed >> 16) % 1000, peer_span);

            for pass in 0..rounds {
                if cancel.is_cancelled() {
                    break;
                }
                for (si, sock) in sockets.iter().enumerate() {
                    if cancel.is_cancelled() {
                        break;
                    }
                    for k in 0..ports_per_sock {
                        let idx = pass * (total_socks * ports_per_sock)
                            + (si as u32) * ports_per_sock
                            + k;
                        let q = idx / peer_span;
                        let r = idx % peer_span;
                        let perm = pba_permute(r, peer_span, perm_seed, perm_step, initiator);
                        let off = (perm + q * 17) % peer_span;
                        let port = (u32::from(peer_pba.lo) + off) as u16;
                        let dst = SocketAddr::V4(SocketAddrV4::new(peer_ip, port));
                        if sock.send_to(&probe, dst).await.is_ok() {
                            total_sent += 1;
                        }
                    }
                    if (si + 1) % 8 == 0 {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => break,
                            _ = tokio::time::sleep(MICRO_BURST_GAP) => {}
                        }
                    }
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(400)) => {}
                }
            }
        }
        PunchStrategy::PbaVsSeq => {
            let own_compact_pba = own.compact_pba_span().is_some();
            if own_compact_pba {
                // Compact PBA side: use primary socket ONLY. When ADM, destination port sweeps
                // share a single NAT mapping so we can scan 128 sequential peer ports safely;
                // when APDM, cap well below block size so we never exhaust the subscriber block.
                let budget = if own.addr_only_dep {
                    128
                } else {
                    ((own.compact_pba_span().unwrap_or(128) / 4) as usize).clamp(16, 48)
                };
                for pass in 0..4u32 {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let el = elapsed_now();
                    let ports = build_multiqueue_cross_ports(
                        peer,
                        initiator,
                        pass,
                        el,
                        budget,
                        preferred_half,
                    );
                    let targets = ports
                        .into_iter()
                        .map(|p| SocketAddr::V4(SocketAddrV4::new(peer_ip, p)));
                    total_sent += send_paced(primary, &probe, targets, &cancel).await;
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(450)) => {}
                    }
                }
            } else {
                // Sequential side spraying peer's compact PBA block.
                let pba_span = peer.single_pba().map(PbaRange::span).unwrap_or(256);
                let per_pass = pba_span.min(256);
                for pass in 0..4u32 {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let targets = (0..per_pass).map(|i| {
                        let p = birthday_or_focused_port(peer, seed, round, pass, i, initiator);
                        SocketAddr::V4(SocketAddrV4::new(peer_ip, p))
                    });
                    total_sent += send_paced(primary, &probe, targets, &cancel).await;
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(400)) => {}
                    }
                }
            }
        }
        PunchStrategy::ConeVsSym => {
            if own.is_cone_like() {
                // Stable side sprays peer's predicted model.
                let passes = if peer.kind == Nat4WireKind::DestHashed {
                    16u32
                } else {
                    6u32
                };
                let gap = if peer.kind == Nat4WireKind::DestHashed {
                    Duration::from_millis(140)
                } else {
                    Duration::from_millis(350)
                };
                for pass in 0..passes {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let targets = if peer.kind == Nat4WireKind::DestHashed {
                        (0..64u32)
                            .map(|s| {
                                let p = dyadic_comb_port(peer, seed, round, pass * 64 + s);
                                SocketAddr::V4(SocketAddrV4::new(peer_ip, p))
                            })
                            .collect()
                    } else {
                        build_peer_predicted_targets(
                            peer,
                            seed,
                            round,
                            pass,
                            elapsed_now(),
                            initiator,
                            256,
                            preferred_half,
                        )
                    };
                    total_sent += send_paced(primary, &probe, targets, &cancel).await;
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(gap) => {}
                    }
                }
            } else {
                // Sym side sends from all candidate sockets to Cone's exact stable port.
                let dst = SocketAddr::V4(SocketAddrV4::new(peer_ip, peer.base_port));
                for _ in 0..4 {
                    if cancel.is_cancelled() {
                        break;
                    }
                    for (si, sock) in sockets.iter().enumerate() {
                        if sock.send_to(&probe, dst).await.is_ok() {
                            total_sent += 1;
                        }
                        if (si + 1) % MICRO_BURST_PACKETS == 0 {
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => break,
                                _ = tokio::time::sleep(MICRO_BURST_GAP) => {}
                            }
                        }
                    }
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(800)) => {}
                    }
                }
            }
        }
        PunchStrategy::DyadicComb => {
            if sockets.len() > 1 {
                // Receiver wall: spray each candidate socket across a compact band or dyadic subset.
                for pass in 0..6u32 {
                    if cancel.is_cancelled() {
                        break;
                    }
                    for (si, sock) in sockets.iter().enumerate() {
                        let p = if peer.is_predictable_seq() {
                            let el = elapsed_now();
                            let dir = if peer.step >= 0 { 1i32 } else { -1i32 };
                            let drift = (f64::from(peer.drift_rate_pps) * el).round() as i32;
                            port_wrap_add(
                                peer.base_port,
                                dir * (drift + (pass as i32 * 32) + si as i32),
                                peer.wrap_mode,
                            )
                        } else {
                            dyadic_comb_port(
                                peer,
                                seed,
                                round,
                                pass * (sockets.len() as u32) + si as u32,
                            )
                        };
                        let dst = SocketAddr::V4(SocketAddrV4::new(peer_ip, p));
                        if sock.send_to(&probe, dst).await.is_ok() {
                            total_sent += 1;
                        }
                    }
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(350)) => {}
                    }
                }
            } else {
                // Dyadic stride comb sender: 16 passes x 64 ports = 1024 ports (strides 128 -> 64 -> 32).
                for pass in 0..16u32 {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let targets = (0..64u32).map(|s| {
                        let p = dyadic_comb_port(peer, seed, round, pass * 64 + s);
                        SocketAddr::V4(SocketAddrV4::new(peer_ip, p))
                    });
                    total_sent += send_paced(primary, &probe, targets, &cancel).await;
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(150)) => {}
                    }
                }
            }
        }
        PunchStrategy::SeqVsRandom => {
            let own_seq = own.is_predictable_seq();
            if own_seq {
                // Sequential side sprays peer's PBA / Multi-PBA / mod-residue / birthday space
                // from its single primary socket so its own source ports walk cleanly through the window.
                let per_pass = if own.addr_only_dep { 256u32 } else { 128u32 };
                for pass in 0..6u32 {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let targets = (0..per_pass).map(|i| {
                        let p = birthday_or_focused_port(peer, seed, round, pass, i, initiator);
                        SocketAddr::V4(SocketAddrV4::new(peer_ip, p))
                    });
                    total_sent += send_paced(primary, &probe, targets, &cancel).await;
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(380)) => {}
                    }
                }
            } else {
                // Random / large-PBA side aims all candidate sockets directly into the sequential
                // peer's predicted window (rather than spraying random ports blindly).
                let win_len = if peer.addr_only_dep {
                    64usize
                } else {
                    128usize
                };
                let per_sock = if peer.addr_only_dep { 4usize } else { 16usize };
                for pass in 0..6u32 {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let win = build_peer_predicted_targets(
                        peer,
                        seed,
                        round,
                        pass,
                        elapsed_now(),
                        initiator,
                        win_len,
                        preferred_half,
                    );
                    if win.is_empty() {
                        break;
                    }
                    for (si, sock) in sockets.iter().enumerate() {
                        if cancel.is_cancelled() {
                            break;
                        }
                        let base = (si * per_sock) % win.len();
                        for k in 0..per_sock {
                            let dst = win[(base + k) % win.len()];
                            if sock.send_to(&probe, dst).await.is_ok() {
                                total_sent += 1;
                            }
                        }
                        if (si + 1) % 4 == 0 {
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => break,
                                _ = tokio::time::sleep(MICRO_BURST_GAP) => {}
                            }
                        }
                    }
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(380)) => {}
                    }
                }
            }
        }
        PunchStrategy::BirthdayFallback => {
            for pass in 0..6u32 {
                if cancel.is_cancelled() {
                    break;
                }
                let total_socks = sockets.len() as u32;
                let per_sock = if total_socks > 1 { 4u32 } else { 256u32 };
                for (si, sock) in sockets.iter().enumerate() {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let targets = (0..per_sock).map(|k| {
                        let idx = pass * (total_socks * per_sock) + (si as u32) * per_sock + k;
                        let p = birthday_or_focused_port(peer, seed, round, pass, idx, initiator);
                        SocketAddr::V4(SocketAddrV4::new(peer_ip, p))
                    });
                    total_sent += send_paced(sock, &probe, targets, &cancel).await;
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(400)) => {}
                }
            }
        }
    }

    // Track self-emitted packets for multi-queue background drift subtraction on subsequent rounds.
    if !own.addr_only_dep && own.kind != Nat4WireKind::MultiBlade {
        let mut qmem = hub.queue_mem.lock().unwrap();
        qmem.prev_self_pkts = qmem.prev_self_pkts.saturating_add(total_sent);
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "port prediction helper takes peer profile, PRNG seed, round, and budget bounds explicitly"
)]
fn build_peer_predicted_targets(
    peer: &Nat4WireProfile,
    seed: u32,
    round: u16,
    pass: u32,
    elapsed_s: f64,
    initiator: bool,
    budget: usize,
    preferred_half: Option<u8>,
) -> Vec<SocketAddr> {
    let ip = peer.primary_ipv4();
    match peer.kind {
        Nat4WireKind::Stepped if peer.is_predictable_seq() => {
            let step = if peer.step != 0 {
                i32::from(peer.step)
            } else {
                1
            };
            let step_mag = step.unsigned_abs().max(1) as i32;
            let drift_ports =
                (f64::from(peer.drift_rate_pps) * elapsed_s.clamp(0.0, 6.0)).round() as i32;
            let drift_steps = (drift_ports + step_mag / 2) / step_mag;
            let self_shift = if peer.addr_only_dep {
                0i32
            } else {
                (pass as i32) * (budget as i32)
            };
            let start = port_wrap_add(
                peer.base_port,
                step.saturating_mul(drift_steps + self_shift - 16),
                peer.wrap_mode,
            );
            (0..budget)
                .map(|i| {
                    let p = port_wrap_add(start, step.saturating_mul(i as i32), peer.wrap_mode);
                    SocketAddr::V4(SocketAddrV4::new(ip, p))
                })
                .collect()
        }
        Nat4WireKind::MultiQueue => {
            build_multiqueue_cross_ports(peer, initiator, pass, elapsed_s, budget, preferred_half)
                .into_iter()
                .map(|p| SocketAddr::V4(SocketAddrV4::new(ip, p)))
                .collect()
        }
        _ => (0..budget as u32)
            .map(|i| {
                let p = birthday_or_focused_port(peer, seed, round, pass, i, initiator);
                SocketAddr::V4(SocketAddrV4::new(ip, p))
            })
            .collect(),
    }
}

// ---------------------------------------------------------------------------
// iroh CustomTransport / CustomEndpoint / CustomSender implementation
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct Nat4DirectTransport {
    hub: Arc<Nat4DirectHub>,
}

impl Nat4DirectTransport {
    pub fn new(hub: Arc<Nat4DirectHub>) -> Arc<Self> {
        Arc::new(Self { hub })
    }
}

impl CustomTransport for Nat4DirectTransport {
    fn bind(&self) -> io::Result<Box<dyn CustomEndpoint>> {
        let (tx, rx) = mpsc::channel(INBOUND_QUEUE_CAP);
        *self.hub.inbound_tx.lock().unwrap() = Some(tx);
        Ok(Box::new(Nat4DirectEndpoint {
            hub: self.hub.clone(),
            rx,
        }))
    }
}

#[derive(Debug)]
struct Nat4DirectEndpoint {
    hub: Arc<Nat4DirectHub>,
    rx: mpsc::Receiver<InboundNat4Packet>,
}

impl CustomEndpoint for Nat4DirectEndpoint {
    fn watch_local_addrs(&self) -> n0_watcher::Direct<Vec<CustomAddr>> {
        self.hub.local_addrs.watch()
    }

    fn create_sender(&self) -> Arc<dyn CustomSender> {
        Arc::new(Nat4DirectSender {
            hub: self.hub.clone(),
        })
    }

    fn poll_recv(
        &mut self,
        cx: &mut Context,
        bufs: &mut [io::IoSliceMut<'_>],
        metas: &mut [noq_udp::RecvMeta],
        recv_infos: &mut [RecvInfo],
    ) -> Poll<io::Result<usize>> {
        let cap = bufs.len().min(metas.len()).min(recv_infos.len());
        if cap == 0 {
            return Poll::Ready(Ok(0));
        }
        let mut packets = Vec::with_capacity(cap.min(16));
        loop {
            packets.clear();
            match self.rx.poll_recv_many(cx, &mut packets, cap) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(0) => {
                    return Poll::Ready(Err(io::Error::other("nat4 direct channel closed")));
                }
                Poll::Ready(_) => {}
            }
            let mut count = 0usize;
            for pkt in packets.drain(..) {
                if pkt.payload.len() > bufs[count].len() {
                    continue;
                }
                bufs[count][..pkt.payload.len()].copy_from_slice(&pkt.payload);
                metas[count].len = pkt.payload.len();
                metas[count].stride = pkt.payload.len();
                metas[count].ecn = None;
                metas[count].dst_ip = None;
                recv_infos[count] = RecvInfo::new(pkt.from, None);
                count += 1;
                if count >= cap {
                    break;
                }
            }
            if count > 0 {
                return Poll::Ready(Ok(count));
            }
        }
    }
}

#[derive(Debug)]
struct Nat4DirectSender {
    hub: Arc<Nat4DirectHub>,
}

impl CustomSender for Nat4DirectSender {
    fn is_valid_send_addr(&self, addr: &CustomAddr) -> bool {
        is_nat4_addr(addr)
    }

    fn poll_send(
        &self,
        cx: &mut Context,
        dst: &CustomAddr,
        _src: Option<&CustomAddr>,
        transmit: &Transmit<'_>,
    ) -> Poll<io::Result<()>> {
        let Some(tunnel) = self.hub.lookup_tunnel(dst) else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "nat4 direct tunnel not active",
            )));
        };
        tunnel
            .last_active_ms
            .store(crate::utc::now_ms(), Ordering::Relaxed);
        if let Some(seg) = transmit.segment_size
            && seg > 0
        {
            for chunk in transmit.contents.chunks(seg) {
                match tunnel.sock.poll_send_to(cx, chunk, tunnel.remote) {
                    Poll::Ready(Ok(_)) => {}
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }
            Poll::Ready(Ok(()))
        } else {
            match tunnel
                .sock
                .poll_send_to(cx, transmit.contents, tunnel.remote)
            {
                Poll::Ready(Ok(_)) => Poll::Ready(Ok(())),
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            }
        }
    }
}
