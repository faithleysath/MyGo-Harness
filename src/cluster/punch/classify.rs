use super::{
    BLADE_SUBPOOL_JUMP, BladeInfo, CachedBlade, MAX_BLADES, MAX_DRIFT_RATE_PPS, MAX_PBA_BLOCKS,
    MAX_PBA_SPAN, MAX_QUEUES, MAX_STATIC_PORTS, Nat4Catalog, Nat4WireKind, Nat4WireProfile,
    PbaRange, QueueMemory, WrapMode,
};
use crate::cluster::stun::{StunSample, WitnessSet};
use std::{
    collections::{HashMap, HashSet},
    net::{Ipv4Addr, SocketAddrV4},
    time::{Duration, Instant},
};

// ---------------------------------------------------------------------------
// Port arithmetic & Chinese CGNAT hardware classifiers
// ---------------------------------------------------------------------------

pub(super) fn port_wrap_add(base: u16, delta: i32, mode: WrapMode) -> u16 {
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

pub(super) fn port_fwd_diff(newer: u16, older: u16, mode: WrapMode) -> u16 {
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

pub(super) fn port_min_dist(a: u16, b: u16, mode: WrapMode) -> u16 {
    if matches!(mode, WrapMode::DualHalfCard) && ((a < 32768) != (b < 32768)) {
        return 32768;
    }
    let d1 = port_fwd_diff(a, b, mode);
    let d2 = port_fwd_diff(b, a, mode);
    d1.min(d2)
}

/// Detect a cross-round subpool jump or queue switch larger than half the port space,
/// while ignoring normal `[32767 -> 1024]` / `[1024 -> 32767]` half-card boundary wraps.
pub(super) fn own_port_jumped(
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
pub(super) fn own_rate_update(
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
pub(super) fn punch_port_keep(mapped: u16, local: u16, stable: bool) -> bool {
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

pub(super) fn coprime_step(preferred: u32, span: u32) -> u32 {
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
pub(super) fn estimate_theil_sen_rate(samples: &[StunSample], step: i16, mode: WrapMode) -> u16 {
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
pub(super) fn classify_step_sequence(ports: &[u16]) -> Option<i16> {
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

pub(super) fn classify_catalog(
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
