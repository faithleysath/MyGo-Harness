use super::classify::{coprime_step, port_wrap_add};
use super::{
    BLADE_AFFINITY_STRIDE, BLADE_STRIDE, BladeAffinityEntry, BladeInfo, CROSS_HALF, MAX_PBA_BLOCKS,
    MICRO_BURST_GAP, MICRO_BURST_PACKETS, Nat4DirectHub, Nat4WireKind, Nat4WireProfile,
    PUNCH_SUB_PROBE, PbaRange, WrapMode, encode_punch_frame,
};
use std::{
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;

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

pub(super) fn select_strategy(own: &Nat4WireProfile, peer: &Nat4WireProfile) -> PunchStrategy {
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

pub(super) fn desired_candidate_sockets(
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
pub(super) async fn run_strategy_tx(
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
