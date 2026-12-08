use std::{
    collections::{HashMap, HashSet},
    io,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use iroh::{
    EndpointId,
    endpoint::{
        Connection, RecvStream,
        transports::{
            AddrKind, CustomEndpoint, CustomSender, CustomTransport, FourTuple, PathSelection,
            PathSelectionContext, PathSelectionData, PathSelector, RecvInfo, Transmit,
        },
    },
};
use iroh_base::CustomAddr;
use n0_watcher::Watchable;
use tokio::sync::mpsc;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::cluster::punch::MYGO_NAT4_DIRECT_TRANSPORT_ID;

/// Custom transport ID for MyGo 1-hop peer-assisted signaling and relay ("MYGORLY1").
pub const MYGO_PEER_RELAY_TRANSPORT_ID: u64 = 0x4D59_474F_524C_5931;
pub const RELAY_STREAM_MAGIC: u8 = 0x52; // 'R'
pub const MAX_RELAY_PACKET_BYTES: usize = 4096;
const OUTBOUND_QUEUE_CAP: usize = 64;
const INBOUND_QUEUE_CAP: usize = 256;
const MAX_HELPERS_PER_TARGET: usize = 2;

const OP_FORWARD: u8 = 1;
const OP_DELIVER: u8 = 2;

const IPV6_RTT_ADVANTAGE: Duration = Duration::from_millis(3);
const NAT4_CUSTOM_TIEBREAK: Duration = Duration::from_millis(1);
const RTT_SWITCHING_MIN: Duration = Duration::from_millis(5);

#[derive(Debug)]
struct RelayEnvelope {
    op: u8,
    peer_bytes: [u8; 32],
    payload: Vec<u8>,
}

#[derive(Debug)]
struct InboundPacket {
    from: CustomAddr,
    payload: Vec<u8>,
}

pub fn make_peer_relay_addr(helper: EndpointId, peer: EndpointId) -> CustomAddr {
    let mut data = [0u8; 64];
    data[..32].copy_from_slice(helper.as_bytes());
    data[32..64].copy_from_slice(peer.as_bytes());
    CustomAddr::from_parts(MYGO_PEER_RELAY_TRANSPORT_ID, &data)
}

pub fn parse_peer_relay_addr(addr: &CustomAddr) -> Option<(EndpointId, EndpointId)> {
    if addr.id() != MYGO_PEER_RELAY_TRANSPORT_ID {
        return None;
    }
    let data = addr.data();
    if data.len() != 64 {
        return None;
    }
    let helper_bytes: [u8; 32] = data[..32].try_into().ok()?;
    let peer_bytes: [u8; 32] = data[32..64].try_into().ok()?;
    let helper = EndpointId::from_bytes(&helper_bytes).ok()?;
    let peer = EndpointId::from_bytes(&peer_bytes).ok()?;
    Some((helper, peer))
}

pub fn format_peer_relay_addr(addr: &CustomAddr) -> Option<String> {
    let (helper, _) = parse_peer_relay_addr(addr)?;
    Some(format!("via:{helper}"))
}

#[derive(Clone, Debug)]
struct OutboundLink {
    conn_id: u64,
    tx: mpsc::Sender<RelayEnvelope>,
}

/// Manages 1-hop peer-relay forwarding queues, helper discovery table, and CustomTransport hooks.
#[derive(Debug)]
pub struct PeerRelayHub {
    local_id: EndpointId,
    /// Per-peer outbound relay stream writers keyed by peer EndpointId bytes.
    outbound: Mutex<HashMap<[u8; 32], OutboundLink>>,
    /// Direct helper table: target node_id -> set of helper node_ids that directly reach target.
    helpers_by_target: Mutex<HashMap<String, HashSet<String>>>,
    /// Reverse index: helper node_id -> targets advertised by that helper (for fast cleanup).
    targets_by_helper: Mutex<HashMap<String, HashSet<String>>>,
    /// Inbound packets delivered to this node's CustomEndpoint::poll_recv.
    inbound_tx: Mutex<Option<mpsc::Sender<InboundPacket>>>,
    local_addrs: Watchable<Vec<CustomAddr>>,
}

impl PeerRelayHub {
    pub fn new(local_id: EndpointId) -> Arc<Self> {
        Arc::new(Self {
            local_id,
            outbound: Mutex::default(),
            helpers_by_target: Mutex::default(),
            targets_by_helper: Mutex::default(),
            inbound_tx: Mutex::default(),
            local_addrs: Watchable::new(Vec::new()),
        })
    }

    /// Register a peer's live CLUSTER_ALPN connection for lazy outbound peer-relay streaming.
    pub fn register_peer_link(
        self: &Arc<Self>,
        peer_id: EndpointId,
        conn_id: u64,
        conn: Connection,
        cancel: CancellationToken,
        tasks: &TaskTracker,
    ) {
        let (tx, mut rx) = mpsc::channel::<RelayEnvelope>(OUTBOUND_QUEUE_CAP);
        let key = *peer_id.as_bytes();
        self.outbound
            .lock()
            .unwrap()
            .insert(key, OutboundLink { conn_id, tx });

        let hub = self.clone();
        tasks.spawn(async move {
            let mut send_stream = None;
            loop {
                let env = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = conn.closed() => break,
                    item = rx.recv() => match item {
                        Some(v) => v,
                        None => break,
                    },
                };
                if send_stream.is_none() {
                    match conn.open_uni().await {
                        Ok(mut s) => {
                            if s.write_all(&[RELAY_STREAM_MAGIC]).await.is_err() {
                                break;
                            }
                            send_stream = Some(s);
                        }
                        Err(_) => break,
                    }
                }
                if let Some(s) = send_stream.as_mut() {
                    let Ok(len) = u16::try_from(env.payload.len()) else {
                        continue;
                    };
                    let mut hdr = [0u8; 35];
                    hdr[0] = env.op;
                    hdr[1..3].copy_from_slice(&len.to_be_bytes());
                    hdr[3..35].copy_from_slice(&env.peer_bytes);
                    if s.write_all(&hdr).await.is_err() || s.write_all(&env.payload).await.is_err()
                    {
                        break;
                    }
                }
            }
            if let Some(mut s) = send_stream {
                let _ = s.finish();
            }
            let mut map = hub.outbound.lock().unwrap();
            if map.get(&key).is_some_and(|l| l.conn_id == conn_id) {
                map.remove(&key);
            }
        });
    }

    pub fn unregister_peer(&self, peer_id_str: &str) {
        if let Ok(id) = peer_id_str.parse::<EndpointId>() {
            self.outbound.lock().unwrap().remove(id.as_bytes());
        }
        self.remove_helper(peer_id_str);
    }

    pub fn clear_all(&self) {
        self.outbound.lock().unwrap().clear();
        self.helpers_by_target.lock().unwrap().clear();
        self.targets_by_helper.lock().unwrap().clear();
    }

    /// Update the set of peers directly reachable via `helper_id` (learned from PEX).
    pub fn update_helper_targets(
        &self,
        helper_id: &str,
        targets: impl IntoIterator<Item = String>,
    ) {
        let local_str = self.local_id.to_string();
        let next: HashSet<String> = targets
            .into_iter()
            .filter(|t| t != helper_id && t != &local_str && t.parse::<EndpointId>().is_ok())
            .take(64)
            .collect();

        let mut by_helper = self.targets_by_helper.lock().unwrap();
        let mut by_target = self.helpers_by_target.lock().unwrap();
        if let Some(old) = by_helper.remove(helper_id) {
            for t in old {
                if let Some(set) = by_target.get_mut(&t) {
                    set.remove(helper_id);
                    if set.is_empty() {
                        by_target.remove(&t);
                    }
                }
            }
        }
        if !next.is_empty() {
            for t in &next {
                by_target
                    .entry(t.clone())
                    .or_default()
                    .insert(helper_id.to_owned());
            }
            by_helper.insert(helper_id.to_owned(), next);
        }
    }

    pub fn remove_helper(&self, helper_id: &str) {
        let mut by_helper = self.targets_by_helper.lock().unwrap();
        let mut by_target = self.helpers_by_target.lock().unwrap();
        if let Some(old) = by_helper.remove(helper_id) {
            for t in old {
                if let Some(set) = by_target.get_mut(&t) {
                    set.remove(helper_id);
                    if set.is_empty() {
                        by_target.remove(&t);
                    }
                }
            }
        }
    }

    /// Return up to 2 best direct helper CustomAddrs to reach `target_id`, sorted by helper RTT.
    pub fn pick_relay_addrs<F>(&self, target_id: &str, mut helper_direct_rtt: F) -> Vec<CustomAddr>
    where
        F: FnMut(&str) -> Option<f64>,
    {
        let Ok(target_ep) = target_id.parse::<EndpointId>() else {
            return Vec::new();
        };
        let candidates: Vec<String> = {
            let by_target = self.helpers_by_target.lock().unwrap();
            by_target
                .get(target_id)
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default()
        };
        let mut ranked: Vec<(f64, EndpointId)> = Vec::new();
        for helper_str in candidates {
            if let Some(rtt) = helper_direct_rtt(&helper_str)
                && let Ok(helper_ep) = helper_str.parse::<EndpointId>()
            {
                ranked.push((rtt, helper_ep));
            }
        }
        ranked.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        ranked
            .into_iter()
            .take(MAX_HELPERS_PER_TARGET)
            .map(|(_, helper_ep)| make_peer_relay_addr(helper_ep, target_ep))
            .collect()
    }

    /// Handle an incoming unidirectional stream on CLUSTER_ALPN from an authenticated peer.
    /// Strictly enforces 1-hop forwarding: OP_FORWARD is forwarded only to direct online targets
    /// as OP_DELIVER, and OP_DELIVER is delivered locally without ever re-forwarding.
    pub async fn handle_incoming_uni<F>(
        self: Arc<Self>,
        from_peer: EndpointId,
        mut recv: RecvStream,
        cancel: CancellationToken,
        is_target_direct: F,
    ) where
        F: Fn(&str) -> bool + Send + Sync + 'static,
    {
        let mut magic = [0u8; 1];
        let read_magic = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            res = recv.read_exact(&mut magic) => res,
        };
        if read_magic.is_err() || magic[0] != RELAY_STREAM_MAGIC {
            return;
        }
        let from_bytes = *from_peer.as_bytes();
        let mut hdr = [0u8; 35];
        loop {
            let read_hdr = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                res = recv.read_exact(&mut hdr) => res,
            };
            if read_hdr.is_err() {
                return;
            }
            let op = hdr[0];
            let len = u16::from_be_bytes([hdr[1], hdr[2]]) as usize;
            if len == 0 || len > MAX_RELAY_PACKET_BYTES {
                return;
            }
            let peer_bytes: [u8; 32] = match hdr[3..35].try_into() {
                Ok(b) => b,
                Err(_) => return,
            };
            let mut payload = vec![0u8; len];
            let read_body = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                res = recv.read_exact(&mut payload) => res,
            };
            if read_body.is_err() {
                return;
            }
            match op {
                OP_FORWARD => {
                    // Peer `from_peer` asks us to forward `payload` to `target` (1-hop only).
                    if peer_bytes == *self.local_id.as_bytes() || peer_bytes == from_bytes {
                        continue;
                    }
                    let Ok(target_ep) = EndpointId::from_bytes(&peer_bytes) else {
                        continue;
                    };
                    let target_str = target_ep.to_string();
                    if !is_target_direct(&target_str) {
                        continue;
                    }
                    let tx = self
                        .outbound
                        .lock()
                        .unwrap()
                        .get(&peer_bytes)
                        .map(|l| l.tx.clone());
                    if let Some(tx) = tx {
                        let _ = tx.try_send(RelayEnvelope {
                            op: OP_DELIVER,
                            peer_bytes: from_bytes,
                            payload,
                        });
                    }
                }
                OP_DELIVER => {
                    // Helper `from_peer` delivers a packet originating from `source` to us.
                    if peer_bytes == *self.local_id.as_bytes() {
                        continue;
                    }
                    let Ok(source_ep) = EndpointId::from_bytes(&peer_bytes) else {
                        continue;
                    };
                    let from_addr = make_peer_relay_addr(from_peer, source_ep);
                    if let Some(tx) = self.inbound_tx.lock().unwrap().as_ref() {
                        let _ = tx.try_send(InboundPacket {
                            from: from_addr,
                            payload,
                        });
                    }
                }
                _ => return,
            }
        }
    }

    fn send_packet_sync(&self, dst: &CustomAddr, data: &[u8]) -> io::Result<()> {
        if data.is_empty() || data.len() > MAX_RELAY_PACKET_BYTES {
            return Ok(());
        }
        let Some((helper, target)) = parse_peer_relay_addr(dst) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid peer relay custom address",
            ));
        };
        let tx = self
            .outbound
            .lock()
            .unwrap()
            .get(helper.as_bytes())
            .map(|l| l.tx.clone());
        if let Some(tx) = tx {
            // Best-effort non-blocking send; QUIC handles packet drops natively.
            let _ = tx.try_send(RelayEnvelope {
                op: OP_FORWARD,
                peer_bytes: *target.as_bytes(),
                payload: data.to_vec(),
            });
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct PeerRelayTransport {
    hub: Arc<PeerRelayHub>,
}

impl PeerRelayTransport {
    pub fn new(hub: Arc<PeerRelayHub>) -> Arc<Self> {
        Arc::new(Self { hub })
    }
}

impl CustomTransport for PeerRelayTransport {
    fn bind(&self) -> io::Result<Box<dyn CustomEndpoint>> {
        let (tx, rx) = mpsc::channel(INBOUND_QUEUE_CAP);
        *self.hub.inbound_tx.lock().unwrap() = Some(tx);
        Ok(Box::new(PeerRelayEndpoint {
            hub: self.hub.clone(),
            rx,
        }))
    }
}

#[derive(Debug)]
struct PeerRelayEndpoint {
    hub: Arc<PeerRelayHub>,
    rx: mpsc::Receiver<InboundPacket>,
}

impl CustomEndpoint for PeerRelayEndpoint {
    fn watch_local_addrs(&self) -> n0_watcher::Direct<Vec<CustomAddr>> {
        self.hub.local_addrs.watch()
    }

    fn create_sender(&self) -> Arc<dyn CustomSender> {
        Arc::new(PeerRelaySender {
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
                    return Poll::Ready(Err(io::Error::other("peer relay channel closed")));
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
struct PeerRelaySender {
    hub: Arc<PeerRelayHub>,
}

impl CustomSender for PeerRelaySender {
    fn is_valid_send_addr(&self, addr: &CustomAddr) -> bool {
        parse_peer_relay_addr(addr).is_some()
    }

    fn poll_send(
        &self,
        _cx: &mut Context,
        dst: &CustomAddr,
        _src: Option<&CustomAddr>,
        transmit: &Transmit<'_>,
    ) -> Poll<io::Result<()>> {
        if let Some(seg) = transmit.segment_size
            && seg > 0
        {
            for chunk in transmit.contents.chunks(seg) {
                if let Err(err) = self.hub.send_packet_sync(dst, chunk) {
                    return Poll::Ready(Err(err));
                }
            }
        } else if let Err(err) = self.hub.send_packet_sync(dst, transmit.contents) {
            return Poll::Ready(Err(err));
        }
        Poll::Ready(Ok(()))
    }
}

/// 3-tier path selector:
/// Tier 0 (Primary): Direct IPv6 (-3ms preference) and Direct IPv4
/// Tier 1 (BackupRelay): iroh official Relay (avoids consuming user VPS bandwidth when n0 is healthy)
/// Tier 2 (BackupPeerRelay): MyGo 1-hop Peer-Relay (automatic failover & holepunching signaling)
#[derive(Debug, Default)]
pub struct ClusterPathSelector;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PathTier {
    PrimaryIp,
    BackupOfficialRelay,
    BackupPeerRelay,
}

impl ClusterPathSelector {
    fn sort_key(addr: &FourTuple, rtt: Duration) -> (PathTier, i128) {
        let (tier, bias) = match addr.addr_kind() {
            AddrKind::IpV6 => (
                PathTier::PrimaryIp,
                -(IPV6_RTT_ADVANTAGE.as_nanos() as i128),
            ),
            AddrKind::IpV4 => (PathTier::PrimaryIp, 0),
            AddrKind::Relay => (PathTier::BackupOfficialRelay, 0),
            AddrKind::Custom(id) if id == MYGO_PEER_RELAY_TRANSPORT_ID => {
                (PathTier::BackupPeerRelay, 0)
            }
            AddrKind::Custom(id) if id == MYGO_NAT4_DIRECT_TRANSPORT_ID => {
                (PathTier::PrimaryIp, NAT4_CUSTOM_TIEBREAK.as_nanos() as i128)
            }
            AddrKind::Custom(_) => (PathTier::PrimaryIp, 0),
        };
        (tier, (rtt.as_nanos() as i128).saturating_add(bias))
    }
}

impl PathSelector for ClusterPathSelector {
    fn select(&self, ctx: &PathSelectionContext<'_>) -> PathSelection {
        let current = ctx.current();
        let mut best: Option<(PathSelectionData<'_>, (PathTier, i128))> = None;
        let mut current_key: Option<(PathTier, i128)> = None;

        for psd in ctx.paths() {
            let network_path = psd.network_path();
            let Some(stats) = psd.stats() else {
                continue;
            };
            let key = Self::sort_key(network_path, stats.rtt);
            if Some(network_path) == current && current_key.is_none_or(|c| key < c) {
                current_key = Some(key);
            }
            if best.as_ref().is_none_or(|(_, b)| key < *b) {
                best = Some((psd, key));
            }
        }

        let mut selection = PathSelection::none();
        let Some((best_psd, (best_tier, best_biased))) = best else {
            return selection;
        };
        let Some((current_tier, current_biased)) = current_key else {
            selection.set(&best_psd);
            return selection;
        };

        if current_tier != best_tier
            || best_biased + (RTT_SWITCHING_MIN.as_nanos() as i128) <= current_biased
        {
            selection.set(&best_psd);
        }
        selection
    }
}
