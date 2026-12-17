use mygo_types::{BranchStatus, id::BranchId};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, watch};

const CLAIM_TTL: Duration = Duration::from_secs(10);
const MAX_PRESENCE_BRANCHES_PER_NODE: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchOccupancy {
    pub branch_id: BranchId,
    pub status: BranchStatus,
    #[serde(default)]
    pub reason: String,
    pub active_tasks: usize,
    pub updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerNetSummary {
    pub udp_v4: bool,
    pub udp_v6: bool,
    pub nat_v4: String,
    pub nat_v6: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_relay: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub captive_portal: Option<bool>,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct PeerWorkload {
    pub active_branches: usize,
    pub codemode_tasks: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodePresence {
    pub instance_id: u64,
    pub seq: u64,
    #[serde(default)]
    pub branches: Vec<BranchOccupancy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net: Option<PeerNetSummary>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunClaim {
    pub claim_id: String,
    pub node_id: String,
}

struct LocalClaim {
    claim_id: String,
    committing: bool,
    expires_at: Instant,
}

struct RemoteClaim {
    claim_id: String,
    node_id: String,
    expires_at: Instant,
}

struct PresenceInner {
    local_node_id: String,
    instance_id: u64,
    local_seq: u64,
    local: HashMap<BranchId, (u64, BranchOccupancy)>,
    local_net: Option<PeerNetSummary>,
    remote: HashMap<String, NodePresence>,
    local_claims: HashMap<BranchId, LocalClaim>,
    remote_claims: HashMap<BranchId, RemoteClaim>,
    branch_watchers: HashMap<BranchId, watch::Sender<Option<String>>>,
}

pub struct PresenceState {
    known_peer_count: AtomicUsize,
    local_nonempty: AtomicBool,
    has_null_attachments: AtomicBool,
    local_seq: AtomicU64,
    cluster_active_tx: watch::Sender<bool>,
    inner: Mutex<PresenceInner>,
    pub local_changed: Notify,
}

impl PresenceState {
    pub fn new() -> Arc<Self> {
        let mut raw = [0u8; 8];
        let _ = getrandom::fill(&mut raw);
        let instance_id = u64::from_le_bytes(raw).max(1);
        let (cluster_active_tx, _) = watch::channel(false);
        Arc::new(Self {
            known_peer_count: AtomicUsize::new(0),
            local_nonempty: AtomicBool::new(false),
            has_null_attachments: AtomicBool::new(false),
            local_seq: AtomicU64::new(1),
            cluster_active_tx,
            inner: Mutex::new(PresenceInner {
                local_node_id: String::new(),
                instance_id,
                local_seq: 1,
                local: HashMap::new(),
                local_net: None,
                remote: HashMap::new(),
                local_claims: HashMap::new(),
                remote_claims: HashMap::new(),
                branch_watchers: HashMap::new(),
            }),
            local_changed: Notify::new(),
        })
    }

    pub(crate) fn set_local_node_id(&self, node_id: String) {
        let mut guard = self.inner.lock().unwrap();
        guard.local_node_id = node_id;
    }

    pub fn local_node_id(&self) -> String {
        self.inner.lock().unwrap().local_node_id.clone()
    }

    pub(crate) fn set_known_peer_count(&self, count: usize) {
        let prev = self.known_peer_count.swap(count, Ordering::AcqRel);
        if (prev == 0) != (count == 0) {
            self.cluster_active_tx.send_replace(count > 0);
        }
    }

    pub fn known_peer_count(&self) -> usize {
        self.known_peer_count.load(Ordering::Acquire)
    }

    pub fn subscribe_cluster_active(&self) -> watch::Receiver<bool> {
        self.cluster_active_tx.subscribe()
    }

    pub(crate) fn has_any_local_state(&self) -> bool {
        self.local_nonempty.load(Ordering::Acquire)
    }

    pub(crate) fn set_has_null_attachments(&self, v: bool) {
        self.has_null_attachments.store(v, Ordering::Release);
    }

    pub fn has_null_attachments(&self) -> bool {
        self.has_null_attachments.load(Ordering::Acquire)
    }

    pub fn local_seq(&self) -> u64 {
        self.local_seq.load(Ordering::Acquire)
    }

    fn remote_owner_locked(
        inner: &PresenceInner,
        bid: BranchId,
    ) -> Option<(&String, &BranchOccupancy)> {
        inner
            .remote
            .iter()
            .filter_map(|(id, p)| {
                let i = p
                    .branches
                    .binary_search_by_key(&bid, |b| b.branch_id)
                    .ok()?;
                Some((id, &p.branches[i]))
            })
            .min_by_key(|(id, _)| *id)
    }

    fn notify_watcher_locked(inner: &mut PresenceInner, bid: BranchId) {
        let Some(tx) = inner.branch_watchers.get(&bid) else {
            return;
        };
        if tx.receiver_count() == 0 {
            inner.branch_watchers.remove(&bid);
            return;
        }
        let next = Self::remote_owner_locked(inner, bid).map(|(id, _)| id.clone());
        tx.send_if_modified(|cur| {
            if *cur == next {
                return false;
            }
            *cur = next;
            true
        });
    }

    fn prune_expired_claims_locked(inner: &mut PresenceInner, now: Instant) {
        // Keep committing local claims alive until their RAII ClaimReleaseGuard releases them.
        inner
            .local_claims
            .retain(|_, c| c.committing || now < c.expires_at);
        inner.remote_claims.retain(|_, c| now < c.expires_at);
    }

    pub(crate) fn set_local(&self, bid: BranchId, next: Option<BranchOccupancy>) -> bool {
        let changed = {
            let mut inner = self.inner.lock().unwrap();
            let unchanged = inner.local.get(&bid).map(|(_, occ)| occ) == next.as_ref();
            if !unchanged {
                match next {
                    Some(occ) => {
                        // Keep the epoch across status changes, never across a vacancy.
                        let seq = inner.local_seq;
                        let epoch = inner.local.get(&bid).map_or(seq, |(epoch, _)| *epoch);
                        inner.local.insert(bid, (epoch, occ));
                    }
                    None => {
                        inner.local.remove(&bid);
                    }
                }
                inner.local_seq = inner.local_seq.saturating_add(1);
                self.local_seq.store(inner.local_seq, Ordering::Release);
            }
            self.local_nonempty
                .store(!inner.local.is_empty(), Ordering::Release);
            !unchanged
        };
        if changed && self.known_peer_count.load(Ordering::Acquire) > 0 {
            self.local_changed.notify_one();
        }
        changed
    }

    pub fn local_owner(&self, bid: BranchId) -> Option<BranchOccupancy> {
        self.inner
            .lock()
            .unwrap()
            .local
            .get(&bid)
            .map(|(_, occ)| occ.clone())
    }

    pub fn local_epoch(&self, bid: BranchId) -> Option<u64> {
        self.inner
            .lock()
            .unwrap()
            .local
            .get(&bid)
            .map(|(epoch, _)| *epoch)
    }

    pub(crate) fn can_resume(&self, bid: BranchId, epoch: u64) -> bool {
        let mut inner = self.inner.lock().unwrap();
        Self::prune_expired_claims_locked(&mut inner, Instant::now());
        inner
            .local
            .get(&bid)
            .is_some_and(|(current, _)| *current == epoch)
            && !inner.remote_claims.contains_key(&bid)
            && Self::remote_owner_locked(&inner, bid).is_none()
    }

    pub fn remote_owner(&self, bid: BranchId) -> Option<(String, BranchOccupancy)> {
        let inner = self.inner.lock().unwrap();
        Self::remote_owner_locked(&inner, bid).map(|(id, occ)| (id.clone(), occ.clone()))
    }

    pub fn active_claim_holder_excluding(
        &self,
        bid: BranchId,
        exclude_node_id: &str,
    ) -> Option<(String, bool)> {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        Self::prune_expired_claims_locked(&mut inner, now);
        let local_id = inner.local_node_id.clone();
        if local_id != exclude_node_id
            && let Some(c) = inner.local_claims.get(&bid)
        {
            return Some((local_id, !c.committing));
        }
        if let Some(rc) = inner.remote_claims.get(&bid)
            && rc.node_id != exclude_node_id
        {
            return Some((rc.node_id.clone(), true));
        }
        None
    }

    pub fn set_local_net(&self, next: Option<PeerNetSummary>) -> bool {
        let changed = {
            let mut inner = self.inner.lock().unwrap();
            if inner.local_net == next {
                false
            } else {
                inner.local_net = next;
                inner.local_seq = inner.local_seq.saturating_add(1);
                self.local_seq.store(inner.local_seq, Ordering::Release);
                true
            }
        };
        if changed && self.known_peer_count.load(Ordering::Acquire) > 0 {
            self.local_changed.notify_one();
        }
        changed
    }

    pub fn peer_net(&self, node_id: &str) -> Option<PeerNetSummary> {
        self.inner
            .lock()
            .unwrap()
            .remote
            .get(node_id)
            .and_then(|p| p.net.clone())
    }

    pub fn peer_workload(&self, node_id: &str) -> PeerWorkload {
        let inner = self.inner.lock().unwrap();
        let Some(p) = inner.remote.get(node_id) else {
            return PeerWorkload::default();
        };
        PeerWorkload {
            active_branches: p.branches.len(),
            codemode_tasks: p.branches.iter().map(|b| b.active_tasks).sum(),
        }
    }

    pub fn local_snapshot(&self) -> NodePresence {
        let inner = self.inner.lock().unwrap();
        let mut branches: Vec<BranchOccupancy> =
            inner.local.values().map(|(_, occ)| occ.clone()).collect();
        branches.sort_by_key(|o| o.branch_id);
        branches.truncate(MAX_PRESENCE_BRANCHES_PER_NODE);
        NodePresence {
            instance_id: inner.instance_id,
            seq: inner.local_seq,
            branches,
            net: inner.local_net.clone(),
        }
    }

    pub fn apply_remote_presence(
        &self,
        from_peer: &str,
        mut incoming: NodePresence,
    ) -> Vec<BranchId> {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        Self::prune_expired_claims_locked(&mut inner, now);
        if from_peer.is_empty() || from_peer == inner.local_node_id {
            return Vec::new();
        }
        if let Some(prev) = inner.remote.get(from_peer)
            && incoming.instance_id != 0
            && prev.instance_id == incoming.instance_id
            && incoming.seq < prev.seq
        {
            return Vec::new();
        }
        incoming.branches.sort_by_key(|o| o.branch_id);
        incoming.branches.dedup_by_key(|o| o.branch_id);
        incoming.branches.truncate(MAX_PRESENCE_BRANCHES_PER_NODE);
        if let Some(net) = incoming.net.as_mut() {
            let normalize_nat = |value: &mut String| {
                if !matches!(value.as_str(), "cone" | "symmetric" | "unknown") {
                    *value = "unknown".to_owned();
                }
            };
            normalize_nat(&mut net.nat_v4);
            normalize_nat(&mut net.nat_v6);
            if let Some(relay) = net.preferred_relay.as_mut() {
                let mut end = relay.len().min(256);
                while !relay.is_char_boundary(end) {
                    end -= 1;
                }
                relay.truncate(end);
                if relay.is_empty() || relay.bytes().any(|b| b.is_ascii_control()) {
                    net.preferred_relay = None;
                }
            }
        }

        let old = inner
            .remote
            .get(from_peer)
            .map_or(&[][..], |p| p.branches.as_slice());
        let mut prev = old.iter().peekable();
        let mut next = incoming.branches.iter().peekable();
        let mut changed = Vec::new();
        while let (Some(a), Some(b)) = (prev.peek(), next.peek()) {
            match a.branch_id.cmp(&b.branch_id) {
                std::cmp::Ordering::Less => {
                    changed.push(a.branch_id);
                    prev.next();
                }
                std::cmp::Ordering::Greater => {
                    changed.push(b.branch_id);
                    next.next();
                }
                std::cmp::Ordering::Equal => {
                    if a != b {
                        changed.push(a.branch_id);
                    }
                    prev.next();
                    next.next();
                }
            }
        }
        changed.extend(prev.chain(next).map(|b| b.branch_id));
        inner.remote.insert(from_peer.to_owned(), incoming);
        for &bid in &changed {
            Self::notify_watcher_locked(&mut inner, bid);
        }
        changed
    }

    pub fn clear_peer(&self, peer_id: &str) -> Vec<BranchId> {
        let mut inner = self.inner.lock().unwrap();
        inner.remote_claims.retain(|_, rc| rc.node_id != peer_id);
        let Some(removed) = inner.remote.remove(peer_id) else {
            return Vec::new();
        };
        let changed: Vec<BranchId> = removed.branches.into_iter().map(|o| o.branch_id).collect();
        for &bid in &changed {
            Self::notify_watcher_locked(&mut inner, bid);
        }
        changed
    }

    pub fn clear_all_remote(&self) -> Vec<BranchId> {
        let mut inner = self.inner.lock().unwrap();
        inner.remote_claims.clear();
        let mut affected = HashSet::new();
        for np in inner.remote.drain().map(|(_, v)| v) {
            for occ in np.branches {
                affected.insert(occ.branch_id);
            }
        }
        let changed: Vec<BranchId> = affected.into_iter().collect();
        for &bid in &changed {
            Self::notify_watcher_locked(&mut inner, bid);
        }
        changed
    }

    pub fn try_acquire_local_claim(
        &self,
        bid: BranchId,
    ) -> std::result::Result<String, (String, bool)> {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).map_err(|_| ("entropy unavailable".to_owned(), false))?;
        let claim_id: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        Self::prune_expired_claims_locked(&mut inner, now);
        if inner.local.contains_key(&bid) {
            return Err(("branch is already occupied on this node".to_owned(), false));
        }
        if inner.local_claims.contains_key(&bid) {
            return Err((
                "branch run is already starting on this node".to_owned(),
                true,
            ));
        }
        if let Some(rc) = inner.remote_claims.get(&bid) {
            return Err((
                format!("branch is currently occupied on node {}", rc.node_id),
                true,
            ));
        }
        inner.local_claims.insert(
            bid,
            LocalClaim {
                claim_id: claim_id.clone(),
                committing: false,
                expires_at: now + CLAIM_TTL,
            },
        );
        Ok(claim_id)
    }

    pub fn promote_local_claim_to_committing(
        &self,
        bid: BranchId,
        claim_id: &str,
    ) -> std::result::Result<(), (String, bool)> {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        Self::prune_expired_claims_locked(&mut inner, now);
        if let Some(rc) = inner.remote_claims.get(&bid) {
            return Err((
                format!("branch is currently occupied on node {}", rc.node_id),
                true,
            ));
        }
        let Some(local) = inner.local_claims.get_mut(&bid) else {
            return Err(("branch run claim expired; retry".to_owned(), true));
        };
        if local.claim_id != claim_id {
            return Err(("branch run claim superseded; retry".to_owned(), true));
        }
        local.committing = true;
        Ok(())
    }

    pub fn release_local_claim(&self, bid: BranchId, claim_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .local_claims
            .get(&bid)
            .is_some_and(|c| c.claim_id == claim_id)
        {
            inner.local_claims.remove(&bid);
        }
    }

    pub(crate) fn check_or_register_remote_claim(
        &self,
        bid: BranchId,
        claim: &RunClaim,
    ) -> std::result::Result<(), (String, bool)> {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        Self::prune_expired_claims_locked(&mut inner, now);
        let local_id = inner.local_node_id.clone();
        if inner.local.contains_key(&bid) {
            return Err((local_id, false));
        }
        if let Some(lc) = inner.local_claims.get(&bid) {
            if lc.committing || claim.node_id >= local_id {
                return Err((local_id, !lc.committing));
            }
            // Local probing claim yields to smaller node_id on simultaneous probe tie-break.
            inner.local_claims.remove(&bid);
        }
        if let Some(rc) = inner.remote_claims.get(&bid)
            && (rc.node_id != claim.node_id || rc.claim_id != claim.claim_id)
        {
            return Err((rc.node_id.clone(), true));
        }
        inner.remote_claims.insert(
            bid,
            RemoteClaim {
                claim_id: claim.claim_id.clone(),
                node_id: claim.node_id.clone(),
                expires_at: now + CLAIM_TTL,
            },
        );
        Ok(())
    }

    pub fn release_remote_claim(&self, bid: BranchId, holder_node_id: &str, claim_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .remote_claims
            .get(&bid)
            .is_some_and(|rc| rc.node_id == holder_node_id && rc.claim_id == claim_id)
        {
            inner.remote_claims.remove(&bid);
        }
    }

    pub fn watch_remote_runner(&self, bid: BranchId) -> watch::Receiver<Option<String>> {
        let mut inner = self.inner.lock().unwrap();
        inner
            .branch_watchers
            .retain(|_, tx| tx.receiver_count() > 0);
        if let Some(tx) = inner.branch_watchers.get(&bid) {
            let mut rx = tx.subscribe();
            rx.borrow_and_update();
            return rx;
        }
        let initial = Self::remote_owner_locked(&inner, bid).map(|(id, _)| id.clone());
        let (tx, mut rx) = watch::channel(initial);
        rx.borrow_and_update();
        inner.branch_watchers.insert(bid, tx);
        rx
    }

    pub fn prune_branch_watcher(&self, bid: BranchId) {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .branch_watchers
            .get(&bid)
            .is_some_and(|tx| tx.receiver_count() == 0)
        {
            inner.branch_watchers.remove(&bid);
        }
    }
}
