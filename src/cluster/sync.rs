use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::body::Bytes;
use futures_util::{Stream, StreamExt, stream};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    Error, Result,
    cluster::{
        ClusterSignal, WeakMap,
        gov::{self, GovDelta},
        identity::{
            MAX_PEX_PEERS, PeerInfo, assert_membership_gen, list_peers, load_local_node,
            purge_peer_local_records, sample_peers_for_pex, self_peer_info, upsert_peer_if_gen,
            upsert_peer_if_gen_with_live,
        },
        ledger::{McpServerWire, merge_mcp_server_wire},
        net::{
            ClusterNet, RPC_BODY_MAX, RPC_BYTE_UNIT, RPC_READ_DEADLINE, RPC_REQ_HEADER_MAX,
            RPC_RESP_HEADER_MAX, RPC_WRITE_DEADLINE, read_frame_bounded, write_frame_timed,
        },
        punch::{PunchAnswer, PunchOffer},
        stun::{WitnessEchoReq, WitnessEchoResp, WitnessOpenReq, WitnessOpenResp},
    },
    events::Hub,
    id::{BranchId, McpServerId},
    store::Db,
};

mod blob;
mod config_records;
mod dialogue;
mod metadata;
mod reconcile;
use blob::ScopedBlobRef;
use reconcile::{Leaf, PrefixSummary, PullRound, RecordValue, Scope, Walk};

const MAX_CHUNK_CONCURRENCY: usize = 4;
const MAX_ATT_BYTE_PERMITS: usize = 128 * 1024 * 1024 / RPC_BYTE_UNIT;
const MAX_ATTACHMENT_PROBES: usize = 8;
const INBOUND_WORKERS: usize = 4;
const MAX_BLOCKING_CODEC: usize = 4;
const OFFLOAD_BYTES_THRESHOLD: usize = 64 * 1024;
const ANTI_ENTROPY_INTERVAL: Duration = Duration::from_secs(30);
const RPC_TIMEOUT_SHORT: Duration = Duration::from_secs(10);
const RPC_TIMEOUT_DATA: Duration = Duration::from_secs(20);
const RPC_TIMEOUT_OAUTH: Duration = Duration::from_secs(45);

#[derive(Serialize, Deserialize)]
enum RpcReq {
    GovSync {
        peer_db_epoch: String,
        since_gov_rev: i64,
    },
    ExchangePeers {
        self_info: PeerInfo,
        peers: Vec<PeerInfo>,
        direct_peers: Vec<String>,
        observed_addr: Option<String>,
    },
    NotifyDirty {
        gov: bool,
        catalog: bool,
        graph: bool,
    },
    Reconcile,
    RecordRoot {
        scope: Scope,
    },
    RecordPrefix {
        scope: Scope,
        prefix: String,
    },
    ReadRecords {
        scope: Scope,
        #[serde(deserialize_with = "reconcile::read_page")]
        leaves: Vec<Leaf>,
    },
    MessageChunk {
        id: crate::id::MessageId,
        offset: u32,
        len: u32,
    },
    HasBlob {
        proof: ScopedBlobRef,
    },
    GetBlobChunk {
        proof: ScopedBlobRef,
        offset: u64,
        len: u32,
    },
    HasMcpServer {
        server_id: McpServerId,
    },
    OAuthRefresh {
        server_id: McpServerId,
        generation: String,
        caller_server: Option<Box<McpServerWire>>,
        rejected_token_hash: Option<[u8; 32]>,
        hops_left: u8,
    },
    PunchOffer(PunchOffer),
    WitnessOpen(WitnessOpenReq),
    WitnessEcho(WitnessEchoReq),
    JoinProxy {
        joiner_iroh_id: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OAuthRefreshStatus {
    Refreshed,
    UpToDate,
    ReauthRequired,
}

#[derive(Serialize, Deserialize)]
enum RpcResp {
    GovDelta(GovDelta),
    Peers {
        self_info: PeerInfo,
        peers: Vec<PeerInfo>,
        direct_peers: Vec<String>,
        observed_addr: Option<String>,
    },
    Ack,
    Reconciled {
        complete: bool,
        more: bool,
        changed: bool,
    },
    RecordRoot(PrefixSummary),
    RecordChildren(Box<[PrefixSummary; 16]>),
    RecordLeaves(#[serde(deserialize_with = "reconcile::read_page")] Vec<Leaf>),
    Records(#[serde(deserialize_with = "reconcile::read_page")] Vec<RecordValue>),
    RecordStream(reconcile::RecordStream),
    MessageChunk,
    BlobAvailable,
    BlobChunk,
    McpServerPresence {
        active: bool,
    },
    OAuthRefreshResult {
        status: OAuthRefreshStatus,
        server: Option<Box<McpServerWire>>,
        error: Option<String>,
    },
    PunchAnswer(PunchAnswer),
    WitnessOpen(WitnessOpenResp),
    WitnessEcho(WitnessEchoResp),
    Error {
        message: String,
    },
}

fn encode_rpc<T: Serialize>(val: &T) -> Result<Vec<u8>> {
    postcard::to_allocvec(val).map_err(|e| Error::internal(format!("RPC encode failed: {e}")))
}

fn decode_rpc_bytes<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let (val, rest) = postcard::take_from_bytes(bytes)
        .map_err(|e| Error::bad(format!("invalid RPC frame: {e}")))?;
    if !rest.is_empty() {
        return Err(Error::bad("trailing bytes in RPC header"));
    }
    Ok(val)
}

#[derive(Debug, Serialize)]
pub struct SyncSummary {
    pub peers_queried: usize,
    pub catalog_rows_updated: usize,
    pub graph_updated: bool,
}

pub(crate) struct OAuthRefreshOutcome {
    pub status: OAuthRefreshStatus,
    pub server: Option<McpServerWire>,
    pub error: Option<String>,
}

enum InboundWork {
    Gov { mgen: i64, peer_id: String },
    Records { mgen: i64, peer_id: String },
}

#[derive(Default)]
struct InboundState {
    gov_peers: HashSet<(i64, String)>,
    gov_fifo: VecDeque<(i64, String)>,
    record_peers: HashSet<(i64, String)>,
    record_fifo: VecDeque<(i64, String)>,
}

#[derive(Default)]
struct RetryState {
    gov_dirty: bool,
    catalog_dirty: bool,
    graph_dirty: bool,
    attempts: u32,
    due: Option<Instant>,
}

// Each in-flight response owns exactly one disjoint range, in offset order.
fn ordered_chunks<F: Future<Output = Result<Vec<u8>>>>(
    total: usize,
    fetch: impl Fn(usize, usize) -> F,
) -> impl Stream<Item = Result<Vec<u8>>> {
    stream::iter((0..total).step_by(RPC_BODY_MAX))
        .map(move |offset| {
            let len = RPC_BODY_MAX.min(total - offset);
            let request = fetch(offset, len);
            async move {
                let bytes = request.await?;
                if bytes.len() != len {
                    return Err(Error::bad("chunk length does not match requested range"));
                }
                Ok(bytes)
            }
        })
        .buffered(MAX_CHUNK_CONCURRENCY)
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct PeerSyncStats {
    pub last_sync_at: Option<i64>,
    pub last_sync_duration_ms: Option<i64>,
    pub last_sync_error: Option<String>,
}

pub struct SyncEngine {
    db: Db,
    streams: Hub,
    net: Arc<ClusterNet>,
    signal: Arc<ClusterSignal>,
    gov_locks: WeakMap<String, AsyncMutex<()>>,
    record_locks: WeakMap<String, AsyncMutex<()>>,
    walks: Mutex<HashMap<(i64, String, Scope), Walk>>,
    record_batches: Semaphore,
    record_supplies: Semaphore,
    mcp_locks: WeakMap<McpServerId, AsyncMutex<()>>,
    att_locks: WeakMap<[u8; 32], AsyncMutex<()>>,
    att_byte_budget: Arc<Semaphore>,
    data_slots: Semaphore,
    peer_data_slots: WeakMap<String, Semaphore>,
    attachment_probes: Semaphore,
    seed_changed: Notify,
    blocking_sem: Arc<Semaphore>,
    inbound: Mutex<InboundState>,
    inbound_notify: Notify,
    outbound_retries: Mutex<HashMap<(i64, String), RetryState>>,
    retry_changed: Notify,
    sync_now_gate: AsyncMutex<()>,
    peer_sync: Mutex<HashMap<String, PeerSyncStats>>,
}

impl SyncEngine {
    pub fn new(
        db: Db,
        streams: Hub,
        net: Arc<ClusterNet>,
        signal: Arc<ClusterSignal>,
    ) -> Arc<Self> {
        Arc::new(Self {
            db,
            streams,
            net,
            signal,
            gov_locks: WeakMap::default(),
            record_locks: WeakMap::default(),
            walks: Mutex::default(),
            record_batches: Semaphore::new(4),
            record_supplies: Semaphore::new(4),
            mcp_locks: WeakMap::default(),
            att_locks: WeakMap::default(),
            att_byte_budget: Arc::new(Semaphore::new(MAX_ATT_BYTE_PERMITS)),
            data_slots: Semaphore::new(32),
            peer_data_slots: WeakMap::default(),
            attachment_probes: Semaphore::new(MAX_ATTACHMENT_PROBES),
            seed_changed: Notify::new(),
            blocking_sem: Arc::new(Semaphore::new(MAX_BLOCKING_CODEC)),
            inbound: Mutex::default(),
            inbound_notify: Notify::new(),
            outbound_retries: Mutex::default(),
            retry_changed: Notify::new(),
            sync_now_gate: AsyncMutex::new(()),
            peer_sync: Mutex::default(),
        })
    }

    pub fn peer_sync_stats(&self, peer_id: &str) -> Option<PeerSyncStats> {
        self.peer_sync.lock().unwrap().get(peer_id).cloned()
    }

    fn record_peer_sync(&self, mgen: i64, peer_id: &str, dur_ms: i64, status: Option<String>) {
        let mut map = self.peer_sync.lock().unwrap();
        if self.net.membership_gen() != mgen {
            return;
        }
        if map.len() >= 256 && !map.contains_key(peer_id) {
            return;
        }
        let now = crate::utc::now_ms();
        map.insert(
            peer_id.to_owned(),
            PeerSyncStats {
                last_sync_at: Some(now),
                last_sync_duration_ms: Some(dur_ms.max(0)),
                last_sync_error: status,
            },
        );
    }

    pub(crate) fn db(&self) -> &Db {
        &self.db
    }

    pub(crate) fn net(&self) -> &Arc<ClusterNet> {
        &self.net
    }

    pub(crate) fn signal(&self) -> &Arc<ClusterSignal> {
        &self.signal
    }

    pub(crate) fn mcp_lock(&self, server_id: McpServerId) -> Arc<AsyncMutex<()>> {
        self.mcp_locks
            .get_or_insert_with(&server_id, || AsyncMutex::new(()))
    }

    pub fn on_membership_switched(&self) {
        let mut st = self.inbound.lock().unwrap();
        st.gov_peers.clear();
        st.gov_fifo.clear();
        st.record_peers.clear();
        st.record_fifo.clear();
        drop(st);
        self.outbound_retries.lock().unwrap().clear();
        self.gov_locks.clear();
        self.record_locks.clear();
        self.peer_sync.lock().unwrap().clear();
        self.wake_eager_seed();
        self.walks.lock().unwrap().clear();
    }

    async fn run_blocking<F, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let permit = self
            .blocking_sem
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::internal("blocking worker pool closed"))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            f()
        })
        .await
        .map_err(|e| Error::internal(format!("blocking task panicked: {e}")))
    }

    async fn encode_resp_owned(&self, resp: RpcResp) -> Result<Vec<u8>> {
        let needs_offload = match &resp {
            RpcResp::Records(rows) => {
                rows.iter().map(RecordValue::bytes).sum::<usize>() > OFFLOAD_BYTES_THRESHOLD
            }
            RpcResp::OAuthRefreshResult {
                server: Some(s), ..
            } => {
                s.config_json.len()
                    + s.oauth
                        .as_ref()
                        .and_then(|o| o.credentials.as_ref())
                        .map_or(0, String::len)
                    > OFFLOAD_BYTES_THRESHOLD
            }
            _ => false,
        };
        if needs_offload {
            self.run_blocking(move || encode_rpc(&resp)).await?
        } else {
            encode_rpc(&resp)
        }
    }

    async fn decode_rpc<T: DeserializeOwned + Send + 'static>(&self, bytes: Vec<u8>) -> Result<T> {
        if bytes.len() > 256 * 1024 {
            self.run_blocking(move || decode_rpc_bytes(&bytes)).await?
        } else {
            decode_rpc_bytes(&bytes)
        }
    }

    pub fn spawn_loops(self: &Arc<Self>, stopping: CancellationToken, workers: &TaskTracker) {
        workers.spawn(Arc::clone(self).maintain_eager_seed(stopping.clone()));
        workers.spawn(
            stopping
                .clone()
                .run_until_cancelled_owned(self.clone().notify_peers()),
        );
        workers.spawn(
            stopping
                .clone()
                .run_until_cancelled_owned(self.clone().maintain_peer_sync()),
        );
        workers.spawn(
            stopping
                .clone()
                .run_until_cancelled_owned(self.clone().retry_notifications()),
        );

        for _ in 0..INBOUND_WORKERS {
            let eng = self.clone();
            let stop = stopping.clone();
            workers.spawn(async move {
                loop {
                    if stop.is_cancelled() {
                        break;
                    }
                    if let Some(work) = eng.pop_inbound_work() {
                        eng.process_inbound_work(work).await;
                        continue;
                    }
                    tokio::select! {
                        _ = stop.cancelled() => break,
                        _ = eng.inbound_notify.notified() => (),
                    }
                }
            });
        }
    }

    async fn notify_peers(self: Arc<Self>) {
        loop {
            self.signal.notified().await;
            let batch = self.signal.take();
            let meta = async {
                if batch.self_meta {
                    self.broadcast_peers().await;
                }
            };
            tokio::join!(
                meta,
                self.broadcast_dirty(batch.gov, batch.catalog, batch.graph, None)
            );
        }
    }

    async fn maintain_peer_sync(self: Arc<Self>) {
        let mut timer = tokio::time::interval_at(
            tokio::time::Instant::now() + ANTI_ENTROPY_INTERVAL,
            ANTI_ENTROPY_INTERVAL,
        );
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut pending = HashMap::<String, bool>::new();
        let mut running = HashSet::new();
        let mut jobs = futures_util::stream::FuturesUnordered::new();
        loop {
            while jobs.len() < 4 {
                let Some(peer) = pending.keys().find(|p| !running.contains(*p)).cloned() else {
                    break;
                };
                let connected = pending.remove(&peer).unwrap_or(false);
                running.insert(peer.clone());
                let eng = &self;
                jobs.push(async move {
                    if connected {
                        let _ = eng.on_peer_connected(&peer).await;
                    } else {
                        let _ = eng.sync_with_peers(Some(&peer), false).await;
                    }
                    peer
                });
            }
            tokio::select! {
                Some(peer) = jobs.next(), if !jobs.is_empty() => { running.remove(&peer); }
                _ = self.net.wait_peer_connected() => {
                    for peer in self.net.take_connected_peers() { pending.insert(peer, true); }
                }
                _ = timer.tick() => {
                    pending.retain(|peer, _| self.net.is_peer_online(peer));
                    for peer in self.net.online_peer_ids() { pending.entry(peer).or_default(); }
                }
            }
        }
    }

    async fn retry_notifications(self: Arc<Self>) {
        loop {
            let Some(deadline) = self.next_retry_deadline() else {
                self.retry_changed.notified().await;
                continue;
            };
            tokio::select! {
                _ = self.retry_changed.notified() => continue,
                _ = tokio::time::sleep_until(deadline.into()) => {}
            }
            let due = self.take_due_retries(Instant::now());
            stream::iter(due)
                .for_each_concurrent(8, |((mgen, peer), state)| {
                    self.send_dirty(
                        mgen,
                        vec![peer],
                        state.gov_dirty,
                        state.catalog_dirty,
                        state.graph_dirty,
                        state.attempts,
                    )
                })
                .await;
        }
    }

    fn next_retry_deadline(&self) -> Option<Instant> {
        self.outbound_retries
            .lock()
            .unwrap()
            .values()
            .filter_map(|s| s.due)
            .min()
    }

    fn take_due_retries(&self, now: Instant) -> Vec<((i64, String), RetryState)> {
        self.outbound_retries
            .lock()
            .unwrap()
            .extract_if(|_, s| s.due.is_some_and(|due| due <= now))
            .collect()
    }

    fn schedule_retry_dirty(
        &self,
        mgen: i64,
        peer: String,
        gov: bool,
        catalog: bool,
        graph: bool,
        attempts: u32,
    ) {
        let mut retries = self.outbound_retries.lock().unwrap();
        if self.net.membership_gen() != mgen || !self.net.is_peer_online(&peer) {
            return;
        }
        if retries.len() >= super::identity::MAX_CLUSTER_PEERS {
            retries
                .retain(|(generation, id), _| *generation == mgen && self.net.is_peer_online(id));
        }
        let st = retries.entry((mgen, peer)).or_default();
        st.gov_dirty |= gov;
        st.catalog_dirty |= catalog;
        st.graph_dirty |= graph;
        st.attempts = st.attempts.max(attempts + 1).min(5);
        let delay = match st.attempts {
            1 => 1,
            2 => 2,
            3 => 4,
            _ => 15,
        };
        let due = Instant::now() + Duration::from_secs(delay);
        st.due = Some(st.due.map_or(due, |prev| prev.min(due)));
        drop(retries);
        self.retry_changed.notify_one();
    }

    fn enqueue_inbound_dirty(
        &self,
        mgen: i64,
        from_peer: String,
        gov: bool,
        catalog: bool,
        graph: bool,
    ) {
        if self.net.membership_gen() != mgen {
            return;
        }
        let mut st = self.inbound.lock().unwrap();
        if self.net.membership_gen() != mgen {
            return;
        }
        if gov && st.gov_peers.insert((mgen, from_peer.clone())) {
            st.gov_fifo.push_back((mgen, from_peer.clone()));
        }
        if (catalog || graph) && st.record_peers.insert((mgen, from_peer.clone())) {
            st.record_fifo.push_back((mgen, from_peer));
        }
        drop(st);
        self.inbound_notify.notify_one();
    }

    fn pop_inbound_work(&self) -> Option<InboundWork> {
        let mut st = self.inbound.lock().unwrap();
        if let Some((mgen, peer_id)) = st.gov_fifo.pop_front() {
            st.gov_peers.remove(&(mgen, peer_id.clone()));
            return Some(InboundWork::Gov { mgen, peer_id });
        }
        if let Some((mgen, peer_id)) = st.record_fifo.pop_front() {
            st.record_peers.remove(&(mgen, peer_id.clone()));
            return Some(InboundWork::Records { mgen, peer_id });
        }
        None
    }

    async fn process_inbound_work(&self, work: InboundWork) {
        let cur_mgen = self.net.membership_gen();
        match work {
            InboundWork::Gov { mgen, peer_id } => {
                if mgen != cur_mgen {
                    return;
                }
                if let Ok(inserted) = self.pull_gov_from_peer(&peer_id, mgen).await
                    && inserted > 0
                    && self.net.membership_gen() == cur_mgen
                {
                    self.broadcast_dirty(true, false, false, Some(&peer_id))
                        .await;
                }
            }
            InboundWork::Records { mgen, peer_id } => {
                if mgen == cur_mgen {
                    let _ = self.pull_records_from_peer(&peer_id, mgen).await;
                }
            }
        }
    }

    async fn rpc(
        &self,
        peer_id: &str,
        mgen: i64,
        req: &RpcReq,
        timeout: Duration,
    ) -> Result<(RpcResp, Vec<u8>)> {
        let _slots = if matches!(
            req,
            RpcReq::GetBlobChunk { .. } | RpcReq::MessageChunk { .. } | RpcReq::ReadRecords { .. }
        ) {
            let per_peer = self
                .peer_data_slots
                .get_or_insert_with(peer_id, || Semaphore::new(8));
            let peer_slot = per_peer
                .acquire_owned()
                .await
                .map_err(|_| Error::internal("peer data scheduler closed"))?;
            let slot = self
                .data_slots
                .acquire()
                .await
                .map_err(|_| Error::internal("data scheduler closed"))?;
            Some((peer_slot, slot))
        } else {
            None
        };
        let (header_limit, body_limit) = match req {
            RpcReq::RecordRoot { .. } | RpcReq::NotifyDirty { .. } | RpcReq::Reconcile => (1024, 0),
            RpcReq::RecordPrefix { .. } => (reconcile::PREFIX_RESPONSE_MAX, 0),
            RpcReq::ReadRecords { .. } => (reconcile::BATCH_BYTES + 128, 0),
            RpcReq::GovSync { .. } => (RPC_RESP_HEADER_MAX, 0),
            RpcReq::MessageChunk { len, .. } | RpcReq::GetBlobChunk { len, .. } => {
                (1024, (*len as usize).min(RPC_BODY_MAX))
            }
            _ => (RPC_RESP_HEADER_MAX, RPC_BODY_MAX),
        };
        let req_bytes = Bytes::from(encode_rpc(req)?);
        let Some(conn) = self.net.get_connection(peer_id, mgen) else {
            return Err(Error::conflict(format!("peer {peer_id} is offline")));
        };
        if req_bytes.len() > RPC_REQ_HEADER_MAX {
            return Err(Error::bad("RPC request header exceeds bound"));
        }
        let byte_budget = self.net.rpc_byte_budget().clone();
        let (mut recv, (hdr, body, permits)) = tokio::time::timeout(timeout, async {
            let (mut send, mut recv) = conn
                .open_bi()
                .await
                .map_err(|e| Error::internal(format!("open RPC stream failed: {e}")))?;
            write_frame_timed(&mut send, req_bytes, None, RPC_WRITE_DEADLINE).await?;
            let frame =
                read_frame_bounded(&mut recv, header_limit, body_limit, &byte_budget, timeout)
                    .await?;
            Ok::<_, Error>((recv, frame))
        })
        .await
        .map_err(|_| Error::internal("cluster RPC timed out"))??;

        let resp: RpcResp = self.decode_rpc(hdr).await?;
        drop(permits);
        match resp {
            RpcResp::RecordStream(descriptor) => {
                let RpcReq::ReadRecords { scope, leaves } = req else {
                    return Err(Error::bad("unexpected record stream"));
                };
                let reply = self
                    .receive_record_stream(
                        &mut recv,
                        peer_id,
                        mgen,
                        *scope,
                        leaves.first(),
                        descriptor,
                    )
                    .await?;
                Ok((reply, body))
            }
            RpcResp::Error { message } => Err(Error::conflict(message)),
            reply => Ok((reply, body)),
        }
    }

    pub async fn handle_rpc(
        self: Arc<Self>,
        from_peer: String,
        mut send: iroh::endpoint::SendStream,
        mut recv: iroh::endpoint::RecvStream,
        conn_gen: i64,
        gen_cancel: CancellationToken,
        net: Arc<ClusterNet>,
    ) {
        let Some(_global_permit) = tokio::time::timeout(
            Duration::from_secs(2),
            net.global_rpc_sem().clone().acquire_owned(),
        )
        .await
        .ok()
        .and_then(|r| r.ok()) else {
            return;
        };
        let peer_sem = net.peer_rpc_sem(&from_peer);
        let Some(_peer_permit) =
            tokio::time::timeout(Duration::from_secs(2), peer_sem.acquire_owned())
                .await
                .ok()
                .and_then(|r| r.ok())
        else {
            return;
        };

        let res = tokio::select! {
            _ = gen_cancel.cancelled() => return,
            r = async {
                if net.membership_gen() != conn_gen {
                    return Err(Error::conflict("membership generation superseded"));
                }
                let (hdr, _, permits) = read_frame_bounded(
                    &mut recv,
                    RPC_REQ_HEADER_MAX,
                    0,
                    net.rpc_byte_budget(),
                    RPC_READ_DEADLINE,
                )
                .await?;
                let req: RpcReq = self.decode_rpc(hdr).await?;
                drop(permits);
                if let RpcReq::JoinProxy { joiner_iroh_id } = req {
                    self.net
                        .admit_proxied_join(&mut send, &mut recv, joiner_iroh_id)
                        .await;
                    return Ok(None);
                }
                // Slow readers retain their page slot until the frame is sent. Pulling from
                // another node uses a different pool so bidirectional sync can always serve.
                let page_slot = if matches!(&req, RpcReq::ReadRecords { .. }) {
                    Some(tokio::time::timeout(Duration::from_secs(2), self.record_supplies.acquire())
                        .await.map_err(|_| Error::conflict("record supply queue is busy"))?
                        .map_err(|_| Error::internal("record supply scheduler closed"))?)
                } else { None };
                let record_scope = match &req {
                    RpcReq::RecordRoot { scope } | RpcReq::RecordPrefix { scope, .. } | RpcReq::ReadRecords { scope, .. } => Some(*scope),
                    RpcReq::MessageChunk { .. } => Some(Scope::Workspace),
                    _ => None,
                };
                let (reply, body) = self.dispatch_rpc(&from_peer, req, conn_gen).await?;
                if let RpcResp::RecordStream(descriptor) = reply {
                    let (Some(scope), Some(raw)) = (record_scope, body) else { return Err(Error::internal("missing record stream")); };
                    if self.send_record_stream(&mut send, &from_peer, conn_gen, scope, descriptor, raw).await.is_err() {
                        let _ = send.reset(1u32.into());
                    }
                    return Ok(None);
                }
                Ok(Some((reply, body, record_scope, page_slot)))
            } => r,
        };

        if gen_cancel.is_cancelled() || net.membership_gen() != conn_gen {
            return;
        }
        match res {
            Ok(None) => {}
            Ok(Some((resp, bin, record_scope, _page_slot))) => {
                if let Ok(hdr) = self.encode_resp_owned(resp).await {
                    // A large page may have waited for a codec worker since its SQL read.
                    if let Some(scope) = record_scope
                        && !self
                            .load_peer_sync_scopes(&from_peer, conn_gen)
                            .await
                            .is_ok_and(|(local, remote)| scope.permits(&remote, &local))
                    {
                        return;
                    }
                    tokio::select! {
                        _ = gen_cancel.cancelled() => (),
                        _ = write_frame_timed(&mut send, hdr.into(), bin.map(Bytes::from), RPC_WRITE_DEADLINE) => (),
                    }
                }
            }
            Err(err) => {
                tracing::warn!(peer = %from_peer, status = %err.0, "cluster RPC failed");
                if let Ok(hdr) = encode_rpc(&RpcResp::Error { message: err.1 }) {
                    let _ =
                        write_frame_timed(&mut send, hdr.into(), None, RPC_WRITE_DEADLINE).await;
                }
            }
        }
    }

    async fn load_peer_sync_scopes(
        &self,
        peer_id: &str,
        expected_mgen: i64,
    ) -> Result<(gov::DataScopes, gov::DataScopes)> {
        let ceiling = self.net.local_cap_ceiling().clone();
        let pid = peer_id.to_owned();
        self.db
            .call(move |s| {
                assert_membership_gen(&s.conn, expected_mgen)?;
                catalog_scopes(&s.conn, &pid, &ceiling)
            })
            .await
    }

    async fn acquire_staging_budget(
        &self,
        units: u32,
        label: &str,
    ) -> Result<tokio::sync::OwnedSemaphorePermit> {
        tokio::time::timeout(
            RPC_TIMEOUT_DATA,
            self.att_byte_budget.clone().acquire_many_owned(units),
        )
        .await
        .map_err(|_| Error::conflict(format!("{label} staging budget saturated")))?
        .map_err(|_| Error::internal(format!("{label} budget closed")))
    }

    async fn dispatch_rpc(
        self: &Arc<Self>,
        from_peer: &str,
        req: RpcReq,
        conn_gen: i64,
    ) -> Result<(RpcResp, Option<Vec<u8>>)> {
        if self.net.membership_gen() != conn_gen {
            return Err(Error::conflict("membership generation changed"));
        }
        let ceiling = self.net.local_cap_ceiling().clone();
        let from_id = from_peer.to_owned();
        let (peer_gov, self_acl) = self
            .db
            .call(move |s| {
                assert_membership_gen(&s.conn, conn_gen)?;
                let peer_gov = active_peer(&s.conn, &from_id)?;
                let self_acl = gov::self_effective_acl(&s.conn, &ceiling)?;
                Ok((peer_gov, self_acl))
            })
            .await?;
        match req {
            RpcReq::GovSync {
                peer_db_epoch,
                since_gov_rev,
            } => {
                let peer = from_peer.to_owned();
                let delta = self
                    .db
                    .call(move |s| {
                        let local = load_local_node(&s.conn)?;
                        if local.membership_gen != conn_gen {
                            return Err(Error::conflict("membership changed"));
                        }
                        active_peer(&s.conn, &peer)?;
                        let rev = if peer_db_epoch == local.db_epoch {
                            since_gov_rev.max(0)
                        } else {
                            0
                        };
                        gov::read_gov_delta(&s.conn, rev)
                    })
                    .await?;
                Ok((RpcResp::GovDelta(delta), None))
            }
            RpcReq::ExchangePeers {
                self_info,
                mut peers,
                direct_peers,
                observed_addr,
            } => {
                peers.truncate(MAX_PEX_PEERS);
                self.net
                    .record_observed_addr(observed_addr.as_deref())
                    .await;
                let live_direct = self.net.peer_direct_remote_addr(from_peer);
                let helper_found = peer_gov.acl.allow_relay
                    && self.net.update_peer_helpers(from_peer, direct_peers);
                let addr = self.net.endpoint_addr();
                let my_direct_peers = if self_acl.allow_relay {
                    self.net.direct_peer_ids(Some(from_peer))
                } else {
                    Vec::new()
                };
                let reply_observed = self
                    .net
                    .peer_global_remote_addr(from_peer)
                    .map(|sa| sa.to_string());
                let (my_info, my_peers, discovered) = self
                    .db
                    .call(move |s| {
                        let (local, changed) = s.transaction(|tx| {
                            let local = load_local_node(tx.conn)?;
                            if local.membership_gen != conn_gen {
                                return Err(Error::conflict("membership changed during PEX"));
                            }
                            let changed = apply_pex_peers(
                                tx,
                                &local.node_id,
                                &self_info,
                                &peers,
                                live_direct,
                                conn_gen,
                            )?;
                            Ok((local, changed))
                        })?;
                        let my_peers = sample_peers_for_pex(list_peers(&s.conn)?, MAX_PEX_PEERS);
                        Ok((self_peer_info(&local, &addr), my_peers, changed))
                    })
                    .await?;
                if discovered || helper_found {
                    self.net.wake_dialer();
                }
                Ok((
                    RpcResp::Peers {
                        self_info: my_info,
                        peers: my_peers,
                        direct_peers: my_direct_peers,
                        observed_addr: reply_observed,
                    },
                    None,
                ))
            }
            RpcReq::NotifyDirty {
                gov,
                catalog,
                graph,
            } => {
                let reader = &self_acl.data;
                let writer = &peer_gov.acl.data;
                let want_catalog = catalog
                    && (Scope::Catalog.permits(reader, writer)
                        || Scope::Secrets.permits(reader, writer));
                let want_graph = graph && Scope::Workspace.permits(reader, writer);
                self.enqueue_inbound_dirty(
                    conn_gen,
                    from_peer.to_owned(),
                    gov,
                    want_catalog,
                    want_graph,
                );
                Ok((RpcResp::Ack, None))
            }
            RpcReq::MessageChunk { id, offset, len } => Ok((
                RpcResp::MessageChunk,
                Some(
                    self.message_chunk(from_peer.to_owned(), conn_gen, id, offset, len)
                        .await?,
                ),
            )),
            RpcReq::Reconcile => {
                // Leave RPC stream capacity for data requests while a pull is already running.
                let lock = self.record_lock(from_peer);
                let Ok(_guard) = lock.try_lock() else {
                    return Ok((
                        RpcResp::Reconciled {
                            complete: false,
                            more: true,
                            changed: false,
                        },
                        None,
                    ));
                };
                let round = self.run_record_round(from_peer, conn_gen).await?;
                self.load_peer_sync_scopes(from_peer, conn_gen).await?;
                Ok((
                    RpcResp::Reconciled {
                        complete: round.complete,
                        more: round.more,
                        changed: round.changed,
                    },
                    None,
                ))
            }
            RpcReq::RecordRoot { scope } => {
                Ok((self.serve_root(from_peer, conn_gen, scope).await?, None))
            }
            RpcReq::RecordPrefix { scope, prefix } => Ok((
                self.serve_prefix(from_peer, conn_gen, scope, prefix)
                    .await?,
                None,
            )),
            RpcReq::ReadRecords { scope, leaves } => {
                self.serve_records(from_peer, conn_gen, scope, leaves).await
            }
            RpcReq::HasBlob { proof } => self.serve_blob(from_peer, conn_gen, proof, None).await,
            RpcReq::GetBlobChunk { proof, offset, len } => {
                self.serve_blob(from_peer, conn_gen, proof, Some((offset, len)))
                    .await
            }
            RpcReq::HasMcpServer { server_id } => {
                let active = self
                    .check_oauth_peer(from_peer, conn_gen, server_id)
                    .await
                    .is_ok();
                Ok((RpcResp::McpServerPresence { active }, None))
            }
            RpcReq::OAuthRefresh {
                server_id,
                generation,
                caller_server,
                rejected_token_hash,
                hops_left,
            } => {
                if !peer_gov.acl.data.secrets_read
                    || !peer_gov.acl.data.secrets_write
                    || !self_acl.data.secrets_write
                {
                    return Err(Error::forbidden(
                        "peer lacks secrets permission for OAuth refresh",
                    ));
                }
                match crate::mcp::oauth::coord::handle_refresh_rpc(
                    self,
                    (from_peer, conn_gen),
                    server_id,
                    generation,
                    caller_server.map(|s| *s),
                    rejected_token_hash,
                    hops_left,
                )
                .await
                {
                    Ok(res) => {
                        self.check_oauth_peer(from_peer, conn_gen, server_id)
                            .await?;
                        Ok((
                            RpcResp::OAuthRefreshResult {
                                status: res.status,
                                server: res.server.map(Box::new),
                                error: res.error,
                            },
                            None,
                        ))
                    }
                    Err(err) => Ok((RpcResp::Error { message: err.1 }, None)),
                }
            }
            RpcReq::PunchOffer(offer) => {
                let ans = self.net.handle_punch_offer(from_peer, offer).await;
                Ok((RpcResp::PunchAnswer(ans), None))
            }
            RpcReq::WitnessOpen(req) => {
                let resp = self.net.handle_witness_open(from_peer, req).await;
                Ok((RpcResp::WitnessOpen(resp), None))
            }
            RpcReq::WitnessEcho(req) => {
                let resp = self.net.handle_witness_echo(from_peer, req).await;
                Ok((RpcResp::WitnessEcho(resp), None))
            }
            RpcReq::JoinProxy { .. } => Err(Error::bad("unexpected JoinProxy dispatch")),
        }
    }

    async fn on_peer_connected(&self, peer_id: &str) -> Result<()> {
        let mgen = self.net.membership_gen();
        if let Err(e) = self.pull_gov_from_peer(peer_id, mgen).await {
            tracing::warn!(%peer_id, status = %e.0, "initial governance sync failed");
        }
        if !self.net.is_peer_online(peer_id) {
            return Ok(());
        }
        if let Err(e) = self.exchange_peers_with(peer_id).await {
            tracing::warn!(%peer_id, status = %e.0, "peer exchange failed");
        }
        if let Err(e) = self.pull_records_from_peer(peer_id, mgen).await {
            tracing::warn!(%peer_id, status = %e.0, "initial peer sync failed");
        }
        Ok(())
    }

    async fn exchange_peers_with(&self, peer_id: &str) -> Result<()> {
        let mgen = self.net.membership_gen();
        let addr = self.net.endpoint_addr();
        let ceiling = self.net.local_cap_ceiling().clone();
        let peer_id_owned = peer_id.to_owned();
        let observed_remote = self
            .net
            .peer_global_remote_addr(peer_id)
            .map(|sa| sa.to_string());
        let (self_info, peers, self_allow_relay, peer_allow_relay) = self
            .db
            .call(move |s| {
                let local = load_local_node(&s.conn)?;
                if local.membership_gen != mgen {
                    return Err(Error::conflict("membership changed"));
                }
                let self_acl = gov::self_effective_acl(&s.conn, &ceiling)?;
                let peer_relay = gov::load_gov_node(&s.conn, &peer_id_owned)?
                    .is_some_and(|g| g.is_active() && g.acl.allow_relay);
                let my_peers = sample_peers_for_pex(list_peers(&s.conn)?, MAX_PEX_PEERS);
                Ok((
                    self_peer_info(&local, &addr),
                    my_peers,
                    self_acl.allow_relay,
                    peer_relay,
                ))
            })
            .await?;
        let my_direct_peers = if self_allow_relay {
            self.net.direct_peer_ids(Some(peer_id))
        } else {
            Vec::new()
        };
        let (resp, _) = self
            .rpc(
                peer_id,
                mgen,
                &RpcReq::ExchangePeers {
                    self_info,
                    peers,
                    direct_peers: my_direct_peers,
                    observed_addr: observed_remote,
                },
                RPC_TIMEOUT_SHORT,
            )
            .await?;
        if self.net.membership_gen() != mgen {
            return Ok(());
        }
        if let RpcResp::Peers {
            self_info,
            mut peers,
            direct_peers,
            observed_addr,
        } = resp
        {
            peers.truncate(MAX_PEX_PEERS);
            self.net
                .record_observed_addr(observed_addr.as_deref())
                .await;
            let live_direct = self.net.peer_direct_remote_addr(peer_id);
            let helper_found =
                peer_allow_relay && self.net.update_peer_helpers(peer_id, direct_peers);
            let discovered = self
                .db
                .call(move |s| {
                    s.transaction(|tx| {
                        let local = load_local_node(tx.conn)?;
                        if local.membership_gen != mgen {
                            return Ok(false);
                        }
                        apply_pex_peers(tx, &local.node_id, &self_info, &peers, live_direct, mgen)
                    })
                })
                .await?;
            if discovered || helper_found {
                self.net.wake_dialer();
            }
        }
        Ok(())
    }

    pub async fn broadcast_peers(&self) {
        let peers = self.net.online_peer_ids();
        stream::iter(peers)
            .for_each_concurrent(4, |peer| async move {
                let _ = self.exchange_peers_with(&peer).await;
            })
            .await;
    }

    pub async fn broadcast_dirty(
        &self,
        gov: bool,
        catalog: bool,
        graph: bool,
        exclude_peer: Option<&str>,
    ) {
        let mgen = self.net.membership_gen();
        let targets = self
            .net
            .online_peer_ids()
            .into_iter()
            .filter(|id| exclude_peer != Some(id.as_str()))
            .collect();
        self.send_dirty(mgen, targets, gov, catalog, graph, 0).await;
    }

    async fn send_dirty(
        &self,
        mgen: i64,
        targets: Vec<String>,
        gov: bool,
        catalog: bool,
        graph: bool,
        attempts: u32,
    ) {
        if targets.is_empty() || (!gov && !catalog && !graph) {
            return;
        }

        stream::iter(targets)
            .for_each_concurrent(8, |peer| async move {
                let Ok((local, remote)) = self.load_peer_sync_scopes(&peer, mgen).await else {
                    return;
                };
                let send_gov = gov;
                let send_catalog = catalog
                    && (Scope::Catalog.permits(&remote, &local)
                        || Scope::Secrets.permits(&remote, &local));
                let send_graph = graph && Scope::Workspace.permits(&remote, &local);
                if !send_gov && !send_catalog && !send_graph {
                    return;
                }
                if self.net.membership_gen() != mgen || !self.net.is_peer_online(&peer) {
                    return;
                }
                let req = RpcReq::NotifyDirty {
                    gov: send_gov,
                    catalog: send_catalog,
                    graph: send_graph,
                };
                if matches!(self.rpc(&peer, mgen, &req, RPC_TIMEOUT_SHORT).await,
                    Ok((RpcResp::Ack, body)) if body.is_empty())
                {
                    return;
                }
                self.schedule_retry_dirty(mgen, peer, send_gov, send_catalog, send_graph, attempts);
            })
            .await;
    }

    fn record_lock(&self, peer: &str) -> Arc<AsyncMutex<()>> {
        self.record_locks
            .get_or_insert_with(peer, || AsyncMutex::new(()))
    }

    async fn pull_records_from_peer(&self, peer: &str, mgen: i64) -> Result<PullRound> {
        let lock = self.record_lock(peer);
        let _guard = lock.lock().await;
        self.run_record_round(peer, mgen).await
    }

    async fn run_record_round(&self, peer: &str, mgen: i64) -> Result<PullRound> {
        let started = Instant::now();
        let result = self.pull_round(peer, mgen).await;
        let status = match &result {
            Ok(round) => round.status(),
            Err(err) => Some(format!("Reconciliation failed ({})", err.0)),
        };
        self.record_peer_sync(mgen, peer, started.elapsed().as_millis() as i64, status);
        result
    }

    pub async fn pull_gov_from_peer(&self, peer_id: &str, expected_mgen: i64) -> Result<usize> {
        let lock = self
            .gov_locks
            .get_or_insert_with(peer_id, || AsyncMutex::new(()));
        let _guard = lock.lock().await;
        let mut total_inserted = 0usize;

        for _ in 0..256 {
            if self.net.membership_gen() != expected_mgen {
                break;
            }
            let pid = peer_id.to_owned();
            let (stored_epoch, since_rev) = self
                .db
                .call(move |s| {
                    assert_membership_gen(&s.conn, expected_mgen)?;
                    active_peer(&s.conn, &pid)?;
                    let row: Option<(String, i64)> = s
                        .conn
                        .prepare_cached(
                            "SELECT remote_db_epoch, last_remote_gov_rev
                             FROM peer_gov_cursors WHERE peer_node_id=?1",
                        )?
                        .query_row([&pid], |r| Ok((r.get(0)?, r.get(1)?)))
                        .optional()?;
                    Ok(row.unwrap_or_else(|| (String::new(), 0)))
                })
                .await?;
            let (resp, body) = self
                .rpc(
                    peer_id,
                    expected_mgen,
                    &RpcReq::GovSync {
                        peer_db_epoch: stored_epoch,
                        since_gov_rev: since_rev,
                    },
                    RPC_TIMEOUT_SHORT,
                )
                .await?;
            if !body.is_empty() {
                return Err(Error::bad("unexpected governance response body"));
            }
            let RpcResp::GovDelta(delta) = resp else {
                return Err(Error::bad("unexpected GovSync response"));
            };
            if self.net.membership_gen() != expected_mgen {
                break;
            }
            let has_more = delta.has_more;
            let (generation, cid, root, _) = self.net.auth_context();
            if generation != expected_mgen {
                break;
            }
            let root = root.ok_or_else(|| Error::conflict("missing cluster root"))?;
            let verified = gov::verify_events(&self.db, &cid, &root, delta.events).await?;
            let pid_w = peer_id.to_owned();
            let (inserted, outcome) = self
                .db
                .call(move |s| {
                    s.transaction_silent(|tx| {
                        assert_membership_gen(tx, expected_mgen)?;
                        active_peer(tx, &pid_w)?;
                        let (inserted,outcome) = gov::insert_verified(tx,verified)?;
                        for revoked in &outcome.newly_revoked_peers {
                            let _ = purge_peer_local_records(tx, revoked);
                        }
                        if !delta.db_epoch.is_empty() {
                            tx.prepare_cached(
                                "INSERT INTO peer_gov_cursors(peer_node_id, remote_db_epoch, last_remote_gov_rev)
                                 VALUES(?1, ?2, ?3)
                                 ON CONFLICT(peer_node_id) DO UPDATE SET
                                   remote_db_epoch=excluded.remote_db_epoch,
                                   last_remote_gov_rev=excluded.last_remote_gov_rev",
                            )?
                            .execute(params![pid_w, delta.db_epoch, delta.next_gov_rev])?;
                        }
                        Ok((inserted, outcome))
                    })
                })
                .await?;

            total_inserted += inserted;
            if inserted > 0 {
                self.streams.publish_global("cluster.updated", json!({}));
            }
            if outcome.self_revoked {
                self.net.disconnect_all_peers(b"self revoked");
                break;
            }
            for revoked in &outcome.newly_revoked_peers {
                self.net.disconnect_peer(revoked);
            }
            if !outcome.newly_admitted_peers.is_empty() {
                self.net.wake_dialer();
            }
            if outcome.read_scopes_expanded {
                self.enqueue_inbound_dirty(expected_mgen, peer_id.to_owned(), false, true, true);
            }
            if !has_more {
                break;
            }
        }
        Ok(total_inserted)
    }

    pub(super) async fn catch_up(&self, peer: &str) -> Result<()> {
        self.sync_with_peers(Some(peer), true).await.map(|_| ())
    }

    async fn sync_with_peers(
        &self,
        specific_peer: Option<&str>,
        finish: bool,
    ) -> Result<SyncSummary> {
        let mgen = self.net.membership_gen();
        let peers = match specific_peer {
            Some(p) if self.net.is_peer_online(p) => vec![p.to_owned()],
            Some(_) => return Err(Error::conflict("cluster peer is offline")),
            None => self.net.online_peer_ids(),
        };
        let peers_queried = peers.len();
        let mut pulls = stream::iter(peers)
            .map(|peer| async move {
                self.pull_gov_from_peer(&peer, mgen).await?;
                if finish {
                    return self.finish_peer_sync(&peer, mgen).await;
                }
                let round = self.pull_records_from_peer(&peer, mgen).await?;
                Ok((round.catalog_rows, round.graph_changed))
            })
            .buffer_unordered(4);
        let mut rows = 0;
        let mut workspace = false;
        let mut error = None;
        while let Some(res) = pulls.next().await {
            match res {
                Ok((n, changed)) => {
                    rows += n;
                    workspace |= changed;
                }
                Err(e) => {
                    error.get_or_insert(e);
                }
            }
        }
        if let Some(error) = error {
            return Err(error);
        }
        Ok(SyncSummary {
            peers_queried,
            catalog_rows_updated: rows,
            graph_updated: workspace,
        })
    }

    async fn finish_peer_sync(&self, peer: &str, mgen: i64) -> Result<(usize, bool)> {
        let mut rows = 0;
        let mut graph = false;
        for _ in 0..64 {
            let ours = self.pull_records_from_peer(peer, mgen).await?;
            rows += ours.catalog_rows;
            graph |= ours.graph_changed;
            let (local, remote) = self.load_peer_sync_scopes(peer, mgen).await?;
            let supply = [Scope::Catalog, Scope::Secrets, Scope::Workspace]
                .into_iter()
                .any(|scope| scope.permits(&remote, &local));
            let (complete, more, changed) = if supply {
                let (reply, body) = self
                    .rpc(peer, mgen, &RpcReq::Reconcile, RPC_TIMEOUT_DATA)
                    .await?;
                let RpcResp::Reconciled {
                    complete,
                    more,
                    changed,
                } = reply
                else {
                    return Err(Error::bad("unexpected reconciliation response"));
                };
                if !body.is_empty() {
                    return Err(Error::bad("unexpected reconciliation body"));
                }
                self.load_peer_sync_scopes(peer, mgen).await?;
                (complete, more, changed)
            } else {
                (true, false, false)
            };
            if ours.complete && complete && !changed {
                // Both directions visited their supplier's stable set. A receiver may have
                // explicitly excluded a colliding private key during admission.
                return Ok((rows, graph));
            }
            if ours.complete && !complete && more && !changed && !ours.changed {
                // A peer already walking this domain can answer immediately while its active
                // round finishes. Avoid exhausting foreground rounds on busy acknowledgements.
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            if !(ours.more || ours.changed || more || changed) {
                return Err(Error::conflict(
                    ours.status()
                        .unwrap_or_else(|| "peer has pending or rejected records".into()),
                ));
            }
        }
        Err(Error::conflict(
            "record reconciliation is still in progress",
        ))
    }

    pub async fn sync_now(&self, branch_id: Option<BranchId>) -> Result<SyncSummary> {
        let _exclusive = self.sync_now_gate.lock().await;
        let summary = self.sync_with_peers(None, true).await?;
        if let Some(bid) = branch_id {
            self.db
                .call(move |s| {
                    s.conn
                        .prepare_cached("SELECT 1 FROM branches WHERE id=?1 AND deleted=0")?
                        .query_row([bid], |_| Ok(()))?;
                    Ok(())
                })
                .await?;
            self.ensure_branch_blobs(bid).await?;
        }
        Ok(summary)
    }

    pub(crate) async fn query_mcp_participants(&self, server_id: McpServerId) -> Vec<String> {
        let online = self.net.online_peer_ids();
        let mgen = self.net.membership_gen();
        stream::iter(online).map(|peer| async move {
            self.check_oauth_peer(&peer,mgen,server_id).await.ok()?;
            let reply=self.rpc(&peer,mgen,&RpcReq::HasMcpServer { server_id },RPC_TIMEOUT_SHORT).await.ok()?;
            matches!(reply,(RpcResp::McpServerPresence{active:true}, ref body) if body.is_empty()).then_some(peer)
        }).buffer_unordered(4).filter_map(std::future::ready).collect().await
    }

    pub(crate) async fn check_oauth_peer(
        &self,
        peer: &str,
        mgen: i64,
        id: McpServerId,
    ) -> Result<()> {
        let peer = peer.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db
            .call(move |s| authorize_oauth_peer(&s.conn, &peer, mgen, id, &ceiling))
            .await
    }

    pub(crate) async fn send_oauth_refresh_rpc(
        &self,
        destination: (&str, i64),
        server_id: McpServerId,
        generation: String,
        caller_server: Option<McpServerWire>,
        rejected_token_hash: Option<[u8; 32]>,
        hops_left: u8,
    ) -> Result<OAuthRefreshOutcome> {
        let (peer_id, mgen) = destination;
        self.check_oauth_peer(peer_id, mgen, server_id).await?;
        match self
            .rpc(
                peer_id,
                mgen,
                &RpcReq::OAuthRefresh {
                    server_id,
                    generation,
                    caller_server: caller_server.map(Box::new),
                    rejected_token_hash,
                    hops_left,
                },
                RPC_TIMEOUT_OAUTH,
            )
            .await?
        {
            (
                RpcResp::OAuthRefreshResult {
                    status,
                    server,
                    error,
                },
                _,
            ) => Ok(OAuthRefreshOutcome {
                status,
                server: server.map(|s| *s),
                error,
            }),
            _ => Err(Error::internal("unexpected OAuthRefresh RPC response")),
        }
    }

    pub(crate) async fn send_punch_offer_rpc(
        &self,
        peer_id: &str,
        offer: PunchOffer,
    ) -> Result<PunchAnswer> {
        match self
            .rpc(
                peer_id,
                self.net.membership_gen(),
                &RpcReq::PunchOffer(offer),
                RPC_TIMEOUT_SHORT,
            )
            .await?
        {
            (RpcResp::PunchAnswer(ans), _) => Ok(ans),
            (RpcResp::Error { message }, _) => Err(Error::bad(message)),
            _ => Err(Error::internal("unexpected PunchOffer RPC response")),
        }
    }

    pub(crate) async fn send_witness_open_rpc(
        &self,
        peer_id: &str,
        req: WitnessOpenReq,
    ) -> Result<WitnessOpenResp> {
        match self
            .rpc(
                peer_id,
                self.net.membership_gen(),
                &RpcReq::WitnessOpen(req),
                Duration::from_secs(3),
            )
            .await?
        {
            (RpcResp::WitnessOpen(resp), _) => Ok(resp),
            (RpcResp::Error { message }, _) => Err(Error::bad(message)),
            _ => Err(Error::internal("unexpected WitnessOpen RPC response")),
        }
    }

    pub(crate) async fn send_witness_echo_rpc(
        &self,
        peer_id: &str,
        req: WitnessEchoReq,
    ) -> Result<WitnessEchoResp> {
        match self
            .rpc(
                peer_id,
                self.net.membership_gen(),
                &RpcReq::WitnessEcho(req),
                Duration::from_secs(3),
            )
            .await?
        {
            (RpcResp::WitnessEcho(resp), _) => Ok(resp),
            (RpcResp::Error { message }, _) => Err(Error::bad(message)),
            _ => Err(Error::internal("unexpected WitnessEcho RPC response")),
        }
    }

    pub(crate) fn encode_join_proxy_header(joiner_iroh_id: String) -> Result<Vec<u8>> {
        encode_rpc(&RpcReq::JoinProxy { joiner_iroh_id })
    }

    pub(crate) async fn merge_mcp_wire(
        &self,
        peer: &str,
        server_id: McpServerId,
        mgen: i64,
        wire: McpServerWire,
        notify_on_change: bool,
    ) -> Result<bool> {
        if wire.id != server_id {
            return Err(Error::bad("OAuth server identity mismatch"));
        }
        let peer = peer.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        let changed = self
            .db
            .call(move |s| {
                let (changed, ch) = s.transaction_silent(|tx| {
                    authorize_oauth_peer(tx, &peer, mgen, server_id, &ceiling)?;
                    merge_mcp_server_wire(tx, &wire)
                })?;
                if let Some(ch) = ch {
                    s.runtime.mcp.apply_sync_change(ch);
                }
                if changed {
                    s.publish_global("mcp.updated", json!({ "id": server_id }));
                }
                Ok(changed)
            })
            .await?;
        if changed && notify_on_change {
            self.signal.notify_changes(true, false);
        }
        Ok(changed)
    }

    pub(crate) async fn sync_catalog_for_oauth(&self, mgen: i64, priority_peer: Option<&str>) {
        if let Some(peer) = priority_peer
            && self.net.is_peer_online(peer)
        {
            let _ = self.pull_records_from_peer(peer, mgen).await;
        }
        let peers = self.net.online_peer_ids();
        stream::iter(peers)
            .for_each_concurrent(4, |peer| async move {
                let _ = self.pull_records_from_peer(&peer, mgen).await;
            })
            .await;
    }
}

fn authorize_oauth_peer(
    conn: &rusqlite::Connection,
    peer: &str,
    mgen: i64,
    id: McpServerId,
    ceiling: &gov::LocalCapCeiling,
) -> Result<()> {
    assert_membership_gen(conn, mgen)?;
    let (local, remote) = catalog_scopes(conn, peer, ceiling)?;
    if !(local.secrets_read && local.secrets_write && remote.secrets_read && remote.secrets_write && conn.prepare_cached("SELECT 1 FROM sync_digests WHERE scope='secrets' AND item_key=json_array('mcp_servers',?1) AND EXISTS(SELECT 1 FROM mcp_servers WHERE id=?1 AND shared=1 AND deleted=0)")?.exists([id])?) {
        return Err(Error::forbidden("OAuth coordination outside shared secrets scope"));
    }
    Ok(())
}

fn catalog_scopes(
    conn: &rusqlite::Connection,
    peer: &str,
    ceiling: &gov::LocalCapCeiling,
) -> Result<(gov::DataScopes, gov::DataScopes)> {
    let local = gov::self_effective_acl(conn, ceiling)?.data;
    let remote = active_peer(conn, peer)?.acl.data;
    Ok((local, remote))
}

fn active_peer(conn: &rusqlite::Connection, peer: &str) -> Result<gov::GovNodeRecord> {
    gov::load_gov_node(conn, peer)?
        .filter(gov::GovNodeRecord::is_active)
        .ok_or_else(|| Error::forbidden("peer is not active in governance"))
}

fn apply_pex_peers(
    tx: &mut crate::store::DbTx<'_>,
    local_node_id: &str,
    self_info: &PeerInfo,
    peers: &[PeerInfo],
    live_direct: Option<std::net::SocketAddr>,
    mgen: i64,
) -> Result<bool> {
    let now = crate::utc::now_ms();
    let mut changed =
        upsert_peer_if_gen_with_live(tx, local_node_id, self_info, now, true, live_direct, mgen)?;
    for p in peers {
        changed |= upsert_peer_if_gen(tx, local_node_id, p, now, false, mgen)?;
    }
    Ok(changed)
}
