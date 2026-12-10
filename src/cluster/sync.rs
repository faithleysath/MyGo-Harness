use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{body::Bytes, http::StatusCode};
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
        ledger::{
            self, CatalogDelta, McpServerWire, apply_catalog_delta, merge_mcp_server_wire,
            read_catalog_delta,
        },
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
use blob::ScopedBlobRef;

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
    CatalogSync {
        peer_db_epoch: String,
        since_rev: i64,
        catalog: bool,
        secrets: bool,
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
    CatalogDelta(CatalogDelta),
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
    Catalog { mgen: i64, peer_id: String },
    Graph { mgen: i64 },
}

#[derive(Default)]
struct InboundState {
    gov_peers: HashSet<(i64, String)>,
    gov_fifo: VecDeque<(i64, String)>,
    catalog_peers: HashSet<(i64, String)>,
    catalog_fifo: VecDeque<(i64, String)>,
    graph_peers: HashSet<(i64, String)>,
    graph_fifo: VecDeque<(i64, String)>,
}

#[derive(Default)]
struct RetryState {
    gov_dirty: bool,
    catalog_dirty: bool,
    graph_dirty: bool,
    attempts: u32,
    due: Option<Instant>,
}

#[derive(Clone, Default)]
struct CatalogCursor {
    membership_gen: i64,
    scopes: (gov::DataScopes, gov::DataScopes),
    epoch: String,
    rev: i64,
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
    catalog_locks: WeakMap<String, AsyncMutex<()>>,
    catalog_cursors: Mutex<HashMap<String, CatalogCursor>>,
    mcp_locks: WeakMap<McpServerId, AsyncMutex<()>>,
    att_locks: WeakMap<[u8; 32], AsyncMutex<()>>,
    att_byte_budget: Arc<Semaphore>,
    data_slots: Semaphore,
    peer_data_slots: WeakMap<String, Semaphore>,
    attachment_probes: Semaphore,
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
            catalog_locks: WeakMap::default(),
            catalog_cursors: Mutex::new(HashMap::new()),
            mcp_locks: WeakMap::default(),
            att_locks: WeakMap::default(),
            att_byte_budget: Arc::new(Semaphore::new(MAX_ATT_BYTE_PERMITS)),
            data_slots: Semaphore::new(32),
            peer_data_slots: WeakMap::default(),
            attachment_probes: Semaphore::new(MAX_ATTACHMENT_PROBES),
            blocking_sem: Arc::new(Semaphore::new(MAX_BLOCKING_CODEC)),
            inbound: Mutex::default(),
            inbound_notify: Notify::new(),
            outbound_retries: Mutex::default(),
            retry_changed: Notify::new(),
            sync_now_gate: AsyncMutex::new(()),
            peer_sync: Mutex::default(),
        })
    }

    pub(super) fn catalog_cursor_rev(
        &self,
        peer_id: &str,
        generation: i64,
        local: &gov::DataScopes,
        peer: &gov::DataScopes,
    ) -> Option<i64> {
        let cursors = self.catalog_cursors.lock().unwrap();
        let cursor = cursors.get(peer_id)?;
        (cursor.membership_gen == generation
            && &cursor.scopes.0 == local
            && &cursor.scopes.1 == peer)
            .then_some(cursor.rev)
    }

    pub fn peer_sync_stats(&self, peer_id: &str) -> Option<PeerSyncStats> {
        self.peer_sync.lock().unwrap().get(peer_id).cloned()
    }

    fn record_peer_sync(&self, peer_id: &str, dur_ms: i64, err: Option<&str>) {
        let mut map = self.peer_sync.lock().unwrap();
        if map.len() >= 256 && !map.contains_key(peer_id) {
            return;
        }
        let now = crate::utc::now_ms();
        map.insert(
            peer_id.to_owned(),
            PeerSyncStats {
                last_sync_at: Some(now),
                last_sync_duration_ms: Some(dur_ms.max(0)),
                last_sync_error: err.map(|e| crate::calls::truncate_utf8(e, 256)),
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
        st.catalog_peers.clear();
        st.catalog_fifo.clear();
        st.graph_peers.clear();
        st.graph_fifo.clear();
        drop(st);
        self.outbound_retries.lock().unwrap().clear();
        self.gov_locks.clear();
        self.catalog_cursors.lock().unwrap().clear();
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
            RpcResp::CatalogDelta(_) => true,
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
        let out_eng = self.clone();
        let out_stop = stopping.clone();
        workers.spawn(async move {
            let mut next_anti_entropy = Instant::now() + ANTI_ENTROPY_INTERVAL;
            loop {
                let next_retry = out_eng.next_retry_deadline();
                let sleep_until = next_anti_entropy.min(next_retry.unwrap_or(next_anti_entropy));
                tokio::select! {
                    _ = out_stop.cancelled() => break,
                    _ = out_eng.signal.notified() => {
                        let batch = out_eng.signal.take();
                        if batch.self_meta {
                            out_eng.broadcast_peers().await;
                        }
                        if batch.full_sync {
                            let _ = out_eng.sync_with_peers(None).await;
                        } else if batch.gov || batch.catalog || batch.graph {
                            out_eng
                                .broadcast_dirty(batch.gov, batch.catalog, batch.graph, None)
                                .await;
                        }
                    }
                    _ = out_eng.retry_changed.notified() => {}
                    _ = out_eng.net.wait_peer_connected() => {
                        let peers = out_eng.net.take_connected_peers();
                        for peer_id in peers {
                            let eng = out_eng.clone();
                            let stop = out_stop.clone();
                            tokio::select! {
                                _ = stop.cancelled() => break,
                                _ = eng.on_peer_connected(&peer_id) => {}
                            }
                        }
                    }
                    _ = tokio::time::sleep_until(sleep_until.into()) => {
                        let now = Instant::now();
                        let due = out_eng.take_due_retries(now);
                        stream::iter(due).for_each_concurrent(8, |((gen_id, peer), state)| {
                            out_eng.send_dirty(
                                gen_id,
                                vec![peer],
                                state.gov_dirty,
                                state.catalog_dirty,
                                state.graph_dirty,
                                state.attempts,
                            )
                        }).await;
                        if now >= next_anti_entropy {
                            next_anti_entropy = now + ANTI_ENTROPY_INTERVAL;
                            if !out_eng.net.online_peer_ids().is_empty() {
                                let _ = out_eng.sync_with_peers(None).await;
                            }
                        }
                    }
                }
            }
        });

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
        if catalog && st.catalog_peers.insert((mgen, from_peer.clone())) {
            st.catalog_fifo.push_back((mgen, from_peer.clone()));
        }
        if graph && st.graph_peers.insert((mgen, from_peer.clone())) {
            st.graph_fifo.push_back((mgen, from_peer));
        }
        drop(st);
        self.inbound_notify.notify_waiters();
    }

    fn pop_inbound_work(&self) -> Option<InboundWork> {
        let mut st = self.inbound.lock().unwrap();
        if let Some((mgen, peer_id)) = st.gov_fifo.pop_front() {
            st.gov_peers.remove(&(mgen, peer_id.clone()));
            return Some(InboundWork::Gov { mgen, peer_id });
        }
        if let Some((mgen, peer_id)) = st.catalog_fifo.pop_front() {
            st.catalog_peers.remove(&(mgen, peer_id.clone()));
            return Some(InboundWork::Catalog { mgen, peer_id });
        }
        if let Some((mgen, peer_id)) = st.graph_fifo.pop_front() {
            st.graph_peers.remove(&(mgen, peer_id.clone()));
            return Some(InboundWork::Graph { mgen });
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
            InboundWork::Catalog { mgen, peer_id } => {
                if mgen != cur_mgen {
                    return;
                }
                if let Ok((rows, _)) = self.pull_catalog_from_peer(&peer_id, mgen).await
                    && rows > 0
                    && self.net.membership_gen() == cur_mgen
                {
                    self.broadcast_dirty(false, true, false, Some(&peer_id))
                        .await;
                }
            }
            InboundWork::Graph { mgen } => {
                if mgen != cur_mgen {
                    return;
                }
                let _ = self
                    .db
                    .call(|s| {
                        s.note_graph_sync_hint(None);
                        Ok(())
                    })
                    .await;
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
            RpcReq::GetBlobChunk { .. } | RpcReq::CatalogSync { .. }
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
        let bytes = encode_rpc(req)?;
        self.rpc_encoded(peer_id, mgen, bytes.into(), timeout).await
    }

    async fn rpc_encoded(
        &self,
        peer_id: &str,
        mgen: i64,
        req_bytes: Bytes,
        timeout: Duration,
    ) -> Result<(RpcResp, Vec<u8>)> {
        let Some(conn) = self.net.get_connection(peer_id, mgen) else {
            return Err(Error::conflict(format!("peer {peer_id} is offline")));
        };
        if req_bytes.len() > RPC_REQ_HEADER_MAX {
            return Err(Error::bad("RPC request header exceeds bound"));
        }
        let byte_budget = self.net.rpc_byte_budget().clone();
        let (hdr, body, _permits) = tokio::time::timeout(timeout, async {
            let (mut send, mut recv) = conn
                .open_bi()
                .await
                .map_err(|e| Error::internal(format!("open RPC stream failed: {e}")))?;
            write_frame_timed(&mut send, req_bytes, None, RPC_WRITE_DEADLINE).await?;
            read_frame_bounded(
                &mut recv,
                RPC_RESP_HEADER_MAX,
                RPC_BODY_MAX,
                &byte_budget,
                timeout,
            )
            .await
        })
        .await
        .map_err(|_| Error::internal("cluster RPC timed out"))??;

        let resp: RpcResp = self.decode_rpc(hdr).await?;
        if let RpcResp::Error { message } = resp {
            return Err(Error::conflict(message));
        }
        Ok((resp, body))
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
                let (hdr, _body, permits) = read_frame_bounded(
                    &mut recv,
                    RPC_REQ_HEADER_MAX,
                    1024,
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
                self.dispatch_rpc(&from_peer, req, conn_gen).await.map(Some)
            } => r,
        };

        if gen_cancel.is_cancelled() || net.membership_gen() != conn_gen {
            return;
        }
        match res {
            Ok(None) => {}
            Ok(Some((resp, bin))) => {
                if let Ok(hdr) = self.encode_resp_owned(resp).await {
                    let _ = write_frame_timed(
                        &mut send,
                        hdr.into(),
                        bin.map(Bytes::from),
                        RPC_WRITE_DEADLINE,
                    )
                    .await;
                }
            }
            Err(err) => {
                tracing::warn!(peer = %from_peer, status = %err.0, error = %err.1, "cluster RPC failed");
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
                let peer_gov = gov::load_gov_node(&s.conn, &from_id)?
                    .filter(gov::GovNodeRecord::is_active)
                    .ok_or_else(|| Error::forbidden("peer is not active in governance"))?;
                let self_acl = gov::self_effective_acl(&s.conn, &ceiling)?;
                Ok((peer_gov, self_acl))
            })
            .await?;
        match req {
            RpcReq::GovSync {
                peer_db_epoch,
                since_gov_rev,
            } => {
                let delta = self
                    .db
                    .call(move |s| {
                        let local = load_local_node(&s.conn)?;
                        if local.membership_gen != conn_gen {
                            return Err(Error::conflict("membership changed"));
                        }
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
                let peer_can_push_catalog = peer_gov.acl.data.catalog_write
                    || peer_gov.acl.data.secrets_write
                    || peer_gov.acl.data.sessions_write;
                let want_catalog = catalog && peer_can_push_catalog && self_acl.data.any_read();
                let want_graph =
                    graph && peer_gov.acl.data.sessions_write && self_acl.data.sessions_read;
                self.enqueue_inbound_dirty(
                    conn_gen,
                    from_peer.to_owned(),
                    gov,
                    want_catalog,
                    want_graph,
                );
                Ok((RpcResp::Ack, None))
            }
            RpcReq::CatalogSync {
                peer_db_epoch,
                since_rev,
                catalog,
                secrets,
            } => {
                let ceiling = self.net.local_cap_ceiling().clone();
                let peer = from_peer.to_owned();
                let delta = self
                    .db
                    .call(move |s| {
                        assert_membership_gen(&s.conn, conn_gen)?;
                        let (local, remote) = catalog_scopes(&s.conn, &peer, &ceiling)?;
                        let share_catalog =
                            remote.catalog_read && local.catalog_read && local.catalog_write;
                        let share_secrets =
                            remote.secrets_read && local.secrets_read && local.secrets_write;
                        if (catalog && !share_catalog) || (secrets && !share_secrets) {
                            return Err(Error::forbidden(
                                "requested catalog scopes are unavailable",
                            ));
                        }
                        let visible = gov::DataScopes {
                            catalog_read: catalog,
                            secrets_read: secrets,
                            ..Default::default()
                        };
                        let epoch: String = s.conn.query_row(
                            "SELECT db_epoch FROM local_node WHERE id=1",
                            [],
                            |r| r.get(0),
                        )?;
                        let since = if peer_db_epoch == epoch {
                            since_rev.max(0)
                        } else {
                            0
                        };
                        read_catalog_delta(&s.conn, s.has_octet_length, since, &visible)
                    })
                    .await?;
                Ok((RpcResp::CatalogDelta(delta), None))
            }
            RpcReq::HasBlob { proof } => self.serve_blob(from_peer, conn_gen, proof, None).await,
            RpcReq::GetBlobChunk { proof, offset, len } => {
                self.serve_blob(from_peer, conn_gen, proof, Some((offset, len)))
                    .await
            }
            RpcReq::HasMcpServer { server_id } => {
                if !peer_gov.acl.data.secrets_read
                    || !peer_gov.acl.data.secrets_write
                    || !self_acl.data.secrets_read
                {
                    return Err(Error::forbidden("peer lacks secrets permission"));
                }
                let active = self
                    .db
                    .call(move |s| {
                        Ok(s.conn
                            .prepare_cached(
                                "SELECT EXISTS(SELECT 1 FROM mcp_servers WHERE id=?1 AND shared=1 AND deleted=0)",
                            )?
                            .query_row([server_id], |r| r.get::<_, bool>(0))?)
                    })
                    .await?;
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
                    conn_gen,
                    server_id,
                    generation,
                    caller_server.map(|s| *s),
                    rejected_token_hash,
                    hops_left,
                )
                .await
                {
                    Ok(res) => Ok((
                        RpcResp::OAuthRefreshResult {
                            status: res.status,
                            server: res.server.map(Box::new),
                            error: res.error,
                        },
                        None,
                    )),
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
            tracing::warn!(%peer_id, error = %e, "initial governance sync failed");
        }
        if !self.net.is_peer_online(peer_id) {
            return Ok(());
        }
        if let Err(e) = self.exchange_peers_with(peer_id).await {
            tracing::warn!(%peer_id, error = %e, "peer exchange failed");
        }
        if let Err(e) = self.sync_with_peers(Some(peer_id)).await {
            tracing::warn!(%peer_id, error = %e, "initial peer sync failed");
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
        for peer_id in peers {
            let _ = self.exchange_peers_with(&peer_id).await;
        }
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

        // Filter hints per peer's read scopes so Workers only receive `gov` hints.
        let scopes_by_peer: HashMap<String, gov::DataScopes> = self
            .db
            .call(move |s| {
                let mut map = HashMap::new();
                for n in gov::list_gov_nodes(&s.conn)? {
                    if n.is_active() {
                        map.insert(n.node_id, n.acl.data);
                    }
                }
                Ok(map)
            })
            .await
            .unwrap_or_default();

        let scopes_ref = &scopes_by_peer;
        stream::iter(targets)
            .for_each_concurrent(8, |peer| async move {
                let peer_scopes = scopes_ref.get(&peer).cloned().unwrap_or_default();
                let send_gov = gov;
                let send_catalog = catalog && peer_scopes.any_read();
                let send_graph = graph && peer_scopes.sessions_read;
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
                if let Ok(bytes) = encode_rpc(&req).map(Bytes::from)
                    && self
                        .rpc_encoded(&peer, mgen, bytes, RPC_TIMEOUT_SHORT)
                        .await
                        .is_ok()
                {
                    return;
                }
                self.schedule_retry_dirty(mgen, peer, send_gov, send_catalog, send_graph, attempts);
            })
            .await;
    }

    async fn pull_catalog_from_peer(&self, peer: &str, mgen: i64) -> Result<(usize, bool)> {
        let started = Instant::now();
        let result = self.pull_catalog_from_peer_inner(peer, mgen).await;
        self.record_peer_sync(
            peer,
            started.elapsed().as_millis() as i64,
            result.as_ref().err().map(|e| e.1.as_str()),
        );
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
            let (resp, _) = self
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
            let RpcResp::GovDelta(delta) = resp else {
                return Err(Error::bad("unexpected GovSync response"));
            };
            if self.net.membership_gen() != expected_mgen {
                break;
            }
            let has_more = delta.has_more;
            let pid_w = peer_id.to_owned();
            let streams = self.streams.clone();
            let (inserted, outcome) = self
                .db
                .call(move |s| {
                    assert_membership_gen(&s.conn, expected_mgen)?;
                    s.transaction_silent(|tx| {
                        let local = load_local_node(tx.conn)?;
                        let Some(root_pk) = local.root_pubkey else {
                            return Ok((0usize, gov::ReplayOutcome::default()));
                        };
                        let (inserted, outcome) = gov::verify_and_insert_gov_events(
                            tx,
                            &local.cluster_id,
                            &root_pk,
                            &delta.events,
                        )?;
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
                        if inserted > 0 {
                            streams.publish_global("cluster.updated", json!({}));
                        }
                        Ok((inserted, outcome))
                    })
                })
                .await?;

            total_inserted += inserted;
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

    async fn pull_catalog_from_peer_inner(&self, peer: &str, mgen: i64) -> Result<(usize, bool)> {
        let lock = self
            .catalog_locks
            .get_or_insert_with(peer, || AsyncMutex::new(()));
        let _guard = lock.lock().await;
        let scopes = self.load_peer_sync_scopes(peer, mgen).await?;
        let can_catalog = scopes.0.catalog_read && scopes.1.catalog_read && scopes.1.catalog_write;
        let can_secrets = scopes.0.secrets_read && scopes.1.secrets_read && scopes.1.secrets_write;
        if !can_catalog && !can_secrets {
            return Ok((0, true));
        }
        let cursor = self
            .catalog_cursors
            .lock()
            .unwrap()
            .get(peer)
            .filter(|c| c.membership_gen == mgen && c.scopes == scopes)
            .cloned()
            .unwrap_or_default();
        let (mut epoch, mut rev) = (cursor.epoch, cursor.rev);
        let mut changed_rows = 0;
        for _ in 0..1024 {
            let req = RpcReq::CatalogSync {
                peer_db_epoch: epoch.clone(),
                since_rev: rev,
                catalog: can_catalog,
                secrets: can_secrets,
            };
            let (RpcResp::CatalogDelta(mut delta), body) =
                self.rpc(peer, mgen, &req, RPC_TIMEOUT_DATA).await?
            else {
                return Err(Error::bad("unexpected catalog response"));
            };
            let base = if delta.db_epoch == epoch { rev } else { 0 };
            if !body.is_empty()
                || delta.db_epoch.is_empty()
                || delta.db_epoch.len() > 128
                || delta.next_rev < base
                || (delta.has_more && delta.next_rev == base)
                || delta.row_count() > ledger::DELTA_PAGE_LIMIT
            {
                return Err(Error::bad("invalid catalog page or cursor"));
            }
            let has_catalog_rows = !delta.models.is_empty()
                || !delta.extensions.is_empty()
                || !delta.extension_files.is_empty()
                || !delta.ext_kv.is_empty();
            let has_secrets = !delta.mcp_servers.is_empty()
                || delta
                    .providers
                    .iter()
                    .any(|provider| provider.api_key.is_some());
            if (has_catalog_rows && !can_catalog) || (has_secrets && !can_secrets) {
                return Err(Error::forbidden(
                    "catalog page contains data outside the requested scopes",
                ));
            }
            let row_count = delta.row_count();
            let has_more = delta.has_more;
            epoch = delta.db_epoch.clone();
            rev = delta.next_rev;
            let mut verified = Vec::new();
            if can_catalog {
                for file in &mut delta.extension_files {
                    let blob = match (file.deleted, file.data.take()) {
                        (true, None) => None,
                        (false, Some(bytes))
                            if bytes.len() as i64 == file.byte_len
                                && bytes.len() <= RPC_BODY_MAX =>
                        {
                            let blob = crate::blobs::prepare(Bytes::from(bytes)).await?;
                            if blob.hash() != &file.content_hash {
                                return Err(Error::bad("catalog file hash mismatch"));
                            }
                            Some(blob)
                        }
                        _ => return Err(Error::bad("catalog file content or length mismatch")),
                    };
                    verified.push(blob);
                }
            }
            let ceiling = self.net.local_cap_ceiling().clone();
            let peer_id = peer.to_owned();
            let expected = scopes.clone();
            let authorized = gov::DataScopes {
                catalog_write: can_catalog,
                secrets_write: can_secrets,
                ..Default::default()
            };
            let changed = self
                .db
                .call(move |s| {
                    assert_membership_gen(&s.conn, mgen)?;
                    if catalog_scopes(&s.conn, &peer_id, &ceiling)? != expected {
                        return Err(Error::conflict("catalog permissions changed during sync"));
                    }
                    if row_count == 0 {
                        return Ok(false);
                    }
                    let outcome = s.transaction_silent(|tx| {
                        apply_catalog_delta(tx, &delta, &verified, &authorized)
                    })?;
                    for change in outcome.mcp_changes {
                        s.mcp.apply_sync_change(change);
                        s.publish_global("mcp.updated", json!({"id": change.id}));
                    }
                    if outcome.catalog_changed {
                        s.publish_global("catalog.updated", json!({}));
                    }
                    if outcome.extensions_changed {
                        s.publish_global("extension.updated", json!({}));
                    }
                    Ok(outcome.changed)
                })
                .await?;
            if changed {
                changed_rows += row_count;
            }
            {
                let mut cursors = self.catalog_cursors.lock().unwrap();
                if self.net.membership_gen() != mgen {
                    return Err(Error::conflict("membership changed during catalog sync"));
                }
                if cursors.len() >= super::identity::MAX_CLUSTER_PEERS
                    && !cursors.contains_key(peer)
                {
                    cursors.retain(|id, _| self.net.is_peer_online(id));
                }
                if cursors.contains_key(peer) || cursors.len() < super::identity::MAX_CLUSTER_PEERS
                {
                    cursors.insert(
                        peer.to_owned(),
                        CatalogCursor {
                            membership_gen: mgen,
                            scopes: scopes.clone(),
                            epoch: epoch.clone(),
                            rev,
                        },
                    );
                }
            }
            if !has_more {
                return Ok((changed_rows, true));
            }
        }
        Ok((changed_rows, false))
    }

    async fn sync_with_peers(&self, specific_peer: Option<&str>) -> Result<SyncSummary> {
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
                match self.pull_catalog_from_peer(&peer, mgen).await? {
                    (n, true) => Ok(n),
                    (_, false) => Err(Error::new(
                        StatusCode::GATEWAY_TIMEOUT,
                        "catalog sync truncated before catching up".into(),
                    )),
                }
            })
            .buffer_unordered(4);
        let mut rows = 0;
        let mut error = None;
        while let Some(res) = pulls.next().await {
            match res {
                Ok(n) => rows += n,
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
            graph_updated: false,
        })
    }

    async fn check_workspace_sync(&self) -> Result<()> {
        let mgen = self.net.membership_gen();
        for peer in self.net.online_peer_ids() {
            let (local, remote) = self.load_peer_sync_scopes(&peer, mgen).await?;
            if (local.sessions_read && remote.sessions_write)
                || (local.sessions_write && remote.sessions_read)
            {
                return Err(workspace_sync_unavailable());
            }
        }
        Ok(())
    }

    pub async fn sync_now(&self, branch_id: Option<BranchId>) -> Result<SyncSummary> {
        let _exclusive = self.sync_now_gate.lock().await;
        let summary = self.sync_with_peers(None).await?;
        self.check_workspace_sync().await?;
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
        let req = RpcReq::HasMcpServer { server_id };
        let replies = futures_util::future::join_all(online.iter().map(|peer_id| {
            let req_ref = &req;
            async move {
                (
                    peer_id.clone(),
                    self.rpc(
                        peer_id,
                        self.net.membership_gen(),
                        req_ref,
                        RPC_TIMEOUT_SHORT,
                    )
                    .await,
                )
            }
        }))
        .await;
        let mut holders = Vec::new();
        for (peer_id, reply) in replies {
            if let Ok((RpcResp::McpServerPresence { active: true }, _)) = reply {
                holders.push(peer_id);
            }
        }
        holders
    }

    pub(crate) async fn send_oauth_refresh_rpc(
        &self,
        peer_id: &str,
        server_id: McpServerId,
        generation: String,
        caller_server: Option<McpServerWire>,
        rejected_token_hash: Option<[u8; 32]>,
        hops_left: u8,
    ) -> Result<OAuthRefreshOutcome> {
        match self
            .rpc(
                peer_id,
                self.net.membership_gen(),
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
        server_id: McpServerId,
        mgen: i64,
        wire: McpServerWire,
        notify_on_change: bool,
    ) -> Result<bool> {
        let changed = self
            .db
            .call(move |s| {
                assert_membership_gen(&s.conn, mgen)?;
                let (changed, ch) = s.tx_silent(|tx| merge_mcp_server_wire(tx, &wire))?;
                if let Some(ch) = ch {
                    s.mcp.apply_sync_change(ch);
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
            let _ = self.pull_catalog_from_peer(peer, mgen).await;
        }
        let peers = self.net.online_peer_ids();
        stream::iter(peers)
            .for_each_concurrent(4, |peer| async move {
                let _ = self.pull_catalog_from_peer(&peer, mgen).await;
            })
            .await;
    }
}

pub(super) fn workspace_sync_unavailable() -> Error {
    Error::new(
        StatusCode::NOT_IMPLEMENTED,
        "workspace replication is unavailable on this wire version".into(),
    )
}

fn catalog_scopes(
    conn: &rusqlite::Connection,
    peer: &str,
    ceiling: &gov::LocalCapCeiling,
) -> Result<(gov::DataScopes, gov::DataScopes)> {
    let local = gov::self_effective_acl(conn, ceiling)?.data;
    let remote = gov::load_gov_node(conn, peer)?
        .filter(gov::GovNodeRecord::is_active)
        .ok_or_else(|| Error::forbidden("peer is not active in governance"))?
        .acl
        .data;
    Ok((local, remote))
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
