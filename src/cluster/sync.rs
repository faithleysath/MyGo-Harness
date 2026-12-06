use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    io::{Seek, Write},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{body::Bytes, http::StatusCode};
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use tokio::sync::{Mutex as AsyncMutex, Notify, RwLock, Semaphore, watch};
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
            self, CALLS_SCOPE, CatalogDelta, McpServerWire, SessionDelta, apply_catalog_delta,
            apply_session_delta, clear_hot_session_dirty, is_hot_session, is_hot_session_clean,
            list_dirty_hot_sessions, list_hot_sessions, mark_hot_session_dirty,
            merge_mcp_server_wire, read_catalog_delta, read_session_delta, read_vector,
            session_branch_complete, session_mut_scope, session_scope, touch_hot_session,
        },
        net::{
            ClusterNet, RPC_BODY_MAX, RPC_BYTE_UNIT, RPC_READ_DEADLINE, RPC_REQ_HEADER_MAX,
            RPC_RESP_HEADER_MAX, RPC_WRITE_DEADLINE, read_frame_bounded, write_frame_timed,
        },
    },
    events::Hub,
    id::{AttachmentId, ItemId, McpServerId, SessionId},
    store::{Db, Store, session},
};

const MAX_ITEM_PAYLOAD_BYTES: u64 = 32 * 1024 * 1024;
const MAX_CHUNK_CONCURRENCY: usize = 4;
const SESSION_SYNC_WINDOW: usize = 6;
const MAX_ATT_BYTE_PERMITS: usize = 128 * 1024 * 1024 / RPC_BYTE_UNIT;
const ATTACHMENT_HASH_BATCH: usize = 64;
const MAX_ATTACHMENT_PROBES: usize = 8;
const MAX_INBOUND_QUEUE: usize = 4096;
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
        sessions: Vec<SessionId>,
    },
    CatalogSync {
        peer_db_epoch: String,
        since_rev: i64,
        calls_vector: BTreeMap<String, i64>,
    },
    SessionSync {
        session_id: SessionId,
        vector: BTreeMap<String, i64>,
        mut_vector: BTreeMap<String, i64>,
    },
    GetItemPayloadChunk {
        session_id: SessionId,
        item_id: ItemId,
        offset: u64,
        len: u32,
    },
    HasAttachments {
        hashes: Vec<[u8; 32]>,
    },
    GetAttachmentChunk {
        content_hash: [u8; 32],
        offset: u64,
        len: u32,
    },
    HasMcpServer {
        server_id: McpServerId,
    },
    OAuthRefresh {
        server_id: McpServerId,
        generation: String,
        caller_server: Option<McpServerWire>,
        rejected_token_hash: Option<[u8; 32]>,
        hops_left: u8,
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
    SessionDelta(SessionDelta),
    ItemPayloadChunk,
    AttachmentsAvailable {
        hashes: Vec<[u8; 32]>,
    },
    AttachmentChunk,
    McpServerPresence {
        active: bool,
    },
    OAuthRefreshResult {
        status: OAuthRefreshStatus,
        server: Option<McpServerWire>,
        error: Option<String>,
    },
    Error {
        message: String,
    },
}

fn encode_rpc<T: Serialize>(val: &T) -> Result<Vec<u8>> {
    postcard::to_allocvec(val).map_err(|e| Error::internal(format!("RPC encode failed: {e}")))
}

fn decode_rpc_bytes<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let (val, rest) =
        postcard::take_from_bytes(bytes).map_err(|e| Error::bad(format!("invalid RPC frame: {e}")))?;
    if !rest.is_empty() {
        return Err(Error::bad("trailing bytes in RPC header"));
    }
    Ok(val)
}

#[derive(Debug, Serialize)]
pub struct SyncSummary {
    pub peers_queried: usize,
    pub catalog_rows_updated: usize,
    pub sessions_updated: usize,
}

pub(crate) struct OAuthRefreshOutcome {
    pub status: OAuthRefreshStatus,
    pub server: Option<McpServerWire>,
    pub error: Option<String>,
}

enum InboundWork {
    Gov { mgen: i64, peer_id: String },
    Catalog { mgen: i64, peer_id: String },
    Session { mgen: i64, sid: SessionId, peer_id: String },
}

#[derive(Default)]
struct InboundState {
    gov_peers: HashSet<(i64, String)>,
    gov_fifo: VecDeque<(i64, String)>,
    catalog_peers: HashSet<(i64, String)>,
    catalog_fifo: VecDeque<(i64, String)>,
    sessions: HashMap<(i64, SessionId), Vec<String>>,
    session_fifo: VecDeque<(i64, SessionId)>,
    total_session_entries: usize,
}

#[derive(Default)]
struct RetryState {
    gov_dirty: bool,
    catalog_dirty: bool,
    sessions: HashSet<SessionId>,
    attempts: u32,
    due: Option<Instant>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct MissingAttachment {
    id: AttachmentId,
    hash: [u8; 32],
    len: i64,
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

fn missing_attachment(
    conn: &rusqlite::Connection,
    id: AttachmentId,
) -> Result<Option<MissingAttachment>> {
    let (hash, len, stored_len) = conn
        .prepare_cached(
            "SELECT a.content_hash,a.byte_len,b.byte_len FROM attachments a
         LEFT JOIN attachment_blobs b ON b.content_hash=a.content_hash WHERE a.id=?1",
        )?
        .query_row([id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get::<_, Option<i64>>(2)?))
        })?;
    if let Some(stored_len) = stored_len {
        if stored_len != len {
            return Err(Error::conflict(
                "attachment hash has conflicting byte lengths",
            ));
        }
        return Ok(None);
    }
    if !(1..=crate::media::MAX_ATTACHMENT_BYTES as i64).contains(&len) {
        return Err(Error::bad("attachment exceeds allowed byte budget"));
    }
    Ok(Some(MissingAttachment { id, hash, len }))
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
    session_locks: WeakMap<(SessionId, String), AsyncMutex<()>>,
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
    sync_now_gate: RwLock<()>,
    manual_session_locks: WeakMap<SessionId, AsyncMutex<()>>,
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
            session_locks: WeakMap::default(),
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
            sync_now_gate: RwLock::with_max_readers((), SESSION_SYNC_WINDOW as u32),
            manual_session_locks: WeakMap::default(),
            peer_sync: Mutex::default(),
        })
    }

    pub fn peer_sync_stats(&self, peer_id: &str) -> Option<PeerSyncStats> {
        self.peer_sync.lock().unwrap().get(peer_id).cloned()
    }

    fn record_peer_sync(&self, peer_id: &str, dur_ms: i64, err: Option<&str>) {
        let mut map = self.peer_sync.lock().unwrap();
        if map.len() >= 256 && !map.contains_key(peer_id) {
            return;
        }
        let now = chrono::Utc::now().timestamp_millis();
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
        st.sessions.clear();
        st.session_fifo.clear();
        st.total_session_entries = 0;
        drop(st);
        self.outbound_retries.lock().unwrap().clear();
        self.gov_locks.clear();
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
            RpcResp::CatalogDelta(d) => {
                d.providers.len()
                    + d.models.len()
                    + d.mcp_servers.len()
                    + d.profiles.len()
                    + d.extensions.len()
                    + d.extension_files.len()
                    + d.ext_kv.len()
                    + d.sessions.len()
                    + d.calls.len()
                    > 24
            }
            RpcResp::SessionDelta(d) => {
                // Fixed metadata alone can exceed 64 KiB on dense pages. Payloads travel in the body.
                let rows = d.items.len()
                    + d.context_nodes.len()
                    + d.context_edges.len()
                    + d.node_layout.len()
                    + d.turn_settled.len()
                    + d.invalidated_warnings.len()
                    + d.pruned_context_nodes.len()
                    + d.attachments.len();
                rows * 128
                    + d.items
                        .iter()
                        .filter_map(|i| i.idempotency_key.as_ref())
                        .map(String::len)
                        .sum::<usize>()
                    + d.context_nodes
                        .iter()
                        .map(|n| n.payload.len())
                        .sum::<usize>()
                    > OFFLOAD_BYTES_THRESHOLD
            }
            RpcResp::OAuthRefreshResult { server: Some(s), .. } => {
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
                            let _ = out_eng.sync_with_peers(None, None).await;
                        } else if batch.gov || batch.catalog || !batch.sessions.is_empty() {
                            out_eng
                                .broadcast_dirty(batch.gov, batch.catalog, batch.sessions, None)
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
                                state.sessions.into_iter().collect(),
                                state.attempts,
                            )
                        }).await;
                        if now >= next_anti_entropy {
                            next_anti_entropy = now + ANTI_ENTROPY_INTERVAL;
                            // Workers or subscribers can release an over-capacity set without another touch.
                            if let Err(err) = out_eng.db.call(|s| ledger::evict_cold_sync_sessions(s)).await {
                                tracing::warn!(%err, "hot session eviction failed");
                            }
                            if !out_eng.net.online_peer_ids().is_empty() {
                                let _ = out_eng.sync_with_peers(None, None).await;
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
        sessions: &[SessionId],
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
        for &sid in sessions {
            if st.sessions.len() >= MAX_INBOUND_QUEUE {
                break;
            }
            st.sessions.insert(sid);
        }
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
        sessions: Vec<SessionId>,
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
        for sid in sessions {
            let key = (mgen, sid);
            if st.total_session_entries >= MAX_INBOUND_QUEUE {
                continue;
            }
            let is_new = !st.sessions.contains_key(&key);
            let list = st.sessions.entry(key).or_default();
            if !list.contains(&from_peer) {
                list.push(from_peer.clone());
                st.total_session_entries += 1;
            }
            if is_new {
                st.session_fifo.push_back(key);
            }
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
        while let Some((mgen, sid)) = st.session_fifo.pop_front() {
            if let Some(mut peers) = st.sessions.remove(&(mgen, sid))
                && let Some(peer_id) = peers.pop()
            {
                st.total_session_entries = st.total_session_entries.saturating_sub(1);
                if !peers.is_empty() {
                    st.sessions.insert((mgen, sid), peers);
                    st.session_fifo.push_back((mgen, sid));
                }
                return Some(InboundWork::Session { mgen, sid, peer_id });
            }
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
                    self.broadcast_dirty(true, false, Vec::new(), Some(&peer_id))
                        .await;
                }
            }
            InboundWork::Catalog { mgen, peer_id } => {
                if mgen != cur_mgen {
                    return;
                }
                if let Ok(summary) = self.sync_with_peers(Some(&peer_id), None).await
                    && summary.catalog_rows_updated > 0
                    && self.net.membership_gen() == cur_mgen
                {
                    self.broadcast_dirty(false, true, Vec::new(), Some(&peer_id))
                        .await;
                }
            }
            InboundWork::Session { mgen, sid, peer_id } => {
                if mgen != cur_mgen {
                    return;
                }
                let interested = self
                    .db
                    .call(move |s| {
                        let hot = is_hot_session(&s.conn, sid)?;
                        if hot {
                            mark_hot_session_dirty(&s.conn, sid)?;
                        }
                        Ok(s.note_session_sync_hint(sid) || hot)
                    })
                    .await
                    .unwrap_or(false);
                if !interested {
                    return;
                }
                let (_, changed, _) = self
                    .pull_session_peers(sid, std::slice::from_ref(&peer_id), mgen)
                    .await;
                if changed && self.net.membership_gen() == cur_mgen {
                    self.broadcast_dirty(false, false, vec![sid], Some(&peer_id))
                        .await;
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
            RpcReq::SessionSync { .. }
                | RpcReq::GetItemPayloadChunk { .. }
                | RpcReq::GetAttachmentChunk { .. }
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
        .and_then(|r| r.ok())
        else {
            return;
        };
        let peer_sem = net.peer_rpc_sem(&from_peer);
        let Some(_peer_permit) = tokio::time::timeout(Duration::from_secs(2), peer_sem.acquire_owned())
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
                self.dispatch_rpc(&from_peer, req, conn_gen).await
            } => r,
        };

        if gen_cancel.is_cancelled() || net.membership_gen() != conn_gen {
            return;
        }
        match res {
            Ok((resp, bin)) => {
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
                        let effective_rev = if peer_db_epoch == local.db_epoch {
                            since_gov_rev.max(0)
                        } else {
                            0
                        };
                        gov::read_gov_delta(&s.conn, effective_rev)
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
                if peers.len() > MAX_PEX_PEERS {
                    peers.truncate(MAX_PEX_PEERS);
                }
                self.net.record_observed_addr(observed_addr.as_deref()).await;
                let live_direct = self.net.peer_direct_remote_addr(from_peer);
                let helper_found = if peer_gov.acl.allow_relay {
                    self.net.update_peer_helpers(from_peer, direct_peers)
                } else {
                    false
                };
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
                        let now = chrono::Utc::now().timestamp_millis();
                        let (local, changed) = s.transaction(|tx| {
                            let local = load_local_node(tx.conn)?;
                            if local.membership_gen != conn_gen {
                                return Err(Error::conflict("membership changed during PEX"));
                            }
                            let mut changed = upsert_peer_if_gen_with_live(
                                tx,
                                &local.node_id,
                                &self_info,
                                now,
                                true,
                                live_direct,
                                conn_gen,
                            )?;
                            for p in peers {
                                changed |= upsert_peer_if_gen(
                                    tx,
                                    &local.node_id,
                                    &p,
                                    now,
                                    false,
                                    conn_gen,
                                )?;
                            }
                            Ok((local, changed))
                        })?;
                        let my_info = self_peer_info(&local, &addr);
                        let peers = list_peers(&s.conn)?;
                        let my_peers = sample_peers_for_pex(peers, MAX_PEX_PEERS);
                        Ok((my_info, my_peers, changed))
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
                sessions,
            } => {
                let peer_can_push_catalog = peer_gov.acl.data.catalog_write
                    || peer_gov.acl.data.secrets_write
                    || peer_gov.acl.data.sessions_write;
                let want_catalog = catalog && peer_can_push_catalog && self_acl.data.any_read();
                let want_sessions = if peer_gov.acl.data.sessions_write && self_acl.data.sessions_read
                {
                    sessions.into_iter().take(256).collect()
                } else {
                    Vec::new()
                };
                self.enqueue_inbound_dirty(
                    conn_gen,
                    from_peer.to_owned(),
                    gov,
                    want_catalog,
                    want_sessions,
                );
                Ok((RpcResp::Ack, None))
            }
            RpcReq::CatalogSync {
                peer_db_epoch,
                since_rev,
                calls_vector,
            } => {
                let effective_scopes = gov::DataScopes {
                    catalog_read: peer_gov.acl.data.catalog_read && self_acl.data.catalog_read,
                    catalog_write: false,
                    secrets_read: peer_gov.acl.data.secrets_read && self_acl.data.secrets_read,
                    secrets_write: false,
                    sessions_read: peer_gov.acl.data.sessions_read && self_acl.data.sessions_read,
                    sessions_write: false,
                };
                let delta = self
                    .db
                    .call(move |s| {
                        let local = load_local_node(&s.conn)?;
                        if local.membership_gen != conn_gen {
                            return Err(Error::conflict("membership changed"));
                        }
                        let effective_rev = if peer_db_epoch == local.db_epoch {
                            since_rev.max(0)
                        } else {
                            0
                        };
                        read_catalog_delta(
                            &s.conn,
                            s.has_octet_length,
                            effective_rev,
                            &calls_vector,
                            &effective_scopes,
                        )
                    })
                    .await?;
                Ok((RpcResp::CatalogDelta(delta), None))
            }
            RpcReq::SessionSync {
                session_id,
                vector,
                mut_vector,
            } => {
                if !peer_gov.acl.data.sessions_read || !self_acl.data.sessions_read {
                    return Err(Error::forbidden("peer lacks sessions_read permission"));
                }
                let mut delta = self
                    .db
                    .call(move |s| {
                        assert_membership_gen(&s.conn, conn_gen)?;
                        read_session_delta(
                            &s.conn,
                            s.has_octet_length,
                            session_id,
                            &vector,
                            &mut_vector,
                        )
                    })
                    .await?;
                let len = delta.items.iter().map(|i| i.payload.len()).sum();
                let mut body = Vec::with_capacity(len);
                for item in &mut delta.items {
                    body.extend_from_slice(std::mem::take(&mut item.payload).as_bytes());
                }
                Ok((RpcResp::SessionDelta(delta), Some(body)))
            }
            RpcReq::GetItemPayloadChunk {
                session_id,
                item_id,
                offset,
                len,
            } => {
                if !peer_gov.acl.data.sessions_read || !self_acl.data.sessions_read {
                    return Err(Error::forbidden("peer lacks sessions_read permission"));
                }
                let req_len = usize::try_from(len).unwrap_or(0);
                if req_len == 0 || req_len > RPC_BODY_MAX || offset > MAX_ITEM_PAYLOAD_BYTES {
                    return Err(Error::bad("invalid item payload chunk request"));
                }
                let chunk = self
                    .db
                    .call(move |s| {
                        assert_membership_gen(&s.conn, conn_gen)?;
                        let deleted: bool = s
                            .conn
                            .prepare_cached(
                                "SELECT coalesce((SELECT deleted FROM sessions WHERE id=?), 0)",
                            )?
                            .query_row([session_id], |r| r.get(0))?;
                        if deleted {
                            return Err(rusqlite::Error::QueryReturnedNoRows.into());
                        }
                        let start = usize::try_from(offset)
                            .map_err(|_| Error::bad("invalid item payload chunk offset"))?;
                        let rowid: i64 = s
                            .conn
                            .prepare_cached("SELECT rowid FROM items WHERE id=?1 AND session_id=?2")?
                            .query_row(params![item_id, session_id], |r| r.get(0))?;
                        let blob = s.conn.blob_open(
                            rusqlite::MAIN_DB,
                            "items",
                            "payload",
                            rowid,
                            true,
                        )?;
                        let total = blob.len();
                        if start >= total {
                            return Err(Error::bad("item payload chunk out of range"));
                        }
                        let n = req_len.min(total - start);
                        let mut chunk = vec![0u8; n];
                        blob.read_at_exact(&mut chunk, start)?;
                        Ok(chunk)
                    })
                    .await?;
                Ok((RpcResp::ItemPayloadChunk, Some(chunk)))
            }
            RpcReq::HasAttachments { hashes } => {
                if !peer_gov.acl.data.sessions_read || !self_acl.data.sessions_read {
                    return Err(Error::forbidden("peer lacks sessions_read permission"));
                }
                let mut limited = hashes;
                limited.truncate(ATTACHMENT_HASH_BATCH);
                let available = self
                    .db
                    .call(move |s| {
                        if limited.is_empty() {
                            return Ok(Vec::new());
                        }
                        let values = std::iter::repeat_n("(?)", limited.len())
                            .collect::<Vec<_>>()
                            .join(",");
                        let sql = format!(
                            "WITH requested(hash) AS (VALUES {values}) SELECT hash FROM requested
                             WHERE EXISTS(SELECT 1 FROM attachment_blobs WHERE content_hash=hash)"
                        );
                        let mut stmt = s.conn.prepare_cached(&sql)?;
                        let rows =
                            stmt.query_map(rusqlite::params_from_iter(limited), |r| r.get(0))?;
                        Ok(rows.collect::<rusqlite::Result<_>>()?)
                    })
                    .await?;
                Ok((
                    RpcResp::AttachmentsAvailable { hashes: available },
                    None,
                ))
            }
            RpcReq::GetAttachmentChunk {
                content_hash,
                offset,
                len,
            } => {
                if !peer_gov.acl.data.sessions_read || !self_acl.data.sessions_read {
                    return Err(Error::forbidden("peer lacks sessions_read permission"));
                }
                let req_len = usize::try_from(len).unwrap_or(0);
                if req_len == 0 || req_len > RPC_BODY_MAX {
                    return Err(Error::bad("invalid attachment chunk length"));
                }
                let chunk = self
                    .db
                    .call(move |s| {
                        let (rowid, byte_len): (i64, i64) = s
                            .conn
                            .prepare_cached(
                                "SELECT rowid, byte_len FROM attachment_blobs WHERE content_hash=?",
                            )?
                            .query_row([content_hash.as_slice()], |r| Ok((r.get(0)?, r.get(1)?)))?;
                        let total = usize::try_from(byte_len).unwrap_or(0);
                        let start = usize::try_from(offset)
                            .map_err(|_| Error::bad("invalid chunk offset"))?;
                        let end = start.saturating_add(req_len);
                        if start >= total || end > total {
                            return Err(Error::bad("attachment chunk out of range"));
                        }
                        let blob = s.conn.blob_open(
                            rusqlite::MAIN_DB,
                            "attachment_blobs",
                            "data",
                            rowid,
                            true,
                        )?;
                        let mut buf = vec![0u8; req_len];
                        blob.read_at_exact(&mut buf, start)?;
                        Ok(buf)
                    })
                    .await?;
                Ok((RpcResp::AttachmentChunk, Some(chunk)))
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
                    return Err(Error::forbidden("peer lacks secrets permission for OAuth refresh"));
                }
                match crate::mcp::oauth::coord::handle_refresh_rpc(
                    self,
                    conn_gen,
                    server_id,
                    generation,
                    caller_server,
                    rejected_token_hash,
                    hops_left,
                )
                .await
                {
                    Ok(res) => Ok((
                        RpcResp::OAuthRefreshResult {
                            status: res.status,
                            server: res.server,
                            error: res.error,
                        },
                        None,
                    )),
                    Err(err) => Ok((RpcResp::Error { message: err.1 }, None)),
                }
            }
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
        if let Err(e) = self.sync_with_peers(Some(peer_id), None).await {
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
            if peers.len() > MAX_PEX_PEERS {
                peers.truncate(MAX_PEX_PEERS);
            }
            self.net.record_observed_addr(observed_addr.as_deref()).await;
            let live_direct = self.net.peer_direct_remote_addr(peer_id);
            let helper_found = if peer_allow_relay {
                self.net.update_peer_helpers(peer_id, direct_peers)
            } else {
                false
            };
            let discovered = self
                .db
                .call(move |s| {
                    let now = chrono::Utc::now().timestamp_millis();
                    s.transaction(|tx| {
                        let local = load_local_node(tx.conn)?;
                        if local.membership_gen != mgen {
                            return Ok(false);
                        }
                        let mut changed = upsert_peer_if_gen_with_live(
                            tx,
                            &local.node_id,
                            &self_info,
                            now,
                            true,
                            live_direct,
                            mgen,
                        )?;
                        for p in peers {
                            changed |=
                                upsert_peer_if_gen(tx, &local.node_id, &p, now, false, mgen)?;
                        }
                        Ok(changed)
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
        sessions: Vec<SessionId>,
        exclude_peer: Option<&str>,
    ) {
        let mgen = self.net.membership_gen();
        let targets = self
            .net
            .online_peer_ids()
            .into_iter()
            .filter(|id| exclude_peer != Some(id.as_str()))
            .collect();
        self.send_dirty(mgen, targets, gov, catalog, sessions, 0)
            .await;
    }

    async fn send_dirty(
        &self,
        mgen: i64,
        targets: Vec<String>,
        gov: bool,
        catalog: bool,
        mut sessions: Vec<SessionId>,
        attempts: u32,
    ) {
        if targets.is_empty() || (!gov && !catalog && sessions.is_empty()) {
            return;
        }
        sessions.sort_unstable();
        sessions.dedup();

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

        let sessions = &sessions;
        let scopes_ref = &scopes_by_peer;
        stream::iter(targets)
            .for_each_concurrent(8, |peer| async move {
                let peer_scopes = scopes_ref.get(&peer).cloned().unwrap_or_default();
                let send_gov = gov;
                let send_catalog = catalog && peer_scopes.any_read();
                let send_sessions: &[SessionId] = if peer_scopes.sessions_read {
                    sessions.as_slice()
                } else {
                    &[]
                };
                if !send_gov && !send_catalog && send_sessions.is_empty() {
                    return;
                }
                let chunks = send_sessions.len().max(1);
                for (idx, start) in (0..chunks).step_by(256).enumerate() {
                    if self.net.membership_gen() != mgen || !self.net.is_peer_online(&peer) {
                        break;
                    }
                    let end = (start + 256).min(send_sessions.len());
                    let req = RpcReq::NotifyDirty {
                        gov: send_gov && idx == 0,
                        catalog: send_catalog && idx == 0,
                        sessions: send_sessions[start..end].to_vec(),
                    };
                    if let Ok(bytes) = encode_rpc(&req).map(Bytes::from)
                        && self
                            .rpc_encoded(&peer, mgen, bytes, RPC_TIMEOUT_SHORT)
                            .await
                            .is_ok()
                    {
                        continue;
                    }
                    self.schedule_retry_dirty(
                        mgen,
                        peer,
                        send_gov && idx == 0,
                        send_catalog && idx == 0,
                        &send_sessions[start..],
                        attempts,
                    );
                    break;
                }
            })
            .await;
    }

    fn unpack_session_delta(delta: &mut SessionDelta, mut body: &[u8]) -> Result<u32> {
        if body.len() > RPC_BODY_MAX {
            return Err(Error::bad("SessionDelta body exceeds limit"));
        }
        let mut staged = body.len() as u64;
        let mut window = 0;
        for item in &mut delta.items {
            match (item.inline_payload_len, item.payload_len, item.payload_hash) {
                (Some(len), None, None)
                    if len as usize <= ledger::MAX_INLINE_ITEM_PAYLOAD_BYTES =>
                {
                    let (raw, rest) = body
                        .split_at_checked(len as usize)
                        .ok_or_else(|| Error::bad("truncated SessionDelta inline payload"))?;
                    item.payload = std::str::from_utf8(raw)
                        .map_err(|_| Error::bad("SessionDelta inline payload is not UTF-8"))?
                        .to_owned();
                    body = rest;
                }
                (None, Some(len), Some(_)) if len > 0 && len <= MAX_ITEM_PAYLOAD_BYTES => {
                    staged += len;
                    window = window.max(len.min((RPC_BODY_MAX * MAX_CHUNK_CONCURRENCY) as u64));
                }
                _ => return Err(Error::bad("invalid SessionDelta item payload metadata")),
            }
        }
        if !body.is_empty() {
            return Err(Error::bad("trailing bytes in SessionDelta body"));
        }
        let single_oversized = window > 0
            && delta.items.len() == 1
            && delta.context_nodes.is_empty()
            && delta.context_edges.is_empty()
            && delta.node_layout.is_empty()
            && delta.turn_settled.is_empty()
            && delta.invalidated_warnings.is_empty()
            && delta.pruned_context_nodes.is_empty();
        if staged > ledger::MAX_DELTA_BYTES as u64 && !single_oversized {
            return Err(Error::bad(
                "SessionDelta unpacked payload exceeds page budget",
            ));
        }
        Ok(if window == 0 {
            0
        } else {
            (staged + window).div_ceil(RPC_BYTE_UNIT as u64) as u32
        })
    }

    async fn fetch_item_payload(
        &self,
        peer_id: &str,
        sid: SessionId,
        item_id: ItemId,
        expected_len: u64,
        expected_hash: [u8; 32],
        expected_mgen: i64,
    ) -> Result<String> {
        if expected_len == 0 || expected_len > MAX_ITEM_PAYLOAD_BYTES {
            return Err(Error::bad("invalid oversized item payload length"));
        }
        let total_len = usize::try_from(expected_len)
            .map_err(|_| Error::bad("oversized item payload length overflow"))?;

        let chunks = ordered_chunks(total_len, |offset, len| async move {
            if self.net.membership_gen() != expected_mgen {
                return Err(Error::conflict(
                    "cluster membership changed during payload fetch",
                ));
            }
            let (resp, chunk) = self
                .rpc(
                    peer_id,
                    expected_mgen,
                    &RpcReq::GetItemPayloadChunk {
                        session_id: sid,
                        item_id,
                        offset: offset as u64,
                        len: len as u32,
                    },
                    RPC_TIMEOUT_DATA,
                )
                .await?;
            if !matches!(resp, RpcResp::ItemPayloadChunk) {
                return Err(Error::bad("unexpected GetItemPayloadChunk response"));
            }
            Ok(chunk)
        });
        tokio::pin!(chunks);
        let mut buf = if total_len <= RPC_BODY_MAX {
            chunks
                .try_next()
                .await?
                .ok_or_else(|| Error::bad("missing item payload chunk"))?
        } else {
            Vec::with_capacity(total_len)
        };
        let mut hasher = blake3::Hasher::new();
        hasher.update(&buf);
        while let Some(chunk) = chunks.try_next().await? {
            hasher.update(&chunk);
            buf.extend_from_slice(&chunk);
        }
        if buf.len() != total_len || hasher.finalize().as_bytes() != &expected_hash {
            return Err(Error::bad(
                "item payload failed BLAKE3 integrity verification",
            ));
        }
        String::from_utf8(buf).map_err(|_| Error::bad("item payload is not valid UTF-8"))
    }

    async fn pull_catalog_from_peer(
        &self,
        peer_id: &str,
        expected_mgen: i64,
        queue_subscribers: bool,
    ) -> Result<(usize, bool, Vec<SessionId>)> {
        let started = std::time::Instant::now();
        let res = self
            .pull_catalog_from_peer_inner(peer_id, expected_mgen, queue_subscribers)
            .await;
        let dur_ms = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
        match &res {
            Ok(_) => self.record_peer_sync(peer_id, dur_ms, None),
            Err(e) => self.record_peer_sync(peer_id, dur_ms, Some(&e.1)),
        }
        res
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
                self.enqueue_inbound_dirty(expected_mgen, peer_id.to_owned(), false, true, Vec::new());
            }
            if !has_more {
                break;
            }
        }
        Ok(total_inserted)
    }

    async fn pull_catalog_from_peer_inner(
        &self,
        peer_id: &str,
        expected_mgen: i64,
        queue_subscribers: bool,
    ) -> Result<(usize, bool, Vec<SessionId>)> {
        let ceiling = self.net.local_cap_ceiling().clone();
        let pid_check = peer_id.to_owned();
        let (self_any_read, sender_scopes) = self
            .db
            .call(move |s| {
                assert_membership_gen(&s.conn, expected_mgen)?;
                let self_acl = gov::self_effective_acl(&s.conn, &ceiling)?;
                let peer_scopes = gov::load_gov_node(&s.conn, &pid_check)?
                    .filter(gov::GovNodeRecord::is_active)
                    .map(|g| g.acl.data)
                    .unwrap_or_default();
                Ok((self_acl.data.any_read(), peer_scopes))
            })
            .await?;
        if !self_any_read
            || (!sender_scopes.catalog_write
                && !sender_scopes.secrets_write
                && !sender_scopes.sessions_write)
        {
            return Ok((0, true, Vec::new()));
        }

        let lock = self
            .catalog_locks
            .get_or_insert_with(peer_id, || AsyncMutex::new(()));
        let _guard = lock.lock().await;
        let mut total_rows = 0usize;
        let mut touched_sessions = Vec::new();
        let mut caught_up = false;
        let mut prev_cursor: Option<(String, i64)> = None;
        let mut cursor = None;

        for _ in 0..1024 {
            if self.net.membership_gen() != expected_mgen {
                break;
            }
            let (stored_epoch, since_rev, calls_vector) = match cursor.take() {
                Some(cursor) => cursor,
                None => {
                    let pid = peer_id.to_owned();
                    self.db
                        .call(move |s| {
                            assert_membership_gen(&s.conn, expected_mgen)?;
                            catalog_cursor(&s.conn, &pid)
                        })
                        .await?
                }
            };
            let req = RpcReq::CatalogSync {
                peer_db_epoch: stored_epoch.clone(),
                since_rev,
                calls_vector,
            };
            let (resp, _) = self
                .rpc(peer_id, expected_mgen, &req, RPC_TIMEOUT_DATA)
                .await?;
            let RpcResp::CatalogDelta(delta) = resp else {
                return Err(Error::bad("unexpected CatalogSync response"));
            };
            if self.net.membership_gen() != expected_mgen {
                break;
            }
            let has_more = delta.has_more;
            let cur_epoch = delta.db_epoch.clone();
            let next_rev = delta.next_rev;
            let row_count = delta.providers.len()
                + delta.models.len()
                + delta.mcp_servers.len()
                + delta.sessions.len()
                + delta.calls.len();
            let same_cursor = row_count == 0 && cur_epoch == stored_epoch && next_rev == since_rev;
            let pid_w = peer_id.to_owned();
            let streams = self.streams.clone();
            let scopes_w = sender_scopes.clone();
            let (outcome, next_cursor) = self
                .db
                .call(move |s| {
                    assert_membership_gen(&s.conn, expected_mgen)?;
                    if same_cursor {
                        let up_to_date = if delta.calls_vector.is_empty() { true } else {
                            let committed = read_vector(&s.conn, CALLS_SCOPE)?;
                            delta.calls_vector.iter().all(|(id, seq)| *seq <= committed.get(id).copied().unwrap_or(0))
                        };
                        if up_to_date {
                            let next = has_more.then(|| catalog_cursor(&s.conn, &pid_w)).transpose()?;
                            return Ok((ledger::CatalogMergeOutcome::default(), next));
                        }
                    }
                    let outcome = s.transaction_silent(|tx| {
                        let outcome = apply_catalog_delta(tx, &delta, &scopes_w)?;
                        if !delta.db_epoch.is_empty() {
                            tx.prepare_cached(
                                "INSERT INTO peer_catalog_cursors(peer_node_id, remote_db_epoch, last_remote_rev)
                                 VALUES(?1, ?2, ?3)
                                 ON CONFLICT(peer_node_id) DO UPDATE SET
                                   remote_db_epoch=excluded.remote_db_epoch,
                                   last_remote_rev=excluded.last_remote_rev",
                            )?
                            .execute(params![pid_w, delta.db_epoch, next_rev])?;
                        }
                        Ok(outcome)
                    })?;
                    publish_catalog_merge(s, &streams, &outcome)?;
                    Ok((outcome, has_more.then(|| catalog_cursor(&s.conn, &pid_w)).transpose()?))
                })
                .await?;

            cursor = next_cursor;
            if queue_subscribers {
                let subscribed: Vec<_> = outcome
                    .touched_sessions
                    .into_iter()
                    .filter(|&sid| self.streams.has_session_subscribers(sid))
                    .collect();
                if !subscribed.is_empty() {
                    self.enqueue_inbound_dirty(
                        expected_mgen,
                        peer_id.to_owned(),
                        false,
                        false,
                        subscribed,
                    );
                }
            } else {
                touched_sessions.extend(outcome.touched_sessions);
            }
            if outcome.changed {
                total_rows += row_count;
            }
            if outcome.notify_catalog {
                self.signal.notify_changes(true, Vec::new());
            }
            if !has_more {
                caught_up = true;
                break;
            }
            let cur_key = (cur_epoch, next_rev);
            if row_count == 0 && prev_cursor.as_ref() == Some(&cur_key) {
                break;
            }
            prev_cursor = Some(cur_key);
        }

        Ok((total_rows, caught_up, touched_sessions))
    }

    async fn pull_session_from_peer(
        &self,
        sid: SessionId,
        peer_id: &str,
        expected_mgen: i64,
    ) -> Result<(bool, bool)> {
        let ceiling = self.net.local_cap_ceiling().clone();
        let pid_check = peer_id.to_owned();
        let (self_sess_read, sender_scopes) = self
            .db
            .call(move |s| {
                assert_membership_gen(&s.conn, expected_mgen)?;
                let self_acl = gov::self_effective_acl(&s.conn, &ceiling)?;
                let peer_scopes = gov::load_gov_node(&s.conn, &pid_check)?
                    .filter(gov::GovNodeRecord::is_active)
                    .map(|g| g.acl.data)
                    .unwrap_or_default();
                Ok((self_acl.data.sessions_read, peer_scopes))
            })
            .await?;
        if !self_sess_read || !sender_scopes.sessions_write {
            return Ok((false, true));
        }

        let lock = self
            .session_locks
            .get_or_insert_with(&(sid, peer_id.to_owned()), || AsyncMutex::new(()));
        let _guard = lock.lock().await;
        let mut any_changed = false;
        let mut caught_up = false;
        let mut prev_empty = false;
        let mut cursor = None;

        for _ in 0..1024 {
            if self.net.membership_gen() != expected_mgen {
                break;
            }
            let next = match cursor.take() {
                Some(next) => next,
                None => {
                    self.db
                        .call(move |s| {
                            assert_membership_gen(&s.conn, expected_mgen)?;
                            session_cursor(&s.conn, sid)
                        })
                        .await?
                }
            };
            let Some((vector, mut_vector)) = next else {
                caught_up = true;
                break;
            };
            let (resp, body) = self
                .rpc(
                    peer_id,
                    expected_mgen,
                    &RpcReq::SessionSync {
                        session_id: sid,
                        vector,
                        mut_vector,
                    },
                    RPC_TIMEOUT_DATA,
                )
                .await?;
            let RpcResp::SessionDelta(mut delta) = resp else {
                return Err(Error::bad("unexpected SessionSync response"));
            };
            if delta.session_id != sid {
                return Err(Error::bad("SessionDelta session_id mismatch"));
            }
            if self.net.membership_gen() != expected_mgen {
                break;
            }
            let total_oversized_units = Self::unpack_session_delta(&mut delta, &body)?;
            drop(body);
            let page_budget = if total_oversized_units > 0 {
                Some(
                    tokio::time::timeout(
                        RPC_TIMEOUT_DATA,
                        self.att_byte_budget
                            .clone()
                            .acquire_many_owned(total_oversized_units),
                    )
                    .await
                    .map_err(|_| Error::conflict("item payload staging budget saturated"))?
                    .map_err(|_| Error::internal("item payload budget closed"))?,
                )
            } else {
                None
            };
            for item in &mut delta.items {
                if let (Some(len), Some(hash)) = (item.payload_len.take(), item.payload_hash.take())
                {
                    item.payload = self
                        .fetch_item_payload(peer_id, sid, item.id, len, hash, expected_mgen)
                        .await?;
                }
            }
            let has_more = delta.has_more;
            let deleted = delta.deleted;
            let empty = delta.advanced_vector.is_empty() && delta.advanced_mut_vector.is_empty();
            let streams = self.streams.clone();
            let scopes_w = sender_scopes.clone();
            let (outcome, next_cursor) = self
                .db
                .call(move |s| {
                    assert_membership_gen(&s.conn, expected_mgen)?;
                    let _budget = page_budget;
                    let outcome = s.tx_silent(|tx| apply_session_delta(tx, &delta, &scopes_w))?;
                    if outcome.has_null_attachments {
                        s.presence.set_has_null_attachments(true);
                    }
                    publish_session_merge(s, &streams, sid, &outcome)?;
                    Ok((
                        outcome,
                        (has_more && !deleted)
                            .then(|| session_cursor(&s.conn, sid))
                            .transpose()?,
                    ))
                })
                .await?;

            if outcome.changed {
                any_changed = true;
            }
            if outcome.catalog_changed {
                self.signal.notify_changes(true, Vec::new());
            }
            if deleted || !has_more {
                caught_up = true;
                break;
            }
            if prev_empty && empty {
                break;
            }
            prev_empty = empty;
            cursor = next_cursor;
        }

        Ok((any_changed, caught_up))
    }

    async fn is_session_deleted_local(&self, sid: SessionId) -> Result<bool> {
        self.db
            .call(move |s| Ok(session_deleted(&s.conn, sid)? == Some(true)))
            .await
    }

    async fn pull_catalog_peers(
        &self,
        peers: &[String],
        mgen: i64,
        queue_subscribers: bool,
    ) -> (usize, usize, Option<Error>, HashSet<SessionId>) {
        let mut ok_count = 0;
        let mut rows_updated = 0;
        let mut first_err = None;
        let mut touched_sessions = HashSet::new();
        let mut pulls = stream::iter(peers.iter().cloned())
            .map(|peer| async move {
                self.pull_catalog_from_peer(&peer, mgen, queue_subscribers)
                    .await
                    .map_err(|err| {
                        Error(
                            StatusCode::SERVICE_UNAVAILABLE,
                            format!("catalog sync with peer {peer} failed: {}", err.1),
                        )
                    })
            })
            .buffer_unordered(4);
        while let Some(result) = pulls.next().await {
            match result {
                Ok((rows, caught_up, touched)) => {
                    rows_updated += rows;
                    touched_sessions.extend(touched);
                    ok_count += usize::from(caught_up);
                    if !caught_up {
                        first_err.get_or_insert_with(|| {
                            Error(
                                StatusCode::GATEWAY_TIMEOUT,
                                "catalog sync truncated before catching up".into(),
                            )
                        });
                    }
                }
                Err(err) => {
                    first_err.get_or_insert(err);
                }
            }
        }
        (ok_count, rows_updated, first_err, touched_sessions)
    }

    async fn pull_session_peers(
        &self,
        sid: SessionId,
        peers: &[String],
        mgen: i64,
    ) -> (usize, bool, Option<Error>) {
        let mut ok_count = 0usize;
        let mut any_changed = false;
        // The token lives only for this pull. A later catalog merge retires it on the store thread.
        let (hot_dirty, proof) = match self
            .db
            .call(move |s| {
                let dirty = s
                    .conn
                    .prepare_cached(
                        "SELECT 1 FROM sync_hot_sessions WHERE session_id=?1 AND dirty=1",
                    )?
                    .exists([sid])?;
                let pending = dirty || s.pending_stream_sync.contains(&sid);
                Ok((
                    dirty,
                    pending.then(|| s.hot_sync_pulls.get_or_insert_with(&sid, || ())),
                ))
            })
            .await
        {
            Ok(proof) => proof,
            Err(err) => return (0, false, Some(err)),
        };
        let mut first_err: Option<Error> = None;
        let mut futs = stream::iter(peers.iter().cloned())
            .map(|peer_id| async move {
                if self.net.membership_gen() != mgen {
                    return Err(Error::conflict("membership generation changed"));
                }
                self.pull_session_from_peer(sid, &peer_id, mgen)
                    .await
                    .map_err(|err| {
                        Error(
                            StatusCode::SERVICE_UNAVAILABLE,
                            format!("session sync with peer {peer_id} failed: {}", err.1),
                        )
                    })
            })
            .buffer_unordered(4);
        while let Some(res) = futs.next().await {
            match res {
                Ok((changed, true)) => {
                    ok_count += 1;
                    any_changed |= changed;
                }
                Ok((changed, false)) => {
                    any_changed |= changed;
                    if first_err.is_none() {
                        first_err = Some(Error(
                            StatusCode::GATEWAY_TIMEOUT,
                            "session sync truncated before catching up".into(),
                        ));
                    }
                }
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        if ok_count == peers.len()
            && first_err.is_none()
            && !peers.is_empty()
            && let Some(proof) = proof
            && self.net.membership_gen() == mgen
            && self
                .net
                .online_peer_ids()
                .iter()
                .all(|peer| peers.contains(peer))
        {
            first_err = self
                .db
                .call(move |s| {
                    assert_membership_gen(&s.conn, mgen)?;
                    if Arc::ptr_eq(&proof, &s.hot_sync_pulls.get_or_insert_with(&sid, || ())) {
                        if hot_dirty {
                            clear_hot_session_dirty(&s.conn, sid)?;
                        }
                        s.pending_stream_sync.remove(&sid);
                    }
                    Ok(())
                })
                .await
                .err();
        }
        (ok_count, any_changed, first_err)
    }

    pub async fn sync_with_peers(
        &self,
        specific_peer: Option<&str>,
        target_session: Option<SessionId>,
    ) -> Result<SyncSummary> {
        self.sync_selected_peers(specific_peer, target_session, false)
            .await
    }

    async fn sync_selected_peers(
        &self,
        specific_peer: Option<&str>,
        target_session: Option<SessionId>,
        include_clean_hot: bool,
    ) -> Result<SyncSummary> {
        let mgen = self.net.membership_gen();
        let peers = match specific_peer {
            Some(p) if self.net.is_peer_online(p) => vec![p.to_owned()],
            Some(_) => Vec::new(),
            None => self.net.online_peer_ids(),
        };
        if peers.is_empty() {
            return Ok(SyncSummary {
                peers_queried: 0,
                catalog_rows_updated: 0,
                sessions_updated: 0,
            });
        }

        // Always pull governance updates first so ACL/revocation state is current before data sync.
        stream::iter(peers.iter().cloned())
            .for_each_concurrent(4, |peer| async move {
                let _ = self.pull_gov_from_peer(&peer, mgen).await;
            })
            .await;

        let (_, catalog_rows_updated, _, touched) = self
            .pull_catalog_peers(&peers, mgen, target_session.is_some())
            .await;
        let sessions = match target_session {
            Some(sid) => vec![sid],
            None => {
                self.db
                    .call(move |s| {
                        let mut sessions = if include_clean_hot {
                            list_hot_sessions(&s.conn)?
                        } else {
                            list_dirty_hot_sessions(&s.conn)?
                        };
                        // A catalog cursor can advance even if its subsequent SSE body pull fails or is cancelled.
                        if !touched.is_empty() || !s.pending_stream_sync.is_empty() {
                            s.pending_stream_sync = s
                                .streams
                                .subscribed_sessions()
                                .into_iter()
                                .filter(|sid| {
                                    touched.contains(sid) || s.pending_stream_sync.contains(sid)
                                })
                                .collect();
                            sessions.extend(&s.pending_stream_sync);
                            sessions.sort_unstable();
                            sessions.dedup();
                        }
                        Ok(sessions)
                    })
                    .await?
            }
        };

        let mut pulls = stream::iter(sessions)
            .map(|sid| self.pull_session_peers(sid, &peers, mgen))
            .buffer_unordered(SESSION_SYNC_WINDOW);
        let mut sessions_updated = 0usize;
        while let Some((_, updated, _)) = pulls.next().await {
            sessions_updated += usize::from(updated);
            if self.net.membership_gen() != mgen {
                break;
            }
        }

        Ok(SyncSummary {
            peers_queried: peers.len(),
            catalog_rows_updated,
            sessions_updated,
        })
    }

    pub async fn sync_session_strict(&self, sid: SessionId, peers: &[String]) -> Result<()> {
        self.sync_session_peers(sid, peers, true).await
    }

    pub async fn sync_session_best_effort(&self, sid: SessionId) -> Result<()> {
        let peers = self.net.online_peer_ids();
        self.sync_session_peers(sid, &peers, false).await
    }

    async fn sync_session_peers(
        &self,
        sid: SessionId,
        peers: &[String],
        strict: bool,
    ) -> Result<()> {
        if self.is_session_deleted_local(sid).await? {
            return Err(rusqlite::Error::QueryReturnedNoRows.into());
        }
        let mgen = self.net.membership_gen();
        if !peers.is_empty() {
            let ((_, _, catalog_err, _), (_, _, session_err)) = tokio::join!(
                self.pull_catalog_peers(peers, mgen, true),
                self.pull_session_peers(sid, peers, mgen),
            );
            if strict {
                if let Some(err) = catalog_err {
                    return Err(err);
                }
                if let Some(err) = session_err {
                    return Err(err);
                }
            }
            if self.net.membership_gen() != mgen {
                return Err(Error::conflict("membership generation changed"));
            }
        }
        self.db
            .call(move |s| {
                if session_deleted(&s.conn, sid)? != Some(false) {
                    return Err(rusqlite::Error::QueryReturnedNoRows.into());
                }
                Ok(())
            })
            .await
    }

    pub async fn sync_now(&self, session_id: Option<SessionId>) -> Result<SyncSummary> {
        let Some(sid) = session_id else {
            let _exclusive = self.sync_now_gate.write().await;
            return self.sync_selected_peers(None, None, true).await;
        };
        let lock = self
            .manual_session_locks
            .get_or_insert_with(&sid, || AsyncMutex::new(()));
        let _session = lock.lock().await;
        let _gate = self.sync_now_gate.read().await;
        if self.is_session_deleted_local(sid).await? {
            return Err(rusqlite::Error::QueryReturnedNoRows.into());
        }

        let mgen = self.net.membership_gen();
        let peers = self.net.online_peer_ids();
        let (catalog_ok, catalog_rows_updated, first_cat_err, _) =
            self.pull_catalog_peers(&peers, mgen, true).await;
        let online = !peers.is_empty();
        let state_after_cat = self
            .db
            .call(move |s| {
                let row = session_deleted(&s.conn, sid)?;
                if row == Some(false) {
                    s.transaction(|tx| {
                        touch_hot_session(tx, sid, chrono::Utc::now().timestamp_millis())?;
                        if online {
                            mark_hot_session_dirty(tx, sid)?;
                        }
                        Ok(())
                    })?;
                    s.hot_sync_pulls.remove(&sid);
                }
                Ok(row)
            })
            .await?;
        match state_after_cat {
            Some(true) => return Err(rusqlite::Error::QueryReturnedNoRows.into()),
            None => {
                if let Some(err) = first_cat_err {
                    return Err(err);
                }
                if !peers.is_empty() && catalog_ok < peers.len() {
                    return Err(Error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "unable to reach all cluster peers to verify session".into(),
                    ));
                }
                return Err(rusqlite::Error::QueryReturnedNoRows.into());
            }
            Some(false) => {}
        }

        let mut session_updated = false;
        if !peers.is_empty() {
            let (session_ok, changed, first_sess_err) =
                self.pull_session_peers(sid, &peers, mgen).await;
            session_updated = changed;
            if session_ok == 0 {
                return Err(first_sess_err.unwrap_or_else(|| {
                    Error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "failed to sync session from peers".into(),
                    )
                }));
            }
            if self.is_session_deleted_local(sid).await? {
                return Err(rusqlite::Error::QueryReturnedNoRows.into());
            }
        }

        let _ = self.ensure_session_attachments(sid).await;
        Ok(SyncSummary {
            peers_queried: peers.len(),
            catalog_rows_updated,
            sessions_updated: usize::from(session_updated),
        })
    }

    pub async fn sync_session_on_demand(&self, sid: SessionId) -> Result<()> {
        let mgen = self.net.membership_gen();
        let peers = self.net.online_peer_ids();
        let offline = peers.is_empty();
        let (known, ready) = self
            .db
            .call(move |s| {
                let state = session_deleted(&s.conn, sid)?;
                if state == Some(true) {
                    return Err(rusqlite::Error::QueryReturnedNoRows.into());
                }
                let known = state.is_some();
                let ready = offline
                    || (known
                        && is_hot_session_clean(&s.conn, sid)?
                        && session_branch_complete(&s.conn, sid)?);
                Ok((known, ready))
            })
            .await?;
        if ready {
            return Ok(());
        }
        if !known {
            tokio::join!(
                self.pull_catalog_peers(&peers, mgen, true),
                self.pull_session_peers(sid, &peers, mgen),
            );
        } else {
            self.pull_session_peers(sid, &peers, mgen).await;
        }
        if self.is_session_deleted_local(sid).await? {
            return Err(rusqlite::Error::QueryReturnedNoRows.into());
        }
        Ok(())
    }

    pub async fn ensure_attachment_data(&self, id: AttachmentId) -> Result<()> {
        self.ensure_attachment_batch(&[id]).await
    }

    async fn ensure_attachment_batch(&self, ids: &[AttachmentId]) -> Result<()> {
        let ids = ids.to_vec();
        let missing = self
            .db
            .call(move |s| {
                let mut missing = Vec::new();
                for id in ids {
                    if let Some(att) = missing_attachment(&s.conn, id)? {
                        missing.push(att);
                    }
                }
                if missing.is_empty() && s.presence.has_null_attachments() {
                    s.presence
                        .set_has_null_attachments(crate::media::has_missing_attachments(&s.conn)?);
                }
                Ok(missing)
            })
            .await?;
        if missing.is_empty() {
            return Ok(());
        }
        let mut hashes: Vec<_> = missing.iter().map(|att| att.hash).collect();
        hashes.sort_unstable();
        hashes.dedup();
        let req = encode_rpc(&RpcReq::HasAttachments {
            hashes: hashes.clone(),
        })?;
        let req = Bytes::from(req);
        let mgen = self.net.membership_gen();
        let sources: HashMap<_, _> = hashes
            .into_iter()
            .map(|h| (h, watch::channel(Vec::<String>::new()).0))
            .collect();
        let jobs = missing
            .into_iter()
            .map(|att| (att, sources[&att.hash].subscribe()))
            .collect::<Vec<_>>();
        let discover = async move {
            let mut probes = stream::iter(self.net.online_peer_ids())
                .map(|peer| {
                    let req = req.clone();
                    async move {
                        let _slot = self.attachment_probes.acquire().await.ok()?;
                        if self.net.membership_gen() != mgen {
                            return None;
                        }
                        match self.rpc_encoded(&peer, mgen, req, RPC_TIMEOUT_SHORT).await {
                            Ok((RpcResp::AttachmentsAvailable { hashes }, _)) => {
                                Some((peer, hashes))
                            }
                            _ => None,
                        }
                    }
                })
                .buffer_unordered(MAX_ATTACHMENT_PROBES);
            while let Some(reply) = probes.next().await {
                if let Some((peer, available)) = reply {
                    for hash in available.into_iter().take(ATTACHMENT_HASH_BATCH) {
                        if let Some(tx) = sources.get(&hash) {
                            tx.send_if_modified(|peers| {
                                if peers.contains(&peer) {
                                    return false;
                                }
                                peers.push(peer.clone());
                                true
                            });
                        }
                    }
                }
            }
            // Closing the senders tells a range that all alternative holders have replied.
        };
        let download_slots = Semaphore::new(2);
        let download_slots = &download_slots;
        let downloads = stream::iter(jobs)
            .map(|(att, mut holders)| async move {
                let lock = self
                    .att_locks
                    .get_or_insert_with(&att.hash, || AsyncMutex::new(()));
                let _guard = lock.lock().await;
                let Some(current) = self
                    .db
                    .call(move |s| missing_attachment(&s.conn, att.id))
                    .await?
                else {
                    return Ok(());
                };
                if current != att {
                    return Err(Error::conflict(
                        "attachment metadata changed during download",
                    ));
                }
                holders
                    .wait_for(|peers| !peers.is_empty())
                    .await
                    .map_err(|_| {
                        Error::conflict(format!(
                            "attachment {} bytes are unavailable on online peers",
                            att.id
                        ))
                    })?;
                let _slot = download_slots
                    .acquire()
                    .await
                    .map_err(|_| Error::internal("attachment scheduler closed"))?;
                self.download_attachment(att, holders, mgen).await
            })
            .buffer_unordered(ATTACHMENT_HASH_BATCH)
            .try_collect::<Vec<()>>();
        tokio::pin!(downloads);
        tokio::select! {
            res = &mut downloads => res?,
            () = discover => downloads.await?,
        };
        Ok(())
    }

    async fn download_attachment(
        &self,
        att: MissingAttachment,
        holders: watch::Receiver<Vec<String>>,
        mgen: i64,
    ) -> Result<()> {
        let total_len = att.len as usize;
        let buffered = total_len.min(RPC_BODY_MAX * MAX_CHUNK_CONCURRENCY);
        let units = (total_len + buffered).div_ceil(RPC_BYTE_UNIT);
        let budget = tokio::time::timeout(
            RPC_TIMEOUT_DATA,
            self.att_byte_budget
                .clone()
                .acquire_many_owned(units as u32),
        )
        .await
        .map_err(|_| Error::conflict("attachment staging budget saturated"))?
        .map_err(|_| Error::internal("attachment budget closed"))?;
        let chunks = ordered_chunks(total_len, |offset, len| {
            let mut sources = holders.clone();
            async move {
                let mut tried = 0;
                loop {
                    let peer = sources.borrow_and_update().get(tried).cloned();
                    if let Some(peer) = peer {
                        if self.net.membership_gen() != mgen {
                            return Err(Error::conflict(
                                "cluster membership changed during attachment fetch",
                            ));
                        }
                        let req = RpcReq::GetAttachmentChunk {
                            content_hash: att.hash,
                            offset: offset as u64,
                            len: len as u32,
                        };
                        if let Ok((RpcResp::AttachmentChunk, bytes)) =
                            self.rpc(&peer, mgen, &req, RPC_TIMEOUT_DATA).await
                            && bytes.len() == len
                        {
                            return Ok(bytes);
                        }
                        tried += 1;
                    } else if sources.changed().await.is_err() {
                        return Err(Error::conflict(format!(
                            "failed to download attachment {} at offset {offset}",
                            att.id
                        )));
                    }
                }
            }
        });
        tokio::pin!(chunks);
        let mut staged = (
            self.run_blocking(tempfile::tempfile).await??,
            blake3::Hasher::new(),
            budget,
        );
        while let Some(chunk) = chunks.try_next().await? {
            staged = self
                .run_blocking(move || -> Result<_> {
                    staged.0.write_all(&chunk)?;
                    staged.1.update(&chunk);
                    Ok(staged)
                })
                .await??;
        }
        let (mut file, hash, budget) = staged;
        if hash.count() != total_len as u64 || hash.finalize().as_bytes() != &att.hash {
            return Err(Error::bad(format!(
                "attachment {} failed BLAKE3 integrity verification",
                att.id
            )));
        }

        let cancelled = CancellationToken::new();
        let _guard = cancelled.clone().drop_guard();
        self.db
            .call(move |s| {
                let _budget = budget;
                assert_membership_gen(&s.conn, mgen)?;
                file.rewind()?;
                let tx = s.conn.transaction()?;
                if cancelled.is_cancelled() {
                    return Err(Error::conflict("attachment download cancelled"));
                }
                if !tx
                    .prepare_cached(
                        "SELECT 1 FROM attachments WHERE id=?1 AND content_hash=?2 AND byte_len=?3",
                    )?
                    .exists(params![att.id, att.hash, att.len])?
                {
                    return Err(Error::conflict(
                        "attachment metadata changed during download",
                    ));
                }
                crate::media::store_attachment_blob(&tx, &att.hash, att.len, |blob| {
                    if std::io::copy(&mut file, blob)? != att.len as u64 {
                        return Err(Error::internal("attachment staging file length changed"));
                    }
                    Ok(())
                })?;
                if cancelled.is_cancelled() {
                    return Err(Error::conflict("attachment download cancelled"));
                }
                tx.commit()?;
                s.presence
                    .set_has_null_attachments(crate::media::has_missing_attachments(&s.conn)?);
                Ok(())
            })
            .await
    }

    pub async fn ensure_session_attachments(&self, sid: SessionId) -> Result<()> {
        let missing = self
            .db
            .call(move |s| crate::media::missing_session_context_attachments(&s.conn, sid))
            .await?;
        for ids in missing.chunks(ATTACHMENT_HASH_BATCH) {
            self.ensure_attachment_batch(ids).await?;
        }
        Ok(())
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
                    caller_server,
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
                server,
                error,
            }),
            _ => Err(Error::internal("unexpected OAuthRefresh RPC response")),
        }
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
            self.signal.notify_changes(true, Vec::new());
        }
        Ok(changed)
    }

    pub(crate) async fn sync_catalog_for_oauth(&self, mgen: i64, priority_peer: Option<&str>) {
        if let Some(peer) = priority_peer
            && self.net.is_peer_online(peer)
        {
            let _ = self.pull_catalog_from_peer(peer, mgen, true).await;
        }
        let peers = self.net.online_peer_ids();
        let _ = self.pull_catalog_peers(&peers, mgen, true).await;
    }
}

fn catalog_cursor(
    conn: &rusqlite::Connection,
    peer: &str,
) -> Result<(String, i64, BTreeMap<String, i64>)> {
    let (epoch, rev) = conn.prepare_cached("SELECT remote_db_epoch, last_remote_rev FROM peer_catalog_cursors WHERE peer_node_id=?")?
        .query_row([peer], |r| Ok((r.get(0)?, r.get(1)?))).optional()?.unwrap_or_default();
    Ok((epoch, rev, read_vector(conn, CALLS_SCOPE)?))
}

fn session_deleted(conn: &rusqlite::Connection, sid: SessionId) -> Result<Option<bool>> {
    Ok(conn
        .prepare_cached("SELECT deleted FROM sessions WHERE id=?1")?
        .query_row([sid], |r| r.get(0))
        .optional()?)
}

fn session_cursor(
    conn: &rusqlite::Connection,
    sid: SessionId,
) -> Result<Option<(BTreeMap<String, i64>, BTreeMap<String, i64>)>> {
    if session_deleted(conn, sid)? == Some(true) {
        return Ok(None);
    }
    let v = read_vector(conn, &session_scope(sid))?;
    let mv = read_vector(conn, &session_mut_scope(sid))?;
    Ok(Some((v, mv)))
}

fn abort_active_session_worker(s: &mut Store, sid: SessionId) {
    if let Some(ctrl) = s.active.remove(&sid) {
        ctrl.soft.cancel();
        ctrl.hard.cancel();
    }
    s.pending_wakes.remove(&sid);
    crate::codemode::stop_session(s, sid);
    let _ = s.tx().clear_session_local_status(sid);
    s.refresh_local_presence(sid);
    s.bump_run_gen(sid);
    s.bump_reset_gen(sid);
}

fn publish_catalog_merge(
    s: &mut Store,
    _streams: &Hub,
    outcome: &ledger::CatalogMergeOutcome,
) -> Result<()> {
    // Every catalog touch invalidates older in-flight proofs, even for identical cover fields.
    for sid in &outcome.touched_sessions {
        s.note_session_sync_hint(*sid);
    }
    if !outcome.revoked_peers.is_empty()
        && let Ok(count) = crate::cluster::identity::count_peers(&s.conn)
    {
        s.presence.set_known_peer_count(count);
    }
    for &ch in &outcome.mcp_changes {
        s.mcp.apply_sync_change(ch);
        s.publish_global("mcp.updated", json!({ "id": ch.id }));
    }
    if outcome.catalog_changed {
        s.publish_global("catalog.updated", json!({}));
    }
    for &sid in &outcome.deleted_sessions {
        s.pending_stream_sync.remove(&sid);
        abort_active_session_worker(s, sid);
        s.mcp.forget_session(sid);
        s.streams.remove_session(sid);
        s.wake_sequences.remove(&sid);
        s.publish_global("session.deleted", json!({ "id": sid }));
    }
    for &sid in &outcome.changed_sessions {
        s.wake_waiters(sid);
        if outcome.switched_sessions.contains(&sid) {
            abort_active_session_worker(s, sid);
            let view = s.bump_view_rev(sid);
            s.streams
                .publish_session(sid, "session.reset", json!({ "view": view }));
        } else if outcome.resync_sessions.contains(&sid) {
            let view = s.bump_view_rev(sid);
            s.streams
                .publish_session(sid, "resync", json!({ "view": view }));
        }
        if let Ok(info) = session(&s.conn, sid) {
            let view = s.session_view(info);
            let data = json!(view);
            s.streams.publish_session(sid, "session.updated", data.clone());
            s.publish_global("session.created", data.clone());
            s.publish_global("session.updated", data);
        }
    }
    Ok(())
}

fn publish_session_merge(
    s: &mut Store,
    _streams: &Hub,
    sid: SessionId,
    outcome: &ledger::SessionMergeOutcome,
) -> Result<()> {
    if !outcome.changed {
        return Ok(());
    }
    if outcome.deleted {
        abort_active_session_worker(s, sid);
        s.mcp.forget_session(sid);
        s.streams.remove_session(sid);
        s.wake_sequences.remove(&sid);
        s.publish_global("session.deleted", json!({ "id": sid }));
        return Ok(());
    }
    s.wake_waiters(sid);
    if outcome.reset_view {
        let view = s.bump_view_rev(sid);
        s.streams
            .publish_session(sid, "session.reset", json!({ "view": view }));
    } else {
        if outcome.out_of_order_view {
            let _ = s.bump_view_rev(sid);
        }
        for &id in &outcome.new_items {
            let _ = s.item_saved(sid, id);
        }
    }
    if let Ok(info) = session(&s.conn, sid) {
        let view = s.session_view(info);
        let data = json!(view);
        s.streams.publish_session(sid, "session.updated", data.clone());
        s.publish_global("session.updated", data);
    }
    Ok(())
}
