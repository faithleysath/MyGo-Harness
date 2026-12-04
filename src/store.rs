use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
    fs::OpenOptions,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::Instant,
};

use axum::body::{Body, Bytes};
use rusqlite::{Connection, OptionalExtension, params, types::ValueRef};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};

use crate::{
    Error, Result,
    agent::Control,
    cluster::{
        ClusterSignal,
        exec::{PresenceState, SessionOccupancy},
        ledger::{
            AttachmentRef, CALLS_SCOPE, HlcClock, StagedSignals, append_context_items,
            append_context_items_at, list_session_leaves, mark_session_watched,
            mark_turn_settled_node, merge_attachment_refs, next_catalog_rev, next_origin_seq,
            node_branch_complete, on_item_inserted, session_scope,
        },
    },
    events::Hub,
    id::{CallId, ContextNodeId, ItemId, ModelId, SessionId},
    media::ValidationCache,
};
pub use crate::cluster::ledger::BranchHead;

// Explicit write context passed to every mutation on the dedicated SQLite thread.
// Replaces ambient thread-locals so savepoint rollbacks never leak sync signals or cache proofs.
pub struct DbTx<'a> {
    pub conn: &'a Connection,
    pub node_id: &'a str,
    pub hlc: &'a mut HlcClock,
    pub staged: &'a mut StagedSignals,
    pub validation_cache: &'a mut ValidationCache,
}

impl Deref for DbTx<'_> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn
    }
}

impl DbTx<'_> {
    pub fn tick_hlc(&mut self) -> Result<String> {
        self.hlc.tick(self.node_id)
    }

    pub fn observe_hlc(&mut self, ts: &str) {
        self.hlc.observe(ts);
    }

    pub fn stage_catalog(&mut self) {
        self.staged.stage_catalog();
    }

    pub fn stage_session(&mut self, sid: SessionId) {
        self.staged.stage_session(sid);
    }

    pub fn stage_peers_changed(&mut self) {
        self.staged.stage_peers_changed();
    }

    pub fn invalidate_validation(&mut self, sid: SessionId) {
        self.validation_cache.invalidate(sid);
    }

    pub fn clear_validation_cache(&mut self) {
        self.validation_cache.clear();
    }

    pub fn savepoint<T>(
        &mut self,
        name: &str,
        f: impl FnOnce(&mut DbTx<'_>) -> Result<T>,
    ) -> Result<T> {
        self.conn.execute_batch(&format!("SAVEPOINT {name}"))?;
        let mut child_staged = StagedSignals::default();
        let res = {
            let mut child = DbTx {
                conn: self.conn,
                node_id: self.node_id,
                hlc: self.hlc,
                staged: &mut child_staged,
                validation_cache: self.validation_cache,
            };
            f(&mut child)
        }
        .and_then(|val| {
            self.conn.execute_batch(&format!("RELEASE {name}"))?;
            Ok(val)
        });
        match res {
            Ok(val) => {
                self.staged.merge(child_staged);
                Ok(val)
            }
            Err(err) => {
                let _ = self
                    .conn
                    .execute_batch(&format!("ROLLBACK TO {name}; RELEASE {name}"));
                self.validation_cache.clear();
                Err(err)
            }
        }
    }

    pub fn set_session_durable_status(
        &mut self,
        sid: SessionId,
        state: &str,
        reason: &str,
        now: i64,
    ) -> Result<usize> {
        let status_ts = self.tick_hlc()?;
        let rev = next_catalog_rev(self.conn)?;
        let changed = self.conn.prepare_cached(
            "UPDATE sessions
             SET status=?2, last_error=?3, local_status=NULL, local_error='',
                 updated_at=max(updated_at,?4), status_ts=?5, sync_rev=?6
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![sid, state, reason, now, status_ts, rev])?;
        if changed > 0 {
            self.stage_catalog();
        }
        Ok(changed)
    }

    pub fn set_session_local_status(
        &self,
        sid: SessionId,
        state: &str,
        reason: &str,
        now: i64,
    ) -> Result<usize> {
        Ok(self
            .conn
            .prepare_cached(
                "UPDATE sessions SET local_status=?2, local_error=?3, updated_at=max(updated_at,?4)
                 WHERE id=?1 AND deleted=0",
            )?
            .execute(params![sid, state, reason, now])?)
    }

    pub fn clear_session_local_status(&self, sid: SessionId) -> Result<usize> {
        Ok(self
            .conn
            .prepare_cached(
                "UPDATE sessions SET local_status=NULL, local_error=''
                 WHERE id=?1 AND local_status IS NOT NULL",
            )?
            .execute([sid])?)
    }
}

// One owner serializes transactions and the matching in-memory worker transitions.
// A slow disk never blocks the HTTP executor. No job holds SQLite across network I/O.
type Acknowledge = Box<dyn FnOnce(&mut Store, &Result<()>)>;
type ApplyWrite = Box<dyn FnOnce(Result<&mut DbTx<'_>>, bool) -> (bool, Acknowledge) + Send>;

struct Write {
    start_session: Option<(SessionId, Option<ItemId>)>,
    expected_run_gen: Option<(SessionId, u64)>,
    apply: ApplyWrite,
}

impl Write {
    fn can_join(&self, batch: &[Write]) -> bool {
        let starts = batch[0].start_session.is_some();
        match self.start_session {
            None => !starts,
            // A repeated start must observe the worker published by the previous commit.
            Some((sid, _)) => {
                starts
                    && !batch
                        .iter()
                        .any(|write| write.start_session.is_some_and(|(id, _)| id == sid))
            }
        }
    }
}

enum Command {
    Call(Box<dyn FnOnce(&mut Store) -> bool + Send>),
    Write(Write),
}

struct Enqueue {
    sid: SessionId,
    content: Value,
    key: Option<String>,
}

pub enum Enqueued {
    Created(ItemId),
    Existing(ItemId),
}

#[derive(Default)]
struct WriterStats {
    batches_total: AtomicU64,
    ops_total: AtomicU64,
    last_commit_ms: AtomicU64,
    max_commit_ms: AtomicU64,
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct WriterStatsSnapshot {
    pub write_batches_total: u64,
    pub write_ops_total: u64,
    pub avg_batch_size: f64,
    pub last_commit_ms: u64,
    pub max_commit_ms: u64,
    pub queue_depth: usize,
}

impl WriterStats {
    fn record(&self, ops: usize, ms: u64) {
        self.batches_total.fetch_add(1, Ordering::Relaxed);
        self.ops_total.fetch_add(ops as u64, Ordering::Relaxed);
        self.last_commit_ms.store(ms, Ordering::Relaxed);
        let mut cur = self.max_commit_ms.load(Ordering::Relaxed);
        while ms > cur {
            match self.max_commit_ms.compare_exchange_weak(
                cur,
                ms,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
    }
}

#[derive(Clone)]
pub struct Db {
    tx: mpsc::Sender<Command>,
    db_path: Arc<PathBuf>,
    writer: Arc<WriterStats>,
}

impl Db {
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub fn writer_stats(&self) -> WriterStatsSnapshot {
        let batches = self.writer.batches_total.load(Ordering::Relaxed);
        let ops = self.writer.ops_total.load(Ordering::Relaxed);
        let avg = if batches > 0 {
            ((ops as f64 / batches as f64) * 100.0).round() / 100.0
        } else {
            0.0
        };
        WriterStatsSnapshot {
            write_batches_total: batches,
            write_ops_total: ops,
            avg_batch_size: avg,
            last_commit_ms: self.writer.last_commit_ms.load(Ordering::Relaxed),
            max_commit_ms: self.writer.max_commit_ms.load(Ordering::Relaxed),
            queue_depth: self.tx.max_capacity().saturating_sub(self.tx.capacity()),
        }
    }
}

pub struct PendingWake {
    pub ticket: ItemId,
    pub again: bool,
}

pub struct Store {
    pub conn: Connection,
    pub local_node_id: String,
    pub hlc: HlcClock,
    pub staged: StagedSignals,
    pub validation_cache: ValidationCache,
    pub presence: Arc<PresenceState>,
    pub pending_wakes: HashMap<SessionId, PendingWake>,
    pub active: HashMap<SessionId, Control>,
    pub tasks: HashMap<ItemId, crate::codemode::Task>,
    pub task_counts: HashMap<SessionId, usize>,
    pub mcp: crate::mcp::Connections,
    pub wake_sequences: BTreeMap<SessionId, watch::Sender<u64>>,
    wake_cleanup_after: Option<SessionId>,
    pub has_octet_length: bool,
    pub diagnostic_json_proof: Option<(SessionId, u64)>,
    pub runtime_counts: Option<(u64, i64, crate::observability::LogicalCounts)>,
    pub session_run_gen: HashMap<SessionId, u64>,
    pub session_reset_gen: HashMap<SessionId, u64>,
    pub streams: Hub,
    pub sync_tx: Arc<ClusterSignal>,
    pub closing: bool,
}

impl Db {
    pub fn open(
        path: &Path,
        streams: Hub,
        sync_tx: Arc<ClusterSignal>,
        presence: Arc<PresenceState>,
    ) -> Result<Self> {
        let mut options = OpenOptions::new();
        options.create(true).write(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(path)?;
        let mut conn = Connection::open(path)?;
        conn.set_prepared_statement_cache_capacity(64);
        let has_octet_length = conn
            .query_row("SELECT octet_length('')", [], |r| r.get::<_, i64>(0))
            .is_ok();
        conn.execute_batch("PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;")?;
        let tx = conn.transaction()?;
        let initialized: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*')",
            [],
            |r| r.get(0),
        )?;
        if !initialized {
            tx.execute_batch(include_str!("../schema.sql"))?;
            crate::cluster::identity::ensure_local_node(&tx)?;
        } else {
            let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            migrate_schema(&tx, version)?;
            crate::id::seed_from_db(&tx)?;
            crate::cluster::identity::ensure_local_node(&tx)?;
        }
        let mut hlc = HlcClock::default();
        hlc.seed_from_db(&tx)?;
        let local = crate::cluster::identity::load_local_node(&tx)?;
        let local_node_id = local.node_id.clone();
        presence.set_local_node_id(local_node_id.clone());
        let peer_count = crate::cluster::identity::count_peers(&tx)?;
        presence.set_known_peer_count(peer_count);
        let has_null_att: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM attachments WHERE data IS NULL)",
            [],
            |r| r.get(0),
        )?;
        presence.set_has_null_attachments(has_null_att);
        let mut startup_staged = StagedSignals::default();
        let mut validation_cache = ValidationCache::default();
        {
            let mut db_tx = DbTx {
                conn: &tx,
                node_id: &local_node_id,
                hlc: &mut hlc,
                staged: &mut startup_staged,
                validation_cache: &mut validation_cache,
            };
            let probe = "SELECT id FROM llm_calls INDEXED BY calls_in_flight
                         WHERE status='in_flight' AND origin_node_id=?1 LIMIT 2";
            let call_ids = {
                let mut stmt = db_tx.prepare(probe)?;
                let mut rows = stmt.query([&local_node_id])?;
                let first = rows.next()?.map(|r| r.get::<_, CallId>(0));
                // Defer conversion errors until the probe has established the scan order.
                if rows.next()?.is_some() {
                    db_tx.prepare("SELECT id FROM llm_calls WHERE status='in_flight' AND origin_node_id=?1")?
                        .query_map([&local_node_id], |r| r.get(0))?.collect::<rusqlite::Result<Vec<_>>>()?
                } else {
                    first.transpose()?.into_iter().collect()
                }
            };
            for cid in call_ids {
                let seq = next_origin_seq(&db_tx, CALLS_SCOPE, &local_node_id)?;
                db_tx.execute(
                    "UPDATE llm_calls SET status='interrupted',error_summary='daemon restarted',origin_seq=?2 WHERE id=?1",
                    params![cid, seq],
                )?;
                db_tx.stage_catalog();
            }
            let running_sids = {
                let mut stmt = db_tx.prepare(
                    "SELECT id FROM sessions INDEXED BY sessions_local_active
                     WHERE deleted=0 AND local_status IN ('running','pausing') LIMIT 2",
                )?;
                let mut rows = stmt.query([])?;
                let first = rows.next()?.map(|r| r.get::<_, SessionId>(0));
                if rows.next()?.is_some() {
                    // Multiple recoveries allocate sync_rev in scan order. Keep the v4 scan
                    // by hiding the partial-index predicate from the planner on this path.
                    db_tx.prepare("SELECT id FROM sessions WHERE deleted=0 AND coalesce(local_status,'') IN ('running','pausing')")?
                        .query_map([], |r| r.get(0))?.collect::<rusqlite::Result<Vec<_>>>()?
                } else {
                    first.transpose()?.into_iter().collect()
                }
            };
            let now = chrono::Utc::now().timestamp_millis();
            for sid in running_sids {
                db_tx.set_session_durable_status(sid, "paused", "daemon restarted", now)?;
            }
            db_tx.execute(
                "UPDATE sessions INDEXED BY sessions_local_active SET local_status=NULL, local_error=''
                 WHERE local_status='paused'",
                [],
            )?;
            crate::codemode::ledger::recover(&mut db_tx)?;
        }
        tx.commit()?;
        let db_path = Arc::new(path.to_path_buf());
        let writer = Arc::new(WriterStats::default());
        let writer_ref = writer.clone();
        let (sender, mut receiver) = mpsc::channel::<Command>(64);
        let runtime = tokio::runtime::Handle::current();
        thread::Builder::new()
            .name("sqlite".into())
            .spawn(move || {
                let _entered = runtime.enter();
                let mut store = Store {
                    conn,
                    local_node_id,
                    hlc,
                    staged: StagedSignals::default(),
                    validation_cache,
                    presence,
                    pending_wakes: HashMap::new(),
                    active: HashMap::new(),
                    tasks: HashMap::new(),
                    task_counts: HashMap::new(),
                    mcp: Default::default(),
                    wake_sequences: BTreeMap::new(),
                    wake_cleanup_after: None,
                    has_octet_length,
                    diagnostic_json_proof: None,
                    runtime_counts: None,
                    session_run_gen: HashMap::new(),
                    session_reset_gen: HashMap::new(),
                    streams,
                    sync_tx,
                    closing: false,
                };
                let mut next = None;
                let mut batch = Vec::new();
                while let Some(command) = next.take().or_else(|| receiver.blocking_recv()) {
                    match command {
                        Command::Call(call) => {
                            store.staged.clear();
                            if call(&mut store) {
                                let staged = store.staged.take();
                                store.notify_staged(staged);
                            } else {
                                store.staged.clear();
                            }
                        }
                        Command::Write(first) => {
                            batch.push(first);
                            // Drain only compatible writes already waiting at the head of the queue.
                            while batch.len() < 32 {
                                match receiver.try_recv() {
                                    Ok(Command::Write(write)) if write.can_join(&batch) => {
                                        batch.push(write)
                                    }
                                    other => {
                                        next = other.ok();
                                        break;
                                    }
                                }
                            }
                            let batch_ops = batch.len();
                            let t0 = Instant::now();
                            store.commit_batch(&mut batch);
                            writer_ref.record(batch_ops, t0.elapsed().as_millis() as u64);
                        }
                    }
                }
            })?;
        Ok(Self {
            tx: sender,
            db_path,
            writer,
        })
    }

    pub async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.submit(|reply| {
            Command::Call(Box::new(move |store| {
                let res = f(store);
                let ok = res.is_ok();
                let _ = reply.send(res);
                ok
            }))
        })
        .await
    }

    pub async fn enqueue(
        &self,
        sid: SessionId,
        content: Value,
        key: Option<String>,
    ) -> Result<Enqueued> {
        self.enqueue_with_attachments(sid, content, key, Vec::new())
            .await
    }

    pub async fn enqueue_with_attachments(
        &self,
        sid: SessionId,
        content: Value,
        key: Option<String>,
        attachments: Vec<AttachmentRef>,
    ) -> Result<Enqueued> {
        self.write(
            move |tx| {
                let has_null = if attachments.is_empty() {
                    false
                } else {
                    merge_attachment_refs(tx, &attachments)?
                };
                Ok((Enqueue { sid, content, key }.insert(tx)?, has_null))
            },
            move |store, (saved, has_null)| {
                if has_null {
                    store.presence.set_has_null_attachments(true);
                }
                if let Enqueued::Created(id) = saved {
                    store.wake_waiters(sid);
                    store.item_saved(sid, id)?;
                }
                Ok(saved)
            },
        )
        .await
    }

    // The database thread runs apply in FIFO order, then publish in that same order after COMMIT.
    pub async fn write<T: 'static, R: Send + 'static>(
        &self,
        apply: impl FnOnce(&mut DbTx<'_>) -> Result<T> + Send + 'static,
        publish: impl FnOnce(&mut Store, T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.grouped_write(None, None, move |tx, _| apply(tx), publish)
            .await
    }

    pub async fn write_for_run<T: 'static, R: Send + 'static>(
        &self,
        sid: SessionId,
        expected_run_gen: u64,
        apply: impl FnOnce(&mut DbTx<'_>) -> Result<T> + Send + 'static,
        publish: impl FnOnce(&mut Store, T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.grouped_write(
            None,
            Some((sid, expected_run_gen)),
            move |tx, _| apply(tx),
            publish,
        )
        .await
    }

    pub async fn start_write<T: 'static, R: Send + 'static>(
        &self,
        sid: SessionId,
        ticket: Option<ItemId>,
        apply: impl FnOnce(&mut DbTx<'_>, bool) -> Result<T> + Send + 'static,
        publish: impl FnOnce(&mut Store, T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.grouped_write(Some((sid, ticket)), None, apply, publish)
            .await
    }

    async fn grouped_write<T: 'static, R: Send + 'static>(
        &self,
        start_session: Option<(SessionId, Option<ItemId>)>,
        expected_run_gen: Option<(SessionId, u64)>,
        apply: impl FnOnce(&mut DbTx<'_>, bool) -> Result<T> + Send + 'static,
        publish: impl FnOnce(&mut Store, T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.submit(|reply| {
            Command::Write(Write {
                start_session,
                expected_run_gen,
                apply: Box::new(move |tx, active| {
                    let result = tx.and_then(|tx| apply(tx, active));
                    (
                        result.is_ok(),
                        Box::new(move |store, committed| {
                            let result = match committed {
                                Ok(()) => result.and_then(|value| publish(store, value)),
                                Err(error) => Err(error.clone()),
                            };
                            let _ = reply.send(result);
                        }),
                    )
                }),
            })
        })
        .await
    }

    async fn submit<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<Result<T>>) -> Command,
    ) -> Result<T> {
        let (send, recv) = oneshot::channel();
        self.tx
            .send(command(send))
            .await
            .map_err(|_| Error::internal("database worker stopped"))?;
        recv.await
            .map_err(|_| Error::internal("database worker stopped"))?
    }
}

impl Enqueue {
    fn insert(self, tx: &mut DbTx<'_>) -> Result<Enqueued> {
        if let Some(key) = &self.key {
            let mut lookup = tx.prepare_cached(
                "SELECT id,json_extract(payload,'$.content') FROM items
                 WHERE session_id=?1 AND idempotency_key=?2 ORDER BY id ASC LIMIT 1",
            )?;
            if let Some((id, content)) = lookup
                .query_row((self.sid, key), |row| {
                    Ok((row.get(0)?, row.get::<_, Value>(1)?))
                })
                .optional()?
            {
                if content != self.content {
                    return Err(Error::conflict(
                        "idempotency key reused with different content",
                    ));
                }
                return Ok(Enqueued::Existing(id));
            }
        }
        let model_id: ModelId = tx
            .prepare_cached("SELECT model_id FROM sessions WHERE id=? AND deleted=0")?
            .query_row([self.sid], |row| row.get(0))?;
        let (modalities, _, _, protocol) = crate::catalog::available_capabilities(tx, model_id)?;
        crate::media::validate_message(tx, &self.content, protocol, &modalities)?;
        let id = ItemId::new()?;
        let seq = next_origin_seq(tx, &session_scope(self.sid), tx.node_id)?;
        let mut payload = json!({"role": "user"});
        payload["content"] = self.content;
        tx.prepare_cached(
            "INSERT INTO items(id,session_id,kind,payload,idempotency_key,origin_node_id,origin_seq)
             VALUES(?1,?2,'user_message',?3,?4,?5,?6)",
        )?
        .execute(params![id, self.sid, payload, self.key, tx.node_id, seq])?;
        on_item_inserted(tx, self.sid, id, "user_message", &payload, None)?;
        let now = chrono::Utc::now().timestamp_millis();
        let rev = next_catalog_rev(tx)?;
        tx.prepare_cached(
            "UPDATE sessions SET updated_at=max(updated_at,?2), sync_rev=?3 WHERE id=?1",
        )?
        .execute(params![self.sid, now, rev])?;
        mark_session_watched(tx, self.sid)?;
        tx.stage_session(self.sid);
        tx.stage_catalog();
        Ok(Enqueued::Created(id))
    }
}

impl Store {
    pub fn tx(&mut self) -> DbTx<'_> {
        DbTx {
            conn: &self.conn,
            node_id: &self.local_node_id,
            hlc: &mut self.hlc,
            staged: &mut self.staged,
            validation_cache: &mut self.validation_cache,
        }
    }

    // Run an explicit SQLite transaction on the Store thread, merging staged sync signals only
    // after COMMIT and clearing validation cache on rollback.
    pub fn transaction<T>(&mut self, f: impl FnOnce(&mut DbTx<'_>) -> Result<T>) -> Result<T> {
        let tx = self.conn.transaction()?;
        let mut child_staged = StagedSignals::default();
        let res = {
            let mut db_tx = DbTx {
                conn: &tx,
                node_id: &self.local_node_id,
                hlc: &mut self.hlc,
                staged: &mut child_staged,
                validation_cache: &mut self.validation_cache,
            };
            f(&mut db_tx)
        };
        match res {
            Ok(val) => {
                tx.commit().inspect_err(|_| self.validation_cache.clear())?;
                self.staged.merge(child_staged);
                Ok(val)
            }
            Err(err) => {
                self.validation_cache.clear();
                Err(err)
            }
        }
    }

    // Run a write transaction whose staged sync signals are discarded (used by inbound peer sync
    // merges where the caller handles selective relay excluding the sender).
    pub fn tx_silent<T>(&mut self, f: impl FnOnce(&mut DbTx<'_>) -> Result<T>) -> Result<T> {
        let mut ignored = StagedSignals::default();
        let mut db_tx = DbTx {
            conn: &self.conn,
            node_id: &self.local_node_id,
            hlc: &mut self.hlc,
            staged: &mut ignored,
            validation_cache: &mut self.validation_cache,
        };
        f(&mut db_tx)
    }

    // Explicit SQLite transaction variant of `tx_silent` so multi-statement inbound sync commits
    // in a single fsync while keeping staged sync signals suppressed.
    pub fn transaction_silent<T>(
        &mut self,
        f: impl FnOnce(&mut DbTx<'_>) -> Result<T>,
    ) -> Result<T> {
        let tx = self.conn.transaction()?;
        let mut ignored = StagedSignals::default();
        let res = {
            let mut db_tx = DbTx {
                conn: &tx,
                node_id: &self.local_node_id,
                hlc: &mut self.hlc,
                staged: &mut ignored,
                validation_cache: &mut self.validation_cache,
            };
            f(&mut db_tx)
        };
        match res {
            Ok(val) => {
                tx.commit().inspect_err(|_| self.validation_cache.clear())?;
                Ok(val)
            }
            Err(err) => {
                self.validation_cache.clear();
                Err(err)
            }
        }
    }

    pub fn is_local_busy(&self, sid: SessionId) -> bool {
        self.active.contains_key(&sid)
            || self.pending_wakes.contains_key(&sid)
            || crate::codemode::has_session_tasks(self, sid)
    }

    pub fn notify_staged(&self, staged: StagedSignals) {
        if staged.peers_changed
            && let Ok(count) = crate::cluster::identity::count_peers(&self.conn)
        {
            self.presence.set_known_peer_count(count);
        }
        if self.presence.known_peer_count() > 0
            && (staged.catalog || !staged.sessions.is_empty())
        {
            self.sync_tx.notify_changes(staged.catalog, staged.sessions);
        }
    }

    pub fn bump_run_gen(&mut self, sid: SessionId) -> u64 {
        let next = self.session_run_gen.get(&sid).copied().unwrap_or(0) + 1;
        self.session_run_gen.insert(sid, next);
        next
    }

    pub fn bump_reset_gen(&mut self, sid: SessionId) -> u64 {
        let next = self.session_reset_gen.get(&sid).copied().unwrap_or(0) + 1;
        self.session_reset_gen.insert(sid, next);
        next
    }

    pub fn reset_gen(&self, sid: SessionId) -> u64 {
        self.session_reset_gen.get(&sid).copied().unwrap_or(0)
    }

    pub fn view_token(&self, sid: SessionId) -> String {
        self.streams.view_token(sid)
    }

    pub fn bump_view_rev(&mut self, sid: SessionId) -> String {
        self.streams.bump_view_rev(sid)
    }

    fn commit_batch(&mut self, batch: &mut Vec<Write>) {
        let singleton = batch.len() == 1;
        let starting = batch[0].start_session.is_some();
        let mut replies = Vec::with_capacity(batch.len());
        let mut pending = batch.drain(..);
        let mut batch_staged = StagedSignals::default();
        let committed = (|| -> Result<()> {
            if starting && self.closing {
                return Err(Error(
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "shutting down".into(),
                ));
            }
            let active_map = &self.active;
            let local_node_id = self.local_node_id.as_str();
            let hlc = &mut self.hlc;
            let validation_cache = &mut self.validation_cache;
            let mut tx = self.conn.transaction()?;
            for write in pending.by_ref() {
                if let Some((sid, expected_gen)) = write.expected_run_gen {
                    let valid = active_map
                        .get(&sid)
                        .is_some_and(|run| run.run_gen == expected_gen);
                    if !valid {
                        let (_, reply) = (write.apply)(
                            Err(Error::conflict("session superseded by cluster update")),
                            false,
                        );
                        replies.push(reply);
                        continue;
                    }
                }
                let active = write.start_session.is_some_and(|(id, ticket)| {
                    active_map.contains_key(&id)
                        || ticket.is_some_and(|t| {
                            self.pending_wakes
                                .get(&id)
                                .is_none_or(|wake| wake.ticket != t)
                        })
                });
                // With one job the outer transaction is already its rollback boundary.
                if singleton {
                    let (ok, reply) = (write.apply)(
                        Ok(&mut DbTx {
                            conn: &tx,
                            node_id: local_node_id,
                            hlc,
                            staged: &mut batch_staged,
                            validation_cache,
                        }),
                        active,
                    );
                    replies.push(reply);
                    if !ok {
                        batch_staged.clear();
                        validation_cache.clear();
                        return Ok(tx.rollback()?);
                    }
                    break;
                }
                // A failed multi-statement operation must not leave part of its reply in the DB.
                let mut write_staged = StagedSignals::default();
                let savepoint = tx.savepoint();
                let (ok, reply) = match &savepoint {
                    Ok(sp) => {
                        let mut db_tx = DbTx {
                            conn: sp,
                            node_id: local_node_id,
                            hlc,
                            staged: &mut write_staged,
                            validation_cache,
                        };
                        (write.apply)(Ok(&mut db_tx), active)
                    }
                    Err(e) => (write.apply)(Err(Error::internal(e.to_string())), active),
                };
                replies.push(reply);
                let savepoint = savepoint?;
                if ok {
                    savepoint.commit()?;
                    batch_staged.merge(write_staged);
                } else {
                    validation_cache.clear();
                    savepoint.finish()?;
                }
            }
            tx.commit()?;
            Ok(())
        })();
        if let Err(error) = &committed {
            self.validation_cache.clear();
            replies.extend(pending.map(|write| (write.apply)(Err(error.clone()), false).1));
        } else {
            let staged = batch_staged.take();
            self.notify_staged(staged);
        }
        for reply in replies {
            reply(self, &committed);
        }
    }

    pub fn wake_waiters(&mut self, sid: SessionId) {
        if let std::collections::btree_map::Entry::Occupied(entry) = self.wake_sequences.entry(sid)
        {
            if entry.get().receiver_count() > 0 {
                entry.get().send_modify(|sequence| *sequence += 1);
            } else {
                entry.remove();
            }
        }
    }

    pub fn subscribe_wait(&mut self, sid: SessionId) -> watch::Receiver<u64> {
        if let Some(sender) = self.wake_sequences.get(&sid) {
            let mut rx = sender.subscribe();
            rx.borrow_and_update();
            return rx;
        }
        // Advance a bounded sweep even when many unrelated sessions have live waiters.
        use std::ops::Bound::{Excluded, Unbounded};
        for _ in 0..4 {
            let from = self.wake_cleanup_after.map_or(Unbounded, Excluded);
            let Some((&id, sender)) = self.wake_sequences.range((from, Unbounded)).next() else {
                self.wake_cleanup_after = None;
                break;
            };
            self.wake_cleanup_after = Some(id);
            if sender.receiver_count() == 0 {
                self.wake_sequences.remove(&id);
            }
        }
        let (tx, mut rx) = watch::channel(0);
        rx.borrow_and_update();
        self.wake_sequences.insert(sid, tx);
        rx
    }

    pub fn item_saved(&self, sid: SessionId, id: ItemId) -> Result<()> {
        if self.streams.has_session_subscribers(sid) {
            let mut stmt = self.conn.prepare_cached(
                "SELECT id,kind,payload,target_id,llm_call_id,origin_node_id FROM items WHERE id=?",
            )?;
            self.streams.publish_session_serializable(
                sid,
                "item.saved",
                Some(id),
                &stmt.query_row([id], history_row)?,
            );
        }
        Ok(())
    }

    pub fn publish_global(&self, name: &'static str, data: Value) {
        self.streams.publish_global(name, data);
    }

    pub fn hlc_drift_ms(&self) -> i64 {
        self.hlc.drift_ms()
    }

    pub fn status(&mut self, sid: SessionId, state: &str, reason: &str) -> Result<()> {
        let reason_bounded =
            crate::calls::truncate_utf8(reason, crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES);
        let reason = reason_bounded.as_str();
        let now = chrono::Utc::now().timestamp_millis();
        self.tx().savepoint("store_status", |tx| {
            if matches!(state, "idle" | "paused") {
                tx.set_session_durable_status(sid, state, reason, now)?;
            } else {
                tx.set_session_local_status(sid, state, reason, now)?;
            }
            Ok(())
        })?;
        let status_enum = match state {
            "running" => SessionStatus::Running,
            "pausing" => SessionStatus::Pausing,
            "paused" => SessionStatus::Paused,
            _ => SessionStatus::Idle,
        };
        self.refresh_local_presence_with(sid, status_enum, reason, now);
        self.notify_status(sid, state, reason, now);
        Ok(())
    }

    pub fn effective_runner_node_id(&self, sid: SessionId) -> Option<Cow<'_, str>> {
        if self.is_local_busy(sid) {
            return Some(Cow::Borrowed(&self.local_node_id));
        }
        if self.presence.known_peer_count() == 0 {
            return None;
        }
        self.presence.remote_owner(sid).map(|(id, _)| Cow::Owned(id))
    }

    pub fn session_view(&self, mut s: Session) -> Session {
        if let Ok(branches) = list_session_leaves(&self.conn, s.id) {
            s.branches = branches;
        }
        self.session_presence(&mut s);
        s
    }

    fn session_presence(&self, s: &mut Session) {
        if self.is_local_busy(s.id) {
            s.runner_node_id = Some(self.local_node_id.clone());
        } else if self.presence.known_peer_count() > 0
            && let Some((peer_id, occ)) = self.presence.remote_owner(s.id)
        {
            s.runner_node_id = Some(peer_id);
            if matches!(occ.status, SessionStatus::Running | SessionStatus::Pausing) {
                let is_pausing = occ.status == SessionStatus::Pausing;
                s.status = occ.status;
                s.updated_at = s.updated_at.max(occ.updated_at);
                if is_pausing {
                    s.last_error = occ.reason;
                } else {
                    s.last_error.clear();
                }
            }
        } else {
            s.runner_node_id = None;
        }
    }

    pub fn refresh_local_presence(&self, sid: SessionId) {
        if self.presence.known_peer_count() == 0 && !self.presence.has_any_local_state() {
            return;
        }
        self.force_refresh_local_presence(sid);
    }

    pub fn force_refresh_local_presence(&self, sid: SessionId) {
        let active = self.active.contains_key(&sid) || self.pending_wakes.contains_key(&sid);
        let active_tasks = crate::codemode::count_session_tasks(self, sid);
        if !active && active_tasks == 0 {
            self.presence.set_local(sid, None);
            return;
        }
        let occ = session(&self.conn, sid).ok().map(|info| SessionOccupancy {
            session_id: sid,
            status: if active
                && !matches!(info.status, SessionStatus::Running | SessionStatus::Pausing)
            {
                SessionStatus::Running
            } else {
                info.status
            },
            reason: info.last_error,
            active_tasks,
            updated_at: info.updated_at,
        });
        self.presence.set_local(sid, occ);
    }

    pub fn refresh_local_presence_with(
        &self,
        sid: SessionId,
        status: SessionStatus,
        reason: &str,
        updated_at: i64,
    ) {
        if self.presence.known_peer_count() == 0 && !self.presence.has_any_local_state() {
            return;
        }
        let active = self.active.contains_key(&sid) || self.pending_wakes.contains_key(&sid);
        let active_tasks = crate::codemode::count_session_tasks(self, sid);
        if !active && active_tasks == 0 {
            self.presence.set_local(sid, None);
            return;
        }
        self.presence.set_local(
            sid,
            Some(SessionOccupancy {
                session_id: sid,
                status: if active
                    && !matches!(status, SessionStatus::Running | SessionStatus::Pausing)
                {
                    SessionStatus::Running
                } else {
                    status
                },
                reason: reason.to_owned(),
                active_tasks,
                updated_at,
            }),
        );
    }

    pub fn notify_status(&self, sid: SessionId, state: &str, reason: &str, updated_at: i64) {
        let has_session = self.streams.has_session_subscribers(sid);
        let has_global = self.streams.has_global_subscribers();
        if !has_session && !has_global {
            return;
        }
        #[derive(serde::Serialize)]
        struct StatusNotice<'a> {
            status: &'a str,
            reason: &'a str,
            updated_at: i64,
            runner_node_id: Option<&'a str>,
        }
        #[derive(serde::Serialize)]
        struct GlobalStatusNotice<'a> {
            id: SessionId,
            status: &'a str,
            reason: &'a str,
            updated_at: i64,
            runner_node_id: Option<&'a str>,
        }
        let runner_node_id = self.effective_runner_node_id(sid);
        let runner_ref = runner_node_id.as_deref();
        if has_session {
            self.streams.publish_session_serializable(
                sid,
                "session.status",
                None,
                &StatusNotice {
                    status: state,
                    reason,
                    updated_at,
                    runner_node_id: runner_ref,
                },
            );
        }
        if has_global {
            self.streams.publish_global_serializable(
                "session.status",
                &GlobalStatusNotice {
                    id: sid,
                    status: state,
                    reason,
                    updated_at,
                    runner_node_id: runner_ref,
                },
            );
        }
    }
}

#[derive(serde::Serialize)]
pub struct HistoryItem {
    id: ItemId,
    kind: String,
    payload: Value,
    target_id: Option<ItemId>,
    llm_call_id: Option<CallId>,
    created_at: i64,
    origin_node_id: String,
}

fn history_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<HistoryItem> {
    let id: ItemId = row.get(0)?;
    Ok(HistoryItem {
        id,
        kind: row.get(1)?,
        payload: row.get(2)?,
        target_id: row.get(3)?,
        llm_call_id: row.get(4)?,
        created_at: id.timestamp_ms(),
        origin_node_id: row.get(5)?,
    })
}

macro_rules! session_sql {
    ($($suffix:literal),+) => { concat!("SELECT id,title,created_at,updated_at,coalesce(local_status,status),reasoning_effort,
                CASE WHEN local_status IS NOT NULL THEN local_error ELSE last_error END,
                model_id,active_head,cache_ttl FROM sessions ", $($suffix),+) };
}

pub fn session(conn: &Connection, sid: SessionId) -> Result<Session> {
    Ok(conn
        .prepare_cached(session_sql!("WHERE id=? AND deleted=0"))?
        .query_row([sid], session_row)?)
}

impl Store {
    pub fn session_page(
        &self,
        after: &str,
        limit: i64,
        watched: Option<bool>,
    ) -> Result<Vec<Session>> {
        macro_rules! page {
            ($watch:literal) => {
                session_sql!("WHERE deleted=0 AND id>? ", $watch, " ORDER BY id LIMIT (?+0)")
            };
        }
        let sql = match watched {
            Some(true) => {
                page!("AND EXISTS(SELECT 1 FROM watched_sessions w WHERE w.session_id=sessions.id)")
            }
            Some(false) => page!(
                "AND NOT EXISTS(SELECT 1 FROM watched_sessions w WHERE w.session_id=sessions.id)"
            ),
            None => page!(""),
        };
        let mut sessions = self
            .conn
            .prepare_cached(sql)?
            .query_map((after, limit), session_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if sessions.is_empty() {
            return Ok(sessions);
        }
        let ids: Vec<_> = sessions.iter().map(|s| s.id).collect();
        let mut load = || -> rusqlite::Result<()> {
            // Sort full leaf rows together, as in list_session_leaves.
            let mut stmt = self.conn.prepare_cached(
                "SELECT head_id,depth,last_item_id,origin_node_id,session_id FROM session_leaves
                 WHERE session_id IN (SELECT value FROM json_each(?1)) ORDER BY session_id,+depth DESC,head_id DESC",
            )?;
            let mut leaves = stmt.query([json!(ids)])?;
            let mut page = sessions.iter_mut().peekable();
            while let Some(row) = leaves.next()? {
                let sid: SessionId = row.get(4)?;
                while page.peek().is_some_and(|s| s.id < sid) {
                    page.next();
                }
                if let Some(s) = page.peek_mut()
                    && s.id == sid
                {
                    s.branches
                        .push(crate::cluster::ledger::branch_head_row(row)?);
                }
            }
            Ok(())
        };
        let loaded = load().is_ok();
        for s in &mut sessions {
            if !loaded {
                s.branches = list_session_leaves(&self.conn, s.id).unwrap_or_default();
            }
            self.session_presence(s);
        }
        Ok(sessions)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Session {
    pub id: SessionId,
    pub title: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub status: SessionStatus,
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub cache_ttl: Option<String>,
    pub last_error: String,
    pub model_id: ModelId,
    #[serde(default)]
    pub active_head: Option<ContextNodeId>,
    #[serde(default)]
    pub branches: Vec<BranchHead>,
    #[serde(default)]
    pub runner_node_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionStatus {
    Idle,
    Running,
    Pausing,
    Paused,
}

impl SessionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::Pausing => "pausing",
            Self::Paused => "paused",
        }
    }
}

impl rusqlite::types::FromSql for SessionStatus {
    fn column_result(value: ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        use serde::{Deserialize, de::value::StrDeserializer};
        Self::deserialize(StrDeserializer::<serde::de::value::Error>::new(
            value.as_str()?,
        ))
        .map_err(|err| rusqlite::types::FromSqlError::Other(Box::new(err)))
    }
}

pub fn session_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Session> {
    Ok(Session {
        id: row.get(0)?,
        title: row.get(1)?,
        created_at: row.get(2)?,
        updated_at: row.get(3)?,
        status: row.get(4)?,
        reasoning_effort: row.get(5)?,
        cache_ttl: row.get(9)?,
        last_error: row.get(6)?,
        model_id: row.get(7)?,
        active_head: row.get(8)?,
        branches: Vec::new(),
        runner_node_id: None,
    })
}

pub fn needs_model(conn: &Connection, sid: SessionId) -> Result<bool> {
    let active_head: Option<ContextNodeId> = conn
        .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
        .query_row([sid], |r| r.get(0))
        .optional()?
        .flatten();
    let Some(head_id) = active_head else {
        return Ok(false);
    };
    let settled: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE context_node_id=?)")?
        .query_row([head_id], |r| r.get(0))?;
    Ok(!settled)
}

pub fn has_pending(conn: &Connection, sid: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM pending_inputs WHERE session_id=?)")?
        .query_row([sid], |r| r.get(0))?)
}

pub fn pending_reason(conn: &Connection, sid: SessionId) -> Result<Option<&'static str>> {
    let (user, event): (bool, bool) = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM pending_inputs WHERE session_id=?1 AND kind='user_message'),
                    EXISTS(SELECT 1 FROM pending_inputs WHERE session_id=?1 AND kind='codemode_event')",
        )?
        .query_row([sid], |r| Ok((r.get(0)?, r.get(1)?)))?;
    match (user, event) {
        (true, true) => Ok(Some("pending_input")),
        (true, false) => Ok(Some("user_message")),
        (false, true) => Ok(Some("task_event")),
        (false, false) => Ok(None),
    }
}

pub fn max_context_position(conn: &Connection, sid: SessionId) -> Result<i64> {
    Ok(conn
        .prepare_cached("SELECT coalesce(max(position),0) FROM active_context WHERE session_id=?")?
        .query_row([sid], |r| r.get(0))?)
}

pub fn take_pending(tx: &mut DbTx<'_>, sid: SessionId) -> Result<()> {
    let ids = {
        let mut stmt = tx.prepare_cached(
            "SELECT item_id FROM pending_inputs WHERE session_id=?1 ORDER BY item_id",
        )?;
        stmt.query_map([sid], |r| r.get::<_, ItemId>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    if !ids.is_empty() {
        append_context_items(tx, sid, &ids, None)?;
    }
    Ok(())
}

pub fn add_item(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    kind: &str,
    payload: &Value,
    target: Option<ItemId>,
    llm_call_id: Option<CallId>,
) -> Result<ItemId> {
    let id = ItemId::new()?;
    let seq = next_origin_seq(tx, &session_scope(sid), tx.node_id)?;
    tx.prepare_cached(
        "INSERT INTO items(id,session_id,kind,payload,target_id,llm_call_id,origin_node_id,origin_seq)
         VALUES(?,?,?,?,?,?,?,?)",
    )?
    .execute(params![id, sid, kind, payload, target, llm_call_id, tx.node_id, seq])?;
    on_item_inserted(tx, sid, id, kind, payload, target)?;
    tx.stage_session(sid);
    Ok(id)
}

pub fn add_context_item_at(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    kind: &str,
    item: &Value,
    call_id: CallId,
    expected_head: Option<Option<ContextNodeId>>,
) -> Result<(ItemId, Option<ContextNodeId>)> {
    if let Some(expected) = expected_head {
        let cur: Option<ContextNodeId> = tx
            .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
            .query_row([sid], |r| r.get(0))?;
        if cur != expected {
            return Err(Error::conflict("session branch changed during execution"));
        }
    }
    let id = add_item(tx, sid, kind, item, None, Some(call_id))?;
    let created = append_context_items_at(tx, sid, &[id], expected_head, None)?;
    Ok((id, created.last().copied()))
}

// Publish completed tools for one call (active execution) or for the active branch
// (crash recovery). Never pulls unpublished tool calls from another DAG branch.
pub fn publish_tools(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    recovering: bool,
    filter_call_id: Option<CallId>,
    expected_head: Option<Option<ContextNodeId>>,
) -> Result<(Vec<ItemId>, Option<ContextNodeId>)> {
    let mut recovered = Vec::new();
    let mut to_append = Vec::new();
    let cur_head: Option<ContextNodeId> = match expected_head {
        Some(h) => {
            let actual: Option<ContextNodeId> = tx
                .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
                .query_row([sid], |r| r.get(0))?;
            if actual != h {
                return Err(Error::conflict("session branch changed during execution"));
            }
            h
        }
        None => tx
            .prepare_cached("SELECT active_head FROM sessions WHERE id=? AND deleted=0")?
            .query_row([sid], |r| r.get(0))?,
    };
    let sql = if filter_call_id.is_some() {
        "SELECT c.id, json_extract(c.payload,'$.call_id'),
                (SELECT r.id FROM items r INDEXED BY items_by_target
                 WHERE r.session_id=c.session_id AND r.kind='function_call_output' AND r.target_id=c.id
                 ORDER BY r.id LIMIT 1)
         FROM items c INDEXED BY items_by_llm_call
         WHERE c.session_id=?1 AND c.kind='function_call' AND c.llm_call_id=?2
           AND NOT EXISTS(SELECT 1 FROM context_nodes n WHERE n.session_id=?1 AND n.item_id=c.id)
         ORDER BY c.id"
    } else {
        "SELECT c.id, json_extract(c.payload,'$.call_id'),
                (SELECT r.id FROM items r INDEXED BY items_by_target
                 WHERE r.session_id=c.session_id AND r.kind='function_call_output' AND r.target_id=c.id
                 ORDER BY r.id LIMIT 1)
         FROM items c
         WHERE c.session_id=?1 AND c.kind='function_call'
           AND NOT EXISTS(SELECT 1 FROM context_nodes n WHERE n.session_id=?1 AND n.item_id=c.id)
           AND EXISTS(SELECT 1 FROM llm_calls lc WHERE lc.id=c.llm_call_id
                      AND (lc.input_head IS ?2 OR (?2 IS NOT NULL AND EXISTS(
                          SELECT 1 FROM active_context ac JOIN items ai ON ai.id=ac.item_id
                          WHERE ac.session_id=?1 AND ac.node_id=?2 AND ai.llm_call_id=lc.id))))
         ORDER BY c.id"
    };
    let key = filter_call_id
        .as_ref()
        .map(CallId::as_str)
        .or_else(|| cur_head.as_ref().map(ContextNodeId::as_str));
    let mut results = Vec::new();
    {
        let mut stmt = tx.prepare_cached(sql)?;
        let mut rows = stmt.query((sid, key))?;
        while let Some(row) = rows.next()? {
            let id = row.get::<_, ItemId>(0)?;
            let call = row.get_ref(1)?.as_str().map_err(rusqlite::Error::from)?;
            let result = match row.get::<_, Option<ItemId>>(2)? {
                Some(result) => Ok(result),
                None if recovering => Err((id, call.to_owned())),
                None => return Err(Error::internal("missing tool result")),
            };
            to_append.push(id);
            results.push(result);
        }
    }
    if to_append.is_empty() {
        return Ok((recovered, cur_head));
    }
    for result in results {
        let id = match result {
            Ok(id) => id,
            Err((tool, call)) => {
                let payload = json!({"type":"function_call_output","call_id":call,"output":"Execution interrupted; result unknown."});
                let id = add_item(tx, sid, "function_call_output", &payload, Some(tool), None)?;
                recovered.push(id);
                id
            }
        };
        to_append.push(id);
    }
    let created = append_context_items_at(tx, sid, &to_append, expected_head, None)?;
    Ok((recovered, created.last().copied().or(cur_head)))
}

const BATCH_BYTES: usize = 64 * 1024;
const SCHEMA_VERSION: i64 = 5;

fn has_column(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, String>(1)?.eq_ignore_ascii_case(column) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn apply_idempotent_sql(conn: &Connection, sql: &str) -> Result<()> {
    for raw in sql.split(';') {
        let stmt = raw.trim();
        if stmt.is_empty() {
            continue;
        }
        let tokens: Vec<&str> = stmt.split_whitespace().collect();
        if tokens.len() >= 6
            && tokens[0].eq_ignore_ascii_case("ALTER")
            && tokens[1].eq_ignore_ascii_case("TABLE")
            && tokens[3].eq_ignore_ascii_case("ADD")
            && tokens[4].eq_ignore_ascii_case("COLUMN")
            && has_column(conn, tokens[2], tokens[5])?
        {
            continue;
        }
        conn.execute_batch(&format!("{stmt};"))?;
    }
    Ok(())
}

fn migrate_schema(conn: &Connection, version: i64) -> Result<()> {
    if !(1..=SCHEMA_VERSION).contains(&version) {
        return Err(Error::internal(
            "incompatible database schema; select a new database directory",
        ));
    }
    if version < 2 {
        apply_idempotent_sql(conn, include_str!("../migrations/0002_call_observability.sql"))?;
    }
    if version < 3 {
        apply_idempotent_sql(conn, include_str!("../migrations/0003_peer_revocations.sql"))?;
    }
    if version < 4 {
        apply_idempotent_sql(conn, include_str!("../migrations/0004_anthropic_cache_ttl.sql"))?;
    }
    if version < 5 {
        apply_idempotent_sql(conn, include_str!("../migrations/0005_perf_indexes.sql"))?;
    }
    let current: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if current != SCHEMA_VERSION {
        return Err(Error::internal(format!(
            "database schema migration verification failed: expected v{SCHEMA_VERSION}, got v{current}"
        )));
    }
    Ok(())
}
macro_rules! history_ids_sql {
    ($branch:expr, $key:literal, $order:literal) => {{
        const BASE: &str = concat!("SELECT id FROM items WHERE session_id=?1", $key, $order);
        const BRANCH: &str = concat!("SELECT id FROM items WHERE session_id=?1", $key,
            " AND (EXISTS(SELECT 1 FROM active_context ac WHERE ac.session_id=items.session_id AND ac.item_id=items.id)
               OR NOT EXISTS(SELECT 1 FROM context_nodes cn WHERE cn.session_id=items.session_id AND cn.item_id=items.id))", $order);
        if $branch { BRANCH } else { BASE }
    }};
}

fn has_inactive_branch(conn: &Connection, sid: SessionId) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(
                SELECT 1 FROM session_leaves l
                WHERE l.session_id=?1 AND l.head_id != coalesce((SELECT active_head FROM sessions WHERE id=?1), '')
             ) OR EXISTS(
                SELECT 1 FROM pruned_context_nodes p WHERE p.session_id=?1
             )",
        )?
        .query_row([sid], |r| r.get(0))?)
}

    // Capture an immutable snapshot list of <= 200 keys in one DB read so branch switches
    // cannot mix two branches or lose rows while streaming response chunks.
pub fn history_snapshot(
    conn: &Connection,
    sid: SessionId,
    after: Option<ItemId>,
    before: Option<ItemId>,
    tail: bool,
    limit: i64,
) -> Result<Vec<ItemId>> {
    let branch = has_inactive_branch(conn, sid)?;
    let mut ids: Vec<ItemId> = if tail {
        conn.prepare_cached(history_ids_sql!(branch, "", " ORDER BY id DESC LIMIT (?2+0)"))?
            .query_map((sid, limit), |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?
    } else if let Some(before) = before {
        conn.prepare_cached(history_ids_sql!(
            branch,
            " AND id<?2",
            " ORDER BY id DESC LIMIT (?3+0)"
        ))?
        .query_map((sid, before, limit), |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?
    } else {
        conn.prepare_cached(history_ids_sql!(
            branch,
            " AND id>?2",
            " ORDER BY id ASC LIMIT (?3+0)"
        ))?
        .query_map(
            params![sid, after.as_ref().map_or("", ItemId::as_str), limit],
            |r| r.get(0),
        )?
        .collect::<rusqlite::Result<_>>()?
    };
    if tail || before.is_some() {
        ids.reverse();
    }
    Ok(ids)
}

pub fn context_snapshot(
    conn: &Connection,
    sid: SessionId,
    after: Option<i64>,
    before: Option<i64>,
    tail: bool,
    limit: i64,
) -> Result<Vec<(i64, ItemId)>> {
    let mut rows: Vec<(i64, ItemId)> = if tail {
        conn.prepare_cached(
            "SELECT position, item_id FROM active_context WHERE session_id=?1 ORDER BY position DESC LIMIT (?2+0)",
        )?
        .query_map((sid, limit), |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?
    } else if let Some(before) = before {
        conn.prepare_cached(
            "SELECT position, item_id FROM active_context WHERE session_id=?1 AND position<?2 ORDER BY position DESC LIMIT (?3+0)",
        )?
        .query_map((sid, before, limit), |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?
    } else {
        conn.prepare_cached(
            "SELECT position, item_id FROM active_context WHERE session_id=?1 AND position>?2 ORDER BY position ASC LIMIT (?3+0)",
        )?
        .query_map((sid, after.unwrap_or(0), limit), |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?
    };
    if tail || before.is_some() {
        rows.reverse();
    }
    Ok(rows)
}

struct JsonChunk {
    bytes: Vec<u8>,
    next: usize,
    // A row already encoded for the following chunk, including its leading comma.
    overflow: Option<(u64, Vec<u8>)>,
}

fn fill_json_chunk<T, P: rusqlite::Params>(
    conn: &Connection,
    items: &[T],
    offset: usize,
    overflow: Option<(u64, Vec<u8>)>,
    sql: &str,
    bind: impl Fn(&T) -> P,
) -> Result<JsonChunk> {
    let mut next = offset;
    let mut bytes = if let Some((rev, row)) = overflow
        && rev == conn.total_changes()
    {
        next += 1;
        row
    } else if offset == 0 {
        vec![b'[']
    } else {
        Vec::new()
    };
    let mut overflow = None;
    let mut stmt = conn.prepare_cached(sql)?;
    while next < items.len() && bytes.len() < BATCH_BYTES {
        stmt.query_row(bind(&items[next]), |r| {
            let raw = r.get_ref(0)?.as_str()?.as_bytes();
            if next > offset && bytes.len() + 1 + raw.len() > BATCH_BYTES {
                let mut row = Vec::with_capacity(1 + raw.len());
                row.push(b',');
                row.extend_from_slice(raw);
                overflow = Some((conn.total_changes(), row));
            } else {
                if next != 0 {
                    bytes.push(b',');
                }
                bytes.extend_from_slice(raw);
                next += 1;
            }
            Ok(())
        })
        .map_err(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => Error::internal("missing row in saved history"),
            other => other.into(),
        })?;
        if overflow.is_some() {
            break;
        }
    }
    Ok(JsonChunk {
        bytes,
        next,
        overflow,
    })
}

fn stream_json_rows<T: Send + Sync + 'static>(
    conn: &Connection,
    db: Db,
    items: Vec<T>,
    chunk_fn: fn(&Connection, &[T], usize, Option<(u64, Vec<u8>)>) -> Result<JsonChunk>,
) -> Result<Body> {
    let total = items.len();
    if total == 0 {
        return Ok(Body::from("[]"));
    }
    let mut first = chunk_fn(conn, &items, 0, None)?;
    if first.next == total {
        first.bytes.push(b']');
        return Ok(Body::from(first.bytes));
    }
    let items = Arc::new(items);
    let stream = async_stream::stream! {
        let mut chunk = first;
        loop {
            let done = chunk.next == total;
            if done { chunk.bytes.push(b']'); }
            yield Ok::<_, Error>(Bytes::from(chunk.bytes));
            if done { break; }
            let page = items.clone();
            match db.call(move |s| chunk_fn(&s.conn, &page, chunk.next, chunk.overflow)).await {
                Ok(next) => chunk = next,
                Err(error) => { yield Err(error); break; }
            }
        }
    };
    Ok(Body::from_stream(stream))
}

pub fn history_body(conn: &Connection, db: Db, items: Vec<ItemId>) -> Result<Body> {
    stream_json_rows(conn, db, items, |conn, items, offset, overflow| {
        fill_json_chunk(conn, items, offset, overflow,
            "SELECT json_object('id',id,'kind',kind,'payload',json(payload),'target_id',target_id,'llm_call_id',llm_call_id,'created_at',?2,'origin_node_id',origin_node_id)
             FROM items WHERE id=?1", |&id| (id, id.timestamp_ms()))
    })
}

pub fn context_body(conn: &Connection, db: Db, items: Vec<(i64, ItemId)>) -> Result<Body> {
    stream_json_rows(conn, db, items, |conn, items, offset, overflow| {
        fill_json_chunk(conn, items, offset, overflow,
            "SELECT json_object('position',?1,'item_id',id,'llm_call_id',llm_call_id,'created_at',?3,'origin_node_id',origin_node_id,'payload',json(payload))
             FROM items WHERE id=?2", |&(pos, id)| (pos, id, id.timestamp_ms()))
    })
}

pub fn resolve_fork_target_node(
    conn: &Connection,
    sid: SessionId,
    from_head: Option<ContextNodeId>,
    from_item: Option<ItemId>,
) -> Result<Option<ContextNodeId>> {
    let cur = session(conn, sid)?;
    if let Some(head) = from_head {
        return Ok(Some(head));
    }
    let Some(item_id) = from_item else {
        return Ok(cur.active_head);
    };
    let active_node: Option<ContextNodeId> = conn
        .prepare_cached(
            "SELECT node_id FROM active_context
             WHERE session_id=?1 AND item_id=?2
             ORDER BY position DESC LIMIT 1",
        )?
        .query_row(params![sid, item_id], |r| r.get(0))
        .optional()?;
    if let Some(node) = active_node {
        return Ok(Some(node));
    }
    let item_exists: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM items WHERE id=?1 AND session_id=?2)")?
        .query_row(params![item_id, sid], |r| r.get(0))?;
    if item_exists {
        Err(Error::conflict("item is not in the active branch context"))
    } else {
        Err(Error(axum::http::StatusCode::NOT_FOUND, "item not found".into()))
    }
}

fn truncate_utf8_with_suffix(prefix: &str, suffix: &str, max_bytes: usize) -> String {
    let budget = max_bytes.saturating_sub(suffix.len());
    let head = crate::calls::truncate_utf8(prefix, budget);
    format!("{head}{suffix}")
}

pub fn fork_session_from_node(
    tx: &mut DbTx<'_>,
    src_sid: SessionId,
    target_node: Option<ContextNodeId>,
    title_override: Option<String>,
    model_override: Option<(ModelId, Option<String>, Option<String>)>,
) -> Result<Session> {
    let conn = tx.conn;
    let src = session(conn, src_sid)?;
    let (model_id, reasoning_effort, cache_ttl, validate_modalities) = match model_override {
        Some((mid, eff, ttl)) => {
            let (modalities, efforts, cache_ttls, protocol) =
                crate::catalog::available_capabilities(conn, mid)?;
            if let Some(ref effort) = eff
                && !efforts
                    .as_array()
                    .is_some_and(|opts| opts.iter().any(|v| v.as_str() == Some(effort)))
            {
                return Err(Error::bad(format!(
                    "model {mid} does not support effort {effort}; available: {efforts}"
                )));
            }
            if let Some(ref cache_ttl) = ttl
                && !cache_ttls
                    .as_array()
                    .is_some_and(|opts| opts.iter().any(|v| v.as_str() == Some(cache_ttl)))
            {
                return Err(Error::bad(format!(
                    "model {mid} does not support cache_ttl {cache_ttl}; available: {cache_ttls}"
                )));
            }
            (mid, eff, ttl, Some((protocol, modalities)))
        }
        None => (src.model_id, src.reasoning_effort, src.cache_ttl, None),
    };

    let new_title = match title_override {
        Some(t) => t,
        None if !src.title.is_empty() => truncate_utf8_with_suffix(&src.title, " (fork)", 256),
        None => String::new(),
    };

    struct ClonedChainItem {
        old_item_id: ItemId,
        kind: String,
        payload: String,
        target_id: Option<ItemId>,
        codemode_call_item_id: Option<ItemId>,
    }

    let mut chain = Vec::new();
    let mut was_settled = false;
    if let Some(head_id) = target_node {
        let exists: bool = conn
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM context_nodes WHERE id=?1 AND session_id=?2)")?
            .query_row(params![head_id, src_sid], |r| r.get(0))?;
        if !exists {
            return Err(Error(
                axum::http::StatusCode::NOT_FOUND,
                "target branch node not found".into(),
            ));
        }
        if !node_branch_complete(conn, src_sid, head_id)? {
            return Err(Error::conflict(
                "target branch history is incomplete or pruned; sync before forking",
            ));
        }
        let expected_depth: i64 = conn
            .prepare_cached("SELECT depth FROM context_nodes WHERE id=?1 AND session_id=?2")?
            .query_row(params![head_id, src_sid], |r| r.get(0))?;
        let mut stmt = conn.prepare_cached(
            "SELECT c.parent_id, c.depth, i.id, i.kind, i.payload, i.target_id, i.codemode_call_item_id
             FROM context_nodes c
             JOIN items i ON i.id = c.item_id AND i.session_id = c.session_id
             WHERE c.id = ?1 AND c.session_id = ?2",
        )?;
        let mut cur = Some(head_id);
        let mut expect = expected_depth;
        chain.reserve(usize::try_from(expected_depth).unwrap_or(0).min(1024));
        while let Some(nid) = cur {
            let (parent_id, depth, old_item_id, kind, payload, target_id, codemode_call_item_id): (
                Option<ContextNodeId>,
                i64,
                ItemId,
                String,
                String,
                Option<ItemId>,
                Option<ItemId>,
            ) = stmt.query_row(params![nid, src_sid], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            })?;
            if depth != expect || expect <= 0 {
                return Err(Error::conflict("target branch chain is inconsistent"));
            }
            chain.push(ClonedChainItem {
                old_item_id,
                kind,
                payload,
                target_id,
                codemode_call_item_id,
            });
            expect -= 1;
            cur = parent_id;
        }
        chain.reverse();

        let mut open_calls: HashSet<ItemId> = HashSet::new();
        for item in &chain {
            if item.kind == "function_call" {
                open_calls.insert(item.old_item_id);
            } else if item.kind == "function_call_output"
                && let Some(target_id) = item.target_id
            {
                open_calls.remove(&target_id);
            }
        }
        if !open_calls.is_empty() {
            return Err(Error::conflict(
                "cannot fork inside an incomplete tool call; fork from its result or an adjacent message",
            ));
        }
        was_settled = conn
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE context_node_id=?)")?
            .query_row([head_id], |r| r.get(0))?;
    }

    let new_sid = SessionId::new()?;
    let now = chrono::Utc::now().timestamp_millis();
    let ts = tx.tick_hlc()?;
    let rev = next_catalog_rev(tx)?;
    tx.execute(
        "INSERT INTO sessions(id,title,title_ts,created_at,updated_at,status_ts,model_id,reasoning_effort,cache_ttl,selection_ts,sync_rev)
         VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        params![
            new_sid,
            new_title,
            ts,
            now,
            now,
            ts,
            model_id,
            reasoning_effort,
            cache_ttl,
            ts,
            rev
        ],
    )?;

    if chain.is_empty() {
        mark_session_watched(tx, new_sid)?;
        tx.stage_catalog();
    } else {
        let scope = session_scope(new_sid);
        let mut item_map: HashMap<ItemId, ItemId> = HashMap::with_capacity(chain.len());
        let mut cloned_ids = Vec::with_capacity(chain.len());
        let mut ins_item = tx.prepare_cached(
            "INSERT INTO items(id,session_id,kind,payload,target_id,llm_call_id,idempotency_key,codemode_call_item_id,origin_node_id,origin_seq)
             VALUES(?1,?2,?3,?4,?5,NULL,NULL,?6,?7,?8)",
        )?;
        for entry in chain {
            let new_item_id = ItemId::new()?;
            let new_target = entry.target_id.and_then(|t| item_map.get(&t).copied());
            let new_cm = if entry.kind == "function_call_output" {
                entry.codemode_call_item_id.and(new_target)
            } else {
                entry
                    .codemode_call_item_id
                    .map(|c| item_map.get(&c).copied().unwrap_or(c))
            };
            let seq = next_origin_seq(tx, &scope, tx.node_id)?;
            let payload_val: Value = serde_json::from_str(&entry.payload)
                .map_err(|_| Error::internal("stored item payload is invalid JSON"))?;
            ins_item.execute(params![
                new_item_id,
                new_sid,
                &entry.kind,
                &entry.payload,
                new_target,
                new_cm,
                tx.node_id,
                seq
            ])?;
            on_item_inserted(
                tx,
                new_sid,
                new_item_id,
                &entry.kind,
                &payload_val,
                new_target,
            )?;
            item_map.insert(entry.old_item_id, new_item_id);
            cloned_ids.push(new_item_id);
        }
        drop(ins_item);
        let created_nodes = append_context_items(tx, new_sid, &cloned_ids, Some(now))?;
        if was_settled && let Some(&tip_node) = created_nodes.last() {
            mark_turn_settled_node(tx, new_sid, tip_node)?;
        }
    }

    if let Some((protocol, ref modalities)) = validate_modalities {
        crate::media::check_session(tx, new_sid, protocol, modalities)?;
    }

    session(tx, new_sid)
}

pub const LOOP_REMINDER_3: &str = "You have hit 3 consecutive repeated or failing tool steps. Pause, inspect the actual failure or state carefully, and try a genuinely different approach instead of repeating the same step.";
pub const LOOP_REMINDER_5: &str = "You have hit 5 consecutive repeated or failing tool steps. Stop retrying the same pattern—either diagnose the root cause with a different method or report the blocker clearly to the user. The harness will automatically pause this session after 8 consecutive repeated or failing steps.";
pub const LOOP_STOP_THRESHOLD: usize = 8;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LoopStreak {
    pub repeat: usize,
    pub error: usize,
}

#[derive(Debug)]
struct ToolStepSummary {
    sigs: Option<Vec<String>>,
    all_failed: bool,
}

pub fn tool_output_is_failure(output: &Value) -> bool {
    let header = output.as_str().or_else(|| {
        output
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|part| part.get("text"))
            .and_then(Value::as_str)
    });
    let Some(header) = header else {
        return false;
    };
    let Ok(parsed) = serde_json::from_str::<Value>(header) else {
        return false;
    };
    matches!(parsed.get("status").and_then(Value::as_str), Some("error" | "failed"))
}

pub fn call_signature(name: &str, arguments: &str) -> Option<String> {
    match name {
        "codemode" => {
            if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(arguments)
                && let Some(code) = map.get("code").and_then(Value::as_str)
            {
                let trimmed = code.trim();
                if !trimmed.is_empty() {
                    return Some(format!("codemode:{trimmed}"));
                }
            }
            let trimmed = arguments.trim();
            (!trimmed.is_empty()).then(|| format!("codemode:raw:{trimmed}"))
        }
        "codemode_wait" => {
            if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(arguments) {
                let tc = map
                    .get("trigger_code")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                return tc.map(|code| format!("codemode_wait:{code}"));
            }
            let trimmed = arguments.trim();
            (!trimmed.is_empty() && trimmed != "{}").then(|| format!("codemode_wait:raw:{trimmed}"))
        }
        other => Some(format!("{other}:{}", arguments.trim())),
    }
}

fn summarize_step(calls: Vec<(Option<String>, bool)>) -> Option<ToolStepSummary> {
    if calls.is_empty() {
        return None;
    }
    let all_failed = calls.iter().all(|(_, failed)| *failed);
    let mut sigs = Vec::with_capacity(calls.len());
    let mut comparable = true;
    for (sig, _) in calls {
        match sig {
            Some(s) => sigs.push(s),
            None => comparable = false,
        }
    }
    let sigs = if comparable && !sigs.is_empty() {
        sigs.sort();
        Some(sigs)
    } else {
        None
    };
    Some(ToolStepSummary { sigs, all_failed })
}

fn compute_loop_streak(steps_newest_first: &[ToolStepSummary]) -> LoopStreak {
    let Some(first) = steps_newest_first.first() else {
        return LoopStreak::default();
    };
    let error = steps_newest_first
        .iter()
        .take_while(|step| step.all_failed)
        .count();
    let repeat = match &first.sigs {
        Some(target) => steps_newest_first
            .iter()
            .take_while(|step| step.sigs.as_ref() == Some(target))
            .count(),
        None => 0,
    };
    LoopStreak { repeat, error }
}

/// Returns recent contiguous tool steps (newest first) since the last user message,
/// task event, or pure-text assistant turn on the active branch.
fn recent_tool_steps(conn: &Connection, sid: SessionId) -> Result<Vec<ToolStepSummary>> {
    struct RowItem {
        id: ItemId,
        kind: String,
        target_id: Option<ItemId>,
        llm_call_id: Option<CallId>,
    }
    let mut stmt = conn.prepare_cached(
        "SELECT i.id, i.kind, i.target_id, i.llm_call_id
         FROM active_context ac
         JOIN items i ON i.id = ac.item_id
         WHERE ac.session_id = ?1
         ORDER BY ac.position DESC
         LIMIT 128",
    )?;
    let mut rows = stmt
        .query_map([sid], |r| {
            Ok(RowItem {
                id: r.get(0)?,
                kind: r.get(1)?,
                target_id: r.get(2)?,
                llm_call_id: r.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.reverse();

    let calls_with_tools: HashSet<_> = rows
        .iter()
        .filter(|r| r.kind == "function_call")
        .filter_map(|r| r.llm_call_id)
        .collect();
    let mut start = 0usize;
    for (idx, row) in rows.iter().enumerate().rev() {
        match row.kind.as_str() {
            "user_message" | "codemode_event" => {
                start = idx + 1;
                break;
            }
            "assistant_message"
                if row
                    .llm_call_id
                    .is_none_or(|cid| !calls_with_tools.contains(&cid)) =>
            {
                start = idx + 1;
                break;
            }
            _ => {}
        }
    }

    let calls: HashSet<_> = rows[start..]
        .iter()
        .filter(|r| r.kind == "function_call")
        .map(|r| r.id)
        .collect();
    if calls.is_empty() {
        return Ok(Vec::new());
    }
    let mut payload_stmt = conn.prepare_cached("SELECT payload FROM items WHERE id=?")?;
    let mut payload = |id: ItemId| payload_stmt.query_row([id], |r| r.get::<_, Value>(0));
    let mut output_failed = HashMap::new();
    // Outputs may precede the boundary in a replayed branch. The last one in the window wins.
    for row in rows.iter().rev() {
        if row.kind == "function_call_output"
            && let Some(target) = row.target_id
            && calls.contains(&target)
            && let std::collections::hash_map::Entry::Vacant(entry) = output_failed.entry(target)
        {
            entry.insert(tool_output_is_failure(&payload(row.id)?["output"]));
        }
    }
    let mut raw_steps: Vec<Vec<(Option<String>, bool)>> = Vec::new();
    let mut in_call_run = false;
    let mut last_cid: Option<CallId> = None;
    for row in &rows[start..] {
        match row.kind.as_str() {
            "function_call" => {
                let same_step = match (row.llm_call_id, last_cid) {
                    (Some(cur), Some(prev)) => cur == prev,
                    (None, None) => in_call_run,
                    _ => false,
                };
                if !same_step || raw_steps.is_empty() {
                    raw_steps.push(Vec::new());
                }
                let call = payload(row.id)?;
                let name = call["name"].as_str().unwrap_or_default();
                let args = call["arguments"].as_str().unwrap_or_default();
                let failed = output_failed.get(&row.id).copied().unwrap_or(false);
                raw_steps
                    .last_mut()
                    .unwrap()
                    .push((call_signature(name, args), failed));
                in_call_run = true;
                last_cid = row.llm_call_id;
            }
            "function_call_output" => {
                in_call_run = false;
            }
            _ => {}
        }
    }

    let mut steps: Vec<ToolStepSummary> = raw_steps
        .into_iter()
        .filter_map(summarize_step)
        .collect();
    steps.reverse();
    Ok(steps)
}

pub fn recent_tool_streak(conn: &Connection, sid: SessionId) -> Result<LoopStreak> {
    let steps = recent_tool_steps(conn, sid)?;
    Ok(compute_loop_streak(&steps))
}

/// Evaluates whether the pending `function_call_output` for `original` completes a step that
/// hits the 3-step or 5-step anti-loop reminder threshold. Returns `None` for non-final outputs
/// of a parallel tool step so reminders are attached at most once per step with full visibility
/// into sibling results.
pub fn loop_reminder_for_pending(
    conn: &Connection,
    sid: SessionId,
    original: ItemId,
    output: &Value,
) -> Result<Option<&'static str>> {
    let row: Option<(Option<CallId>, String, String)> = conn
        .prepare_cached(
            "SELECT llm_call_id, coalesce(json_extract(payload,'$.name'),''), coalesce(json_extract(payload,'$.arguments'),'')
             FROM items
             WHERE session_id=?1 AND id=?2 AND kind='function_call'",
        )?
        .query_row((sid, original), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .optional()?;
    let Some((llm_call_id, name, arguments)) = row else {
        return Ok(None);
    };
    let pending_step = if let Some(cid) = llm_call_id {
        let waiting: bool = conn.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM items c INDEXED BY items_by_llm_call
             WHERE c.llm_call_id=?2 AND c.session_id=?1 AND c.kind='function_call' AND c.id!=?3
               AND NOT EXISTS(SELECT 1 FROM items r INDEXED BY items_by_target
                    WHERE r.kind='function_call_output' AND r.target_id=c.id AND r.session_id=c.session_id))",
        )?.query_row((sid, cid, original), |r| r.get(0))?;
        if waiting {
            return Ok(None);
        }
        let mut stmt = conn.prepare_cached(
            "SELECT c.id,
                    coalesce(json_extract(c.payload,'$.name'),''),
                    coalesce(json_extract(c.payload,'$.arguments'),''),
                    (SELECT r.payload FROM items r INDEXED BY items_by_target
                     WHERE r.session_id=c.session_id AND r.kind='function_call_output' AND r.target_id=c.id
                     ORDER BY r.id LIMIT 1)
             FROM items c INDEXED BY items_by_llm_call
             WHERE c.session_id=?1 AND c.llm_call_id=?2 AND c.kind='function_call'
             ORDER BY c.id",
        )?;
        let siblings = stmt
            .query_map((sid, cid), |r| {
                Ok((
                    r.get::<_, ItemId>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<Value>>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut calls = Vec::with_capacity(siblings.len());
        for (id, cname, cargs, existing_out) in siblings {
            if id == original {
                calls.push((
                    call_signature(&cname, &cargs),
                    tool_output_is_failure(output),
                ));
            } else {
                let Some(out_payload) = existing_out else {
                    // Another sibling tool in this step is still running; defer check to the last output.
                    return Ok(None);
                };
                calls.push((
                    call_signature(&cname, &cargs),
                    tool_output_is_failure(&out_payload["output"]),
                ));
            }
        }
        summarize_step(calls)
    } else {
        summarize_step(vec![(
            call_signature(&name, &arguments),
            tool_output_is_failure(output),
        )])
    };
    let Some(pending_step) = pending_step else {
        return Ok(None);
    };
    let mut steps = recent_tool_steps(conn, sid)?;
    steps.insert(0, pending_step);
    let streak = compute_loop_streak(&steps);
    let count = streak.repeat.max(streak.error);
    if count == 5 {
        Ok(Some(LOOP_REMINDER_5))
    } else if count == 3 {
        Ok(Some(LOOP_REMINDER_3))
    } else {
        Ok(None)
    }
}

pub fn attach_harness_notice(output: &Value, notice: &str) -> Value {
    match output {
        Value::String(s) => {
            if let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(s) {
                map.insert("harness_notice".into(), Value::String(notice.to_owned()));
                Value::String(Value::Object(map).to_string())
            } else {
                Value::String(format!("{s}\n\n[harness notice] {notice}"))
            }
        }
        Value::Array(items) => {
            let mut cloned = items.clone();
            cloned.push(json!({"type": "text", "text": format!("[harness notice] {notice}")}));
            Value::Array(cloned)
        }
        other => other.clone(),
    }
}
