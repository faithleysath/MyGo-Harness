mod sentinel;
pub use sentinel::keep_wal_mark;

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
        ClusterSignal, WeakMap,
        exec::{PresenceState, SessionOccupancy},
        ledger::{
            AttachmentRef, CALLS_SCOPE, HlcClock, StagedSignals, append_context_items,
            append_context_items_at, evict_cold_sync_sessions, list_session_leaves,
            mark_turn_settled_node, merge_attachment_refs, next_catalog_rev, next_origin_seq,
            node_branch_complete, on_item_inserted, session_scope, touch_hot_session,
            touch_session_body,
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
        self.hlc.tick(self.conn, self.node_id)
    }

    pub fn observe_hlc(&mut self, ts: &str) -> Result<()> {
        self.hlc.observe(self.conn, ts)
    }

    pub fn stage_gov(&mut self) {
        self.staged.stage_gov();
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
                self.hlc.invalidate_persisted();
                self.validation_cache.clear();
                self.conn.execute_batch(&format!("ROLLBACK TO {name}; RELEASE {name}"))?;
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
    db_path: PathBuf,
    last_marked_changes: u64,
    pub local_node_id: String,
    pub(crate) hot_sync_pulls: WeakMap<SessionId, ()>,
    pub(crate) pending_stream_sync: HashSet<SessionId>,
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
        allow_db_rollback: bool,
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
        conn.execute_batch("PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        let initialized: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*')",
            [],
            |r| r.get(0),
        )?;
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        let is_fresh = !initialized && version == 0;
        let mark_floor = if is_fresh {
            0
        } else {
            validate_schema_version(version)?;
            let floor = sentinel::check_startup_rollback(&conn, path, version, allow_db_rollback)?;
            if version < SCHEMA_VERSION {
                sentinel::backup_before_migration(&conn, path, version, SCHEMA_VERSION)?;
            }
            floor
        };
        let tx = conn.transaction()?;
        if is_fresh {
            tx.execute_batch(include_str!("../schema.sql"))?;
        } else {
            migrate_schema(&tx, version)?;
            crate::id::seed_from_db(&tx)?;
        }
        crate::cluster::identity::ensure_local_node(&tx)?;
        let mut hlc = HlcClock::default();
        hlc.seed_from_db(&tx)?;
        let local = crate::cluster::identity::load_local_node(&tx)?;
        let local_node_id = local.node_id.clone();
        presence.set_local_node_id(local_node_id.clone());
        let peer_count = crate::cluster::identity::count_peers(&tx)?;
        presence.set_known_peer_count(peer_count);
        presence.set_has_null_attachments(crate::media::has_missing_attachments(&tx)?);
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
                db_tx
                    .prepare(
                        "SELECT id FROM sessions INDEXED BY sessions_local_active
                     WHERE deleted=0 AND local_status IN ('running','pausing') ORDER BY id",
                    )?
                    .query_map([], |r| r.get::<_, SessionId>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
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
        let (mark_epoch, startup_mark) = sentinel::advance_mark_in_tx(&tx, mark_floor)?;
        tx.commit()?;
        if let Err(err) = sentinel::write_mark_file(path, &mark_epoch, startup_mark) {
            tracing::warn!(%err, "failed to write WAL sentinel mark file");
        }
        let last_marked_changes = conn.total_changes();
        let db_path = Arc::new(path.to_path_buf());
        let store_db_path = path.to_path_buf();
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
                    db_path: store_db_path,
                    last_marked_changes,
                    local_node_id,
                    hot_sync_pulls: WeakMap::default(),
                    pending_stream_sync: HashSet::new(),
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
                if let Err(err) = evict_cold_sync_sessions(&store) {
                    tracing::warn!(%err, "hot session eviction failed on startup");
                }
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

    pub async fn flush_wal_mark(&self) -> Result<()> {
        self.call(|s| s.flush_wal_mark_if_dirty()).await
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
                if !attachments.is_empty() && merge_attachment_refs(tx, &attachments)? {
                    tx.staged.attachment_presence_changed = true;
                }
                Enqueue { sid, content, key }.insert(tx)
            },
            move |store, saved| {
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
        touch_hot_session(tx, self.sid, now)?;
        tx.stage_session(self.sid);
        tx.stage_catalog();
        Ok(Enqueued::Created(id))
    }
}

impl Store {
    pub(crate) fn flush_wal_mark_if_dirty(&mut self) -> Result<()> {
        if self.conn.total_changes() == self.last_marked_changes {
            return Ok(());
        }
        let tx = self.conn.transaction()?;
        let (db_epoch, next_mark) = sentinel::advance_mark_in_tx(&tx, 0)?;
        tx.commit()?;
        if let Err(err) = sentinel::write_mark_file(&self.db_path, &db_epoch, next_mark) {
            tracing::warn!(%err, "failed to update WAL sentinel mark file");
            return Err(err.into());
        }
        self.last_marked_changes = self.conn.total_changes();
        Ok(())
    }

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
        let (value, staged) = self.run_transaction(f)?;
        self.staged.merge(staged);
        Ok(value)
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
    // atomically in one WAL transaction while keeping staged sync signals suppressed.
    pub fn transaction_silent<T>(
        &mut self,
        f: impl FnOnce(&mut DbTx<'_>) -> Result<T>,
    ) -> Result<T> {
        self.run_transaction(f).map(|(value, _)| value)
    }

    fn run_transaction<T>(
        &mut self,
        f: impl FnOnce(&mut DbTx<'_>) -> Result<T>,
    ) -> Result<(T, StagedSignals)> {
        let tx = self.conn.transaction()?;
        let mut staged = StagedSignals::default();
        let result = f(&mut DbTx {
            conn: &tx,
            node_id: &self.local_node_id,
            hlc: &mut self.hlc,
            staged: &mut staged,
            validation_cache: &mut self.validation_cache,
        });
        result
            .and_then(|value| {
                tx.commit()?;
                Ok((value, staged))
            })
            .inspect_err(|_| {
                self.hlc.invalidate_persisted();
                self.validation_cache.clear();
            })
    }

    pub(crate) fn note_session_sync_hint(&mut self, sid: SessionId) -> bool {
        self.hot_sync_pulls.remove(&sid);
        let subscribed = self.streams.has_session_subscribers(sid);
        if subscribed {
            self.pending_stream_sync.insert(sid);
        }
        subscribed
    }

    pub fn is_local_busy(&self, sid: SessionId) -> bool {
        self.active.contains_key(&sid)
            || self.pending_wakes.contains_key(&sid)
            || crate::codemode::has_session_tasks(self, sid)
    }

    pub fn notify_staged(&self, staged: StagedSignals) {
        if staged.hot_sessions_touched
            && let Err(err) = evict_cold_sync_sessions(self)
        {
            tracing::warn!(%err, "hot session eviction failed");
        }
        if staged.attachment_presence_changed {
            self.presence.set_has_null_attachments(
                crate::media::has_missing_attachments(&self.conn).unwrap_or(true),
            );
        }
        if staged.peers_changed
            && let Ok(count) = crate::cluster::identity::count_peers(&self.conn)
        {
            self.presence.set_known_peer_count(count);
        }
        if staged.gov {
            self.sync_tx.notify_gov();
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
                        hlc.invalidate_persisted();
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
                    hlc.invalidate_persisted();
                    validation_cache.clear();
                    savepoint.finish()?;
                }
            }
            tx.commit()?;
            Ok(())
        })();
        if let Err(error) = &committed {
            self.hlc.invalidate_persisted();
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
                model_id,active_head,cache_ttl,profile_id,extensions_json FROM sessions ", $($suffix),+) };
}

pub fn session(conn: &Connection, sid: SessionId) -> Result<Session> {
    Ok(conn
        .prepare_cached(session_sql!("WHERE id=? AND deleted=0"))?
        .query_row([sid], session_row)?)
}

impl Store {
    pub fn session_page(&self, after: &str, limit: i64) -> Result<Vec<Session>> {
        let mut sessions = self
            .conn
            .prepare_cached(session_sql!(
                "WHERE deleted=0 AND id>? ORDER BY id LIMIT (?+0)"
            ))?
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
    pub profile_id: Option<crate::id::ProfileId>,
    #[serde(default)]
    pub extensions: Vec<Value>,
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
    let ext_raw: String = row.get(11)?;
    let extensions: Vec<Value> = serde_json::from_str(&ext_raw).unwrap_or_default();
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
        profile_id: row.get(10)?,
        extensions,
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
    let (user, task_event, ext_event): (bool, bool, bool) = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM pending_inputs WHERE session_id=?1 AND kind='user_message'),
                    EXISTS(SELECT 1 FROM pending_inputs WHERE session_id=?1 AND kind='codemode_event'),
                    EXISTS(SELECT 1 FROM pending_inputs WHERE session_id=?1 AND kind='external_event')",
        )?
        .query_row([sid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    match (user, task_event, ext_event) {
        (false, false, false) => Ok(None),
        (true, false, false) => Ok(Some("user_message")),
        (false, true, false) => Ok(Some("task_event")),
        (false, false, true) => Ok(Some("external_event")),
        _ => Ok(Some("pending_input")),
    }
}

pub struct ExternalEventInput {
    pub source: String,
    pub event_type: String,
    pub group_key: Option<String>,
    pub notify: bool,
    pub metadata: Option<Value>,
    pub content: Value,
    pub idempotency_key: Option<String>,
}

pub const MAX_PENDING_EXTERNAL_EVENTS: i64 = 128;

pub fn insert_external_event(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    input: ExternalEventInput,
) -> Result<Enqueued> {
    if input.source.trim().is_empty()
        || input.source.len() > 128
        || input.source.contains('\0')
    {
        return Err(Error::bad(
            "source must be a nonempty string up to 128 bytes without NUL",
        ));
    }
    if input.event_type.trim().is_empty()
        || input.event_type.len() > 128
        || input.event_type.contains('\0')
    {
        return Err(Error::bad(
            "event_type must be a nonempty string up to 128 bytes without NUL",
        ));
    }
    if let Some(ref g) = input.group_key
        && (g.len() > 256 || g.contains('\0'))
    {
        return Err(Error::bad(
            "group_key must be at most 256 bytes without NUL",
        ));
    }
    if let Some(ref meta) = input.metadata {
        if !meta.is_object() {
            return Err(Error::bad("metadata must be a JSON object"));
        }
        let encoded = serde_json::to_string(meta).map_err(|e| Error::bad(e.to_string()))?;
        if encoded.len() > 16 * 1024 {
            return Err(Error::bad("metadata exceeds 16 KiB limit"));
        }
    }
    let content = match input.content {
        Value::String(s) => json!([{"type": "text", "text": s}]),
        Value::Array(arr) => Value::Array(arr),
        _ => return Err(Error::bad("content must be a string or content block array")),
    };
    let mut payload = json!({
        "source": input.source,
        "event_type": input.event_type,
        "notify": input.notify,
        "content": content,
    });
    if let Some(group_key) = input.group_key.filter(|g| !g.is_empty()) {
        payload["group_key"] = Value::String(group_key);
    }
    if let Some(metadata) = input.metadata {
        payload["metadata"] = metadata;
    }

    if let Some(ref key) = input.idempotency_key {
        let mut lookup = tx.prepare_cached(
            "SELECT id, payload FROM items
             WHERE session_id=?1 AND idempotency_key=?2 AND kind='external_event'
             ORDER BY id ASC LIMIT 1",
        )?;
        if let Some((id, existing)) = lookup
            .query_row((sid, key), |r| Ok((r.get::<_, ItemId>(0)?, r.get::<_, Value>(1)?)))
            .optional()?
        {
            if existing != payload {
                return Err(Error::conflict(
                    "idempotency key reused with different event payload",
                ));
            }
            return Ok(Enqueued::Existing(id));
        }
    }

    let model_id: ModelId = tx
        .prepare_cached("SELECT model_id FROM sessions WHERE id=? AND deleted=0")?
        .query_row([sid], |r| r.get(0))?;
    let (modalities, _, _, protocol) = crate::catalog::available_capabilities(tx, model_id)?;
    crate::media::check_event(tx, &payload["content"], protocol, &modalities)?;

    if input.notify {
        let queued: i64 = tx
            .prepare_cached(
                "SELECT count(*) FROM pending_inputs WHERE session_id=?1 AND kind='external_event'",
            )?
            .query_row([sid], |r| r.get(0))?;
        if queued >= MAX_PENDING_EXTERNAL_EVENTS {
            return Err(Error::conflict(
                "backpressure: pending external event limit reached for this session",
            ));
        }
    }

    let id = ItemId::new()?;
    let seq = next_origin_seq(tx, &session_scope(sid), tx.node_id)?;
    tx.prepare_cached(
        "INSERT INTO items(id,session_id,kind,payload,idempotency_key,origin_node_id,origin_seq)
         VALUES(?1,?2,'external_event',?3,?4,?5,?6)",
    )?
    .execute(params![id, sid, payload, input.idempotency_key, tx.node_id, seq])?;
    on_item_inserted(tx, sid, id, "external_event", &payload, None)?;
    let now = chrono::Utc::now().timestamp_millis();
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(
        "UPDATE sessions SET updated_at=max(updated_at,?2), sync_rev=?3 WHERE id=?1",
    )?
    .execute(params![sid, now, rev])?;
    touch_hot_session(tx, sid, now)?;
    tx.stage_session(sid);
    tx.stage_catalog();
    Ok(Enqueued::Created(id))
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
    touch_session_body(tx, sid)?;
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
const MIN_SUPPORTED_SCHEMA_VERSION: i64 = 5;
const SCHEMA_VERSION: i64 = 5;

fn validate_schema_version(version: i64) -> Result<()> {
    if version > SCHEMA_VERSION {
        return Err(Error::internal(format!(
            "database schema version {version} is newer than supported version {SCHEMA_VERSION}; upgrade mygo before starting"
        )));
    }
    if version < MIN_SUPPORTED_SCHEMA_VERSION {
        return Err(Error::internal(format!(
            "incompatible database schema version {version} (expected {MIN_SUPPORTED_SCHEMA_VERSION}..={SCHEMA_VERSION}); remove the old database to initialize the v5 context-graph schema"
        )));
    }
    Ok(())
}

fn migrate_schema(_conn: &Connection, version: i64) -> Result<()> {
    validate_schema_version(version)?;
    debug_assert_eq!(version, SCHEMA_VERSION);
    Ok(())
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

// Capture the visible IDs together so a branch switch cannot mix pages while streaming.
pub fn history_snapshot(
    conn: &Connection,
    sid: SessionId,
    after: Option<ItemId>,
    before: Option<ItemId>,
    tail: bool,
    limit: i64,
) -> Result<Vec<ItemId>> {
    let branch = has_inactive_branch(conn, sid)?;
    let mut ids = Vec::<ItemId>::new();
    let mut collect = |sql: &str, args: &[&dyn rusqlite::ToSql]| -> rusqlite::Result<()> {
        let mut stmt = conn.prepare_cached(sql)?;
        let mut rows = stmt.query(args)?;
        while let Some(row) = rows.next()? {
            ids.push(row.get(0)?);
        }
        Ok(())
    };
    macro_rules! page {
        ($order:literal, $args:expr $(, $cmp:literal)?) => {{
            let args = $args;
            if branch {
                // Drive the join from the ordered context index even when most items are inactive.
                collect(concat!("SELECT DISTINCT c.item_id FROM active_context c CROSS JOIN items i
                    ON i.session_id=c.session_id AND i.id=c.item_id WHERE c.session_id=?1 AND c.item_id IS NOT NULL",
                    $(" AND c.item_id", $cmp,)? " ORDER BY c.item_id ", $order, " LIMIT (?+0)"), args)?;
                collect(concat!("SELECT item_id FROM unattached_items WHERE session_id=?1",
                    $(" AND item_id", $cmp,)? " ORDER BY item_id ", $order, " LIMIT (?+0)"), args)?;
            } else {
                collect(concat!("SELECT id FROM items WHERE session_id=?1",
                    $(" AND id", $cmp,)? " ORDER BY id ", $order, " LIMIT (?+0)"), args)?;
            }
        }};
    }
    if tail {
        page!("DESC", params![sid, limit]);
    } else if let Some(before) = before {
        page!("DESC", params![sid, before, limit], "<?2");
    } else {
        page!(
            "ASC",
            params![sid, after.as_ref().map_or("", ItemId::as_str), limit],
            ">?2"
        );
    }
    let descending = tail || before.is_some();
    if branch {
        ids.sort_unstable();
        ids.dedup();
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        if descending {
            ids.drain(..ids.len().saturating_sub(limit));
        } else {
            ids.truncate(limit);
        }
    } else if descending {
        ids.reverse();
    }
    Ok(ids)
}

pub fn history_by_ids(
    conn: &Connection,
    sid: SessionId,
    ids: &[ItemId],
) -> Result<Vec<ItemId>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut found = Vec::with_capacity(ids.len());
    let mut seen = HashSet::with_capacity(ids.len());
    let mut stmt =
        conn.prepare_cached("SELECT 1 FROM items WHERE session_id=?1 AND id=?2 LIMIT 1")?;
    for &id in ids {
        if seen.insert(id) && stmt.query_row((sid, id), |_| Ok(())).optional()?.is_some() {
            found.push(id);
        }
    }
    Ok(found)
}

pub fn history_search_snapshot(
    conn: &Connection,
    sid: SessionId,
    after: Option<ItemId>,
    before: Option<ItemId>,
    tail: bool,
    limit: i64,
    query: Option<&str>,
    kinds: Option<&[String]>,
    all_branches: bool,
) -> Result<Vec<ItemId>> {
    let terms: Vec<String> = query
        .unwrap_or("")
        .split_whitespace()
        .map(str::to_lowercase)
        .filter(|s| !s.is_empty())
        .collect();
    let branch_scoped = !all_branches && has_inactive_branch(conn, sid)?;
    let descending = tail || before.is_some();
    let order = if descending { "DESC" } else { "ASC" };
    let mut sql = String::from("SELECT i.id, i.kind, i.payload FROM items i WHERE i.session_id=?1");
    if branch_scoped {
        sql.push_str(
            " AND (EXISTS(SELECT 1 FROM active_context c WHERE c.session_id=i.session_id AND c.item_id=i.id)
                   OR EXISTS(SELECT 1 FROM unattached_items u WHERE u.session_id=i.session_id AND u.item_id=i.id))",
        );
    }
    if before.is_some() {
        sql.push_str(" AND i.id<?2");
    } else if after.is_some() {
        sql.push_str(" AND i.id>?2");
    }
    sql.push_str(" ORDER BY i.id ");
    sql.push_str(order);

    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = if let Some(b) = before {
        stmt.query(params![sid, b])?
    } else if let Some(a) = after {
        stmt.query(params![sid, a])?
    } else {
        stmt.query(params![sid])?
    };

    let mut matched = Vec::new();
    while let Some(row) = rows.next()? {
        let id: ItemId = row.get(0)?;
        let kind = row
            .get_ref(1)?
            .as_str()
            .map_err(|e| Error::internal(e.to_string()))?;
        if let Some(allowed) = kinds
            && !allowed.iter().any(|k| k == kind)
        {
            continue;
        }
        if !terms.is_empty() {
            let payload_str = row
                .get_ref(2)?
                .as_str()
                .map_err(|e| Error::internal(e.to_string()))?;
            let lower = payload_str.to_lowercase();
            if !terms.iter().all(|t| lower.contains(t.as_str())) {
                continue;
            }
        }
        matched.push(id);
        if matched.len() >= limit_usize {
            break;
        }
    }
    if descending {
        matched.reverse();
    }
    Ok(matched)
}

pub fn context_snapshot(
    conn: &Connection,
    sid: SessionId,
    after: Option<i64>,
    before: Option<i64>,
    tail: bool,
    limit: i64,
) -> Result<Vec<(i64, ContextNodeId, Option<ItemId>, String)>> {
    let mut rows: Vec<(i64, ContextNodeId, Option<ItemId>, String)> = if tail {
        conn.prepare_cached(
            "SELECT position, node_id, item_id, kind FROM active_context WHERE session_id=?1 ORDER BY position DESC LIMIT (?2+0)",
        )?
        .query_map((sid, limit), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<rusqlite::Result<_>>()?
    } else if let Some(before) = before {
        conn.prepare_cached(
            "SELECT position, node_id, item_id, kind FROM active_context WHERE session_id=?1 AND position<?2 ORDER BY position DESC LIMIT (?3+0)",
        )?
        .query_map((sid, before, limit), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<rusqlite::Result<_>>()?
    } else {
        conn.prepare_cached(
            "SELECT position, node_id, item_id, kind FROM active_context WHERE session_id=?1 AND position>?2 ORDER BY position ASC LIMIT (?3+0)",
        )?
        .query_map((sid, after.unwrap_or(0), limit), |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?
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

pub fn context_body(
    conn: &Connection,
    db: Db,
    items: Vec<(i64, ContextNodeId, Option<ItemId>, String)>,
) -> Result<Body> {
    stream_json_rows(conn, db, items, |conn, items, offset, overflow| {
        fill_json_chunk(
            conn,
            items,
            offset,
            overflow,
            "SELECT json_object(
                'position',?1,
                'node_id',n.id,
                'kind',n.kind,
                'item_id',i.id,
                'llm_call_id',i.llm_call_id,
                'created_at',?4,
                'origin_node_id',coalesce(i.origin_node_id, n.origin_node_id),
                'payload',json(CASE WHEN n.kind='message_item' THEN i.payload ELSE n.payload END)
             )
             FROM context_nodes n
             LEFT JOIN items i ON i.id=?3
             WHERE n.id=?2",
            |&(pos, nid, iid, _)| {
                let ts = iid.map_or_else(|| nid.timestamp_ms(), |id| id.timestamp_ms());
                (pos, nid, iid, ts)
            },
        )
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

    struct ClonedGraphNode {
        old_id: ContextNodeId,
        parents: Vec<(i64, ContextNodeId)>,
        depth: i64,
        kind: String,
        old_item_id: Option<ItemId>,
        old_turn_group_id: Option<String>,
        payload: String,
        send_to_llm: bool,
        item: Option<(String, String, Option<ItemId>, Option<ItemId>)>,
        layout: Option<(f64, f64, bool, String)>,
    }

    let mut cloned_nodes: Vec<ClonedGraphNode> = Vec::new();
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
        if !crate::graph::is_valid_branch_point(conn, src_sid, head_id)? {
            return Err(Error::conflict(
                "cannot fork inside an incomplete tool call; fork from its result or an adjacent message",
            ));
        }
        // Load all nodes, edges, layouts for src_sid and traverse reachable DAG in topological order.
        let mut raw_nodes: HashMap<
            ContextNodeId,
            (Option<ContextNodeId>, i64, String, Option<ItemId>, Option<String>, String, bool),
        > = HashMap::new();
        {
            let mut stmt = conn.prepare_cached(
                "SELECT id, parent_id, depth, kind, item_id, turn_group_id, payload, send_to_llm
                 FROM context_nodes WHERE session_id=?1",
            )?;
            let mut rows = stmt.query([src_sid])?;
            while let Some(r) = rows.next()? {
                raw_nodes.insert(
                    r.get(0)?,
                    (
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get::<_, i64>(7)? != 0,
                    ),
                );
            }
        }
        let mut raw_edges: HashMap<ContextNodeId, Vec<(i64, ContextNodeId)>> = HashMap::new();
        {
            let mut stmt = conn.prepare_cached(
                "SELECT child_id, ord, parent_id FROM context_edges
                 WHERE session_id=?1 AND deleted=0
                 ORDER BY child_id, ord ASC, parent_id ASC",
            )?;
            let mut rows = stmt.query([src_sid])?;
            while let Some(r) = rows.next()? {
                raw_edges
                    .entry(r.get(0)?)
                    .or_default()
                    .push((r.get(1)?, r.get(2)?));
            }
        }
        let mut raw_layouts: HashMap<ContextNodeId, (f64, f64, bool, String)> = HashMap::new();
        {
            let mut stmt = conn.prepare_cached(
                "SELECT node_id, x, y, collapsed, color FROM node_layout WHERE session_id=?1",
            )?;
            let mut rows = stmt.query([src_sid])?;
            while let Some(r) = rows.next()? {
                if let Ok(nid) = r.get::<_, String>(0)?.parse::<ContextNodeId>() {
                    raw_layouts.insert(nid, (r.get(1)?, r.get(2)?, r.get::<_, i64>(3)? != 0, r.get(4)?));
                }
            }
        }
        let mut visited: HashSet<ContextNodeId> = HashSet::new();
        let mut topo: Vec<ContextNodeId> = Vec::new();
        fn dfs_clone(
            u: ContextNodeId,
            raw_nodes: &HashMap<
                ContextNodeId,
                (Option<ContextNodeId>, i64, String, Option<ItemId>, Option<String>, String, bool),
            >,
            raw_edges: &HashMap<ContextNodeId, Vec<(i64, ContextNodeId)>>,
            visited: &mut HashSet<ContextNodeId>,
            topo: &mut Vec<ContextNodeId>,
        ) {
            if !visited.insert(u) {
                return;
            }
            if let Some(list) = raw_edges.get(&u)
                && !list.is_empty()
            {
                for &(_, p) in list {
                    dfs_clone(p, raw_nodes, raw_edges, visited, topo);
                }
            } else if let Some((Some(p), ..)) = raw_nodes.get(&u) {
                dfs_clone(*p, raw_nodes, raw_edges, visited, topo);
            }
            topo.push(u);
        }
        dfs_clone(head_id, &raw_nodes, &raw_edges, &mut visited, &mut topo);

        let mut item_stmt = conn.prepare_cached(
            "SELECT kind, payload, target_id, codemode_call_item_id FROM items WHERE id=?1 AND session_id=?2",
        )?;
        for nid in topo {
            let (parent_id, depth, kind, old_item_id, old_turn_group_id, payload, send_to_llm) =
                raw_nodes.remove(&nid).ok_or_else(|| Error::conflict("missing graph node"))?;
            let parents = match raw_edges.get(&nid) {
                Some(list) if !list.is_empty() => list.clone(),
                _ => parent_id.into_iter().map(|p| (0, p)).collect(),
            };
            let item = if let Some(iid) = old_item_id {
                Some(item_stmt.query_row(params![iid, src_sid], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })?)
            } else {
                None
            };
            cloned_nodes.push(ClonedGraphNode {
                old_id: nid,
                parents,
                depth,
                kind,
                old_item_id,
                old_turn_group_id,
                payload,
                send_to_llm,
                item,
                layout: raw_layouts.remove(&nid),
            });
        }
        was_settled = conn
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE context_node_id=?)")?
            .query_row([head_id], |r| r.get(0))?;
    }

    let new_sid = SessionId::new()?;
    let now = chrono::Utc::now().timestamp_millis();
    let ts = tx.tick_hlc()?;
    let rev = next_catalog_rev(tx)?;
    let ext_json = serde_json::to_string(&src.extensions).unwrap_or_else(|_| "[]".into());
    tx.execute(
        "INSERT INTO sessions(id,title,title_ts,created_at,updated_at,status_ts,model_id,reasoning_effort,cache_ttl,selection_ts,profile_id,extensions_json,extensions_ts,sync_rev)
         VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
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
            src.profile_id,
            ext_json,
            ts,
            rev
        ],
    )?;

    if cloned_nodes.is_empty() {
        touch_hot_session(tx, new_sid, now)?;
        tx.stage_catalog();
    } else {
        let scope = session_scope(new_sid);
        let mut_scope = crate::cluster::ledger::session_mut_scope(new_sid);
        let mut item_map: HashMap<ItemId, ItemId> = HashMap::new();
        let mut node_map: HashMap<ContextNodeId, ContextNodeId> = HashMap::with_capacity(cloned_nodes.len());
        for entry in &cloned_nodes {
            node_map.insert(entry.old_id, ContextNodeId::new()?);
        }
        for entry in cloned_nodes {
            let new_nid = node_map[&entry.old_id];
            let new_item_id = if let (Some(old_iid), Some((ikind, ipayload, itarget, icm))) =
                (entry.old_item_id, entry.item)
            {
                let iid = ItemId::new()?;
                let new_target = itarget.and_then(|t| item_map.get(&t).copied());
                let new_cm = if ikind == "function_call_output" {
                    icm.and(new_target)
                } else {
                    icm.map(|c| item_map.get(&c).copied().unwrap_or(c))
                };
                let seq = next_origin_seq(tx, &scope, tx.node_id)?;
                let payload_val: Value = serde_json::from_str(&ipayload)
                    .map_err(|_| Error::internal("stored item payload is invalid JSON"))?;
                tx.prepare_cached(
                    "INSERT INTO items(id,session_id,kind,payload,target_id,llm_call_id,idempotency_key,codemode_call_item_id,origin_node_id,origin_seq)
                     VALUES(?1,?2,?3,?4,?5,NULL,NULL,?6,?7,?8)",
                )?
                .execute(params![
                    iid,
                    new_sid,
                    &ikind,
                    &ipayload,
                    new_target,
                    new_cm,
                    tx.node_id,
                    seq
                ])?;
                on_item_inserted(tx, new_sid, iid, &ikind, &payload_val, new_target)?;
                tx.prepare_cached("DELETE FROM unattached_items WHERE session_id=?1 AND item_id=?2")?
                    .execute(params![new_sid, iid])?;
                tx.prepare_cached("DELETE FROM pending_inputs WHERE session_id=?1 AND item_id=?2")?
                    .execute(params![new_sid, iid])?;
                item_map.insert(old_iid, iid);
                Some(iid)
            } else {
                None
            };

            let mut node_payload = entry.payload;
            if entry.kind == "checkpoint"
                && let Ok(mut v) = serde_json::from_str::<Value>(&node_payload)
                && let Some(old_kept) = v
                    .get("kept_from_node_id")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<ContextNodeId>().ok())
                && let Some(new_kept) = node_map.get(&old_kept)
            {
                v["kept_from_node_id"] = Value::String(new_kept.to_string());
                node_payload = v.to_string();
            }
            if entry.kind == "content_block"
                && let Ok(v) = serde_json::from_str::<Value>(&node_payload)
            {
                let mut att_refs = HashSet::new();
                crate::cluster::ledger::collect_attachment_ids_from_value(&v, &mut att_refs);
                for aid in att_refs {
                    tx.prepare_cached(
                        "INSERT INTO item_attachments(session_id, item_id, attachment_id)
                         VALUES(?1, ?2, ?3) ON CONFLICT DO NOTHING",
                    )?
                    .execute(params![new_sid, new_nid.as_str(), aid])?;
                }
            }

            let new_turn_group = entry.old_turn_group_id.map(|tg| {
                tg.parse::<ContextNodeId>()
                    .ok()
                    .and_then(|old| node_map.get(&old).map(ToString::to_string))
                    .unwrap_or(tg)
            });
            let primary_parent = entry
                .parents
                .first()
                .and_then(|(_, p)| node_map.get(p).copied());
            let nseq = next_origin_seq(tx, &scope, tx.node_id)?;
            tx.prepare_cached(
                "INSERT INTO context_nodes(id,session_id,parent_id,depth,kind,item_id,turn_group_id,payload,send_to_llm,payload_ts,origin_node_id,origin_seq)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            )?
            .execute(params![
                new_nid,
                new_sid,
                primary_parent,
                entry.depth,
                entry.kind,
                new_item_id,
                new_turn_group,
                node_payload,
                i64::from(entry.send_to_llm),
                ts,
                tx.node_id,
                nseq
            ])?;
            for (ord, old_p) in entry.parents {
                if let Some(&new_p) = node_map.get(&old_p) {
                    let eseq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
                    tx.prepare_cached(
                        "INSERT INTO context_edges(session_id,child_id,parent_id,ord,deleted,hlc_ts,origin_node_id,origin_seq)
                         VALUES(?1,?2,?3,?4,0,?5,?6,?7)",
                    )?
                    .execute(params![new_sid, new_nid, new_p, ord, ts, tx.node_id, eseq])?;
                }
            }
            if let Some((x, y, collapsed, color)) = entry.layout {
                let lseq = next_origin_seq(tx, &mut_scope, tx.node_id)?;
                tx.prepare_cached(
                    "INSERT INTO node_layout(session_id,node_id,x,y,collapsed,color,hlc_ts,origin_node_id,origin_seq)
                     VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                )?
                .execute(params![
                    new_sid,
                    new_nid,
                    x,
                    y,
                    i64::from(collapsed),
                    color,
                    ts,
                    tx.node_id,
                    lseq
                ])?;
            }
        }
        if let Some(old_head) = target_node
            && let Some(&new_head) = node_map.get(&old_head)
        {
            let rev2 = next_catalog_rev(tx)?;
            tx.prepare_cached(
                "UPDATE sessions SET active_head=?2, active_head_ts=?3, sync_rev=?4 WHERE id=?1",
            )?
            .execute(params![new_sid, new_head, ts, rev2])?;
            if was_settled {
                mark_turn_settled_node(tx, new_sid, new_head)?;
            }
        }
        crate::cluster::ledger::rebuild_session_leaves(tx, new_sid)?;
        crate::cluster::ledger::reconcile_active_context(tx, new_sid)?;
        touch_hot_session(tx, new_sid, now)?;
        tx.stage_session(new_sid);
        tx.stage_catalog();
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
            "user_message" | "codemode_event" | "external_event" => {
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
