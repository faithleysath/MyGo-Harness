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
        exec::{BranchOccupancy, PresenceState},
        ledger::{
            AttachmentRef, CALLS_SCOPE, GRAPH_SCOPE, HlcClock, StagedSignals,
            append_commit_items_at, append_commit_items_with_extra_parents, merge_attachment_refs,
            next_catalog_rev, next_origin_seq,
            on_item_inserted, touch_branch_body,
        },
    },
    events::Hub,
    id::{BranchId, CallId, CommitId, ItemId, ModelId},
    media::ValidationCache,
};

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

    pub fn stage_graph(&mut self) {
        self.staged.stage_graph();
    }

    pub fn stage_peers_changed(&mut self) {
        self.staged.stage_peers_changed();
    }

    pub fn invalidate_validation(&mut self, bid: BranchId) {
        self.validation_cache.invalidate(bid);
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
                self.conn
                    .execute_batch(&format!("ROLLBACK TO {name}; RELEASE {name}"))?;
                Err(err)
            }
        }
    }

    pub fn set_branch_durable_status(
        &mut self,
        bid: BranchId,
        state: &str,
        reason: &str,
        now: i64,
    ) -> Result<usize> {
        let status_ts = self.tick_hlc()?;
        let rev = next_catalog_rev(self.conn)?;
        let changed = self
            .conn
            .prepare_cached(
                "UPDATE branches
                 SET status=?2, last_error=?3, local_status=NULL, local_error='',
                     updated_at=max(updated_at,?4), status_ts=?5, sync_rev=?6
                 WHERE id=?1 AND deleted=0",
            )?
            .execute(params![bid, state, reason, now, status_ts, rev])?;
        if changed > 0 {
            self.stage_catalog();
        }
        Ok(changed)
    }

    pub fn set_branch_local_status(
        &self,
        bid: BranchId,
        state: &str,
        reason: &str,
        now: i64,
    ) -> Result<usize> {
        Ok(self
            .conn
            .prepare_cached(
                "UPDATE branches SET local_status=?2, local_error=?3, updated_at=max(updated_at,?4)
                 WHERE id=?1 AND deleted=0",
            )?
            .execute(params![bid, state, reason, now])?)
    }

    pub fn clear_branch_local_status(&self, bid: BranchId) -> Result<usize> {
        Ok(self
            .conn
            .prepare_cached(
                "UPDATE branches SET local_status=NULL, local_error=''
                 WHERE id=?1 AND local_status IS NOT NULL",
            )?
            .execute([bid])?)
    }
}

// One owner serializes transactions and the matching in-memory worker transitions.
// A slow disk never blocks the HTTP executor. No job holds SQLite across network I/O.
type Acknowledge = Box<dyn FnOnce(&mut Store, &Result<()>)>;
type ApplyWrite = Box<dyn FnOnce(Result<&mut DbTx<'_>>, bool) -> (bool, Acknowledge) + Send>;

struct Write {
    start_branch: Option<(BranchId, Option<ItemId>)>,
    expected_run_gen: Option<(BranchId, u64)>,
    apply: ApplyWrite,
}

impl Write {
    fn can_join(&self, batch: &[Write]) -> bool {
        let starts = batch[0].start_branch.is_some();
        match self.start_branch {
            None => !starts,
            // A repeated start must observe the worker published by the previous commit.
            Some((bid, _)) => {
                starts
                    && !batch
                        .iter()
                        .any(|write| write.start_branch.is_some_and(|(id, _)| id == bid))
            }
        }
    }
}

enum Command {
    Call(Box<dyn FnOnce(&mut Store) -> bool + Send>),
    Write(Write),
}

struct Enqueue {
    bid: BranchId,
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
    pub(crate) graph_sync_pulls: WeakMap<u8, ()>,
    pub(crate) pending_stream_sync: HashSet<BranchId>,
    pub hlc: HlcClock,
    pub staged: StagedSignals,
    pub validation_cache: ValidationCache,
    pub presence: Arc<PresenceState>,
    pub pending_wakes: HashMap<BranchId, PendingWake>,
    pub active: HashMap<BranchId, Control>,
    pub tasks: HashMap<ItemId, crate::codemode::Task>,
    pub task_counts: HashMap<BranchId, usize>,
    pub mcp: crate::mcp::Connections,
    pub wake_sequences: BTreeMap<BranchId, watch::Sender<u64>>,
    wake_cleanup_after: Option<BranchId>,
    pub has_octet_length: bool,
    pub runtime_counts: Option<(u64, i64, crate::observability::LogicalCounts)>,
    pub branch_run_gen: HashMap<BranchId, u64>,
    pub branch_reset_gen: HashMap<BranchId, u64>,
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
        conn.set_prepared_statement_cache_capacity(256);
        let has_octet_length = conn
            .query_row("SELECT octet_length('')", [], |r| r.get::<_, i64>(0))
            .is_ok();
        conn.execute_batch(
            "PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;",
        )?;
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
            let schema = crate::decompress_asset_str(include_bytes!(concat!(
                env!("OUT_DIR"),
                "/schema.sql.lz4"
            )));
            tx.execute_batch(&schema)?;
        } else {
            migrate_schema(&tx, version)?;
            crate::id::seed_from_db(&tx)?;
        }
        crate::cluster::identity::ensure_local_node(&tx)?;
        let mut hlc = HlcClock::default();
        hlc.seed_from_db(&tx)?;
        let local = crate::cluster::identity::load_local_node(&tx)?;
        let local_node_id = local.node_id.clone();
        presence.set_local_node_identity(local_node_id.clone(), local.name.clone());
        let peer_count = crate::cluster::identity::count_peers(&tx)?;
        presence.set_known_peer_count(peer_count);
        presence.set_has_null_attachments(crate::blobs::has_missing_blobs(&tx)?);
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
            let running_bids = {
                db_tx
                    .prepare(
                        "SELECT id FROM branches INDEXED BY branches_local_active
                     WHERE deleted=0 AND local_status IN ('running','pausing') ORDER BY id",
                    )?
                    .query_map([], |r| r.get::<_, BranchId>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            let now = crate::utc::now_ms();
            for bid in running_bids {
                db_tx.set_branch_durable_status(bid, "paused", "daemon restarted", now)?;
            }
            db_tx.execute(
                "UPDATE branches INDEXED BY branches_local_active SET local_status=NULL, local_error=''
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
                    graph_sync_pulls: WeakMap::default(),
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
                    runtime_counts: None,
                    branch_run_gen: HashMap::new(),
                    branch_reset_gen: HashMap::new(),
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

    pub async fn flush_wal_mark(&self) -> Result<()> {
        self.call(|s| s.flush_wal_mark_if_dirty()).await
    }

    pub async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (send, recv) = oneshot::channel();
        let cmd = Command::Call(Box::new(move |store| {
            send_erased_reply(
                send,
                f(store).map(|v| Box::new(v) as Box<dyn std::any::Any + Send>),
            )
        }));
        let boxed = self.submit_erased(cmd, recv).await?;
        Ok(*boxed.downcast::<T>().expect("Db::call reply type"))
    }

    pub async fn enqueue(
        &self,
        bid: BranchId,
        content: Value,
        key: Option<String>,
    ) -> Result<Enqueued> {
        self.enqueue_with_attachments(bid, content, key, Vec::new())
            .await
    }

    pub async fn enqueue_with_attachments(
        &self,
        bid: BranchId,
        content: Value,
        key: Option<String>,
        attachments: Vec<AttachmentRef>,
    ) -> Result<Enqueued> {
        self.write(
            move |tx| {
                if !attachments.is_empty() && merge_attachment_refs(tx, &attachments)? {
                    tx.staged.attachment_presence_changed = true;
                }
                Enqueue { bid, content, key }.insert(tx)
            },
            move |store, saved| {
                if let Enqueued::Created(id) = saved {
                    store.wake_waiters(bid);
                    store.item_saved(bid, id)?;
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
        bid: BranchId,
        expected_run_gen: u64,
        apply: impl FnOnce(&mut DbTx<'_>) -> Result<T> + Send + 'static,
        publish: impl FnOnce(&mut Store, T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.grouped_write(
            None,
            Some((bid, expected_run_gen)),
            move |tx, _| apply(tx),
            publish,
        )
        .await
    }

    pub async fn start_write<T: 'static, R: Send + 'static>(
        &self,
        bid: BranchId,
        ticket: Option<ItemId>,
        apply: impl FnOnce(&mut DbTx<'_>, bool) -> Result<T> + Send + 'static,
        publish: impl FnOnce(&mut Store, T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.grouped_write(Some((bid, ticket)), None, apply, publish)
            .await
    }

    async fn grouped_write<T: 'static, R: Send + 'static>(
        &self,
        start_branch: Option<(BranchId, Option<ItemId>)>,
        expected_run_gen: Option<(BranchId, u64)>,
        apply: impl FnOnce(&mut DbTx<'_>, bool) -> Result<T> + Send + 'static,
        publish: impl FnOnce(&mut Store, T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let (send, recv) = oneshot::channel();
        let cmd = Command::Write(Write {
            start_branch,
            expected_run_gen,
            apply: Box::new(move |tx, active| {
                let result = tx.and_then(|tx| apply(tx, active));
                (
                    result.is_ok(),
                    Box::new(move |store, committed| {
                        let result = match committed {
                            Ok(()) => result
                                .and_then(|value| publish(store, value))
                                .map(|v| Box::new(v) as Box<dyn std::any::Any + Send>),
                            Err(error) => Err(error.clone()),
                        };
                        let _ = send_erased_reply(send, result);
                    }),
                )
            }),
        });
        let boxed = self.submit_erased(cmd, recv).await?;
        Ok(*boxed.downcast::<R>().expect("Db::write reply type"))
    }

    #[inline(never)]
    async fn submit_erased(
        &self,
        command: Command,
        recv: oneshot::Receiver<Result<Box<dyn std::any::Any + Send>>>,
    ) -> Result<Box<dyn std::any::Any + Send>> {
        self.tx
            .send(command)
            .await
            .map_err(|_| Error::internal("database worker stopped"))?;
        recv.await
            .map_err(|_| Error::internal("database worker stopped"))?
    }
}

#[inline(never)]
fn send_erased_reply(
    reply: oneshot::Sender<Result<Box<dyn std::any::Any + Send>>>,
    res: Result<Box<dyn std::any::Any + Send>>,
) -> bool {
    let ok = res.is_ok();
    let _ = reply.send(res);
    ok
}

impl Enqueue {
    fn insert(mut self, tx: &mut DbTx<'_>) -> Result<Enqueued> {
        crate::media::pin_vfs_media_parts(tx, &mut self.content);
        if let Some(key) = &self.key {
            let mut lookup = tx.prepare_cached(
                "SELECT id,json_extract(payload,'$.content') FROM items
                 WHERE branch_id=?1 AND idempotency_key=?2 ORDER BY id ASC LIMIT 1",
            )?;
            if let Some((id, content)) = lookup
                .query_row((self.bid, key), |row| {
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
            .prepare_cached("SELECT model_id FROM branches WHERE id=? AND deleted=0")?
            .query_row([self.bid], |row| row.get(0))?;
        let (modalities, _, _, protocol) = crate::catalog::available_capabilities(tx, model_id)?;
        crate::media::validate_message(tx, &self.content, protocol, &modalities)?;
        let mut payload = json!({"role": "user"});
        payload["content"] = self.content;
        let id = insert_enqueued_item(tx, self.bid, "user_message", &payload, self.key.as_deref())?;
        Ok(Enqueued::Created(id))
    }
}

fn insert_enqueued_item(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    kind: &str,
    payload: &Value,
    idempotency_key: Option<&str>,
) -> Result<ItemId> {
    let id = ItemId::new()?;
    let seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
    tx.prepare_cached(
        "INSERT INTO items(id,branch_id,kind,payload,idempotency_key,origin_node_id,origin_seq)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
    )?
    .execute(params![
        id,
        bid,
        kind,
        payload,
        idempotency_key,
        tx.node_id,
        seq
    ])?;
    on_item_inserted(tx, bid, id, kind, payload, None)?;
    let now = crate::utc::now_ms();
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(
        "UPDATE branches SET updated_at=max(updated_at,?2), sync_rev=?3 WHERE id=?1",
    )?
    .execute(params![bid, now, rev])?;
    tx.stage_graph();
    tx.stage_catalog();
    Ok(id)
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

    pub(crate) fn note_graph_sync_hint(&mut self, bid: Option<BranchId>) -> bool {
        self.graph_sync_pulls.clear();
        if let Some(bid) = bid {
            let subscribed = self.streams.has_branch_subscribers(bid);
            if subscribed {
                self.pending_stream_sync.insert(bid);
            }
            subscribed
        } else {
            self.streams.has_global_subscribers()
        }
    }

    pub fn is_local_busy(&self, bid: BranchId) -> bool {
        self.active.contains_key(&bid)
            || self.pending_wakes.contains_key(&bid)
            || crate::codemode::has_branch_tasks(self, bid)
    }

    pub fn notify_staged(&self, staged: StagedSignals) {
        if staged.attachment_presence_changed {
            self.presence.set_has_null_attachments(
                crate::blobs::has_missing_blobs(&self.conn).unwrap_or(true),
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
        if self.presence.known_peer_count() > 0 && (staged.catalog || staged.graph) {
            self.sync_tx.notify_changes(staged.catalog, staged.graph);
        }
    }

    pub fn bump_run_gen(&mut self, bid: BranchId) -> u64 {
        let next = self.branch_run_gen.get(&bid).copied().unwrap_or(0) + 1;
        self.branch_run_gen.insert(bid, next);
        next
    }

    pub fn bump_reset_gen(&mut self, bid: BranchId) -> u64 {
        let next = self.branch_reset_gen.get(&bid).copied().unwrap_or(0) + 1;
        self.branch_reset_gen.insert(bid, next);
        next
    }

    pub fn reset_gen(&self, bid: BranchId) -> u64 {
        self.branch_reset_gen.get(&bid).copied().unwrap_or(0)
    }

    pub fn view_token(&self, bid: BranchId) -> String {
        self.streams.view_token(bid)
    }

    pub fn bump_view_rev(&mut self, bid: BranchId) -> String {
        self.streams.bump_view_rev(bid)
    }

    fn commit_batch(&mut self, batch: &mut Vec<Write>) {
        let singleton = batch.len() == 1;
        let starting = batch[0].start_branch.is_some();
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
                if let Some((bid, expected_gen)) = write.expected_run_gen {
                    let valid = active_map
                        .get(&bid)
                        .is_some_and(|run| run.run_gen == expected_gen);
                    if !valid {
                        let (_, reply) = (write.apply)(
                            Err(Error::conflict("branch superseded by cluster update")),
                            false,
                        );
                        replies.push(reply);
                        continue;
                    }
                }
                let active = write.start_branch.is_some_and(|(id, ticket)| {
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

    pub fn wake_waiters(&mut self, bid: BranchId) {
        if let std::collections::btree_map::Entry::Occupied(entry) = self.wake_sequences.entry(bid)
        {
            if entry.get().receiver_count() > 0 {
                entry.get().send_modify(|sequence| *sequence += 1);
            } else {
                entry.remove();
            }
        }
    }

    pub fn subscribe_wait(&mut self, bid: BranchId) -> watch::Receiver<u64> {
        if let Some(sender) = self.wake_sequences.get(&bid) {
            let mut rx = sender.subscribe();
            rx.borrow_and_update();
            return rx;
        }
        // Advance a bounded sweep even when many unrelated branches have live waiters.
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
        self.wake_sequences.insert(bid, tx);
        rx
    }

    pub fn item_saved(&self, bid: BranchId, id: ItemId) -> Result<()> {
        if self.streams.has_branch_subscribers(bid) {
            let mut stmt = self.conn.prepare_cached(
                "SELECT id,kind,payload,target_id,llm_call_id,origin_node_id FROM items WHERE id=?",
            )?;
            self.streams.publish_branch_serializable(
                bid,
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

    pub fn status(&mut self, bid: BranchId, state: &str, reason: &str) -> Result<()> {
        let reason_bounded =
            crate::calls::truncate_utf8(reason, crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES);
        let reason = reason_bounded.as_str();
        let now = crate::utc::now_ms();
        self.tx().savepoint("store_status", |tx| {
            if matches!(state, "idle" | "paused") {
                tx.set_branch_durable_status(bid, state, reason, now)?;
            } else {
                tx.set_branch_local_status(bid, state, reason, now)?;
            }
            Ok(())
        })?;
        let status_enum = match state {
            "running" => BranchStatus::Running,
            "pausing" => BranchStatus::Pausing,
            "paused" => BranchStatus::Paused,
            _ => BranchStatus::Idle,
        };
        self.refresh_local_presence_with(bid, status_enum, reason, now);
        self.notify_status(bid, state, reason, now);
        Ok(())
    }

    pub fn effective_runner_node_id(&self, bid: BranchId) -> Option<Cow<'_, str>> {
        if self.is_local_busy(bid) {
            return Some(Cow::Borrowed(&self.local_node_id));
        }
        if self.presence.known_peer_count() == 0 {
            return None;
        }
        self.presence
            .remote_owner(bid)
            .map(|(id, _)| Cow::Owned(id))
    }

    pub fn branch_view(&self, mut b: Branch) -> Branch {
        self.branch_presence(&mut b);
        b
    }

    pub fn publish_branch_updated(&self, bid: BranchId, updated: Branch) -> Branch {
        let view = self.branch_view(updated);
        let data = json!(view);
        self.streams
            .publish_branch(bid, "branch.updated", data.clone());
        self.publish_global("branch.updated", data);
        view
    }

    pub fn is_branch_busy(&self, bid: BranchId, status: &BranchStatus) -> bool {
        self.is_local_busy(bid)
            || matches!(status, BranchStatus::Running | BranchStatus::Pausing)
            || self.presence.local_owner(bid).is_some()
            || self.presence.remote_owner(bid).is_some()
    }

    fn branch_presence(&self, b: &mut Branch) {
        if self.is_local_busy(b.id) {
            b.runner_node_id = Some(self.local_node_id.clone());
        } else if self.presence.known_peer_count() > 0
            && let Some((peer_id, occ)) = self.presence.remote_owner(b.id)
        {
            b.runner_node_id = Some(peer_id);
            if matches!(occ.status, BranchStatus::Running | BranchStatus::Pausing) {
                let is_pausing = occ.status == BranchStatus::Pausing;
                b.status = occ.status;
                b.updated_at = b.updated_at.max(occ.updated_at);
                if is_pausing {
                    b.last_error = occ.reason;
                } else {
                    b.last_error.clear();
                }
            }
        } else {
            b.runner_node_id = None;
        }
    }

    pub fn refresh_local_presence(&self, bid: BranchId) {
        if self.presence.known_peer_count() == 0 && !self.presence.has_any_local_state() {
            return;
        }
        self.force_refresh_local_presence(bid);
    }

    fn set_local_presence_inner(
        &self,
        bid: BranchId,
        active: bool,
        active_tasks: usize,
        status: BranchStatus,
        reason: String,
        updated_at: i64,
    ) {
        self.presence.set_local(
            bid,
            Some(BranchOccupancy {
                branch_id: bid,
                status: if active
                    && !matches!(status, BranchStatus::Running | BranchStatus::Pausing)
                {
                    BranchStatus::Running
                } else {
                    status
                },
                reason,
                active_tasks,
                updated_at,
            }),
        );
    }

    pub fn force_refresh_local_presence(&self, bid: BranchId) {
        let active = self.active.contains_key(&bid) || self.pending_wakes.contains_key(&bid);
        let active_tasks = crate::codemode::count_branch_tasks(self, bid);
        if !active && active_tasks == 0 {
            self.presence.set_local(bid, None);
            return;
        }
        match branch(&self.conn, bid) {
            Ok(info) => self.set_local_presence_inner(
                bid,
                active,
                active_tasks,
                info.status,
                info.last_error,
                info.updated_at,
            ),
            Err(_) => {
                self.presence.set_local(bid, None);
            }
        }
    }

    pub fn refresh_local_presence_with(
        &self,
        bid: BranchId,
        status: BranchStatus,
        reason: &str,
        updated_at: i64,
    ) {
        if self.presence.known_peer_count() == 0 && !self.presence.has_any_local_state() {
            return;
        }
        let active = self.active.contains_key(&bid) || self.pending_wakes.contains_key(&bid);
        let active_tasks = crate::codemode::count_branch_tasks(self, bid);
        if !active && active_tasks == 0 {
            self.presence.set_local(bid, None);
            return;
        }
        self.set_local_presence_inner(
            bid,
            active,
            active_tasks,
            status,
            reason.to_owned(),
            updated_at,
        );
    }

    pub fn notify_status(&self, bid: BranchId, state: &str, reason: &str, updated_at: i64) {
        let has_branch = self.streams.has_branch_subscribers(bid);
        let has_global = self.streams.has_global_subscribers();
        if !has_branch && !has_global {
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
            id: BranchId,
            status: &'a str,
            reason: &'a str,
            updated_at: i64,
            runner_node_id: Option<&'a str>,
        }
        let runner_node_id = self.effective_runner_node_id(bid);
        let runner_ref = runner_node_id.as_deref();
        if has_branch {
            self.streams.publish_branch_serializable(
                bid,
                "branch.status",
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
                "branch.status",
                &GlobalStatusNotice {
                    id: bid,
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

macro_rules! branch_sql {
    ($($suffix:literal),+) => { concat!("SELECT id,canvas_id,title,created_at,updated_at,coalesce(local_status,status),reasoning_effort,
                CASE WHEN local_status IS NOT NULL THEN local_error ELSE last_error END,
                model_id,head_commit_id,cache_ttl,attached_extensions_json FROM branches ", $($suffix),+) };
}

pub fn branch(conn: &Connection, bid: BranchId) -> Result<Branch> {
    Ok(conn
        .prepare_cached(branch_sql!("WHERE id=? AND deleted=0"))?
        .query_row([bid], branch_row)?)
}

pub fn list_branches(conn: &Connection) -> Result<Vec<Branch>> {
    Ok(conn
        .prepare_cached(branch_sql!(
            "WHERE deleted=0 ORDER BY updated_at DESC, id DESC"
        ))?
        .query_map([], branch_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

impl Store {
    pub fn branch_page(&self, after: &str, limit: i64) -> Result<Vec<Branch>> {
        let mut branches = self
            .conn
            .prepare_cached(branch_sql!(
                "WHERE deleted=0 AND id>? ORDER BY id LIMIT (?+0)"
            ))?
            .query_map((after, limit), branch_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for b in &mut branches {
            self.branch_presence(b);
        }
        Ok(branches)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Branch {
    pub id: BranchId,
    #[serde(default)]
    pub canvas_id: String,
    pub title: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub status: BranchStatus,
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub cache_ttl: Option<String>,
    pub last_error: String,
    pub model_id: ModelId,
    #[serde(default)]
    pub extensions: Vec<Value>,
    #[serde(default)]
    pub head_commit_id: Option<CommitId>,
    #[serde(default)]
    pub runner_node_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BranchStatus {
    Idle,
    Running,
    Pausing,
    Paused,
}

impl BranchStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::Pausing => "pausing",
            Self::Paused => "paused",
        }
    }
}

impl rusqlite::types::FromSql for BranchStatus {
    fn column_result(value: ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        use serde::{Deserialize, de::value::StrDeserializer};
        Self::deserialize(StrDeserializer::<serde::de::value::Error>::new(
            value.as_str()?,
        ))
        .map_err(|err| rusqlite::types::FromSqlError::Other(Box::new(err)))
    }
}

pub fn branch_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Branch> {
    let ext_raw: String = row.get(11)?;
    let extensions: Vec<Value> = serde_json::from_str(&ext_raw).unwrap_or_default();
    Ok(Branch {
        id: row.get(0)?,
        canvas_id: row.get(1)?,
        title: row.get(2)?,
        created_at: row.get(3)?,
        updated_at: row.get(4)?,
        status: row.get(5)?,
        reasoning_effort: row.get(6)?,
        cache_ttl: row.get(10)?,
        last_error: row.get(7)?,
        model_id: row.get(8)?,
        extensions,
        head_commit_id: row.get(9)?,
        runner_node_id: None,
    })
}

pub fn needs_model(conn: &Connection, bid: BranchId) -> Result<bool> {
    let head_commit: Option<CommitId> = conn
        .prepare_cached("SELECT head_commit_id FROM branches WHERE id=? AND deleted=0")?
        .query_row([bid], |r| r.get(0))
        .optional()?
        .flatten();
    let Some(head_id) = head_commit else {
        return Ok(false);
    };
    let settled: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM turn_settled WHERE commit_id=?)")?
        .query_row([head_id], |r| r.get(0))?;
    Ok(!settled)
}

pub fn has_pending(conn: &Connection, bid: BranchId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM pending_inputs WHERE branch_id=?)")?
        .query_row([bid], |r| r.get(0))?)
}

pub fn pending_reason(conn: &Connection, bid: BranchId) -> Result<Option<&'static str>> {
    let (user, task_event, ext_event): (bool, bool, bool) = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM pending_inputs WHERE branch_id=?1 AND kind='user_message'),
                    EXISTS(SELECT 1 FROM pending_inputs WHERE branch_id=?1 AND kind='codemode_event'),
                    EXISTS(SELECT 1 FROM pending_inputs WHERE branch_id=?1 AND kind='external_event')",
        )?
        .query_row([bid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    match (user, task_event, ext_event) {
        (false, false, false) => Ok(None),
        (true, false, false) => Ok(Some("user_message")),
        (false, true, false) => Ok(Some("task_event")),
        (false, false, true) => Ok(Some("external_event")),
        _ => Ok(Some("pending_input")),
    }
}

#[derive(Clone)]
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
    bid: BranchId,
    input: ExternalEventInput,
) -> Result<Enqueued> {
    if input.source.trim().is_empty() || input.source.len() > 128 || input.source.contains('\0') {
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
        _ => {
            return Err(Error::bad(
                "content must be a string or content block array",
            ));
        }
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
             WHERE branch_id=?1 AND idempotency_key=?2 AND kind='external_event'
             ORDER BY id ASC LIMIT 1",
        )?;
        if let Some((id, existing)) = lookup
            .query_row((bid, key), |r| {
                Ok((r.get::<_, ItemId>(0)?, r.get::<_, Value>(1)?))
            })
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
        .prepare_cached("SELECT model_id FROM branches WHERE id=? AND deleted=0")?
        .query_row([bid], |r| r.get(0))?;
    let (modalities, _, _, protocol) = crate::catalog::available_capabilities(tx, model_id)?;
    crate::media::check_event(tx, &payload["content"], protocol, &modalities)?;

    if input.notify {
        let queued: i64 = tx
            .prepare_cached(
                "SELECT count(*) FROM pending_inputs WHERE branch_id=?1 AND kind='external_event'",
            )?
            .query_row([bid], |r| r.get(0))?;
        if queued >= MAX_PENDING_EXTERNAL_EVENTS {
            return Err(Error::conflict(
                "backpressure: pending external event limit reached for this branch",
            ));
        }
    }

    let id = insert_enqueued_item(
        tx,
        bid,
        "external_event",
        &payload,
        input.idempotency_key.as_deref(),
    )?;
    Ok(Enqueued::Created(id))
}

pub fn max_context_position(conn: &Connection, bid: BranchId) -> Result<i64> {
    Ok(conn
        .prepare_cached("SELECT coalesce(max(position),0) FROM branch_context WHERE branch_id=?")?
        .query_row([bid], |r| r.get(0))?)
}

pub fn take_pending(tx: &mut DbTx<'_>, bid: BranchId) -> Result<()> {
    let rows: Vec<(ItemId, String, String)> = {
        let mut stmt = tx.prepare_cached(
            "SELECT p.item_id, i.kind, i.payload
             FROM pending_inputs p
             JOIN items i ON i.id = p.item_id
             WHERE p.branch_id=?1
             ORDER BY p.item_id",
        )?;
        stmt.query_map([bid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    if rows.is_empty() {
        return Ok(());
    }
    let mut entries: Vec<(ItemId, Vec<CommitId>)> = Vec::with_capacity(rows.len());
    for (item_id, kind, payload_str) in rows {
        let mut extra_parents = Vec::new();
        if kind == "user_message"
            && let Ok(val) = serde_json::from_str::<Value>(&payload_str)
        {
            let mut referenced = Vec::new();
            if let Some(arr) = val.get("content").and_then(Value::as_array) {
                for part in arr {
                    if let Some(txt) = part.get("text").and_then(Value::as_str) {
                        for blk_id in crate::blocks::extract_markdown_block_ids(txt) {
                            if !referenced.contains(&blk_id) {
                                referenced.push(blk_id);
                            }
                        }
                    }
                }
            } else if let Some(txt) = val.get("content").and_then(Value::as_str) {
                for blk_id in crate::blocks::extract_markdown_block_ids(txt) {
                    if !referenced.contains(&blk_id) {
                        referenced.push(blk_id);
                    }
                }
            }
            for blk_id in referenced {
                let Ok(blk) = crate::blocks::get_block(tx.conn, blk_id) else {
                    continue;
                };
                let ptr_id = crate::id::PointerId::new()?;
                let Ok((snap_payload, snap_hash, chash)) =
                    crate::blocks::build_block_snapshot_payload(tx.conn, blk.id, ptr_id, None)
                else {
                    continue;
                };
                let snap_cid = crate::graph::insert_commit(
                    tx,
                    "context_snapshot",
                    &[],
                    &snap_payload,
                    true,
                    None,
                    None,
                )?;
                crate::blocks::insert_context_pointer(
                    tx,
                    ptr_id,
                    snap_cid,
                    "in",
                    blk.id,
                    &blk.kind,
                    &blk.title,
                    &snap_payload,
                    &snap_hash,
                    &chash,
                    false,
                )?;
                extra_parents.push(snap_cid);
            }
        }
        entries.push((item_id, extra_parents));
    }
    append_commit_items_with_extra_parents(tx, bid, &entries, None, None)?;
    Ok(())
}

pub fn add_item(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    kind: &str,
    payload: &Value,
    target: Option<ItemId>,
    llm_call_id: Option<CallId>,
) -> Result<ItemId> {
    let id = ItemId::new()?;
    let seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
    tx.prepare_cached(
        "INSERT INTO items(id,branch_id,kind,payload,target_id,llm_call_id,origin_node_id,origin_seq)
         VALUES(?,?,?,?,?,?,?,?)",
    )?
    .execute(params![id, bid, kind, payload, target, llm_call_id, tx.node_id, seq])?;
    on_item_inserted(tx, bid, id, kind, payload, target)?;
    touch_branch_body(tx, bid)?;
    tx.stage_graph();
    Ok(id)
}

pub fn check_head_commit(
    conn: &Connection,
    bid: BranchId,
    expected_head: Option<Option<CommitId>>,
) -> Result<Option<CommitId>> {
    let cur: Option<CommitId> = conn
        .prepare_cached("SELECT head_commit_id FROM branches WHERE id=? AND deleted=0")?
        .query_row([bid], |r| r.get(0))?;
    if let Some(expected) = expected_head
        && cur != expected
    {
        return Err(Error::conflict("branch head changed during execution"));
    }
    Ok(cur)
}

pub fn add_context_item_at(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    kind: &str,
    item: &Value,
    call_id: CallId,
    expected_head: Option<Option<CommitId>>,
) -> Result<(ItemId, Option<CommitId>)> {
    if expected_head.is_some() {
        check_head_commit(tx, bid, expected_head)?;
    }
    let id = add_item(tx, bid, kind, item, None, Some(call_id))?;
    let created = append_commit_items_at(tx, bid, &[id], expected_head, None)?;
    Ok((id, created.last().copied()))
}

// Publish completed tools for one call (active execution) or for the active branch
// (crash recovery). Never pulls unpublished tool calls from another DAG branch.
pub fn publish_tools(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    recovering: bool,
    filter_call_id: Option<CallId>,
    expected_head: Option<Option<CommitId>>,
) -> Result<(Vec<ItemId>, Option<CommitId>)> {
    let mut recovered = Vec::new();
    let mut to_append = Vec::new();
    let cur_head = check_head_commit(tx, bid, expected_head)?;
    let sql = if filter_call_id.is_some() {
        "SELECT c.id, json_extract(c.payload,'$.call_id'),
                (SELECT r.id FROM items r INDEXED BY items_by_target
                 WHERE r.branch_id=c.branch_id AND r.kind='function_call_output' AND r.target_id=c.id
                 ORDER BY r.id LIMIT 1)
         FROM items c INDEXED BY items_by_llm_call
         WHERE c.branch_id=?1 AND c.kind='function_call' AND c.llm_call_id=?2
           AND NOT EXISTS(SELECT 1 FROM commits n WHERE n.item_id=c.id)
         ORDER BY c.id"
    } else {
        "SELECT c.id, json_extract(c.payload,'$.call_id'),
                (SELECT r.id FROM items r INDEXED BY items_by_target
                 WHERE r.branch_id=c.branch_id AND r.kind='function_call_output' AND r.target_id=c.id
                 ORDER BY r.id LIMIT 1)
         FROM items c
         WHERE c.branch_id=?1 AND c.kind='function_call'
           AND NOT EXISTS(SELECT 1 FROM commits n WHERE n.item_id=c.id)
           AND EXISTS(SELECT 1 FROM llm_calls lc WHERE lc.id=c.llm_call_id
                      AND (lc.input_head IS ?2 OR (?2 IS NOT NULL AND EXISTS(
                          SELECT 1 FROM branch_context ac JOIN items ai ON ai.id=ac.item_id
                          WHERE ac.branch_id=?1 AND ac.commit_id=?2 AND ai.llm_call_id=lc.id))))
         ORDER BY c.id"
    };
    let key = filter_call_id
        .as_ref()
        .map(CallId::as_str)
        .or_else(|| cur_head.as_ref().map(CommitId::as_str));
    let mut results = Vec::new();
    {
        let mut stmt = tx.prepare_cached(sql)?;
        let mut rows = stmt.query((bid, key))?;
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
                let id = add_item(tx, bid, "function_call_output", &payload, Some(tool), None)?;
                recovered.push(id);
                id
            }
        };
        to_append.push(id);
    }
    let created = append_commit_items_at(tx, bid, &to_append, expected_head, None)?;
    Ok((recovered, created.last().copied().or(cur_head)))
}

const BATCH_BYTES: usize = 64 * 1024;
const MIN_SUPPORTED_SCHEMA_VERSION: i64 = 8;
const SCHEMA_VERSION: i64 = 8;

fn validate_schema_version(version: i64) -> Result<()> {
    if version > SCHEMA_VERSION {
        return Err(Error::internal(format!(
            "database schema version {version} is newer than supported version {SCHEMA_VERSION}; upgrade mygo before starting"
        )));
    }
    if version < MIN_SUPPORTED_SCHEMA_VERSION {
        return Err(Error::internal(format!(
            "incompatible database schema version {version} (expected {MIN_SUPPORTED_SCHEMA_VERSION}..={SCHEMA_VERSION}); remove the old database to initialize the v8 unified blobs + Notion blocks schema"
        )));
    }
    Ok(())
}

fn migrate_schema(_conn: &Connection, version: i64) -> Result<()> {
    validate_schema_version(version)?;
    debug_assert_eq!(version, SCHEMA_VERSION);
    Ok(())
}

// Capture the visible IDs together so a branch update cannot mix pages while streaming.
pub fn history_snapshot(
    conn: &Connection,
    bid: BranchId,
    after: Option<ItemId>,
    before: Option<ItemId>,
    tail: bool,
    limit: i64,
) -> Result<Vec<ItemId>> {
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
            collect(concat!("SELECT DISTINCT c.item_id FROM branch_context c
                WHERE c.branch_id=?1 AND c.item_id IS NOT NULL",
                $(" AND c.item_id", $cmp,)? " ORDER BY c.item_id ", $order, " LIMIT (?+0)"), args)?;
            collect(concat!("SELECT item_id FROM unattached_items WHERE branch_id=?1",
                $(" AND item_id", $cmp,)? " ORDER BY item_id ", $order, " LIMIT (?+0)"), args)?;
        }};
    }
    if tail {
        page!("DESC", params![bid, limit]);
    } else if let Some(before) = before {
        page!("DESC", params![bid, before, limit], "<?2");
    } else {
        page!(
            "ASC",
            params![bid, after.as_ref().map_or("", ItemId::as_str), limit],
            ">?2"
        );
    }
    let descending = tail || before.is_some();
    ids.sort_unstable();
    ids.dedup();
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    if descending {
        ids.drain(..ids.len().saturating_sub(limit));
    } else {
        ids.truncate(limit);
    }
    Ok(ids)
}

pub fn history_by_ids(conn: &Connection, bid: BranchId, ids: &[ItemId]) -> Result<Vec<ItemId>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut found = Vec::with_capacity(ids.len());
    let mut seen = HashSet::with_capacity(ids.len());
    let mut stmt = conn.prepare_cached(
        "SELECT 1 FROM items i
         WHERE i.id=?2
           AND (i.branch_id=?1
                OR EXISTS(SELECT 1 FROM branch_context c WHERE c.branch_id=?1 AND c.item_id=i.id))
         LIMIT 1",
    )?;
    for &id in ids {
        if seen.insert(id) && stmt.query_row((bid, id), |_| Ok(())).optional()?.is_some() {
            found.push(id);
        }
    }
    Ok(found)
}

#[allow(
    clippy::too_many_arguments,
    reason = "query snapshot helper mirrors all HTTP history search filter parameters"
)]
pub fn history_search_snapshot(
    conn: &Connection,
    bid: BranchId,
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
    let descending = tail || before.is_some();
    let order = if descending { "DESC" } else { "ASC" };
    let mut sql = String::from("SELECT i.id, i.kind, i.payload FROM items i WHERE 1=1");
    if !all_branches {
        sql.push_str(
            " AND (EXISTS(SELECT 1 FROM branch_context c WHERE c.branch_id=?1 AND c.item_id=i.id)
                   OR EXISTS(SELECT 1 FROM unattached_items u WHERE u.branch_id=?1 AND u.item_id=i.id))",
        );
    }
    if before.is_some() {
        sql.push_str(if all_branches {
            " AND i.id<?1"
        } else {
            " AND i.id<?2"
        });
    } else if after.is_some() {
        sql.push_str(if all_branches {
            " AND i.id>?1"
        } else {
            " AND i.id>?2"
        });
    }
    sql.push_str(" ORDER BY i.id ");
    sql.push_str(order);

    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = if all_branches {
        if let Some(b) = before {
            stmt.query(params![b])?
        } else if let Some(a) = after {
            stmt.query(params![a])?
        } else {
            stmt.query([])?
        }
    } else if let Some(b) = before {
        stmt.query(params![bid, b])?
    } else if let Some(a) = after {
        stmt.query(params![bid, a])?
    } else {
        stmt.query(params![bid])?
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

pub type ContextSnapshotRow = (i64, CommitId, Option<ItemId>, String);

pub fn context_snapshot(
    conn: &Connection,
    bid: BranchId,
    after: Option<i64>,
    before: Option<i64>,
    tail: bool,
    limit: i64,
) -> Result<Vec<ContextSnapshotRow>> {
    let map_row = |r: &rusqlite::Row<'_>| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?));
    let mut rows = if tail {
        conn.prepare_cached(
            "SELECT position, commit_id, item_id, kind FROM branch_context WHERE branch_id=?1 ORDER BY position DESC LIMIT (?2+0)",
        )?
        .query_map((bid, limit), map_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?
    } else if let Some(before) = before {
        conn.prepare_cached(
            "SELECT position, commit_id, item_id, kind FROM branch_context WHERE branch_id=?1 AND position<?2 ORDER BY position DESC LIMIT (?3+0)",
        )?
        .query_map((bid, before, limit), map_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?
    } else {
        conn.prepare_cached(
            "SELECT position, commit_id, item_id, kind FROM branch_context WHERE branch_id=?1 AND position>?2 ORDER BY position ASC LIMIT (?3+0)",
        )?
        .query_map((bid, after.unwrap_or(0), limit), map_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?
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

type JsonChunkFn<T> = fn(&Connection, &[T], usize, Option<(u64, Vec<u8>)>) -> Result<JsonChunk>;

fn stream_json_rows<T: Send + Sync + 'static>(
    conn: &Connection,
    db: Db,
    items: Vec<T>,
    chunk_fn: JsonChunkFn<T>,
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
    enum JsonStreamState {
        Ready(JsonChunk),
        Fetch(usize, Option<(u64, Vec<u8>)>),
        Done,
    }
    let stream = futures_util::stream::unfold(
        (JsonStreamState::Ready(first), db, items, chunk_fn),
        move |(state, db, items, chunk_fn)| async move {
            let mut chunk = match state {
                JsonStreamState::Ready(chunk) => chunk,
                JsonStreamState::Fetch(offset, overflow) => {
                    let page = items.clone();
                    match db
                        .call(move |s| chunk_fn(&s.conn, &page, offset, overflow))
                        .await
                    {
                        Ok(next) => next,
                        Err(error) => {
                            return Some((
                                Err(error),
                                (JsonStreamState::Done, db, items, chunk_fn),
                            ));
                        }
                    }
                }
                JsonStreamState::Done => return None,
            };
            let done = chunk.next == total;
            if done {
                chunk.bytes.push(b']');
            }
            let next_state = if done {
                JsonStreamState::Done
            } else {
                JsonStreamState::Fetch(chunk.next, chunk.overflow)
            };
            Some((
                Ok::<_, Error>(Bytes::from(chunk.bytes)),
                (next_state, db, items, chunk_fn),
            ))
        },
    );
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
    items: Vec<(i64, CommitId, Option<ItemId>, String)>,
) -> Result<Body> {
    stream_json_rows(conn, db, items, |conn, items, offset, overflow| {
        fill_json_chunk(
            conn,
            items,
            offset,
            overflow,
            "SELECT json_object(
                'position',?1,
                'commit_id',n.id,
                'kind',n.kind,
                'item_id',i.id,
                'llm_call_id',i.llm_call_id,
                'created_at',?4,
                'origin_node_id',coalesce(i.origin_node_id, n.origin_node_id),
                'payload',json(CASE WHEN n.kind='message_item' THEN i.payload ELSE n.payload END)
             )
             FROM commits n
             LEFT JOIN items i ON i.id=?3
             WHERE n.id=?2",
            |&(pos, cid, iid, _)| {
                let ts = iid.map_or_else(|| cid.timestamp_ms(), |id| id.timestamp_ms());
                (pos, cid, iid, ts)
            },
        )
    })
}

pub const LOOP_REMINDER_3: &str = "You have hit 3 consecutive repeated or failing tool steps. Pause, inspect the actual failure or state carefully, and try a genuinely different approach instead of repeating the same step.";
pub const LOOP_REMINDER_5: &str = "You have hit 5 consecutive repeated or failing tool steps. Stop retrying the same pattern—either diagnose the root cause with a different method or report the blocker clearly to the user. The harness will automatically pause this branch after 8 consecutive repeated or failing steps.";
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
    matches!(
        parsed.get("status").and_then(Value::as_str),
        Some("error" | "failed")
    )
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
fn recent_tool_steps(conn: &Connection, bid: BranchId) -> Result<Vec<ToolStepSummary>> {
    struct RowItem {
        id: ItemId,
        kind: String,
        target_id: Option<ItemId>,
        llm_call_id: Option<CallId>,
    }
    let mut stmt = conn.prepare_cached(
        "SELECT i.id, i.kind, i.target_id, i.llm_call_id
         FROM branch_context ac
         JOIN items i ON i.id = ac.item_id
         WHERE ac.branch_id = ?1
         ORDER BY ac.position DESC
         LIMIT 128",
    )?;
    let mut rows = stmt
        .query_map([bid], |r| {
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

    let mut steps: Vec<ToolStepSummary> =
        raw_steps.into_iter().filter_map(summarize_step).collect();
    steps.reverse();
    Ok(steps)
}

pub fn recent_tool_streak(conn: &Connection, bid: BranchId) -> Result<LoopStreak> {
    let steps = recent_tool_steps(conn, bid)?;
    Ok(compute_loop_streak(&steps))
}

/// Evaluates whether the pending `function_call_output` for `original` completes a step that
/// hits the 3-step or 5-step anti-loop reminder threshold. Returns `None` for non-final outputs
/// of a parallel tool step so reminders are attached at most once per step with full visibility
/// into sibling results.
pub fn loop_reminder_for_pending(
    conn: &Connection,
    bid: BranchId,
    original: ItemId,
    output: &Value,
) -> Result<Option<&'static str>> {
    let row: Option<(Option<CallId>, String, String)> = conn
        .prepare_cached(
            "SELECT llm_call_id, coalesce(json_extract(payload,'$.name'),''), coalesce(json_extract(payload,'$.arguments'),'')
             FROM items
             WHERE branch_id=?1 AND id=?2 AND kind='function_call'",
        )?
        .query_row((bid, original), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .optional()?;
    let Some((llm_call_id, name, arguments)) = row else {
        return Ok(None);
    };
    let pending_step = if let Some(cid) = llm_call_id {
        let waiting: bool = conn.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM items c INDEXED BY items_by_llm_call
             WHERE c.llm_call_id=?2 AND c.branch_id=?1 AND c.kind='function_call' AND c.id!=?3
               AND NOT EXISTS(SELECT 1 FROM items r INDEXED BY items_by_target
                    WHERE r.kind='function_call_output' AND r.target_id=c.id AND r.branch_id=c.branch_id))",
        )?.query_row((bid, cid, original), |r| r.get(0))?;
        if waiting {
            return Ok(None);
        }
        let mut stmt = conn.prepare_cached(
            "SELECT c.id,
                    coalesce(json_extract(c.payload,'$.name'),''),
                    coalesce(json_extract(c.payload,'$.arguments'),''),
                    (SELECT r.payload FROM items r INDEXED BY items_by_target
                     WHERE r.branch_id=c.branch_id AND r.kind='function_call_output' AND r.target_id=c.id
                     ORDER BY r.id LIMIT 1)
             FROM items c INDEXED BY items_by_llm_call
             WHERE c.branch_id=?1 AND c.llm_call_id=?2 AND c.kind='function_call'
             ORDER BY c.id",
        )?;
        let siblings = stmt
            .query_map((bid, cid), |r| {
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
    let mut steps = recent_tool_steps(conn, bid)?;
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
