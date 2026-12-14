mod handshake;
mod start;
pub use handshake::{Handshake, HandshakeLabel, HandshakeSigner};
pub use start::{RunAnchor, RunInput, StartRun, StartedRun};
mod signals;
use signals::CommitSignals;
mod counts;
pub mod delegation;
mod error;
pub use error::{Error, Result};
mod maintenance;
pub mod principal;
pub(crate) mod retention;
pub(crate) mod retirement;
mod system;
pub use system::ReleaseSettings;
mod execution;
pub use execution::{CallOutcome, CommitStep, DeferredReport, StepOutcome};
mod branches;
mod diagnostics;
mod dialogue;
mod history;
mod inbox;
mod inbox_page;
pub mod mcp;
mod sentinel;
pub mod tasks;
mod tools;
pub use counts::RuntimeSnapshot;
mod workspace;

pub use dialogue::{AppendInput, TurnInput, TurnReceipt};
pub use history::{HistoryPage, HistoryQuery};
pub(crate) use inbox::Enqueued;
pub use inbox::ExternalEventInput;
use inbox::{UserDelivery, enqueue_user_as, withdraw_input};
pub(crate) use inbox::{
    consume_inbox, eligible_ids, enqueue_input_as, has_pending, pending_ids, pending_reason,
    stage_tool_result, withdraw_pending,
};
pub use inbox_page::Status as InboxStatus;
pub use sentinel::keep_wal_mark;
pub(crate) use tools::{add_context_item_at, check_head_commit, publish_tools};
pub(crate) use workspace::commit_cursor;

use std::{
    borrow::Cow,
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

use mygo_events::Hub;
use mygo_model::retry::MAX_ERROR_SUMMARY_BYTES;
use mygo_trust::{acl::LocalCapCeiling, crypto::MlDsaKeyPair};
use mygo_types::{
    Branch, BranchStatus,
    id::{BranchId, HistoryId, MessageId},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};

use crate::cluster::{
    ClusterSignal,
    ledger::HlcClock,
    presence::{BranchOccupancy, PresenceState},
};

// Explicit write context passed to every mutation on the dedicated SQLite thread.
// Replaces ambient thread-locals so savepoint rollbacks never leak sync signals or cache proofs.
pub(crate) struct DbTx<'a> {
    pub(crate) conn: &'a Connection,
    pub(crate) node_key: &'a MlDsaKeyPair,
    pub node_id: &'a str,
    pub(crate) ceiling: &'a LocalCapCeiling,
    pub hlc: &'a mut HlcClock,
    pub staged: &'a mut CommitSignals,
    pub(crate) skill_cache: &'a crate::vfs::SkillCache,
}

impl Deref for DbTx<'_> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn
    }
}

/// Advance the local capture cursor inside the same transaction as the business mutation.
pub(crate) fn advance_commit_seq(conn: &Connection, before: u64) -> Result<()> {
    if conn.total_changes() != before {
        let clustered: bool = conn
            .prepare_cached(
                "UPDATE local_node SET local_commit_seq=local_commit_seq+1
                WHERE id=1 AND local_commit_seq<9223372036854775807 RETURNING cluster_id<>''",
            )?
            .query_row([], |r| r.get(0))
            .optional()?
            .ok_or_else(|| Error::conflict("local commit sequence exhausted"))?;
        if clustered {
            crate::cluster::records::flush(conn)?;
        }
    }
    Ok(())
}

impl DbTx<'_> {
    pub(crate) fn tick_hlc(&mut self) -> Result<String> {
        self.hlc.tick(self.conn, self.node_id)
    }

    pub(crate) fn observe_hlc(&mut self, ts: &str) -> Result<()> {
        self.hlc.observe(self.conn, ts)
    }

    pub(crate) fn stage_gov(&mut self) {
        self.staged.stage_gov();
    }

    pub(crate) fn stage_catalog(&mut self) {
        self.staged.stage_catalog();
    }

    pub(crate) fn stage_graph(&mut self) {
        self.staged.stage_graph();
    }

    pub(crate) fn stage_peers_changed(&mut self) {
        self.staged.stage_peers_changed();
    }

    pub(crate) fn savepoint<T>(
        &mut self,
        name: &str,
        f: impl FnOnce(&mut DbTx<'_>) -> Result<T>,
    ) -> Result<T> {
        self.conn.execute_batch(&format!("SAVEPOINT {name}"))?;
        let mut child_staged = CommitSignals::default();
        let res = {
            let mut child = DbTx {
                conn: self.conn,
                node_key: self.node_key,
                node_id: self.node_id,
                ceiling: self.ceiling,
                hlc: self.hlc,
                staged: &mut child_staged,
                skill_cache: self.skill_cache,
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
                self.conn
                    .execute_batch(&format!("ROLLBACK TO {name}; RELEASE {name}"))?;
                Err(err)
            }
        }
    }

    pub(crate) fn set_branch_durable_status(
        &mut self,
        bid: BranchId,
        state: &str,
        reason: &str,
        now: i64,
    ) -> Result<usize> {
        let status_ts = self.tick_hlc()?;
        let changed = self
            .conn
            .prepare_cached(
                "UPDATE branches
                 SET status=?2, last_error=?3, local_status=NULL, local_error='',
                     updated_at=max(updated_at,?4), status_ts=?5
                 WHERE id=?1 AND deleted=0",
            )?
            .execute(params![bid, state, reason, now, status_ts])?;
        if changed > 0 {
            self.stage_graph();
        }
        Ok(changed)
    }

    pub(crate) fn set_branch_local_status(
        &self,
        bid: BranchId,
        state: &str,
        reason: &str,
    ) -> Result<usize> {
        Ok(self
            .conn
            .prepare_cached(
                "UPDATE branches SET local_status=?2, local_error=?3 WHERE id=?1 AND deleted=0",
            )?
            .execute(params![bid, state, reason])?)
    }
}

// One owner serializes transactions and the matching in-memory worker transitions.
// A slow disk never blocks the HTTP executor. No job holds SQLite across network I/O.
type Acknowledge = Box<dyn FnOnce(&mut Store, &Result<()>)>;
type ApplyWrite = Box<dyn FnOnce(Result<&mut DbTx<'_>>, bool) -> (bool, Acknowledge) + Send>;

struct Write {
    start_branch: Option<(BranchId, Option<HistoryId>)>,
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
    Call(Box<dyn FnOnce(&mut Store) + Send>),
    Write(Write),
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

// Move the network credentials out exactly once, separately from the shared database handle.
pub struct NetworkIdentity {
    pub local: crate::cluster::identity::LocalNode,
    pub transport: iroh_base::SecretKey,
    pub signer: HandshakeSigner,
}

// The transport owns a Db handle. Keep only its weak reverse link, and
// always release the SQLite job before requesting any missing bytes.
pub trait BlobFetch: Send + Sync {
    fn fetch(&self, hash: [u8; 32]) -> futures_util::future::BoxFuture<'_, Result<()>>;
}

#[derive(Clone)]
pub struct Db {
    plan_staged: Arc<tokio::sync::Notify>,
    pub(crate) presence: Arc<PresenceState>,
    fetch: Arc<std::sync::OnceLock<std::sync::Weak<dyn BlobFetch>>>,
    tx: mpsc::Sender<Command>,
    db_path: Arc<PathBuf>,
    writer: Arc<WriterStats>,
}

impl Db {
    pub fn attach_blob_fetch(&self, fetch: std::sync::Weak<dyn BlobFetch>) {
        let _ = self.fetch.set(fetch);
    }

    pub async fn hydrate(&self, hash: [u8; 32]) -> Result<()> {
        let transport = self
            .fetch
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| Error::conflict("blob transport unavailable"))?;
        transport.fetch(hash).await
    }

    pub(crate) async fn hydrate_missing(&self, parts: Vec<([u8; 32], i64)>) -> Result<()> {
        if parts.is_empty() {
            return Ok(());
        }
        for hash in self.missing_hashes(parts).await? {
            self.hydrate(hash).await?;
        }
        Ok(())
    }

    pub(crate) async fn missing_hashes(
        &self,
        parts: Vec<([u8; 32], i64)>,
    ) -> Result<std::collections::BTreeSet<[u8; 32]>> {
        self.call(move |s| {
            let mut hashes = std::collections::BTreeSet::new();
            for (hash, len) in parts {
                if !crate::blobs::blob_present(&s.conn, &hash, Some(len))? {
                    hashes.insert(hash);
                }
            }
            Ok(hashes)
        })
        .await
    }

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

pub type WakeDispatch = Arc<dyn Fn(BranchId, HistoryId) + Send + Sync>;

enum WakeSource {
    Inbox,
    Task,
}

struct PendingWake {
    pub ticket: HistoryId,
    pub again: bool,
}

mod runtime;
pub use runtime::Control;
use runtime::RuntimeState;

pub(crate) struct Store {
    plan_staged: Arc<tokio::sync::Notify>,
    pub(crate) conn: Connection,
    db_path: PathBuf,
    last_marked_changes: u64,
    pub local_node_id: String,
    pub(crate) ceiling: LocalCapCeiling,
    node_key: Arc<MlDsaKeyPair>,
    pub hlc: HlcClock,
    pub(crate) skill_cache: crate::vfs::SkillCache,
    pub presence: Arc<PresenceState>,
    pub has_octet_length: bool,
    runtime_counts: Option<(u64, i64, counts::LogicalCounts)>,
    pub streams: Hub,
    workspace_watch: workspace::Watch,
    pub sync_tx: Arc<ClusterSignal>,
    pub(crate) runtime: RuntimeState,
}

impl Db {
    pub fn open(
        path: &Path,
        allow_db_rollback: bool,
        streams: Hub,
        sync_tx: Arc<ClusterSignal>,
        presence: Arc<PresenceState>,
        ceiling: LocalCapCeiling,
        default_node_name: fn() -> String,
    ) -> Result<(Self, NetworkIdentity)> {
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
            sentinel::check_startup_rollback(&conn, path, allow_db_rollback)?
        };
        let tx = conn.transaction()?;
        let before = tx.total_changes();
        if is_fresh {
            let schema = mygo_base::decompress_asset_str(include_bytes!(concat!(
                env!("OUT_DIR"),
                "/schema.sql.lz4"
            )));
            tx.execute_batch(&schema)?;
        } else {
            seed_id_clock(&tx)?;
        }
        crate::cluster::identity::ensure_local_node(&tx, default_node_name)?;
        let mut hlc = HlcClock::default();
        hlc.seed_from_db(&tx)?;
        let local = crate::cluster::identity::load_local_node(&tx)?;
        if !local.cluster_id.is_empty() {
            crate::cluster::records::install(&tx)?;
        }
        let (node_key, transport) = {
            let (pq, iroh) = tx.query_row(
                "SELECT node_pq_seed, iroh_secret_key FROM local_node WHERE id=1",
                [],
                |r| {
                    Ok((
                        zeroize::Zeroizing::new(r.get::<_, [u8; 32]>(0)?),
                        zeroize::Zeroizing::new(r.get::<_, [u8; 32]>(1)?),
                    ))
                },
            )?;
            (
                Arc::new(MlDsaKeyPair::from_seed(&pq)?),
                iroh_base::SecretKey::from_bytes(&iroh),
            )
        };
        let local_node_id = local.node_id.clone();
        presence.set_local_node_id(local_node_id.clone());
        let peer_count = crate::cluster::identity::count_peers(&tx)?;
        presence.set_known_peer_count(peer_count);
        presence.set_has_null_attachments(crate::blobs::has_missing_blobs(&tx)?);
        let mut startup_staged = CommitSignals::default();
        let skill_cache = crate::vfs::SkillCache::install(&tx)?;
        {
            let mut db_tx = DbTx {
                conn: &tx,
                node_id: &local_node_id,
                node_key: &node_key,
                ceiling: &ceiling,
                hlc: &mut hlc,
                staged: &mut startup_staged,
                skill_cache: &skill_cache,
            };
            let now = mygo_base::utc::now_ms();
            loop {
                let running = db_tx.prepare_cached("SELECT id FROM runs WHERE origin_node_id=? AND replica_writer='' AND outcome='running' LIMIT 32")?.query_map([&local_node_id], |r|r.get::<_,mygo_types::id::RunId>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
                if running.is_empty() {
                    break;
                }
                for id in running {
                    let bound = crate::cluster::proofs::local_run_binding(&db_tx, id)?;
                    db_tx.prepare_cached("UPDATE runs SET outcome='unknown',finished_at=?2,error_summary='daemon restarted before receipt' WHERE id=?1")?.execute((id,now))?;
                    crate::cluster::proofs::Proof::Run.sign_bound(
                        &db_tx,
                        id.as_str(),
                        Some(&bound),
                    )?;
                }
            }
            loop {
                let ids = db_tx
                    .prepare_cached(
                        "SELECT id FROM branches WHERE deleted=0
                         AND local_status IN ('running','pausing') LIMIT 128",
                    )?
                    .query_map([], |r| r.get::<_, BranchId>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                if ids.is_empty() {
                    break;
                }
                for bid in ids {
                    db_tx.set_branch_durable_status(bid, "paused", "daemon restarted", now)?;
                }
            }
            db_tx.execute(
                "UPDATE branches INDEXED BY branches_local_active SET local_status=NULL, local_error=''
                 WHERE local_status='paused'",
                [],
            )?;
            tasks::recover(&mut db_tx)?;
        }
        advance_commit_seq(&tx, before)?;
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
        let store_key = node_key.clone();
        let db_presence = presence.clone();
        let plan_staged = Arc::new(tokio::sync::Notify::new());
        let plan_trigger = plan_staged.clone();
        thread::Builder::new()
            .name("sqlite".into())
            .spawn(move || {
                let _entered = runtime.enter();
                let mut store = Store {
                    plan_staged: plan_trigger,
                    runtime: RuntimeState::default(),
                    conn,
                    db_path: store_db_path,
                    last_marked_changes,
                    local_node_id,
                    ceiling,
                    node_key: store_key,
                    hlc,
                    skill_cache,
                    presence,
                    has_octet_length,
                    runtime_counts: None,
                    streams,
                    workspace_watch: Default::default(),
                    sync_tx,
                };
                let mut next = None;
                let mut batch = Vec::new();
                while let Some(command) = next.take().or_else(|| receiver.blocking_recv()) {
                    if store.workspace_watch.active()
                        && !store.streams.has_global_subscribers()
                        && let Err(err) = store.workspace_watch.stop(&store.conn)
                    {
                        tracing::warn!(%err, "failed to release workspace query watch");
                    }
                    match command {
                        Command::Call(call) => call(&mut store),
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
        let db = Self {
            presence: db_presence,
            plan_staged,
            fetch: Default::default(),
            tx: sender,
            db_path,
            writer,
        };
        Ok((
            db,
            NetworkIdentity {
                local,
                transport,
                signer: HandshakeSigner(node_key),
            },
        ))
    }

    pub async fn flush_wal_mark(&self) -> Result<()> {
        self.call(|s| s.flush_wal_mark_if_dirty()).await
    }

    pub(crate) async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (send, recv) = oneshot::channel();
        let delegation = delegation::current().ok();
        let cmd = Command::Call(Box::new(move |store| {
            delegation::sync_with(delegation, || {
                send_erased_reply(
                    send,
                    f(store).map(|v| Box::new(v) as Box<dyn std::any::Any + Send>),
                )
            })
        }));
        let boxed = self.submit_erased(cmd, recv).await?;
        Ok(*boxed.downcast::<T>().expect("Db::call reply type"))
    }

    // The database thread runs apply in FIFO order, then publish in that same order after COMMIT.
    pub(crate) async fn write<T: 'static, R: Send + 'static>(
        &self,
        apply: impl FnOnce(&mut DbTx<'_>) -> Result<T> + Send + 'static,
        publish: impl FnOnce(&mut Store, T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        self.grouped_write(None, None, move |tx, _| apply(tx), publish)
            .await
    }

    pub(crate) async fn write_for_run<T: 'static, R: Send + 'static>(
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

    async fn grouped_write<T: 'static, R: Send + 'static>(
        &self,
        start_branch: Option<(BranchId, Option<HistoryId>)>,
        expected_run_gen: Option<(BranchId, u64)>,
        apply: impl FnOnce(&mut DbTx<'_>, bool) -> Result<T> + Send + 'static,
        publish: impl FnOnce(&mut Store, T) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let (send, recv) = oneshot::channel();
        let delegation = delegation::current().ok();
        let cmd = Command::Write(Write {
            start_branch,
            expected_run_gen,
            apply: Box::new(move |tx, active| {
                let result = delegation::sync_with(delegation.clone(), || {
                    tx.and_then(|tx| {
                        let before = tx.conn.total_changes();
                        let value = apply(tx, active)?;
                        advance_commit_seq(tx.conn, before)?;
                        Ok(value)
                    })
                });
                (
                    result.is_ok(),
                    Box::new(move |store, committed| {
                        let result = match committed {
                            Ok(()) => result
                                .and_then(|value| {
                                    delegation::sync_with(delegation, || publish(store, value))
                                })
                                .map(|v| Box::new(v) as Box<dyn std::any::Any + Send>),
                            Err(error) => Err(error.clone()),
                        };
                        send_erased_reply(send, result);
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
) {
    let _ = reply.send(res);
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

    // Run an explicit SQLite transaction on the Store thread, publishing staged sync signals only
    // after COMMIT and clearing validation cache on rollback.
    pub(crate) fn transaction<T>(
        &mut self,
        f: impl FnOnce(&mut DbTx<'_>) -> Result<T>,
    ) -> Result<T> {
        let (value, staged) = self.run_transaction(f)?;
        self.notify_staged(staged);
        Ok(value)
    }

    // Inbound sync owns peer fanout. Local presence still follows every committed merge.
    pub(crate) fn transaction_silent<T>(
        &mut self,
        f: impl FnOnce(&mut DbTx<'_>) -> Result<T>,
    ) -> Result<T> {
        let (value, staged) = self.run_transaction(f)?;
        self.update_presence(&staged);
        Ok(value)
    }

    fn run_transaction<T>(
        &mut self,
        f: impl FnOnce(&mut DbTx<'_>) -> Result<T>,
    ) -> Result<(T, CommitSignals)> {
        let tx = self.conn.transaction()?;
        let mut staged = CommitSignals::default();
        let before = tx.total_changes();
        let result = f(&mut DbTx {
            conn: &tx,
            node_id: &self.local_node_id,
            node_key: &self.node_key,
            ceiling: &self.ceiling,
            hlc: &mut self.hlc,
            staged: &mut staged,
            skill_cache: &self.skill_cache,
        });
        result
            .and_then(|value| {
                if staged.retired {
                    staged.retired = retirement::drain(&tx)?;
                }
                advance_commit_seq(&tx, before)?;
                self.workspace_watch.commit(tx, &self.streams)?;
                Ok((value, staged))
            })
            .inspect_err(|_| {
                self.hlc.invalidate_persisted();
            })
    }

    pub(crate) fn is_local_busy(&self, bid: BranchId) -> bool {
        self.runtime.active.contains_key(&bid)
            || self.runtime.pending_wakes.contains_key(&bid)
            || self.task_count(bid) != 0
    }

    fn register_wake(
        &mut self,
        dispatch: &WakeDispatch,
        bid: BranchId,
        ticket: HistoryId,
        source: WakeSource,
    ) {
        if self.runtime.closing
            || self.runtime.active.contains_key(&bid)
            || self.presence.remote_owner(bid).is_some()
            || matches!(source, WakeSource::Inbox)
                && !branch(&self.conn, bid).is_ok_and(|b| b.status == BranchStatus::Idle)
        {
            return;
        }
        match self.runtime.pending_wakes.entry(bid) {
            std::collections::hash_map::Entry::Occupied(mut e) => {
                e.get_mut().again = true;
            }
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(PendingWake {
                    ticket,
                    again: false,
                });
                if matches!(source, WakeSource::Task) {
                    self.refresh_local_presence(bid);
                }
                dispatch(bid, ticket);
            }
        }
    }

    fn update_presence(&self, staged: &CommitSignals) {
        if staged.plan_staged || staged.retired {
            self.plan_staged.notify_one();
        }
        if staged.attachment_presence_changed
            || staged.catalog
            || self.presence.has_null_attachments()
        {
            self.presence.set_has_null_attachments(
                crate::blobs::has_missing_blobs(&self.conn).unwrap_or(true),
            );
        }
        if staged.peers_changed
            && let Ok(count) = crate::cluster::identity::count_peers(&self.conn)
        {
            self.presence.set_known_peer_count(count);
        }
    }

    fn notify_staged(&self, staged: CommitSignals) {
        self.update_presence(&staged);
        if staged.gov {
            self.sync_tx.notify_gov();
        }
        if self.presence.known_peer_count() > 0 && (staged.catalog || staged.graph) {
            self.sync_tx.notify_changes(staged.catalog, staged.graph);
        }
    }

    fn bump_run_gen(&mut self, bid: BranchId) -> u64 {
        let next = self.runtime.branch_run_gen.get(&bid).copied().unwrap_or(0) + 1;
        self.runtime.branch_run_gen.insert(bid, next);
        next
    }

    fn bump_reset_gen(&mut self, bid: BranchId) -> u64 {
        let next = self
            .runtime
            .branch_reset_gen
            .get(&bid)
            .copied()
            .unwrap_or(0)
            + 1;
        self.runtime.branch_reset_gen.insert(bid, next);
        next
    }

    fn reset_gen(&self, bid: BranchId) -> u64 {
        self.runtime
            .branch_reset_gen
            .get(&bid)
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn view_token(&self, bid: BranchId) -> String {
        self.streams.view_token(bid)
    }

    pub(crate) fn bump_view_rev(&mut self, bid: BranchId) -> String {
        self.streams.bump_view_rev(bid)
    }

    fn commit_batch(&mut self, batch: &mut Vec<Write>) {
        let singleton = batch.len() == 1;
        let starting = batch[0].start_branch.is_some();
        let mut replies = Vec::with_capacity(batch.len());
        let mut pending = batch.drain(..);
        let mut batch_staged = CommitSignals::default();
        let committed = (|| -> Result<()> {
            if starting && self.runtime.closing {
                return Err(Error::unavailable("shutting down"));
            }
            let active_map = &self.runtime.active;
            let local_node_id = self.local_node_id.as_str();
            let ceiling = &self.ceiling;
            let hlc = &mut self.hlc;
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
                            self.runtime
                                .pending_wakes
                                .get(&id)
                                .is_none_or(|wake| wake.ticket != t)
                        })
                });
                let apply = |conn: Result<&Connection>, staged: &mut CommitSignals| match conn {
                    Ok(conn) => (write.apply)(
                        Ok(&mut DbTx {
                            conn,
                            node_key: &self.node_key,
                            node_id: local_node_id,
                            ceiling,
                            hlc,
                            skill_cache: &self.skill_cache,
                            staged,
                        }),
                        active,
                    ),
                    Err(err) => (write.apply)(Err(err), active),
                };
                // A singleton already has the outer transaction as its rollback boundary.
                if singleton {
                    let (ok, reply) = apply(Ok(&tx), &mut batch_staged);
                    replies.push(reply);
                    if !ok {
                        batch_staged.clear();
                        hlc.invalidate_persisted();
                        return Ok(tx.rollback()?);
                    }
                    break;
                }
                // A failed multi-statement operation must not leave part of its reply in the DB.
                let mut write_staged = CommitSignals::default();
                let savepoint = tx.savepoint();
                let conn = savepoint
                    .as_deref()
                    .map_err(|e| Error::internal(e.to_string()));
                let (ok, reply) = apply(conn, &mut write_staged);
                replies.push(reply);
                let savepoint = savepoint?;
                if ok {
                    savepoint.commit()?;
                    batch_staged.merge(write_staged);
                } else {
                    hlc.invalidate_persisted();
                    savepoint.finish()?;
                }
            }
            // One budget for the whole batch, even when many savepoints
            // retire trees or branches in the same SQLite transaction.
            if batch_staged.retired {
                batch_staged.retired = retirement::drain(&tx)?;
            }
            self.workspace_watch.commit(tx, &self.streams)
        })();
        if let Err(error) = &committed {
            self.hlc.invalidate_persisted();
            replies.extend(pending.map(|write| (write.apply)(Err(error.clone()), false).1));
        } else {
            let staged = batch_staged.take();
            self.notify_staged(staged);
        }
        for reply in replies {
            reply(self, &committed);
        }
    }

    pub(crate) fn wake_waiters(&mut self, bid: BranchId) {
        if let std::collections::btree_map::Entry::Occupied(entry) =
            self.runtime.wake_sequences.entry(bid)
        {
            if entry.get().receiver_count() > 0 {
                entry.get().send_modify(|sequence| *sequence += 1);
            } else {
                entry.remove();
            }
        }
    }

    pub(crate) fn subscribe_wait(&mut self, bid: BranchId) -> watch::Receiver<u64> {
        if let Some(sender) = self.runtime.wake_sequences.get(&bid) {
            let mut rx = sender.subscribe();
            rx.borrow_and_update();
            return rx;
        }
        // Advance a bounded sweep even when many unrelated branches have live waiters.
        use std::ops::Bound::{Excluded, Unbounded};
        for _ in 0..4 {
            let from = self.runtime.wake_cleanup_after.map_or(Unbounded, Excluded);
            let Some((&id, sender)) = self.runtime.wake_sequences.range((from, Unbounded)).next()
            else {
                self.runtime.wake_cleanup_after = None;
                break;
            };
            self.runtime.wake_cleanup_after = Some(id);
            if sender.receiver_count() == 0 {
                self.runtime.wake_sequences.remove(&id);
            }
        }
        let (tx, mut rx) = watch::channel(0);
        rx.borrow_and_update();
        self.runtime.wake_sequences.insert(bid, tx);
        rx
    }

    pub(crate) fn item_saved(&self, bid: BranchId, id: impl Into<HistoryId>) -> Result<()> {
        if self.streams.has_branch_subscribers(bid) {
            let id = id.into();
            let row = history::history_message(&self.conn, id)?;
            let (event, message) = match id {
                HistoryId::Message(mid) => ("message.saved", Some(mid)),
                HistoryId::Inbox(_) => ("inbox.saved", None),
            };
            self.streams
                .publish_branch_serializable(bid, event, message, &row);
        }
        Ok(())
    }

    pub(crate) fn publish_global(&self, name: &'static str, data: Value) {
        self.streams.publish_global(name, data);
    }

    pub(crate) fn hlc_drift_ms(&self) -> i64 {
        self.hlc.drift_ms()
    }

    pub(crate) fn status(&mut self, bid: BranchId, state: &str, reason: &str) -> Result<()> {
        let reason_bounded = mygo_base::truncate_utf8(reason, MAX_ERROR_SUMMARY_BYTES);
        let reason = reason_bounded.as_str();
        let now = mygo_base::utc::now_ms();
        self.transaction(|tx| {
            if matches!(state, "idle" | "paused") {
                tx.set_branch_durable_status(bid, state, reason, now)?;
            } else {
                tx.set_branch_local_status(bid, state, reason)?;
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

    pub(crate) fn effective_runner_node_id(&self, bid: BranchId) -> Option<Cow<'_, str>> {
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

    pub(crate) fn branch_view(&self, mut b: Branch) -> Branch {
        self.branch_presence(&mut b);
        b
    }

    pub(crate) fn publish_branch_updated(&self, bid: BranchId, updated: Branch) -> Branch {
        let view = self.branch_view(updated);
        let data = json!(view);
        self.streams
            .publish_branch(bid, "branch.updated", data.clone());
        self.publish_global("branch.updated", data);
        view
    }

    fn is_branch_busy(&self, bid: BranchId, status: &BranchStatus) -> bool {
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

    pub(crate) fn refresh_local_presence(&self, bid: BranchId) {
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

    pub(crate) fn force_refresh_local_presence(&self, bid: BranchId) {
        let active =
            self.runtime.active.contains_key(&bid) || self.runtime.pending_wakes.contains_key(&bid);
        let active_tasks = self.task_count(bid);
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

    pub(crate) fn refresh_local_presence_with(
        &self,
        bid: BranchId,
        status: BranchStatus,
        reason: &str,
        updated_at: i64,
    ) {
        if self.presence.known_peer_count() == 0 && !self.presence.has_any_local_state() {
            return;
        }
        let active =
            self.runtime.active.contains_key(&bid) || self.runtime.pending_wakes.contains_key(&bid);
        let active_tasks = self.task_count(bid);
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

    pub(crate) fn notify_status(&self, bid: BranchId, state: &str, reason: &str, updated_at: i64) {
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

macro_rules! branch_sql {
    ($($suffix:literal),+) => { concat!("SELECT id,directory_id,title,created_at,updated_at,coalesce(local_status,status),reasoning_effort,
                CASE WHEN local_status IS NOT NULL THEN local_error ELSE last_error END,
                model_id,(SELECT json_group_array(message_id) FROM (SELECT message_id FROM branch_heads h WHERE h.branch_id=b.id ORDER BY message_id LIMIT 257)),
                cache_ttl FROM branches b ", $($suffix),+) };
}

pub(crate) fn branch(conn: &Connection, bid: BranchId) -> Result<Branch> {
    Ok(conn
        .prepare_cached(branch_sql!("WHERE id=? AND deleted=0"))?
        .query_row([bid], branch_row)?)
}

impl Store {
    fn branch_page(&self, after: &str, limit: i64) -> Result<Vec<Branch>> {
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

fn branch_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Branch> {
    let heads: Vec<MessageId> = serde_json::from_str(row.get_ref(9)?.as_str()?).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(9, rusqlite::types::Type::Text, Box::new(e))
    })?;
    if heads.len() > 256 {
        return Err(rusqlite::Error::FromSqlConversionFailure(
            9,
            rusqlite::types::Type::Text,
            "branch has more than 256 heads".into(),
        ));
    }
    Ok(Branch {
        id: row.get(0)?,
        directory_id: row.get(1)?,
        title: row.get(2)?,
        created_at: row.get(3)?,
        updated_at: row.get(4)?,
        status: row.get(5)?,
        reasoning_effort: row.get(6)?,
        cache_ttl: row.get(10)?,
        last_error: row.get(7)?,
        model_id: row.get(8)?,
        head_message_id: if let [head] = heads.as_slice() {
            Some(*head)
        } else {
            None
        },
        heads,
        runner_node_id: None,
    })
}

pub(crate) fn max_context_position(conn: &Connection, bid: BranchId) -> Result<i64> {
    Ok(conn
        .prepare_cached("SELECT coalesce(max(position),0) FROM branch_context WHERE branch_id=?")?
        .query_row([bid], |r| r.get(0))?)
}

pub(crate) fn needs_model(conn: &Connection, bid: BranchId) -> Result<bool> {
    let Some(head) = crate::graph::single_head(conn, bid)? else {
        return Ok(false);
    };
    Ok(!conn
        .prepare_cached("SELECT 1 FROM turn_settled WHERE message_id=?")?
        .exists([head])?)
}

pub(crate) fn mark_settled(tx: &mut DbTx<'_>, bid: BranchId, head: MessageId) -> Result<()> {
    if crate::graph::single_head(tx, bid)? != Some(head) {
        return Err(Error::conflict("branch head changed before settlement"));
    }
    tx.prepare_cached(
        "INSERT INTO turn_settled(message_id) VALUES(?) ON CONFLICT(message_id) DO NOTHING",
    )?
    .execute([head])?;
    tx.stage_graph();
    Ok(())
}

/// Advances the monotonic UUIDv7 generator past all TypeIDs and cursors already committed in SQLite.
fn seed_id_clock(conn: &Connection) -> Result<()> {
    const QUERIES: &[&str] = &[
        "SELECT max(id) FROM llm_providers",
        "SELECT max(id) FROM llm_models",
        "SELECT max(id) FROM mcp_servers",
        "SELECT max(id) FROM branches",
        "SELECT max(id) FROM runs",
        "SELECT max(id) FROM input_plans",
        "SELECT max(id) FROM inbox",
        "SELECT max(id) FROM messages",
        "SELECT max(id) FROM entries",
        "SELECT max(id) FROM entry_revisions",
        "SELECT max(id) FROM snapshots",
        "SELECT max(id) FROM placements",
        "SELECT max(id) FROM canvas_links",
        "SELECT max(id) FROM comments",
        "SELECT max(id) FROM blob_staging WHERE kind='temp_upload'",
        "SELECT max(id) FROM blob_staging WHERE kind='in_flight'",
    ];
    for sql in QUERIES {
        let max_id: Option<String> = conn.query_row(sql, [], |r| r.get(0))?;
        if let Some(id) = max_id {
            mygo_types::id::observe_id_str(&id)
                .map_err(|_| Error::internal(format!("invalid TypeID in database: {id}")))?;
        }
    }
    Ok(())
}

const SCHEMA_VERSION: i64 = 17;
fn validate_schema_version(version: i64) -> Result<()> {
    if version != SCHEMA_VERSION {
        return Err(Error::internal(format!(
            "incompatible database schema version {version}, expected {SCHEMA_VERSION}"
        )));
    }
    Ok(())
}
