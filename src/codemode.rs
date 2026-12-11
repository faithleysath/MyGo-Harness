mod wait;
pub use wait::wait;
mod tasks;
pub use tasks::{
    branch_tasks_snapshot, count_branch_tasks, get_task_status, has_branch_tasks, run,
    shutdown_tasks, stop_branch, stop_task,
};
pub(crate) use tasks::{kill_from_host, renew_from_host, status_from_host};
use tasks::{pack_output, task_list, task_superseded};

pub(crate) mod io;
pub mod ledger;
mod output;
pub(crate) mod vfs_ops;
pub(crate) mod vm;

use crate::utc;
use crate::{
    App, Error, Result,
    id::{BranchId, HistoryId, MessageId},
    store::{Store, branch},
};

use crate::native_ops::{
    HostError, Reply,
    live::{self, LiveState, ProgressFingerprint},
};
pub(crate) use output::{Blocks, TASK_BYTES};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{
    runtime::Handle,
    sync::{Notify, oneshot, watch},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::task_tracker::TaskTrackerToken};
use vfs_ops::Observations;

pub(crate) const FRONT_WAIT: Duration = Duration::from_secs(90);
const WAIT_LIMIT: Duration = Duration::from_secs(3600);
const LEASE: Duration = Duration::from_secs(7200);
const WARNINGS: [Duration; 2] = [Duration::from_secs(3600), Duration::from_secs(900)];
const KILL_WAIT: Duration = Duration::from_secs(3);
const MAX_TASKS: usize = 256;
const MAX_BRANCH_TASKS: usize = 32;
const FOREGROUND_RESERVE_BRANCH: usize = 2;
const FOREGROUND_RESERVE_GLOBAL: usize = 16;

pub(crate) use crate::principal::task_media as media_principal;

pub struct Engine {
    pool: vm::Pool,
    vm_counts: Mutex<HashMap<BranchId, usize>>,
}
impl Engine {
    pub fn new(threads: usize) -> Result<Self> {
        Ok(Self {
            pool: vm::Pool::new(threads)?,
            vm_counts: Mutex::default(),
        })
    }

    pub fn js_threads(&self) -> usize {
        self.pool.threads()
    }
}

pub(crate) fn task_pool_stats(s: &Store) -> (usize, usize, usize, usize) {
    let active = s.runtime.tasks.len();
    let background = s.runtime.tasks.values().filter(|t| t.background).count();
    let foreground = active.saturating_sub(background);
    (active, foreground, background, MAX_TASKS)
}

pub(crate) fn io_slots_stats() -> (usize, usize) {
    vm::io_slots_stats()
}

pub struct Outcome {
    pub error: Option<String>,
    pub output: Blocks,
}
impl Outcome {
    fn failed(error: String) -> Self {
        Self {
            error: Some(error),
            output: Blocks::default(),
        }
    }
}
// A trigger has no Task entry. Count the VM until the worker finishes cleaning up,
// even if a hard pause has already released the step that submitted it.
struct VmSlot {
    engine: Arc<Engine>,
    bid: BranchId,
    _worker: TaskTrackerToken,
}
impl VmSlot {
    fn reserve(app: &App, bid: BranchId) -> std::result::Result<Self, String> {
        let max_global = MAX_TASKS + FOREGROUND_RESERVE_GLOBAL;
        let max_branch = MAX_BRANCH_TASKS + FOREGROUND_RESERVE_BRANCH;
        let mut counts = app.codemode.vm_counts.lock().unwrap();
        if counts.values().sum::<usize>() >= max_global
            || counts.get(&bid).copied().unwrap_or(0) >= max_branch
        {
            return Err("task capacity reached".into());
        }
        *counts.entry(bid).or_default() += 1;
        Ok(Self {
            engine: app.codemode.clone(),
            bid,
            _worker: app.workers.token(),
        })
    }
}
impl Drop for VmSlot {
    fn drop(&mut self) {
        let mut counts = self.engine.vm_counts.lock().unwrap();
        let count = counts.get_mut(&self.bid).expect("reserved VM slot");
        *count -= 1;
        if *count == 0 {
            counts.remove(&self.bid);
        }
    }
}

pub struct Job {
    _slot: VmSlot,
    pub code: String,
    pub cancel: CancellationToken,
    pub host: Host,
    pub done: oneshot::Sender<Outcome>,
}

#[derive(Clone)]
pub struct Host {
    delegation: Arc<crate::delegation::DelegationContext>,
    cap: crate::native_ops::CapabilityContext,
    directory_id: String,
    observations: Observations,
    trigger: bool,
    last_task_query: Arc<tokio::sync::Mutex<Option<Instant>>>,
    deadline: watch::Receiver<Instant>,
    executor: Handle,
}
impl Host {
    fn new(
        app: &App,
        call: &Call,
        directory_id: String,
        deadline: watch::Receiver<Instant>,
        cancel: CancellationToken,
        trigger: bool,
        observations: Observations,
    ) -> Self {
        Self {
            delegation: call.delegation.clone(),
            cap: crate::native_ops::CapabilityContext {
                live: Arc::default(),
                app: app.clone(),
                bid: call.bid,
                origin: call.id,
                cancel,
                streams: Arc::default(),
            },
            directory_id,
            observations,
            trigger,
            last_task_query: Arc::default(),
            deadline,
            executor: Handle::current(),
        }
    }
    pub async fn io(
        &self,
        op: String,
        args: Value,
        data: Option<Vec<u8>>,
    ) -> std::result::Result<Reply, HostError> {
        if self.cap.cancel.is_cancelled() || Instant::now() >= *self.deadline.borrow() {
            return Err("task stopped or expired".into());
        }
        io::execute(self, &op, args, data).await
    }
    pub async fn emit(&self, blocks: Blocks) -> std::result::Result<HistoryId, String> {
        if self.trigger {
            return Err("branch.emit is not available in trigger_code; return from trigger_code to finish waiting".into());
        }
        let bid = self.cap.bid;
        let origin = self.cap.origin;
        let worker = self.cap.app.clone();
        self.cap
            .app
            .db
            .call(move |s| {
                let task = s
                    .runtime
                    .tasks
                    .get(&origin)
                    .ok_or_else(|| Error::conflict("task no longer active"))?;
                if task.reason.is_some() || task.expired() || task.cancel.is_cancelled() {
                    return Err(Error::conflict("task stopped or expired"));
                }
                if task_superseded(&s.conn, s.reset_gen(bid), task)? {
                    return Err(Error::conflict("branch superseded or conflicted"));
                }
                if blocks.is_empty() {
                    return Err(Error::bad("empty event"));
                }
                emit_task_event(s, &worker, bid, origin, &blocks)
            })
            .await
            .map_err(|e| e.to_string())
    }
    pub async fn detach(&self, blocks: Blocks) -> std::result::Result<Value, String> {
        if self.trigger {
            return Err("task.detach is not available in trigger_code".into());
        }
        let bid = self.cap.bid;
        let origin = self.cap.origin;
        let worker = self.cap.app.clone();
        self.cap
            .app
            .db
            .call(move |s| {
                let task = s
                    .runtime
                    .tasks
                    .get(&origin)
                    .ok_or_else(|| Error::conflict("task no longer active"))?;
                if s.runtime.closing
                    || task.reason.is_some()
                    || task.expired()
                    || task.cancel.is_cancelled()
                    || task.step_hard.is_cancelled()
                {
                    return Err(Error::conflict("task stopped or expired"));
                }
                if task_superseded(&s.conn, s.reset_gen(bid), task)? {
                    return Err(Error::conflict("branch superseded or conflicted"));
                }
                if task.background {
                    let mut reply = json!({
                        "id": origin.task_id(),
                        "status": "background",
                        "already_detached": true,
                    });
                    if !blocks.is_empty() {
                        reply["event_id"] =
                            json!(emit_task_event(s, &worker, bid, origin, &blocks)?);
                    }
                    return Ok(reply);
                }
                let (bg_total, bg_branch) = background_task_counts(s, bid);
                if bg_total >= MAX_TASKS || bg_branch >= MAX_BRANCH_TASKS {
                    return Err(Error::conflict("background task capacity reached"));
                }
                let receipt_summary = task.receipt_summary();
                let origin_call = task.origin.clone();
                let saved = task.observations.clone().deliver(s, |tx, reads| {
                    if ledger::tool_id(tx, bid, origin)?.is_some() {
                        return Err(Error::conflict("task call already settled"));
                    }
                    if blocks.is_empty() {
                        return origin_call.save(
                            tx,
                            &Value::String(receipt_summary.to_string()),
                            true,
                            reads,
                        );
                    }
                    let (parts, observations) =
                        ledger::materialize(tx, origin, blocks.with_preview_text(), reads, 1023)?;
                    origin_call.save(
                        tx,
                        &pack_output(receipt_summary, parts),
                        true,
                        &observations,
                    )
                })?;
                let task = s
                    .runtime
                    .tasks
                    .get_mut(&origin)
                    .expect("task checked above");
                task.background = true;
                task.delivered();
                task.changed.notify_one();
                notice(s, bid, saved);
                Ok(json!({
                    "id": origin.task_id(),
                    "status": "background",
                    "already_detached": false,
                }))
            })
            .await
            .map_err(|e| e.to_string())
    }
}

#[derive(Clone)]
pub struct Call {
    pub delegation: Arc<crate::delegation::DelegationContext>,
    pub bid: BranchId,
    pub id: MessageId,
    pub call: String,
}
impl Call {
    fn save(
        &self,
        tx: &mut crate::store::DbTx<'_>,
        output: &Value,
        background: bool,
        observations: &[crate::graph::Observation],
    ) -> Result<HistoryId> {
        ledger::save_tool(tx, self, output, background, observations)
    }
    pub fn reply(&self, store: &mut Store, body: Value) -> Result<()> {
        let id =
            store.transaction(|tx| self.save(tx, &Value::String(body.to_string()), false, &[]))?;
        notice(store, self.bid, id);
        Ok(())
    }
}
fn emit_task_event(
    s: &mut Store,
    worker: &App,
    bid: BranchId,
    origin: MessageId,
    blocks: &Blocks,
) -> Result<HistoryId> {
    let task = &s.runtime.tasks[&origin];
    let now = Instant::now();
    // Burst of eight events; regain one token every second.
    let tokens = (task.tokens + now.duration_since(task.refilled).as_secs_f64()).min(8.0);
    if tokens < 1.0 || ledger::pending_messages(&s.conn, bid)? >= 128 {
        return Err(Error::conflict(
            "backpressure: event rate or branch queue limit reached",
        ));
    }
    let id = task.observations.clone().deliver(s, |tx, reads| {
        ledger::message(tx, bid, origin, blocks.view(), reads)
    })?;
    let task = s
        .runtime
        .tasks
        .get_mut(&origin)
        .expect("task checked above");
    task.tokens = tokens - 1.0;
    task.refilled = now;
    event_saved(s, worker, bid, id, true);
    Ok(id)
}

fn background_task_counts(s: &Store, bid: BranchId) -> (usize, usize) {
    let mut total = 0;
    let mut branch_count = 0;
    for t in s.runtime.tasks.values().filter(|t| t.background) {
        total += 1;
        if t.origin.bid == bid {
            branch_count += 1;
        }
    }
    (total, branch_count)
}

fn notify_if_idle(s: &Store, bid: BranchId) {
    if s.runtime.run(bid).is_none()
        && !s.runtime.has_wake(bid)
        && !has_branch_tasks(s, bid)
        && let Ok(info) = branch(&s.conn, bid)
    {
        s.notify_status(bid, info.status.as_str(), &info.last_error, info.updated_at);
    }
}

fn notice(s: &mut Store, bid: BranchId, id: HistoryId) {
    s.wake_waiters(bid);
    if let Err(e) = s.item_saved(bid, id) {
        tracing::warn!(%bid, %id, error=%e, "item notification failed after commit");
    }
}
fn event_saved(s: &mut Store, app: &App, bid: BranchId, id: HistoryId, notify: bool) {
    notice(s, bid, id);
    if notify {
        s.register_wake(app, bid, id, crate::store::WakeSource::Task);
    }
}

struct KillWait {
    reply: oneshot::Sender<Value>,
    until: Instant,
}
pub struct Task {
    last_status_fingerprint: Option<ProgressFingerprint>,
    live: Arc<Mutex<LiveState>>,
    origin: Call,
    observations: Observations,
    branch_reset_gen: u64,
    label: String,
    created: Instant,
    started_at: i64,
    deadline: watch::Sender<Instant>,
    warning: usize,
    background: bool,
    reason: Option<&'static str>,
    stop_error: Option<&'static str>,
    step_hard: CancellationToken,
    cancel: CancellationToken,
    changed: Arc<Notify>,
    foreground: Option<oneshot::Sender<()>>,
    kill: Option<KillWait>,
    tokens: f64,
    refilled: Instant,
}
impl Task {
    fn info(&self) -> Value {
        let deadline = *self.deadline.borrow();
        let expiry_ms = self
            .started_at
            .saturating_add(deadline.duration_since(self.created).as_millis() as i64);
        json!({
            "id": self.origin.id.task_id(),
            "label": self.label,
            "state": if self.reason.is_some() { "stopping" } else { "running" },
            "delivery": if self.background { "background" } else { "foreground" },
            "started_at": utc::format_rfc3339_ms(self.started_at),
            "expires_at": utc::format_rfc3339_ms(expiry_ms),
            "remaining_seconds": deadline.saturating_duration_since(Instant::now()).as_secs_f64().ceil() as u64
        })
    }
    fn expired(&self) -> bool {
        Instant::now() >= *self.deadline.borrow()
    }
    fn lease(&mut self, now: Instant, duration: Duration) {
        self.deadline.send_replace(now + duration);
        self.warning = WARNINGS.iter().take_while(|t| **t >= duration).count();
        self.changed.notify_one();
    }
    fn stop(&mut self, reason: &'static str) {
        if self.reason.is_none() {
            self.reason = Some(reason);
            self.cancel.cancel();
            self.changed.notify_one();
        }
    }
    fn receipt_summary(&self) -> Value {
        let mut body = self.info();
        body["delivery"] = json!("background");
        body["status"] = json!("background");
        body["message"] = json!(
            "Do independent work while this task runs. Call codemode_wait with {} to wait for its events or result in this turn (do not poll in another codemode call), or end your turn to hand control back—future task events and completion automatically wake an idle branch."
        );
        body
    }
    fn receipt(&self) -> Value {
        Value::String(self.receipt_summary().to_string())
    }
    fn delivered(&mut self) {
        if let Some(tx) = self.foreground.take() {
            let _ = tx.send(());
        }
    }
    fn next_timer(&self, closing: bool) -> Option<Instant> {
        let mut next = self.kill.as_ref().map(|k| k.until);
        if self.reason.is_none() {
            let lease =
                *self.deadline.borrow() - WARNINGS.get(self.warning).copied().unwrap_or_default();
            next = Some(next.map_or(lease, |t| t.min(lease)));
        }
        if self.can_detach(closing) {
            let due = self.created + FRONT_WAIT;
            next = Some(next.map_or(due, |t| t.min(due)));
        }
        next
    }
    fn can_detach(&self, closing: bool) -> bool {
        !closing && !self.background && !self.step_hard.is_cancelled()
    }
}
