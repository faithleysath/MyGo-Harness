pub(crate) mod files;
pub(crate) mod io;
pub mod ledger;
#[cfg(unix)]
mod lifeline;
mod live;
pub(crate) mod native;
mod output;
mod process;
#[cfg(unix)]
pub(crate) use lifeline::{Watcher, try_watcher};
#[cfg(unix)]
pub(crate) use process::{observe_exit, reap_group};
mod streams;
pub(crate) mod vfs_ops;
pub(crate) mod vm;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(crate) use windows::{JobProcess, spawn_stdio_in_job};

/// Internal daemon/service markers that must not leak into user commands spawned via `proc.exec`.
pub(crate) const STRIPPED_ENV: &[&str] = &[
    "MYGO_DAEMON_CHILD",
    "MYGO_SERVICE_CHILD",
    "MYGO_LAUNCHER_RESTART",
];

/// Non-interactive defaults for `proc.exec` (overridable via explicit `opts.env`).
const DEFAULT_NON_INTERACTIVE_ENV: &[(&str, &str)] = &[
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GCM_INTERACTIVE", "Never"),
    ("SSH_ASKPASS_REQUIRE", "never"),
];

use crate::utc;
use crate::{
    App, Error, Result,
    id::{BranchId, HistoryId, MessageId},
    store::{BranchStatus, Store, branch, pending_reason},
    tools::Script,
};
pub(crate) use live::{CommandGuard, CommandPreview, McpGuard, RemoteCommandProgress, Stream};
use live::{LiveState, ProgressFingerprint};
pub(crate) use output::{Blocks, TASK_BYTES};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    borrow::Cow,
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
pub(crate) use streams::{
    BoxFuture, ByteReader, ByteWriter, DirReader, Reservation as StreamReservation,
    Resource as StreamResource,
};
use tokio::{
    runtime::Handle,
    sync::{Notify, oneshot, watch},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::task_tracker::TaskTrackerToken};
use vfs_ops::Observations;

const FRONT_WAIT: Duration = Duration::from_secs(90);
const WAIT_LIMIT: Duration = Duration::from_secs(3600);
const LEASE: Duration = Duration::from_secs(7200);
const WARNINGS: [Duration; 2] = [Duration::from_secs(3600), Duration::from_secs(900)];
const KILL_WAIT: Duration = Duration::from_secs(3);
const MAX_TASKS: usize = 256;
const MAX_BRANCH_TASKS: usize = 32;
const FOREGROUND_RESERVE_BRANCH: usize = 2;
const FOREGROUND_RESERVE_GLOBAL: usize = 16;

pub(crate) fn media_principal(call: MessageId) -> String {
    format!("codemode:{call}")
}

pub struct Engine {
    pool: vm::Pool,
    home_dir: Option<PathBuf>,
    vm_counts: Mutex<HashMap<BranchId, usize>>,
    client: reqwest::Client,
}
impl Engine {
    pub fn new(threads: usize, client: reqwest::Client) -> Result<Self> {
        Ok(Self {
            pool: vm::Pool::new(threads)?,
            home_dir: std::env::home_dir().filter(|path| path.is_absolute()),
            vm_counts: Mutex::default(),
            client,
        })
    }

    pub(crate) fn home_dir(&self) -> Option<&Path> {
        self.home_dir.as_deref()
    }

    pub(crate) fn client(&self) -> &reqwest::Client {
        &self.client
    }

    pub fn js_threads(&self) -> usize {
        self.pool.threads()
    }
}

pub(crate) fn task_pool_stats(s: &Store) -> (usize, usize, usize, usize) {
    let active = s.tasks.len();
    let background = s.tasks.values().filter(|t| t.background).count();
    let foreground = active.saturating_sub(background);
    (active, foreground, background, MAX_TASKS)
}

pub(crate) fn io_slots_stats() -> (usize, usize) {
    vm::io_slots_stats()
}

#[derive(Debug)]
pub struct HostError {
    message: String,
    code: Option<Cow<'static, str>>,
}
impl HostError {
    pub(crate) fn coded(code: impl Into<Cow<'static, str>>, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: Some(code.into()),
        }
    }
    pub(crate) fn message(&self) -> &str {
        &self.message
    }
    pub(crate) fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }
    pub(super) fn context(mut self, context: String) -> Self {
        self.message = format!("{context}: {}", self.message);
        self
    }
}
impl From<String> for HostError {
    fn from(message: String) -> Self {
        Self {
            message,
            code: None,
        }
    }
}
impl From<&str> for HostError {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}
impl From<std::io::Error> for HostError {
    fn from(error: std::io::Error) -> Self {
        use std::io::ErrorKind::*;
        let code = match error.kind() {
            NotFound => "ENOENT",
            PermissionDenied => "EACCES",
            AlreadyExists => "EEXIST",
            NotADirectory => "ENOTDIR",
            IsADirectory => "EISDIR",
            DirectoryNotEmpty => "ENOTEMPTY",
            CrossesDevices => "EXDEV",
            ReadOnlyFilesystem => "EROFS",
            StorageFull => "ENOSPC",
            InvalidInput => "EINVAL",
            InvalidData => "EILSEQ",
            Unsupported => "ENOTSUP",
            FileTooLarge => "EFBIG",
            Interrupted => "EINTR",
            ResourceBusy => "EBUSY",
            QuotaExceeded => "EDQUOT",
            _ => "EIO",
        };
        Self {
            message: error.to_string(),
            code: Some(Cow::Borrowed(code)),
        }
    }
}

pub struct Reply {
    pub value: Value,
    pub data: Option<axum::body::Bytes>,
}
impl Reply {
    pub(crate) fn value(value: Value) -> Self {
        Self { value, data: None }
    }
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
    pub(crate) live: Arc<Mutex<LiveState>>,
    pub(crate) app: App,
    pub(crate) bid: BranchId,
    pub(crate) directory_id: String,
    pub(crate) origin: MessageId,
    observations: Observations,
    trigger: bool,
    last_task_query: Arc<tokio::sync::Mutex<Option<Instant>>>,
    deadline: watch::Receiver<Instant>,
    pub client: reqwest::Client,
    pub cancel: CancellationToken,
    pub executor: Handle,
    pub(crate) streams: Arc<streams::Streams>,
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
            live: Arc::default(),
            app: app.clone(),
            client: app.codemode.client.clone(),
            bid: call.bid,
            directory_id,
            origin: call.id,
            observations,
            trigger,
            last_task_query: Arc::default(),
            cancel,
            deadline,
            executor: Handle::current(),
            streams: Arc::default(),
        }
    }
    pub async fn io(
        &self,
        op: String,
        args: Value,
        data: Option<Vec<u8>>,
    ) -> std::result::Result<Reply, HostError> {
        if self.cancel.is_cancelled() || Instant::now() >= *self.deadline.borrow() {
            return Err("task stopped or expired".into());
        }
        io::execute(self, &op, args, data).await
    }
    pub async fn emit(&self, blocks: Blocks) -> std::result::Result<HistoryId, String> {
        if self.trigger {
            return Err("branch.emit is not available in trigger_code; return from trigger_code to finish waiting".into());
        }
        let bid = self.bid;
        let origin = self.origin;
        let worker = self.app.clone();
        self.app
            .db
            .call(move |s| {
                let task = s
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
        let bid = self.bid;
        let origin = self.origin;
        let worker = self.app.clone();
        self.app
            .db
            .call(move |s| {
                let task = s
                    .tasks
                    .get(&origin)
                    .ok_or_else(|| Error::conflict("task no longer active"))?;
                if s.closing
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
                let task = s.tasks.get_mut(&origin).expect("task checked above");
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
    let task = &s.tasks[&origin];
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
    let task = s.tasks.get_mut(&origin).expect("task checked above");
    task.tokens = tokens - 1.0;
    task.refilled = now;
    event_saved(s, worker, bid, id, true);
    Ok(id)
}

fn background_task_counts(s: &Store, bid: BranchId) -> (usize, usize) {
    let mut total = 0;
    let mut branch_count = 0;
    for t in s.tasks.values().filter(|t| t.background) {
        total += 1;
        if t.origin.bid == bid {
            branch_count += 1;
        }
    }
    (total, branch_count)
}

fn notify_if_idle(s: &Store, bid: BranchId) {
    if !s.active.contains_key(&bid)
        && !s.pending_wakes.contains_key(&bid)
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
    if notify
        && !s.closing
        && !s.active.contains_key(&bid)
        && s.presence.remote_owner(bid).is_none()
    {
        match s.pending_wakes.entry(bid) {
            std::collections::hash_map::Entry::Occupied(mut e) => e.get_mut().again = true,
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(crate::store::PendingWake {
                    ticket: id,
                    again: false,
                });
                s.refresh_local_presence(bid);
                app.wake(bid, id);
            }
        }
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

pub fn stop_branch(s: &mut Store, bid: BranchId) {
    for t in s.tasks.values_mut().filter(|t| t.origin.bid == bid) {
        t.stop("killed");
    }
}

pub fn has_branch_tasks(s: &Store, bid: BranchId) -> bool {
    s.task_counts.contains_key(&bid)
}

pub fn count_branch_tasks(s: &Store, bid: BranchId) -> usize {
    s.task_counts.get(&bid).copied().unwrap_or(0)
}

pub fn branch_tasks_snapshot(s: &Store, bid: BranchId, include_output: bool) -> Value {
    let mut tasks: Vec<_> = s.tasks.values().filter(|t| t.origin.bid == bid).collect();
    tasks.sort_unstable_by_key(|t| t.origin.id);
    Value::Array(
        tasks
            .into_iter()
            .map(|t| {
                let mut info = t.info();
                if include_output {
                    let snapshot = t.live.lock().unwrap().snapshot();
                    snapshot.write(&mut info, true);
                }
                info
            })
            .collect(),
    )
}

pub fn get_task_status(s: &Store, bid: BranchId, id: MessageId) -> Result<Option<Value>> {
    let val = full_status(s, bid, id)?;
    if val.get("status").and_then(Value::as_str) == Some("not_found") {
        Ok(None)
    } else {
        Ok(Some(val))
    }
}

pub fn stop_task(s: &mut Store, bid: BranchId, id: MessageId) -> Option<Value> {
    let task = s.tasks.get_mut(&id).filter(|t| t.origin.bid == bid)?;
    task.stop(if task.expired() { "expired" } else { "killed" });
    Some(json!({"id": id.task_id(), "status": "stopping"}))
}
pub fn shutdown_tasks(s: &mut Store, hard: bool) -> Result<()> {
    let mut paused = std::collections::BTreeSet::new();
    for t in s.tasks.values_mut() {
        if t.background || hard {
            t.stop("interrupted");
            if t.background {
                paused.insert(t.origin.bid);
            }
        }
        t.changed.notify_one();
    }
    for bid in paused {
        if branch(&s.conn, bid)?.status == BranchStatus::Idle {
            s.status(bid, "paused", "background task interrupted by shutdown")?;
        }
    }
    Ok(())
}

fn task_list(s: &Store, bid: BranchId) -> Value {
    branch_tasks_snapshot(s, bid, false)
}

fn full_status(s: &Store, bid: BranchId, id: MessageId) -> Result<Value> {
    if let Some(task) = owned(s, bid, id) {
        let mut info = task.info();
        let snapshot = task.live.lock().unwrap().snapshot();
        snapshot.write(&mut info, true);
        Ok(info)
    } else {
        ledger::task_status(&s.conn, bid, id, false)
    }
}

fn owned(s: &Store, bid: BranchId, id: MessageId) -> Option<&Task> {
    s.tasks.get(&id).filter(|t| t.origin.bid == bid)
}

pub(super) async fn status_from_host(
    host: &Host,
    id: MessageId,
) -> std::result::Result<Value, HostError> {
    let bid = host.bid;
    let trigger = host.trigger;
    host.app
        .db
        .call(move |s| {
            if trigger {
                return full_status(s, bid, id);
            }
            let Some(task) = owned(s, bid, id) else {
                return ledger::task_status(&s.conn, bid, id, true);
            };
            let mut info = task.info();
            let live = task.live.lock().unwrap();
            let fingerprint = live.fingerprint(
                task.reason.is_some(),
                task.background,
                *task.deadline.borrow(),
            );
            let unchanged = task.last_status_fingerprint.as_ref() == Some(&fingerprint);
            let snapshot = live.snapshot();
            drop(live);
            snapshot.write(&mut info, !unchanged);
            if unchanged {
                info["unchanged_since_last_status"] = json!(true);
                info["message"] = json!(
                    "No new output or state change since the last status check. Call codemode_wait ({} for completion/events, or with trigger_code for live output) instead of polling task.status."
                );
            } else {
                s.tasks.get_mut(&id).unwrap().last_status_fingerprint = Some(fingerprint);
            }
            Ok(info)
        })
        .await
        .map_err(|e| HostError::from(e.to_string()))
}

struct Wait {
    call: Call,
    start: Instant,
    has_trigger: bool,
    observations: Observations,
    hard: CancellationToken,
}

enum WaitPoll {
    Done,
    Cancel(Value),
    Listen {
        wake: watch::Receiver<u64>,
        soft: CancellationToken,
        had_tasks: bool,
    },
}

impl Wait {
    // The queue check, subscription and any winning result all use the SQLite thread.
    fn poll(
        &self,
        s: &mut Store,
        had_tasks: Option<bool>,
        running: bool,
        outcome: Option<Outcome>,
    ) -> Result<WaitPoll> {
        if self.hard.is_cancelled() {
            return Ok(WaitPoll::Done);
        }
        let bid = self.call.bid;
        let waited_ms = self.start.elapsed().as_millis();
        let control = s
            .active
            .get(&bid)
            .filter(|c| !s.closing && !c.soft.is_cancelled());
        let reply = if let Some(control) = control {
            if let Some(reason) = pending_reason(&s.conn, bid, &s.ceiling)? {
                let message = match reason {
                    "task_event" => "Queued task event(s) will be delivered in the next step.",
                    "user_message" => "Queued user message(s) will be delivered in the next step.",
                    _ => {
                        "Queued user message(s) and task event(s) will be delivered in the next step."
                    }
                };
                json!({
                    "status": "woke",
                    "reason": reason,
                    "waited_ms": if had_tasks.is_none() { 0 } else { waited_ms },
                    "message": message,
                })
            } else {
                let active = count_branch_tasks(s, bid);
                let has_tasks = active > 0 || ledger::starting_sibling(&s.conn, bid, self.call.id)?;
                if !has_tasks && had_tasks == Some(true) {
                    json!({"status":"woke", "reason":"no_active_tasks", "waited_ms":waited_ms})
                } else if !has_tasks && !self.has_trigger {
                    json!({"status":"error", "error":"no active codemode tasks in this branch"})
                } else if self.start.elapsed() >= WAIT_LIMIT {
                    json!({"status":"timeout", "waited_ms":waited_ms, "active_tasks":active})
                } else if let Some(outcome) = outcome {
                    self.save_trigger(s, outcome)?;
                    return Ok(WaitPoll::Done);
                } else {
                    let soft = control.soft.clone();
                    return Ok(WaitPoll::Listen {
                        wake: s.subscribe_wait(bid),
                        soft,
                        had_tasks: had_tasks.unwrap_or(has_tasks),
                    });
                }
            }
        } else {
            json!({"status":"interrupted", "reason":"branch pausing", "waited_ms":waited_ms})
        };
        if running {
            return Ok(WaitPoll::Cancel(reply));
        }
        self.call.reply(s, reply)?;
        Ok(WaitPoll::Done)
    }

    fn save_trigger(&self, s: &mut Store, outcome: Outcome) -> Result<()> {
        let bid = self.call.bid;
        let waited_ms = self.start.elapsed().as_millis();
        let id = self.observations.deliver(s, |tx, reads| {
            let too_large =
                outcome.error.is_none() && outcome.output.text_bytes() > output::MAX_TEXT_BYTES;
            let parts_in = if too_large {
                outcome.output.with_preview_text()
            } else {
                outcome.output.view()
            };
            let (parts, observations, error) = match ledger::materialize(tx, self.call.id, parts_in, reads, 1023) {
                Ok((parts, observations)) => (parts, observations, outcome.error),
                Err(e) if e.0.is_client_error() => (Vec::new(), reads.to_vec(), Some(e.1)),
                Err(e) => return Err(e),
            };
            let summary = match error {
                Some(error) => {
                    json!({"status":"error", "reason":"trigger_failed", "waited_ms":waited_ms, "error":error})
                }
                None if too_large => json!({
                    "status": "output_too_large",
                    "reason": "trigger",
                    "waited_ms": waited_ms,
                    "message": format!(
                        "Trigger succeeded. Text output ({} bytes) exceeded 256 KiB. The inline preview shows the head and tail. The full text is attached as codemode-output.txt.",
                        outcome.output.text_bytes()
                    ),
                }),
                None => json!({"status":"woke", "reason":"trigger", "waited_ms":waited_ms}),
            };
            let content = pack_output(summary, parts);
            self.call.save(tx, &content, false, &observations)
        })?;
        notice(s, bid, id);
        Ok(())
    }

    fn submit_trigger(
        &self,
        app: &App,
        directory_id: String,
        code: String,
        cancel: CancellationToken,
    ) -> std::result::Result<oneshot::Receiver<Outcome>, String> {
        let (_, lease) = watch::channel(self.start + WAIT_LIMIT);
        let slot = VmSlot::reserve(app, self.call.bid)?;
        let host = Host::new(
            app,
            &self.call,
            directory_id,
            lease,
            cancel.clone(),
            true,
            self.observations.clone(),
        );
        let (done, finish) = oneshot::channel();
        app.codemode.pool.submit(Job {
            _slot: slot,
            code,
            host,
            cancel,
            done,
        })?;
        Ok(finish)
    }
}

pub async fn wait(
    app: App,
    call: Call,
    mut code: Option<String>,
    hard: CancellationToken,
) -> Result<()> {
    let wait = Arc::new(Wait {
        call,
        start: Instant::now(),
        has_trigger: code.is_some(),
        observations: Observations::default(),
        hard: hard.clone(),
    });
    let deadline = wait.start + WAIT_LIMIT;
    let cancel = hard.child_token();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let mut had_tasks = None;
    let mut finish = None;
    let mut outcome = None;
    loop {
        let check = wait.clone();
        let running = finish.is_some();
        let result = outcome.take();
        let poll = app
            .db
            .call(move |s| check.poll(s, had_tasks, running, result))
            .await?;
        let (mut wake, soft) = match poll {
            WaitPoll::Done => return Ok(()),
            WaitPoll::Cancel(reply) => {
                cancel.cancel();
                tokio::select! {
                    biased;
                    _ = hard.cancelled() => return Ok(()),
                    _ = finish.take().expect("trigger running") => (),
                }
                return app
                    .db
                    .call(move |s| {
                        if hard.is_cancelled() {
                            Ok(())
                        } else {
                            wait.call.reply(s, reply)
                        }
                    })
                    .await;
            }
            WaitPoll::Listen {
                wake,
                soft,
                had_tasks: initial,
            } => {
                had_tasks = Some(initial);
                (wake, soft)
            }
        };
        if let Some(code) = code.take() {
            let bid_c = wait.call.bid;
            let directory_id = app
                .db
                .call(move |s| {
                    Ok(s.conn
                        .prepare_cached("SELECT directory_id FROM branches WHERE id=?1")?
                        .query_row([bid_c], |r| r.get::<_, String>(0))
                        .unwrap_or_default())
                })
                .await
                .unwrap_or_default();
            match wait.submit_trigger(&app, directory_id, code, cancel.clone()) {
                Ok(rx) => finish = Some(rx),
                Err(error) => {
                    outcome = Some(Outcome::failed(error));
                    continue;
                }
            }
        }
        tokio::select! {
            biased;
            _ = hard.cancelled() => return Ok(()),
            _ = soft.cancelled() => (),
            _ = tokio::time::sleep_until(deadline) => (),
            result = async {
                match &mut finish {
                    Some(rx) => rx.await,
                    None => std::future::pending().await,
                }
            } => {
                finish = None;
                outcome = Some(result.unwrap_or_else(|_| Outcome::failed("JS worker exited before delivering outcome".into())));
            }
            _ = wake.changed() => (),
        }
    }
}

pub(super) async fn renew_from_host(
    host: &Host,
    id: MessageId,
    seconds: u32,
) -> std::result::Result<Value, HostError> {
    if host.trigger {
        return Err("task.renew is not available in trigger_code".into());
    }
    if id == host.origin {
        return Err("a task cannot renew its own lease".into());
    }
    if !(1..=86400).contains(&seconds) {
        return Err("durationSeconds must be between 1 and 86400".into());
    }
    let bid = host.bid;
    host.app
        .db
        .call(move |s| {
            let Some(task) = owned(s, bid, id) else {
                return Ok(json!({"id": id.task_id(), "status": "not_active"}));
            };
            let now = Instant::now();
            if s.closing || task.reason.is_some() || now >= *task.deadline.borrow() {
                return Ok(json!({"status": "error", "error": "task is stopping or expired"}));
            }
            if task_superseded(&s.conn, s.reset_gen(bid), task)? {
                return Err(Error::conflict("branch superseded"));
            }
            let duration = Duration::from_secs(seconds.into());
            let expires_ms = task
                .started_at
                .saturating_add((now + duration - task.created).as_millis() as i64);
            let response = json!({
                "id": id.task_id(), "status": "renewed",
                "expires_at": utc::format_rfc3339_ms(expires_ms), "remaining_seconds": seconds
            });
            s.transaction(|tx| ledger::invalidate(tx, bid, id))?;
            s.tasks.get_mut(&id).unwrap().lease(now, duration);
            Ok(response)
        })
        .await
        .map_err(|e| HostError::from(e.to_string()))
}

pub(super) async fn kill_from_host(
    host: &Host,
    id: MessageId,
) -> std::result::Result<Value, HostError> {
    if host.trigger {
        return Err("task.kill is not available in trigger_code".into());
    }
    let bid = host.bid;
    let self_kill = id == host.origin;
    let (tx, rx) = oneshot::channel();
    let immediate = host
        .app
        .db
        .call(move |s| {
            let Some(task) = s.tasks.get_mut(&id).filter(|t| t.origin.bid == bid) else {
                return Ok(Some(json!({"id": id.task_id(), "status": "not_active"})));
            };
            if task.reason.is_some() || self_kill {
                if self_kill {
                    task.stop(if task.expired() { "expired" } else { "killed" });
                }
                return Ok(Some(json!({"id": id.task_id(), "status": "stopping"})));
            }
            task.stop(if task.expired() { "expired" } else { "killed" });
            task.kill = Some(KillWait {
                reply: tx,
                until: Instant::now() + KILL_WAIT,
            });
            Ok(None)
        })
        .await
        .map_err(|e| HostError::from(e.to_string()))?;
    if let Some(reply) = immediate {
        return Ok(reply);
    }
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        res = rx => match res {
            Ok(reply) => Ok(reply),
            Err(_) => Ok(json!({"id": id.task_id(), "status": "stopping"})),
        },
    }
}

pub async fn run(app: App, call: Call, script: Script, hard: CancellationToken) -> Result<()> {
    let (ack, wait) = oneshot::channel();
    let control = hard.clone();
    let db = app.db.clone();
    db.call(move |s| {
        if control.is_cancelled() {
            return Ok(());
        }
        if s.closing {
            return call.reply(s, json!({"status":"error","error":"daemon closing"}));
        }
        let (deleted, directory_id): (bool, String) = s
            .conn
            .prepare_cached("SELECT deleted, directory_id FROM branches WHERE id=?")?
            .query_row([call.bid], |r| {
                Ok((r.get::<_, bool>(0)?, r.get::<_, String>(1)?))
            })
            .unwrap_or((true, String::new()));
        if deleted {
            return call.reply(
                s,
                json!({"status":"error","error":"branch deleted or missing"}),
            );
        }
        let branch_reset_gen = s.reset_gen(call.bid);
        let now = Instant::now();
        let (deadline, lease) = watch::channel(now + LEASE);
        let cancel = CancellationToken::new();
        let id = call.id;
        let bid = call.bid;
        let changed = Arc::new(Notify::new());
        let slot = match VmSlot::reserve(&app, bid) {
            Ok(slot) => slot,
            Err(error) => return call.reply(s, json!({"status":"error","error":error})),
        };
        let host = Host::new(
            &app,
            &call,
            directory_id,
            lease,
            cancel.clone(),
            false,
            Observations::default(),
        );
        let task = Task {
            last_status_fingerprint: None,
            live: host.live.clone(),
            origin: call,
            observations: host.observations.clone(),
            branch_reset_gen,
            label: script.label,
            created: now,
            started_at: utc::now_ms(),
            deadline,
            warning: 0,
            background: false,
            reason: None,
            stop_error: None,
            step_hard: control,
            cancel: cancel.clone(),
            changed: changed.clone(),
            foreground: Some(ack),
            kill: None,
            tokens: 8.0,
            refilled: now,
        };
        let (done, finish) = oneshot::channel();
        if s.tasks.insert(id, task).is_none() {
            *s.task_counts.entry(bid).or_default() += 1;
        }
        s.refresh_local_presence(bid);
        s.wake_waiters(bid);
        let submitted = app.codemode.pool.submit(Job {
            _slot: slot,
            code: script.code,
            cancel,
            host,
            done,
        });
        let tracker = app.workers.clone();
        tracker.spawn(crate::delegation::inherit(supervise(
            app, id, changed, finish, submitted,
        )));
        Ok(())
    })
    .await?;
    // A hard pause may publish the existing "result unknown" while cleanup continues.
    tokio::select! {_=wait=>{},_=hard.cancelled()=>{}};
    Ok(())
}

fn task_superseded(conn: &Connection, reset_gen: u64, task: &Task) -> Result<bool> {
    if reset_gen != task.branch_reset_gen {
        return Ok(true);
    }
    let deleted: bool = conn
        .prepare_cached("SELECT coalesce((SELECT deleted FROM branches WHERE id=?1), 1) OR EXISTS(SELECT 1 FROM branch_heads WHERE branch_id=?1 LIMIT 1 OFFSET 1)")?
        .query_row([task.origin.bid], |r| r.get(0))?;
    Ok(deleted)
}

fn tick(s: &mut Store, app: &App, id: MessageId) -> Result<Option<Instant>> {
    let bid = s.tasks[&id].origin.bid;
    let cur_gen = s.reset_gen(bid);
    if task_superseded(&s.conn, cur_gen, &s.tasks[&id])? {
        s.tasks.get_mut(&id).unwrap().stop("superseded");
        return Ok(None);
    }
    let now = Instant::now();
    if s.tasks[&id].kill.as_ref().is_some_and(|k| now >= k.until) {
        let task = s.tasks.get_mut(&id).unwrap();
        let _ = task
            .kill
            .take()
            .unwrap()
            .reply
            .send(json!({"id": id.task_id(), "status": "stopping"}));
    }
    let can_detach = {
        let task = &s.tasks[&id];
        task.can_detach(s.closing) && now >= task.created + FRONT_WAIT
    };
    if can_detach {
        let (bg_total, bg_branch) = background_task_counts(s, bid);
        if bg_total >= MAX_TASKS || bg_branch >= MAX_BRANCH_TASKS {
            let task = s.tasks.get_mut(&id).unwrap();
            task.stop_error = Some("task capacity reached");
            task.stop("failed");
            return Ok(task.next_timer(s.closing));
        }
        let receipt = s.tasks[&id].receipt();
        let origin = s.tasks[&id].origin.clone();
        let saved = s.tasks[&id]
            .observations
            .clone()
            .deliver(s, |tx, reads| origin.save(tx, &receipt, true, reads))?;
        let task = s.tasks.get_mut(&id).unwrap();
        task.background = true;
        task.delivered();
        notice(s, bid, saved);
    }
    let task = s.tasks.get_mut(&id).unwrap();
    if task.expired() {
        task.stop("expired");
    }
    if task.reason.is_some() {
        return Ok(task.next_timer(s.closing));
    }
    let deadline = *task.deadline.borrow();
    let crossed = WARNINGS[task.warning..]
        .iter()
        .take_while(|t| now >= deadline - **t)
        .count();
    if crossed > 0 {
        let mut info = task.info();
        info["message"] = json!(
            "Lease expiring. Renew with task.renew(id, durationSeconds) or stop with task.kill(id) in codemode."
        );
        info["threshold_seconds"] = json!(WARNINGS[task.warning + crossed - 1].as_secs());
        let content = json!([{"type":"text","text":info.to_string()}]);
        let saved = s.transaction(|tx| {
            ledger::event(
                tx,
                bid,
                id,
                ledger::Event::LeaseWarning,
                &content,
                true,
                &[],
            )
        })?;
        s.tasks.get_mut(&id).unwrap().warning += crossed;
        event_saved(s, app, bid, saved, true);
    }
    Ok(s.tasks[&id].next_timer(s.closing))
}

async fn supervise(
    app: App,
    id: MessageId,
    changed: Arc<Notify>,
    mut finish: oneshot::Receiver<Outcome>,
    submitted: std::result::Result<(), String>,
) {
    let outcome = match submitted {
        Err(error) => Outcome::failed(error),
        Ok(()) => loop {
            let worker = app.clone();
            let timer = match app.db.call(move |s| tick(s, &worker, id)).await {
                Ok(timer) => timer,
                Err(e) => {
                    tracing::error!(%id, error=%e, "task timer transaction failed");
                    Some(Instant::now() + Duration::from_secs(1))
                }
            };
            let alarm = async {
                match timer {
                    Some(t) => tokio::time::sleep_until(t).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                outcome = &mut finish => break outcome.unwrap_or_else(|_| Outcome::failed("JS worker exited before delivering outcome".into())),
                _ = changed.notified() => (),
                _ = alarm => (),
            }
        },
    };
    let outcome = Arc::new(outcome);
    loop {
        let worker = app.clone();
        let result = outcome.clone();
        match app
            .db
            .call(move |s| complete(s, &worker, id, &result))
            .await
        {
            Ok(()) => break,
            Err(e) => {
                tracing::error!(%id, error=%e, "task result transaction failed");
                if app.stopping.is_cancelled() {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

fn pack_output(mut summary: Value, mut parts: Vec<Value>) -> Value {
    // An archive can occupy the last protocol slot. Its inline preview then
    // shares the summary's text part, keeping every file and its real index.
    if parts.len() == 1024 {
        let preview = parts
            .iter()
            .position(|part| part["type"] == "text")
            .expect("archived output has a text preview");
        summary["output"] = parts.remove(preview)["text"].take();
    }
    parts.insert(0, json!({"type": "text", "text": summary.to_string()}));
    Value::Array(parts)
}

fn remove_task(s: &mut Store, id: MessageId) -> Task {
    let task = s.tasks.remove(&id).unwrap();
    let bid = task.origin.bid;
    let count = s.task_counts.get_mut(&bid).expect("registered task count");
    *count -= 1;
    if *count == 0 {
        s.task_counts.remove(&bid);
    }
    task
}

fn complete(s: &mut Store, app: &App, id: MessageId, result: &Outcome) -> Result<()> {
    let (bid, cur_gen) = {
        let task = &s.tasks[&id];
        (task.origin.bid, s.reset_gen(task.origin.bid))
    };
    let superseded = task_superseded(&s.conn, cur_gen, &s.tasks[&id])?;
    if superseded {
        let mut task = remove_task(s, id);
        s.refresh_local_presence(bid);
        notify_if_idle(s, bid);
        s.wake_waiters(bid);
        task.delivered();
        if let Some(k) = task.kill {
            let _ = k
                .reply
                .send(json!({"id": id.task_id(), "status": "not_active"}));
        }
        return Ok(());
    }
    let (kill_reply, saved) = {
        let task = &s.tasks[&id];
        let origin = task.origin.clone();
        let background = task.background;
        let has_kill = task.kill.is_some();
        let err_msg = task
            .stop_error
            .map(str::to_owned)
            .or_else(|| result.error.clone());
        let mut status = task.reason.unwrap_or_else(|| {
            if task.expired() {
                "expired"
            } else if err_msg.is_some() {
                "failed"
            } else {
                "succeeded"
            }
        });
        let duration_ms = task.created.elapsed().as_millis();
        let mut output_notice = None;
        let parts = if result.output.text_bytes() > output::MAX_TEXT_BYTES {
            if err_msg.is_some() {
                result.output.with_preview_text()
            } else if background {
                result.output.view()
            } else {
                if task.reason.is_none() {
                    status = "output_too_large";
                }
                output_notice = Some(format!(
                    "Script succeeded. Text output ({} bytes) exceeded 256 KiB. The inline preview shows the head and tail. The full text is attached as codemode-output.txt.",
                    result.output.text_bytes()
                ));
                result.output.with_preview_text()
            }
        } else {
            result.output.view()
        };
        task.observations.clone().deliver(s, |tx, reads| {
            // A hard pause can settle the original call while the VM is still being reclaimed.
            let original_pending = !background && ledger::tool_id(tx, bid, id)?.is_none();
            let mut summary = json!({
                "id": id.task_id(),
                "status": status,
                "duration_ms": duration_ms,
            });
            if let Some(e) = &err_msg {
                summary["error"] = json!(e);
            }
            if let Some(msg) = &output_notice {
                summary["message"] = json!(msg);
            }
            let materialized = if !result.output.is_empty()
                && (background || original_pending || has_kill)
            {
                ledger::materialize(tx, id, parts, reads, 1023)
            } else {
                Ok((Vec::new(), reads.to_vec()))
            };
            let (parts, observations) = match materialized {
                Ok(result) => result,
                Err(e) if e.0.is_client_error() => {
                    if matches!(status, "succeeded" | "output_too_large") {
                        summary["status"] = json!("failed");
                    }
                    summary["error"] = json!(e.1);
                    (Vec::new(), reads.to_vec())
                }
                Err(e) => return Err(e),
            };
            if summary["status"] == "succeeded"
                && summary.get("error").is_none()
                && parts.is_empty()
            {
                summary["hint"] = json!(
                    "Script returned undefined with no console output; use return or console.log to emit a result."
                );
            }
            let kill_reply =
                has_kill.then(|| ledger::completed_status_view(id, &summary, &parts));
            let mut saved = Vec::with_capacity(2);
            let content = pack_output(summary, parts);
            if background {
                let notify = !has_kill;
                let completed = ledger::event(tx, bid, id, ledger::Event::Completed, &content, notify, &observations)?;
                saved.push((completed, notify));
            } else if original_pending {
                saved.push((origin.save(tx, &content, false, &observations)?, false));
            } else {
                ledger::invalidate(tx, bid, id)?;
            }
            Ok((kill_reply, saved))
        })?
    };
    let mut task = remove_task(s, id);
    s.wake_waiters(bid);
    task.delivered();
    if let Some(k) = task.kill {
        let _ = k.reply.send(kill_reply.expect("kill_reply built"));
    }
    for (item, wake) in saved {
        event_saved(s, app, bid, item, wake);
    }
    s.refresh_local_presence(bid);
    notify_if_idle(s, bid);
    Ok(())
}
