mod control;
mod ledger;
mod wait;
mod workspace;
use super::{Db, Store, WakeDispatch, branch};
use crate::{
    Error, Result,
    blobs::{self, PreparedBlob},
};
use bytes::Bytes;
pub use control::TaskLaunch;
pub(super) use control::shutdown_tasks;
use control::task_superseded;
pub(super) use ledger::recover;
use mygo_base::utc;
use mygo_tools::{
    limits::{FRONT_WAIT, TOOL_RESULT_TEXT_BYTES},
    output::{Output, OutputBlob},
};
use mygo_trust::delegation::DelegationContext;
use mygo_types::id::{BranchId, HistoryId, MessageId};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, SemaphorePermit, oneshot, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
pub use wait::{WAIT_LIMIT, Wait, WaitPoll};
pub use workspace::{Observations, TaskWrite};

const LEASE: Duration = Duration::from_secs(7200);
const WARNINGS: [Duration; 2] = [Duration::from_secs(3600), Duration::from_secs(900)];
const KILL_WAIT: Duration = Duration::from_secs(3);
const MAX_TASKS: usize = 256;
const MAX_BRANCH_TASKS: usize = 32;
const FOREGROUND_RESERVE_BRANCH: usize = 2;
const FOREGROUND_RESERVE_GLOBAL: usize = 16;

impl OutputBlob for PreparedBlob {
    fn prepare(bytes: Bytes) -> std::result::Result<Self, String> {
        blobs::prepare_on_worker(bytes).map_err(|e| e.to_string())
    }

    fn valid_mime(kind: &str, mime: &str) -> bool {
        crate::mime_types::any_concrete_mime(mime)
            .is_ok_and(|m| kind == "file" || m.type_().as_str() == kind)
    }
}

/// Keep the output budget charged until the last receipt attempt releases the data.
pub struct Delivery {
    error: Option<String>,
    output: Output<PreparedBlob>,
    _budget: Option<SemaphorePermit<'static>>,
}
impl Delivery {
    pub fn new(
        (output, budget): (Output<PreparedBlob>, Option<SemaphorePermit<'static>>),
        error: Option<String>,
    ) -> Self {
        Self {
            output,
            error,
            _budget: budget,
        }
    }
    async fn hydrate(&self, db: &Db, origin: MessageId) -> Result<()> {
        if !db.presence.has_null_attachments() {
            return Ok(());
        }
        use mygo_tools::output::Part;
        let mut sources = Vec::new();
        for part in &self.output.parts {
            let source = match part {
                Part::VfsRef { kind, vfs_path } => json!({"type":kind,"vfs_path":vfs_path}),
                Part::EntryRef {
                    kind,
                    entry_id,
                    revision_id,
                } => {
                    let mut p = json!({"type":kind,"entry_id":entry_id});
                    if let Some(rev) = revision_id {
                        p["revision_id"] = json!(rev);
                    }
                    p
                }
                Part::BlobRef {
                    kind,
                    owner_kind,
                    owner_id,
                    slot,
                    ..
                } => {
                    json!({"type":kind,"source":{"owner_kind":owner_kind,"owner_id":owner_id,"slot":slot}})
                }
                _ => continue,
            };
            sources.push(source);
        }
        if sources.is_empty() {
            return Ok(());
        }
        let principal = super::principal::task_media(origin);
        let parts = db
            .call(move |s| crate::media::input_parts(&s.conn, &sources, &principal))
            .await?;
        db.hydrate_missing(parts).await
    }

    fn blocks(&self) -> &Output<PreparedBlob> {
        &self.output
    }
}

// A trigger has no Task entry. Count the VM until the worker finishes cleaning up,
// even if a hard pause has already released the step that submitted it.
#[derive(Clone, Default)]
pub(super) struct Capacity(Arc<Mutex<HashMap<BranchId, usize>>>);
pub struct TaskPermit {
    capacity: Capacity,
    bid: BranchId,
}
impl Capacity {
    fn reserve(&self, bid: BranchId) -> std::result::Result<TaskPermit, String> {
        let max_global = MAX_TASKS + FOREGROUND_RESERVE_GLOBAL;
        let max_branch = MAX_BRANCH_TASKS + FOREGROUND_RESERVE_BRANCH;
        let mut counts = self.0.lock().unwrap();
        if counts.values().sum::<usize>() >= max_global
            || counts.get(&bid).copied().unwrap_or(0) >= max_branch
        {
            return Err("task capacity reached".into());
        }
        *counts.entry(bid).or_default() += 1;
        Ok(TaskPermit {
            capacity: self.clone(),
            bid,
        })
    }
}
impl Drop for TaskPermit {
    fn drop(&mut self) {
        let mut counts = self.capacity.0.lock().unwrap();
        let count = counts.get_mut(&self.bid).expect("reserved VM slot");
        *count -= 1;
        if *count == 0 {
            counts.remove(&self.bid);
        }
    }
}

/// Only the executor knows how to take a live snapshot or fingerprint host progress.
pub trait TaskProgress: Send {
    fn snapshot(&self, info: &mut Value);
    fn status(
        &mut self,
        info: &mut Value,
        stopping: bool,
        background: bool,
        deadline: Instant,
    ) -> bool;
}

struct KillWait {
    reply: oneshot::Sender<Value>,
    until: Instant,
}
pub(super) struct Task {
    live: Box<dyn TaskProgress>,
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

#[derive(Clone)]
pub struct Call {
    pub delegation: Arc<DelegationContext>,
    pub bid: BranchId,
    pub id: MessageId,
    pub call: String,
}
impl Call {
    pub(crate) fn save(
        &self,
        tx: &mut crate::store::DbTx<'_>,
        output: &Value,
        background: bool,
        observations: &[crate::graph::Observation],
    ) -> Result<HistoryId> {
        ledger::save_tool(tx, self, output, background, observations)
    }
    fn reply(&self, store: &mut Store, body: Value) -> Result<()> {
        let id =
            store.transaction(|tx| self.save(tx, &Value::String(body.to_string()), false, &[]))?;
        notice(store, self.bid, id);
        Ok(())
    }
}

impl Store {
    pub(crate) fn task_count(&self, bid: BranchId) -> usize {
        self.runtime.task_counts.get(&bid).copied().unwrap_or(0)
    }
    pub(crate) fn task_pool_stats(&self) -> (usize, usize, usize, usize) {
        let active = self.runtime.tasks.len();
        let background = self.runtime.tasks.values().filter(|t| t.background).count();
        let foreground = active.saturating_sub(background);
        (active, foreground, background, MAX_TASKS)
    }

    pub(super) fn stop_branch_tasks(&mut self, bid: BranchId) {
        for task in self
            .runtime
            .tasks
            .values_mut()
            .filter(|t| t.origin.bid == bid)
        {
            task.stop("killed");
        }
    }
}

impl Db {
    pub async fn reply_tool(&self, call: Call, hard: CancellationToken, body: Value) -> Result<()> {
        self.call(move |s| {
            if hard.is_cancelled() {
                Ok(())
            } else {
                call.reply(s, body)
            }
        })
        .await
    }
    pub async fn emit_task(
        &self,
        bid: BranchId,
        origin: MessageId,
        delivery: Delivery,
        dispatch: WakeDispatch,
    ) -> Result<HistoryId> {
        delivery.hydrate(self, origin).await?;
        self.call(move |s| {
            let blocks = delivery.blocks();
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
            emit_task_event(s, &dispatch, bid, origin, blocks)
        })
        .await
    }
    pub async fn detach_task(
        &self,
        bid: BranchId,
        origin: MessageId,
        delivery: Delivery,
        dispatch: WakeDispatch,
    ) -> Result<Value> {
        delivery.hydrate(self, origin).await?;
        self.call(move |s| {
            let blocks = delivery.blocks();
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
                    reply["event_id"] = json!(emit_task_event(s, &dispatch, bid, origin, blocks)?);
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
    }
}
fn emit_task_event(
    s: &mut Store,
    dispatch: &WakeDispatch,
    bid: BranchId,
    origin: MessageId,
    blocks: &Output<PreparedBlob>,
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
    event_saved(s, dispatch, bid, id, true);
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
        && s.task_count(bid) == 0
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
fn event_saved(s: &mut Store, dispatch: &WakeDispatch, bid: BranchId, id: HistoryId, notify: bool) {
    notice(s, bid, id);
    if notify {
        s.register_wake(dispatch, bid, id, crate::store::WakeSource::Task);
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
