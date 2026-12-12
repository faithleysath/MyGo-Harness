use super::{
    Call, Delivery, FRONT_WAIT, KILL_WAIT, KillWait, LEASE, MAX_BRANCH_TASKS, MAX_TASKS,
    Observations, TOOL_RESULT_TEXT_BYTES, Task, TaskPermit, TaskProgress, WARNINGS,
    background_task_counts, event_saved, ledger, notice, notify_if_idle, pack_output,
};
use crate::{
    Error, Result,
    id::{BranchId, MessageId},
    store::{BranchStatus, Db, Store, WakeDispatch, branch},
    utc,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{Notify, oneshot, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

pub(crate) struct TaskLaunch {
    pub directory_id: String,
    pub lease: watch::Receiver<Instant>,
    pub cancel: CancellationToken,
    pub observations: Observations,
    pub changed: Arc<Notify>,
    pub slot: TaskPermit,
}

impl Db {
    pub(crate) async fn list_tasks(&self, bid: BranchId, include_output: bool) -> Result<Value> {
        self.call(move |s| {
            branch(&s.conn, bid)?;
            Ok(branch_tasks_snapshot(s, bid, include_output))
        })
        .await
    }

    pub(crate) async fn get_task(&self, bid: BranchId, tid: &str) -> Result<Value> {
        let id = MessageId::from_task_id(tid).map_err(Error::bad)?;
        self.call(move |s| {
            branch(&s.conn, bid)?;
            let value = full_status(s, bid, id)?;
            if value["status"] == "not_found" {
                return Err(Error::not_found("unknown codemode task in this branch"));
            }
            Ok(value)
        })
        .await
    }

    pub(crate) async fn kill_task(&self, bid: BranchId, tid: &str) -> Result<Value> {
        let id = MessageId::from_task_id(tid).map_err(Error::bad)?;
        self.call(move |s| {
            branch(&s.conn, bid)?;
            stop_task(s, bid, id).ok_or_else(|| Error::not_found("task is not active"))
        })
        .await
    }

    pub(crate) async fn list_live_tasks(&self, bid: BranchId) -> Result<Value> {
        self.call(move |s| Ok(branch_tasks_snapshot(s, bid, false)))
            .await
    }
    pub(crate) async fn task_status(
        &self,
        bid: BranchId,
        id: MessageId,
        trigger: bool,
    ) -> Result<Value> {
        self.call(move |s| {
            if trigger {
                return full_status(s, bid, id);
            }
            let Some(task) = s.runtime.tasks.get_mut(&id).filter(|t| t.origin.bid == bid) else {
                return ledger::task_status(&s.conn, bid, id, true);
            };
            let mut info = task.info();
            let unchanged = task.live.status(
                &mut info, task.reason.is_some(), task.background, *task.deadline.borrow(),
            );
            if unchanged {
                info["unchanged_since_last_status"] = json!(true);
                info["message"] = json!(
                    "No new output or state change since the last status check. Call codemode_wait ({} for completion/events, or with trigger_code for live output) instead of polling task.status."
                );
            }
            Ok(info)
        })
        .await
    }
    pub(crate) async fn renew_task(
        &self,
        bid: BranchId,
        id: MessageId,
        seconds: u32,
    ) -> Result<Value> {
        self.call(move |s| {
            let Some(task) = owned(s, bid, id) else {
                return Ok(json!({"id": id.task_id(), "status": "not_active"}));
            };
            let now = Instant::now();
            if s.runtime.closing || task.reason.is_some() || now >= *task.deadline.borrow() {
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
            s.runtime.tasks.get_mut(&id).unwrap().lease(now, duration);
            Ok(response)
        })
        .await
    }
    pub(crate) async fn stop_and_wait(
        &self,
        bid: BranchId,
        id: MessageId,
        self_kill: bool,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        let (tx, rx) = oneshot::channel();
        let immediate = self
            .call(move |s| {
                let Some(task) = s.runtime.tasks.get_mut(&id).filter(|t| t.origin.bid == bid)
                else {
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
            .await?;
        if let Some(reply) = immediate {
            return Ok(reply);
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::conflict("cancelled")),
            res = rx => match res {
                Ok(reply) => Ok(reply),
                Err(_) => Ok(json!({"id": id.task_id(), "status": "stopping"})),
            },
        }
    }

    pub(crate) async fn start_task(
        &self,
        call: Call,
        label: String,
        hard: CancellationToken,
        live: Box<dyn TaskProgress>,
        dispatch: impl FnOnce(&Call, TaskLaunch) + Send + 'static,
    ) -> Result<oneshot::Receiver<()>> {
        let (ack, wait) = oneshot::channel();
        self.call(move |s| {
            if hard.is_cancelled() {
                return Ok(());
            }
            if s.runtime.closing {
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
            let slot = match s.runtime.capacity.reserve(bid) {
                Ok(slot) => slot,
                Err(error) => return call.reply(s, json!({"status":"error","error":error})),
            };
            let observations = Observations::default();
            let task = Task {
                live,
                origin: call,
                observations: observations.clone(),
                branch_reset_gen,
                label,
                created: now,
                started_at: utc::now_ms(),
                deadline,
                warning: 0,
                background: false,
                reason: None,
                stop_error: None,
                step_hard: hard,
                cancel: cancel.clone(),
                changed: changed.clone(),
                foreground: Some(ack),
                kill: None,
                tokens: 8.0,
                refilled: now,
            };
            if s.runtime.tasks.insert(id, task).is_none() {
                *s.runtime.task_counts.entry(bid).or_default() += 1;
            }
            s.refresh_local_presence(bid);
            s.wake_waiters(bid);
            // A registered task must acquire its supervisor even if the caller stopped waiting.
            dispatch(
                &s.runtime.tasks[&id].origin,
                TaskLaunch {
                    directory_id,
                    lease,
                    cancel,
                    observations,
                    changed,
                    slot,
                },
            );
            Ok(())
        })
        .await?;
        Ok(wait)
    }

    pub(crate) async fn tick_task(
        &self,
        id: MessageId,
        dispatch: WakeDispatch,
    ) -> Result<Option<Instant>> {
        self.call(move |s| tick(s, &dispatch, id)).await
    }
    pub(crate) async fn complete_task(
        &self,
        id: MessageId,
        dispatch: WakeDispatch,
        result: Arc<Delivery>,
    ) -> Result<()> {
        self.call(move |s| complete(s, &dispatch, id, &result))
            .await
    }
}
fn branch_tasks_snapshot(s: &Store, bid: BranchId, include_output: bool) -> Value {
    let mut tasks: Vec<_> = s
        .runtime
        .tasks
        .values()
        .filter(|t| t.origin.bid == bid)
        .collect();
    tasks.sort_unstable_by_key(|t| t.origin.id);
    Value::Array(
        tasks
            .into_iter()
            .map(|t| {
                let mut info = t.info();
                if include_output {
                    t.live.snapshot(&mut info);
                }
                info
            })
            .collect(),
    )
}

fn stop_task(s: &mut Store, bid: BranchId, id: MessageId) -> Option<Value> {
    let task = s
        .runtime
        .tasks
        .get_mut(&id)
        .filter(|t| t.origin.bid == bid)?;
    task.stop(if task.expired() { "expired" } else { "killed" });
    Some(json!({"id": id.task_id(), "status": "stopping"}))
}
pub(in crate::store) fn shutdown_tasks(s: &mut Store, hard: bool) -> Result<()> {
    let mut paused = std::collections::BTreeSet::new();
    for t in s.runtime.tasks.values_mut() {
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

fn full_status(s: &Store, bid: BranchId, id: MessageId) -> Result<Value> {
    if let Some(task) = owned(s, bid, id) {
        let mut info = task.info();
        task.live.snapshot(&mut info);
        Ok(info)
    } else {
        ledger::task_status(&s.conn, bid, id, false)
    }
}

fn owned(s: &Store, bid: BranchId, id: MessageId) -> Option<&Task> {
    s.runtime.tasks.get(&id).filter(|t| t.origin.bid == bid)
}

pub(super) fn task_superseded(conn: &Connection, reset_gen: u64, task: &Task) -> Result<bool> {
    if reset_gen != task.branch_reset_gen {
        return Ok(true);
    }
    let deleted: bool = conn
        .prepare_cached("SELECT coalesce((SELECT deleted FROM branches WHERE id=?1), 1) OR EXISTS(SELECT 1 FROM branch_heads WHERE branch_id=?1 LIMIT 1 OFFSET 1)")?
        .query_row([task.origin.bid], |r| r.get(0))?;
    Ok(deleted)
}

fn tick(s: &mut Store, dispatch: &WakeDispatch, id: MessageId) -> Result<Option<Instant>> {
    let bid = s.runtime.tasks[&id].origin.bid;
    let cur_gen = s.reset_gen(bid);
    if task_superseded(&s.conn, cur_gen, &s.runtime.tasks[&id])? {
        s.runtime.tasks.get_mut(&id).unwrap().stop("superseded");
        return Ok(None);
    }
    let now = Instant::now();
    if s.runtime.tasks[&id]
        .kill
        .as_ref()
        .is_some_and(|k| now >= k.until)
    {
        let task = s.runtime.tasks.get_mut(&id).unwrap();
        let _ = task
            .kill
            .take()
            .unwrap()
            .reply
            .send(json!({"id": id.task_id(), "status": "stopping"}));
    }
    let can_detach = {
        let task = &s.runtime.tasks[&id];
        task.can_detach(s.runtime.closing) && now >= task.created + FRONT_WAIT
    };
    if can_detach {
        let (bg_total, bg_branch) = background_task_counts(s, bid);
        if bg_total >= MAX_TASKS || bg_branch >= MAX_BRANCH_TASKS {
            let task = s.runtime.tasks.get_mut(&id).unwrap();
            task.stop_error = Some("task capacity reached");
            task.stop("failed");
            return Ok(task.next_timer(s.runtime.closing));
        }
        let receipt = s.runtime.tasks[&id].receipt();
        let origin = s.runtime.tasks[&id].origin.clone();
        let saved = s.runtime.tasks[&id]
            .observations
            .clone()
            .deliver(s, |tx, reads| origin.save(tx, &receipt, true, reads))?;
        let task = s.runtime.tasks.get_mut(&id).unwrap();
        task.background = true;
        task.delivered();
        notice(s, bid, saved);
    }
    let task = s.runtime.tasks.get_mut(&id).unwrap();
    if task.expired() {
        task.stop("expired");
    }
    if task.reason.is_some() {
        return Ok(task.next_timer(s.runtime.closing));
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
        s.runtime.tasks.get_mut(&id).unwrap().warning += crossed;
        event_saved(s, dispatch, bid, saved, true);
    }
    Ok(s.runtime.tasks[&id].next_timer(s.runtime.closing))
}

fn remove_task(s: &mut Store, id: MessageId) -> Task {
    let task = s.runtime.tasks.remove(&id).unwrap();
    let bid = task.origin.bid;
    let count = s
        .runtime
        .task_counts
        .get_mut(&bid)
        .expect("registered task count");
    *count -= 1;
    if *count == 0 {
        s.runtime.task_counts.remove(&bid);
    }
    task
}

fn complete(
    s: &mut Store,
    dispatch: &WakeDispatch,
    id: MessageId,
    result: &Delivery,
) -> Result<()> {
    let (bid, cur_gen) = {
        let task = &s.runtime.tasks[&id];
        (task.origin.bid, s.reset_gen(task.origin.bid))
    };
    let superseded = task_superseded(&s.conn, cur_gen, &s.runtime.tasks[&id])?;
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
        let task = &s.runtime.tasks[&id];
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
        let parts = if result.output.text_bytes > TOOL_RESULT_TEXT_BYTES {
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
                    result.output.text_bytes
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
        event_saved(s, dispatch, bid, item, wake);
    }
    s.refresh_local_presence(bid);
    notify_if_idle(s, bid);
    Ok(())
}
