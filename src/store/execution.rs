use super::{BranchStatus, Control, Db, DbTx, RunInput, Store, branch};
use crate::{
    Error, Result, calls,
    graph::loop_guard,
    id::{BranchId, MessageId, RunId},
    plans::Frozen,
};
use mygo_model::Report;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

// Keep the upstream report available for error accounting if the local write rolls back.
#[derive(Clone)]
pub(crate) struct DeferredReport(Arc<Mutex<Report>>);
impl DeferredReport {
    pub(crate) fn new(report: Report) -> Self {
        Self(Arc::new(Mutex::new(report)))
    }
}

pub(crate) struct CommitStep {
    pub call_id: RunId,
    pub current_head: Option<MessageId>,
    pub tools: bool,
    pub final_item: Option<Value>,
    pub final_report: Option<DeferredReport>,
    pub finished_at: i64,
}

pub(crate) enum CallOutcome<'a> {
    Ok,
    Cancelled,
    Error(&'a str),
}

pub(crate) enum StepOutcome {
    Continue,
    Stopped,
}

struct StepReceipt {
    saved: Vec<MessageId>,
    state: BranchStatus,
    now: i64,
}

impl CommitStep {
    fn apply(
        self,
        conn: &mut DbTx<'_>,
        bid: BranchId,
        soft: &tokio_util::sync::CancellationToken,
    ) -> Result<StepReceipt> {
        let CommitStep {
            call_id,
            current_head: mut step_head,
            tools,
            final_item,
            final_report,
            finished_at,
        } = self;

        ensure_not_deleted(conn, bid)?;
        let mut saved = if tools {
            let current = crate::graph::single_head(conn, bid)?;
            if current != step_head
                && let Some(head) = current
                && conn
                    .prepare_cached("SELECT 1 FROM messages WHERE id=? AND send_to_llm=0")?
                    .exists([head])?
            {
                step_head = current;
            }
            let (results, next_head) =
                super::publish_tools(conn, bid, false, Some(call_id), Some(step_head))?;
            step_head = next_head;
            results
        } else {
            Vec::new()
        };
        if let Some(report) = final_report {
            calls::finish(
                &mut report.0.lock().unwrap(),
                conn,
                call_id,
                "ok",
                None,
                finished_at,
            )?;
        }
        if let Some(item) = final_item {
            let (id, next_head) =
                append_output(conn, bid, "assistant_message", &item, call_id, step_head)?;

            step_head = next_head;
            saved.push(id);
        }
        let has_pending = super::has_pending(conn, bid, conn.ceiling)?;
        let loop_guard_reason = if tools && !soft.is_cancelled() {
            tool_pause_reason(conn, bid)?
        } else {
            None
        };
        let state = if soft.is_cancelled() || loop_guard_reason.is_some() {
            BranchStatus::Paused
        } else if tools || has_pending {
            BranchStatus::Running
        } else {
            BranchStatus::Idle
        };
        if !tools
            && state != BranchStatus::Running
            && let Some(h) = step_head
        {
            super::mark_settled(conn, bid, h)?;
        }
        let now = persist_step_state(
            conn,
            bid,
            state.as_str(),
            loop_guard_reason.as_deref().unwrap_or(""),
        )?;

        Ok(StepReceipt { saved, state, now })
    }
}

fn tool_pause_reason(conn: &rusqlite::Connection, bid: BranchId) -> Result<Option<String>> {
    let streak = loop_guard::recent_tool_streak(conn, bid)?;
    let count = streak.repeat.max(streak.error);
    if count >= loop_guard::LOOP_STOP_THRESHOLD {
        let kind = match (
            streak.repeat >= loop_guard::LOOP_STOP_THRESHOLD,
            streak.error >= loop_guard::LOOP_STOP_THRESHOLD,
        ) {
            (true, true) => "repeated and failing",
            (false, true) => "failing",
            (true, false) => "repeated",
            (false, false) => unreachable!(),
        };
        Ok(Some(format!(
            "anti-loop guard: {count} consecutive {kind} tool steps; review the trace and resume when ready"
        )))
    } else {
        Ok(None)
    }
}

impl Db {
    pub(crate) async fn needs_run_input(&self, bid: BranchId, control: &Control) -> Result<bool> {
        let run_gen = control.run_gen;
        let soft = control.soft.clone();
        self.write_for_run(
            bid,
            run_gen,
            move |tx| {
                if soft.is_cancelled() {
                    return Err(Error::conflict("paused"));
                }
                ensure_not_deleted(tx, bid)?;
                if super::needs_model(tx, bid)? || super::has_pending(tx, bid, tx.ceiling)? {
                    return Ok(None);
                }
                let now = crate::utc::now_ms();
                tx.set_branch_durable_status(bid, "idle", "", now)?;
                Ok(Some(now))
            },
            move |s, done| {
                if let Some(now) = done {
                    finalize_run_state(s, bid, run_gen, "idle", now)?;
                }
                Ok(done.is_none())
            },
        )
        .await
    }

    pub(crate) async fn begin_run_attempt(
        &self,
        bid: BranchId,
        control: &Control,
        frozen: Frozen,
        principal: String,
    ) -> Result<RunInput> {
        let soft = control.soft.clone();
        self.write_for_run(
            bid,
            control.run_gen,
            move |tx| {
                if soft.is_cancelled() {
                    return Err(Error::conflict("paused"));
                }
                crate::plans::begin_attempt(tx, bid, frozen, tx.ceiling, &principal)
            },
            move |s, (input, saved)| {
                s.publish_saved(bid, saved);
                Ok(input)
            },
        )
        .await
    }

    pub(crate) async fn run_authority(
        &self,
        call_id: RunId,
    ) -> Result<crate::delegation::DelegationContext> {
        self.call(move |s| {
            crate::cluster::proofs::authority(
                &s.conn,
                crate::cluster::proofs::Proof::Run,
                call_id.as_str(),
                &s.ceiling,
            )
            .map(|(ctx, _)| ctx)
        })
        .await
    }

    pub(crate) async fn finish_call(
        &self,
        call_id: RunId,
        mut report: Report,
        outcome: CallOutcome<'_>,
        finished_at: i64,
    ) -> Result<()> {
        let (status, reason) = match outcome {
            CallOutcome::Ok => ("ok", None),
            CallOutcome::Cancelled => ("cancelled", Some("request cancelled locally".into())),
            CallOutcome::Error(message) => (
                "error",
                Some(mygo_base::truncate_utf8(
                    message,
                    calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                )),
            ),
        };
        self.call(move |s| {
            s.transaction(|tx| {
                calls::finish(
                    &mut report,
                    tx,
                    call_id,
                    status,
                    reason.as_deref(),
                    finished_at,
                )
            })
        })
        .await
    }

    pub(crate) async fn finish_fallback_report(
        &self,
        report: Option<DeferredReport>,
        call_id: RunId,
        finished_at: i64,
    ) {
        if let Some(report) = report {
            let _ = self
                .call(move |s| {
                    s.transaction(|tx| {
                        calls::finish(
                            &mut report.0.lock().unwrap(),
                            tx,
                            call_id,
                            "error",
                            Some("upstream completed but local output did not commit"),
                            finished_at,
                        )
                    })
                })
                .await;
        }
    }

    pub(crate) async fn save_run_output(
        &self,
        bid: BranchId,
        run_gen: u64,
        call_id: RunId,
        head: Option<MessageId>,
        kind: String,
        item: Value,
    ) -> Result<Option<MessageId>> {
        self.write_for_run(
            bid,
            run_gen,
            move |tx| append_output(tx, bid, &kind, &item, call_id, head),
            move |s, (id, next_head)| {
                s.item_saved(bid, id)?;
                Ok(next_head)
            },
        )
        .await
    }

    pub(crate) async fn recover_step_tools(
        &self,
        bid: BranchId,
        run_gen: u64,
        call_id: RunId,
        step_head: Option<MessageId>,
        interrupted: bool,
    ) -> Result<()> {
        self.call(move |s| {
            if s.runtime.run(bid).is_none_or(|run| run.run_gen != run_gen) {
                return Ok(());
            }
            let missing = s.transaction(|tx| {
                if tx
                    .prepare_cached("SELECT deleted FROM branches WHERE id=?")?
                    .query_row([bid], |r| r.get::<_, bool>(0))?
                {
                    return Ok(Vec::new());
                }
                let (missing, _) =
                    super::publish_tools(tx, bid, interrupted, Some(call_id), Some(step_head))?;
                Ok(missing)
            })?;
            s.publish_saved(bid, missing);
            Ok(())
        })
        .await
    }

    pub(crate) async fn commit_step(
        &self,
        bid: BranchId,
        control: &Control,
        step: CommitStep,
    ) -> Result<StepOutcome> {
        let run_gen = control.run_gen;
        let soft = control.soft.clone();
        let call_id = step.call_id;
        let finished_at = step.finished_at;
        let fallback = step.final_report.clone();
        let result = self
            .write_for_run(
                bid,
                run_gen,
                move |tx| step.apply(tx, bid, &soft),
                move |s, receipt| {
                    s.publish_saved(bid, receipt.saved);
                    if receipt.state == BranchStatus::Running {
                        s.publish_global("graph.changed", json!({"branch_id": bid}));
                        Ok(StepOutcome::Continue)
                    } else {
                        finalize_run_state(s, bid, run_gen, receipt.state.as_str(), receipt.now)?;
                        Ok(StepOutcome::Stopped)
                    }
                },
            )
            .await;
        if result.is_err() {
            self.finish_fallback_report(fallback, call_id, finished_at)
                .await;
        }
        result
    }

    pub(crate) async fn fail_run(
        &self,
        bid: BranchId,
        control: Control,
        problem: Error,
    ) -> Result<()> {
        self.call(move |s| {
            if !s.runtime.finish_run(bid, control.run_gen) {
                return Ok(());
            }
            let result = pause_failed_run(s, bid, &control, problem);
            s.refresh_local_presence(bid);
            result
        })
        .await
    }
}

impl Store {
    // SQLite commits before these notices. A subscriber disappearing or malformed local
    // display data cannot undo an already opened attempt or prevent its worker from running.
    pub(super) fn publish_saved(&self, bid: BranchId, ids: Vec<MessageId>) {
        for id in ids {
            if let Err(err) = self.item_saved(bid, id) {
                tracing::error!(%bid,%id,error=%err,"could not publish committed message");
            }
        }
    }
}

fn ensure_not_deleted(conn: &rusqlite::Connection, bid: BranchId) -> Result<()> {
    if conn
        .prepare_cached("SELECT deleted FROM branches WHERE id=?")?
        .query_row([bid], |r| r.get::<_, bool>(0))?
    {
        return Err(Error::conflict("branch deleted"));
    }
    Ok(())
}

fn persist_step_state(
    conn: &mut DbTx<'_>,
    bid: BranchId,
    state: &str,
    err_override: &str,
) -> Result<i64> {
    let now = crate::utc::now_ms();
    if matches!(state, "idle" | "paused") {
        let status_ts = conn.tick_hlc()?;
        conn.prepare_cached(
            "UPDATE branches
             SET status=?2,
                 last_error=CASE WHEN ?2='paused' THEN coalesce(nullif(?5,''), nullif(local_error,''), last_error) ELSE '' END,
                 local_status=NULL,
                 local_error='',
                 updated_at=max(updated_at,?3),
                 status_ts=?4
             WHERE id=?1",
        )?
        .execute((bid, state, now, status_ts, err_override))?;
        conn.stage_graph();
    } else {
        conn.set_branch_local_status(bid, "running", "")?;
    }
    Ok(now)
}

fn finalize_run_state(
    s: &mut Store,
    bid: BranchId,
    run_gen: u64,
    state: &str,
    now: i64,
) -> Result<()> {
    s.runtime.finish_run(bid, run_gen);
    if state == "idle" {
        s.refresh_local_presence_with(bid, BranchStatus::Idle, "", now);
        s.notify_status(bid, "idle", "", now);
    } else {
        s.refresh_local_presence(bid);
        let info = branch(&s.conn, bid)?;
        s.notify_status(bid, state, &info.last_error, now);
    }
    s.publish_global("graph.changed", json!({"branch_id": bid}));
    Ok(())
}

fn pause_failed_run(s: &mut Store, bid: BranchId, control: &Control, problem: Error) -> Result<()> {
    let Ok(current) = branch(&s.conn, bid) else {
        return Ok(());
    };
    if current.status == BranchStatus::Paused {
        s.notify_status(bid, "paused", &current.last_error, current.updated_at);
        return Ok(());
    }
    let reason = if control.soft.is_cancelled() {
        current.last_error
    } else {
        problem.1
    };
    if problem.0 == axum::http::StatusCode::FORBIDDEN && !control.soft.is_cancelled() {
        s.transaction(|tx| tx.set_branch_local_status(bid, "paused", &reason))?;
        s.refresh_local_presence(bid);
        s.notify_status(bid, "paused", &reason, crate::utc::now_ms());
        return Ok(());
    }
    s.status(bid, "paused", &reason)
}

fn append_output(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    kind: &str,
    item: &serde_json::Value,
    run: RunId,
    head: Option<MessageId>,
) -> Result<(MessageId, Option<MessageId>)> {
    if kind != "assistant_message" && kind != "assistant" {
        return super::add_context_item_at(tx, bid, kind, item, run, Some(head));
    }
    let mut batch = crate::resources::ReferenceBatch::new(64, 8 * 1024 * 1024);
    if let Some(text) = item["content"].as_str() {
        batch.scan(tx, text)?;
    }
    if let Some(parts) = item["content"].as_array() {
        for text in parts.iter().filter_map(|part| part["text"].as_str()) {
            batch.scan(tx, text)?;
        }
    }
    let mut observed = Vec::new();
    for id in batch.take_ids() {
        match batch.render(tx, id) {
            Ok((_, observation)) => observed.push(observation),
            Err(e) if e.0 == axum::http::StatusCode::NOT_FOUND => (),
            Err(e) => return Err(e),
        }
    }
    let id = crate::graph::append_message(tx, bid, head, "assistant", item, &observed, Some(run))?;
    Ok((id, Some(id)))
}
