use super::{
    Control, ensure_not_deleted, finalize_run_state, finish_fallback_report, pause_failed_run,
    persist_step_state, publish_saved,
};
use crate::graph::loop_guard;
use crate::{
    App, Error, Result, calls,
    id::{BranchId, MessageId},
    model::{self, Failure},
    store::{self, branch},
};
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

impl App {
    fn spawn_handoff(&self, bid: BranchId, target_node: String) {
        let app = self.clone();
        self.workers.spawn(crate::delegation::inherit(async move {
            // Let the settling run frame drop its RunClaim and let PresenceSync propagate
            // before asking the remote peer to acquire occupancy for this branch.
            let backoffs = [120u64, 250, 450, 800, 1200];
            for (idx, delay_ms) in backoffs.into_iter().enumerate() {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                match app.exec.start_run(&app, bid, Some(target_node.clone())).await {
                    Ok(_) => return,
                    Err(e)
                        if e.0 == axum::http::StatusCode::CONFLICT
                            && idx + 1 < backoffs.len() =>
                    {
                        tracing::debug!(
                            %bid,
                            target = %target_node,
                            attempt = idx + 1,
                            error = %e,
                            "graceful migration handoff waiting for occupancy release"
                        );
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(%bid, target = %target_node, error = %e, "graceful migration remote handoff failed");
                        return;
                    }
                }
            }
        }));
    }

    pub(super) async fn run(
        self,
        bid: BranchId,
        control: Control,
        first: Option<model::Input>,
        principal: String,
    ) {
        let outcome = self.run_loop(bid, &control, first, &principal).await;
        if let Err(problem) = outcome {
            let settled = self
                .db
                .call(move |s| {
                    if !s.runtime.finish_run(bid, control.run_gen) {
                        return Ok(());
                    }
                    let result = pause_failed_run(s, bid, &control, problem);
                    s.refresh_local_presence(bid);
                    result
                })
                .await;
            if let Err(err) = settled {
                tracing::error!(%bid, error = %err, "cannot pause branch");
            }
        }
    }

    async fn run_loop(
        &self,
        bid: BranchId,
        control: &Control,
        mut first: Option<model::Input>,
        principal: &str,
    ) -> Result<()> {
        let mut retry = RetryState::default();
        let mut attempt = 0u64;
        while let Some(input) = self
            .next_input(bid, control, first.take(), retry.plan.take(), principal)
            .await?
        {
            attempt += 1;
            let call_id = input.call_id;
            let step = self
                .stream_step(bid, control, input, &retry.history)
                .await?;
            let Some(commit) = retry
                .finish_attempt(self, bid, control, attempt, step)
                .await?
            else {
                continue;
            };
            retry = RetryState::default();
            if self.commit_step(bid, control, call_id, commit).await? {
                break;
            }
        }
        Ok(())
    }

    async fn next_input(
        &self,
        bid: BranchId,
        control: &Control,
        first: Option<model::Input>,
        retry_plan: Option<crate::id::PlanId>,
        principal: &str,
    ) -> Result<Option<model::Input>> {
        let run_gen = control.run_gen;
        let input = if let Some(input) = first {
            input
        } else if let Some(pid) = retry_plan {
            if control.soft.is_cancelled() {
                return Err(Error::conflict("paused"));
            }
            crate::plans::retry(self, bid, pid, run_gen).await?
        } else {
            let soft = control.soft.clone();
            let needed = self
                .db
                .write_for_run(
                    bid,
                    run_gen,
                    move |tx| {
                        if soft.is_cancelled() {
                            return Err(Error::conflict("paused"));
                        }
                        ensure_not_deleted(tx, bid)?;
                        if store::needs_model(tx, bid)? || store::has_pending(tx, bid, tx.ceiling)?
                        {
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
                .await?;
            if !needed {
                return Ok(None);
            }
            if self.exec.presence().has_null_attachments() {
                self.cluster.ensure_branch_blobs(bid).await?;
            }
            crate::vfs::ensure_skills_md_blobs(self).await?;
            let direct = crate::plans::Selection::default();
            let mut round = 0;
            loop {
                let frozen = tokio::select! {biased;_=control.soft.cancelled()=>return Err(Error::conflict("paused")),res=crate::plans::prepare_step(self,bid,&direct,round==0)=>res};
                let ceiling = self.cluster.local.ceiling.clone();
                let who = principal.to_owned();
                let soft = control.soft.clone();
                let started = match frozen {
                    Ok(frozen) => {
                        self.db
                            .write_for_run(
                                bid,
                                run_gen,
                                move |tx| {
                                    if soft.is_cancelled() {
                                        return Err(Error::conflict("paused"));
                                    }
                                    crate::plans::begin_attempt(tx, bid, frozen, &ceiling, &who)
                                },
                                move |s, (input, saved)| {
                                    publish_saved(s, bid, saved);
                                    Ok(input)
                                },
                            )
                            .await
                    }
                    Err(e) => Err(e),
                };
                match started {
                    Err(e) if crate::plans::is_drift(&e) && round < 2 => {
                        round += 1;
                        continue;
                    }
                    result => break result?,
                }
            }
        };
        Ok(Some(input))
    }
    async fn stream_step(
        &self,
        bid: BranchId,
        control: &Control,
        input: model::Input,
        prior_retries: &[calls::RetryRecord],
    ) -> Result<StreamStep> {
        let run_gen = control.run_gen;
        let call_id = input.call_id;
        let input_head = input.head;
        let plan_id = input.plan_id;
        let ceiling = self.cluster.local.ceiling.clone();
        let context = self
            .db
            .call(move |s| {
                crate::cluster::proofs::authority(
                    &s.conn,
                    crate::cluster::proofs::Proof::Run,
                    call_id.as_str(),
                    &ceiling,
                )
                .map(|(ctx, _)| ctx)
            })
            .await?;
        context.require_exec()?;
        crate::delegation::restrict_worker(context)?;
        let attempt_started = std::time::Instant::now();
        self.streams.start_call(bid, call_id);
        let mut output = model::Output {
            current_head: input.head,
            ..Default::default()
        };
        let streamed = tokio::select! {
            biased;
            _ = control.hard.cancelled() => Err(Failure::Cancelled),
            result = self.stream(bid,input,&mut output,&control.hard,run_gen) => result,
        }
        .and_then(|()| {
            if output.answer || output.tools {
                Ok(())
            } else {
                Err(Failure::Fatal(Error::internal(
                    "model completed without an answer or tool call",
                )))
            }
        });
        let finished_at = crate::utc::now_ms();
        let attempt_elapsed_ms =
            i64::try_from(attempt_started.elapsed().as_millis()).unwrap_or(i64::MAX);
        let last_http_status = output.report.http_status;
        let mut report = std::mem::take(&mut output.report);
        report.attach_retries(prior_retries);
        // The buffered terminal reply and its billing record can commit together.
        let final_report = if streamed.is_ok() && output.final_item.is_some() {
            Some(Arc::new(Mutex::new(report)))
        } else {
            let (status, reason): (&str, Option<String>) = match &streamed {
                Ok(()) => ("ok", None),
                Err(Failure::Cancelled) => ("cancelled", Some("request cancelled locally".into())),
                Err(Failure::Transient { message, .. }) => (
                    "error",
                    Some(calls::truncate_utf8(
                        message,
                        calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                    )),
                ),
                Err(Failure::Fatal(err)) => (
                    "error",
                    Some(calls::truncate_utf8(
                        &err.1,
                        calls::MAX_STORED_ERROR_SUMMARY_BYTES,
                    )),
                ),
            };
            self.db
                .call(move |s| {
                    s.transaction(|tx| {
                        report.finish(tx, call_id, status, reason.as_deref(), finished_at)
                    })
                })
                .await?;
            None
        };
        let fallback_report = final_report.clone();
        // Tool writes outlive a transient upstream disconnect. Publish only once all finish.
        while let Some(result) = output.tasks.join_next().await {
            if let Err(err) = result.unwrap_or_else(|e| Err(Error::internal(e.to_string()))) {
                self.streams.clear_call(bid, call_id, true);
                output.tasks.shutdown().await;
                finish_fallback_report(&self.db, fallback_report, call_id, finished_at).await;
                return Err(err);
            }
        }
        let interrupted = control.hard.is_cancelled() && output.final_item.is_none();
        if streamed.is_err() || interrupted {
            self.streams.clear_call(bid, call_id, true);
        }
        let step_head = output.current_head;
        // A call may have reached the store just as the stream was cancelled, before spawn.
        if interrupted || (output.tools && streamed.is_err()) {
            self.db
                .call(move |s| {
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
                        let (missing, _) = store::publish_tools(
                            tx,
                            bid,
                            interrupted,
                            Some(call_id),
                            Some(step_head),
                        )?;
                        Ok(missing)
                    })?;
                    publish_saved(s, bid, missing);
                    Ok(())
                })
                .await?;
        }
        if interrupted {
            return Err(Error::conflict("paused"));
        }
        Ok(StreamStep {
            result: streamed,
            plan_id,
            input_head,
            elapsed_ms: attempt_elapsed_ms,
            http_status: last_http_status,
            commit: StepCommit {
                output,
                final_report,
                finished_at,
            },
        })
    }
    async fn commit_step(
        &self,
        bid: BranchId,
        control: &Control,
        call_id: crate::id::RunId,
        commit: StepCommit,
    ) -> Result<bool> {
        let run_gen = control.run_gen;
        let StepCommit {
            output,
            final_report,
            finished_at,
        } = commit;
        let fallback_report = final_report.clone();
        let mut step_head = output.current_head;
        let tools = output.tools;
        let final_output_index = output.final_output_index;
        let soft = control.soft.clone();
        let will_settle = !tools && !soft.is_cancelled();
        let (stopped, committed_state) = match self
                .db
                .write_for_run(
                    bid,
                    run_gen,
                    move |conn| {
                        ensure_not_deleted(conn, bid)?;
                        let mut saved=Vec::new();
                        if tools {
                            let current=crate::graph::single_head(conn,bid)?;
                            if current!=step_head && let Some(head)=current && conn.prepare_cached("SELECT 1 FROM messages WHERE id=? AND (kind='checkpoint' OR send_to_llm=0)")?.exists([head])?{step_head=current;}
                            let (results, next_head) = store::publish_tools(
                                conn,
                                bid,
                                false,
                                Some(call_id),
                                Some(step_head),
                            )?;
                            saved.extend(results);
                            step_head = next_head;
                        }
                        if let Some(report) = final_report {
                            report.lock().unwrap().finish(conn, call_id, "ok", None, finished_at)?;
                        }
                        if let Some(item) = output.final_item {
                            let (id, next_head) = model::append_output(
                                conn,
                                bid,
                                "assistant_message",
                                &item,
                                call_id,
                                step_head,
                            )?;

                            step_head = next_head;
                            saved.push(id);
                        }
                        let has_pending = store::has_pending(conn, bid, conn.ceiling)?;
                        if will_settle && !has_pending {
                            // Hold status as running while `before_settle` hooks execute outside DB lock.
                            let now = crate::utc::now_ms();
                            conn.set_branch_local_status(bid, "running", "")?;
                            return Ok((saved, "settling", now));
                        }
                        let loop_guard_reason = if tools && !soft.is_cancelled() {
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
                                Some(format!(
                                    "anti-loop guard: {count} consecutive {kind} tool steps; review the trace and resume when ready"
                                ))
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        let state = if soft.is_cancelled() || loop_guard_reason.is_some() {
                            "paused"
                        } else if tools || has_pending {
                            "running"
                        } else {
                            "idle"
                        };
                        if !tools
                            && state != "running"
                            && let Some(h) = step_head
                        {
                            store::mark_settled(conn, bid, h)?;
                        }
                        let now = persist_step_state(
                            conn,
                            bid,
                            state,
                            loop_guard_reason.as_deref().unwrap_or(""),
                        )?;
                        Ok((saved, state, now))
                    },
                    move |s, (saved, state, now)| {
                        publish_saved(s,bid,saved);
                        let stopped = !matches!(state, "running" | "settling");
                        if stopped {
                            finalize_run_state(s, bid, run_gen, state, now)?;
                        } else {
                            s.publish_global("graph.changed", json!({"branch_id": bid}));
                        }
                        Ok((stopped, state))
                    },
                )
                .await
            {
                Ok(res) => res,
                Err(err) => {
                    finish_fallback_report(&self.db, fallback_report, call_id, finished_at).await;
                    return Err(err);
                }
            };
        if let Some(idx) = final_output_index {
            self.streams.finish_item(bid, call_id, idx);
        }
        self.streams.clear_call(bid, call_id, true);

        self.after_step(bid, control, call_id, stopped, committed_state)
            .await
    }
    async fn after_step(
        &self,
        bid: BranchId,
        control: &Control,
        call_id: crate::id::RunId,
        stopped: bool,
        committed_state: &str,
    ) -> Result<bool> {
        let run_gen = control.run_gen;
        if committed_state == "settling" {
            let settle_out = self
                .extensions
                .run_before_settle(self, bid)
                .await
                .unwrap_or_default();
            let handoff_target = settle_out.handoff_node.clone();
            let continue_req = settle_out.continue_run;
            let soft_fin = control.soft.clone();
            let (fin_stopped, fin_state) = self
                .db
                .write_for_run(
                    bid,
                    run_gen,
                    move |conn| {
                        ensure_not_deleted(conn, bid)?;
                        let cur_br = branch(conn, bid)?;
                        let state = if soft_fin.is_cancelled() {
                            "paused"
                        } else if handoff_target.is_some() {
                            "idle"
                        } else if continue_req || store::has_pending(conn, bid, conn.ceiling)? {
                            "running"
                        } else {
                            "idle"
                        };
                        if state != "running"
                            && let Some(h) = cur_br.head_message_id
                        {
                            store::mark_settled(conn, bid, h)?;
                        }
                        let now = persist_step_state(conn, bid, state, "")?;
                        Ok((state, now))
                    },
                    move |s, (state, now)| {
                        if state != "running" {
                            finalize_run_state(s, bid, run_gen, state, now)?;
                        }
                        Ok((state != "running", state))
                    },
                )
                .await?;
            if fin_stopped {
                self.extensions.spawn_after_turn(
                    self.clone(),
                    bid,
                    json!({
                        "call_id": call_id,
                        "status": fin_state,
                        "handoff_node": settle_out.handoff_node,
                    }),
                );
                if let Some(target_node) = settle_out.handoff_node {
                    self.spawn_handoff(bid, target_node);
                }
                return Ok(true);
            }
        } else if stopped {
            self.extensions.spawn_after_turn(
                self.clone(),
                bid,
                json!({ "call_id": call_id, "status": committed_state }),
            );
            return Ok(true);
        }
        Ok(false)
    }
}

fn is_context_overflow_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("context_length_exceeded")
        || lower.contains("maximum context length")
        || lower.contains("prompt is too long")
        || lower.contains("input is too long")
        || lower.contains("too many tokens")
        || lower.contains("exceeds the maximum number of tokens")
        || lower.contains("context window")
        || lower.contains("context_length")
}

#[derive(Default)]
struct RetryState {
    retries: u32,
    overflow_retries: u32,
    history: Vec<calls::RetryRecord>,
    plan: Option<crate::id::PlanId>,
}
struct StepCommit {
    output: model::Output,
    final_report: Option<Arc<Mutex<calls::Report>>>,
    finished_at: i64,
}
struct StreamStep {
    result: std::result::Result<(), Failure>,
    plan_id: crate::id::PlanId,
    input_head: Option<MessageId>,
    elapsed_ms: i64,
    http_status: Option<u16>,
    commit: StepCommit,
}
impl RetryState {
    async fn finish_attempt(
        &mut self,
        app: &App,
        bid: BranchId,
        control: &Control,
        attempt: u64,
        step: StreamStep,
    ) -> Result<Option<StepCommit>> {
        let output = &step.commit.output;
        match step.result {
            Err(Failure::Transient {
                message: reason,
                retry_after,
            }) if self.retries < 3 && !output.tools && output.current_head == step.input_head => {
                self.plan = Some(step.plan_id);
                self.retries += 1;
                let base_ms = 1000u64 << (self.retries - 1); // 1s, 2s, 4s
                let mut rand_bytes = [0u8; 4];
                let _ = getrandom::fill(&mut rand_bytes);
                let rand_val = u32::from_le_bytes(rand_bytes) as u64;
                let backoff_ms = match retry_after {
                    Some(ra) => {
                        let ra_ms = (ra.as_millis() as u64).min(60_000);
                        let jitter = rand_val % 250;
                        ra_ms.max(base_ms).saturating_add(jitter).min(60_000) as i64
                    }
                    None => {
                        let jitter = rand_val % (base_ms / 2).max(1);
                        base_ms.saturating_add(jitter) as i64
                    }
                };
                self.history.push(calls::RetryRecord {
                    attempt: self.retries,
                    reason: calls::truncate_utf8(&reason, 256),
                    http_status: step.http_status,
                    elapsed_ms: step.elapsed_ms,
                    backoff_ms,
                });
                app.streams.publish_branch(
                    bid,
                    "attempt.retry",
                    json!({"attempt":attempt,"reason":reason,"backoff_ms":backoff_ms}),
                );
                tokio::select! {_=control.soft.cancelled()=>return Err(Error::conflict("paused")),_=tokio::time::sleep(Duration::from_millis(backoff_ms as u64))=>()}
                return Ok(None);
            }
            Err(Failure::Transient {
                message: reason, ..
            }) => {
                return Err(Error::internal(format!("retry limit reached: {reason}")));
            }
            Err(Failure::Cancelled) => return Err(Error::conflict("paused")),
            Err(Failure::Fatal(err)) => {
                if self.overflow_retries < 2 && is_context_overflow_error(&err.1) {
                    match app
                        .extensions
                        .run_on_context_overflow(app, bid, &err.1)
                        .await
                    {
                        Ok(true) => {
                            self.overflow_retries += 1;
                            self.plan = None;
                            tracing::info!(%bid, overflow_retries=self.overflow_retries, "extension handled context overflow; retrying step");
                            return Ok(None);
                        }
                        Ok(false) => {}
                        Err(e) => {
                            tracing::warn!(%bid, error = %e, "on_context_overflow hook failed");
                        }
                    }
                }
                return Err(err);
            }
            Ok(()) => (),
        }
        Ok(Some(step.commit))
    }
}
