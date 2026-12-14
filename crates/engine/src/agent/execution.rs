use crate::{
    Engine, Error, Result,
    model::{self, Failure},
};
use mygo_state::store::{
    CallOutcome, CommitStep, Control, DeferredReport, RunInput, StartedRun, StepOutcome,
};
use mygo_types::id::{BranchId, MessageId};
use serde_json::json;
use std::{sync::Arc, time::Duration};

impl Engine {
    pub(super) async fn run(self: Arc<Self>, run: StartedRun) {
        let StartedRun {
            bid,
            control,
            principal,
        } = run;
        let outcome = self.run_loop(bid, &control, &principal).await;
        if let Err(problem) = outcome {
            let settled = self.db().fail_run(bid, control, problem).await;
            if let Err(err) = settled {
                tracing::error!(%bid, error = %err, "cannot pause branch");
            }
        }
    }

    async fn run_loop(
        self: &Arc<Self>,
        bid: BranchId,
        control: &Control,
        principal: &str,
    ) -> Result<()> {
        let mut retry = RetryState::default();
        let mut attempt = 0u64;
        while let Some(input) = self
            .db()
            .next_input(bid, control, retry.previous.take(), principal)
            .await?
        {
            attempt += 1;
            let call_id = input.call_id;
            let step = self
                .stream_step(bid, control, input, &retry.history)
                .await?;
            let final_output_index = step.final_output_index;
            let Some(commit) = retry
                .finish_attempt(self, bid, control, attempt, step)
                .await?
            else {
                continue;
            };
            retry = RetryState::default();
            let outcome = self.db().commit_step(bid, control, commit).await;
            if outcome.is_err() {
                self.streams.clear_call(bid, call_id, true);
            }
            let outcome = outcome?;
            if let Some(idx) = final_output_index {
                self.streams.finish_item(bid, call_id, idx);
            }
            self.streams.clear_call(bid, call_id, true);
            if matches!(outcome, StepOutcome::Stopped) {
                break;
            }
        }
        Ok(())
    }

    async fn stream_step(
        self: &Arc<Self>,
        bid: BranchId,
        control: &Control,
        input: RunInput,
        prior_retries: &[mygo_model::RetryRecord],
    ) -> Result<StreamStep> {
        let run_gen = control.run_gen;
        let call_id = input.call_id;
        let input_head = input.head;
        let retry = input.retry();
        let attempt_started = std::time::Instant::now();
        self.streams.start_call(bid, call_id);
        let mut output = model::Output {
            current_head: input.head,
            ..Default::default()
        };
        let streamed = tokio::select! {
            biased;
            _ = control.hard.cancelled() => Err(Failure::Cancelled),
            result = async {
                let context=self.db().run_authority(call_id).await?;
                context.require_exec().map_err(Error::from)?;
                crate::delegation::restrict_worker(context)?;
                self.stream(bid,input,&mut output,&control.hard,run_gen).await
            } => result,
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
        let finished_at = mygo_base::utc::now_ms();
        let attempt_elapsed_ms =
            i64::try_from(attempt_started.elapsed().as_millis()).unwrap_or(i64::MAX);
        let last_http_status = output.report.http_status;
        let mut report = std::mem::take(&mut output.report);
        report.attach_retries(prior_retries);
        // The buffered terminal reply and its billing record can commit together.
        let final_report = if streamed.is_ok() && output.final_item.is_some() {
            Some(DeferredReport::new(report))
        } else {
            let outcome = match &streamed {
                Ok(()) => CallOutcome::Ok,
                Err(Failure::Cancelled) => CallOutcome::Cancelled,
                Err(Failure::Transient { message, .. }) => CallOutcome::Error(message),
                Err(Failure::Fatal(err)) => CallOutcome::Error(&err.1),
            };
            self.db()
                .finish_call(call_id, report, outcome, finished_at)
                .await?;
            None
        };
        // Tool writes outlive a transient upstream disconnect. Publish only once all finish.
        while let Some(result) = output.tasks.join_next().await {
            if let Err(err) = result.unwrap_or_else(|e| Err(Error::internal(e.to_string()))) {
                self.streams.clear_call(bid, call_id, true);
                output.tasks.shutdown().await;
                self.db()
                    .finish_fallback_report(final_report, call_id, finished_at)
                    .await;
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
            self.db()
                .recover_step_tools(bid, run_gen, call_id, step_head, interrupted)
                .await?;
        }
        if interrupted {
            return Err(Error::conflict("paused"));
        }
        Ok(StreamStep {
            result: streamed,
            retry,
            input_head,
            elapsed_ms: attempt_elapsed_ms,
            http_status: last_http_status,
            final_output_index: output.final_output_index,
            commit: CommitStep {
                call_id,
                current_head: step_head,
                tools: output.tools,
                final_item: output.final_item,
                final_report,
                finished_at,
            },
        })
    }
}

#[derive(Default)]
struct RetryState {
    retries: u32,
    history: Vec<mygo_model::RetryRecord>,
    previous: Option<mygo_state::input::Retry>,
}
struct StreamStep {
    result: std::result::Result<(), Failure>,
    retry: mygo_state::input::Retry,
    input_head: Option<MessageId>,
    elapsed_ms: i64,
    http_status: Option<u16>,
    final_output_index: Option<u32>,
    commit: CommitStep,
}
impl RetryState {
    async fn finish_attempt(
        &mut self,
        engine: &Engine,
        bid: BranchId,
        control: &Control,
        attempt: u64,
        step: StreamStep,
    ) -> Result<Option<CommitStep>> {
        let output = &step.commit;
        match step.result {
            Err(Failure::Transient {
                message: reason,
                retry_after,
            }) if self.retries < mygo_model::retry::MAX_RETRIES
                && !output.tools
                && output.current_head == step.input_head =>
            {
                self.previous = Some(step.retry);
                self.retries += 1;
                let mut rand_bytes = [0u8; 4];
                let _ = getrandom::fill(&mut rand_bytes);
                let backoff_ms = mygo_model::retry::backoff_ms(
                    self.retries,
                    retry_after,
                    u32::from_le_bytes(rand_bytes),
                );
                self.history.push(mygo_model::RetryRecord {
                    attempt: self.retries,
                    reason: mygo_base::truncate_utf8(&reason, 256),
                    http_status: step.http_status,
                    elapsed_ms: step.elapsed_ms,
                    backoff_ms,
                });
                engine.streams.publish_branch(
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
                let cause = if output.tools || output.current_head != step.input_head {
                    "automatic retry skipped after committed output or tool call"
                } else {
                    "retry limit reached"
                };
                return Err(Error::internal(format!("{cause}: {reason}")));
            }
            Err(Failure::Cancelled) => return Err(Error::conflict("paused")),
            Err(Failure::Fatal(err)) => {
                return Err(err);
            }
            Ok(()) => (),
        }
        Ok(Some(step.commit))
    }
}
