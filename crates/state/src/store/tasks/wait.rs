use super::{
    Call, Delivery, Observations, TOOL_RESULT_TEXT_BYTES, TaskPermit, ledger, notice, pack_output,
};
use crate::{
    Result,
    store::{Db, Store, pending_reason},
};
use mygo_types::id::BranchId;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;

pub const WAIT_LIMIT: Duration = Duration::from_secs(3600);
pub struct Wait {
    pub call: Call,
    pub start: Instant,
    pub has_trigger: bool,
    pub observations: Observations,
    pub hard: CancellationToken,
}

pub enum WaitPoll {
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
        outcome: Option<Delivery>,
    ) -> Result<WaitPoll> {
        if self.hard.is_cancelled() {
            return Ok(WaitPoll::Done);
        }
        let bid = self.call.bid;
        let waited_ms = self.start.elapsed().as_millis();
        let control = s
            .runtime
            .run(bid)
            .filter(|c| !s.runtime.closing && !c.soft.is_cancelled());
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
                let active = s.task_count(bid);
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

    fn save_trigger(&self, s: &mut Store, outcome: Delivery) -> Result<()> {
        let bid = self.call.bid;
        let waited_ms = self.start.elapsed().as_millis();
        let id = self.observations.deliver(s, |tx, reads| {
            let too_large =
                outcome.error.is_none() && outcome.output.text_bytes > TOOL_RESULT_TEXT_BYTES;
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
                        outcome.output.text_bytes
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
}
impl Db {
    pub async fn poll_wait(
        &self,
        wait: Arc<Wait>,
        had_tasks: Option<bool>,
        running: bool,
        outcome: Option<Delivery>,
    ) -> Result<WaitPoll> {
        if let Some(result) = &outcome {
            let _ = result.hydrate(self, wait.call.id).await;
        }
        self.call(move |s| wait.poll(s, had_tasks, running, outcome))
            .await
    }
    pub async fn finish_wait(&self, wait: Arc<Wait>, reply: Value) -> Result<()> {
        self.call(move |s| {
            if wait.hard.is_cancelled() {
                Ok(())
            } else {
                wait.call.reply(s, reply)
            }
        })
        .await
    }
    pub async fn reserve_trigger(&self, bid: BranchId) -> Result<(String, TaskPermit)> {
        self.call(move |s| {
            let directory_id = s
                .conn
                .prepare_cached("SELECT directory_id FROM branches WHERE id=?1")?
                .query_row([bid], |r| r.get(0))
                .unwrap_or_default();
            let permit = s
                .runtime
                .capacity
                .reserve(bid)
                .map_err(crate::Error::conflict)?;
            Ok((directory_id, permit))
        })
        .await
    }
}
