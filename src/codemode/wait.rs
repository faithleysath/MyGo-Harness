use super::tasks::count_branch_tasks;
use super::tasks::pack_output;
use super::vfs_ops::Observations;
use super::{Call, Host, Job, Outcome, VmSlot, WAIT_LIMIT, ledger, notice, output};
use crate::{
    App, Result,
    store::{Store, pending_reason},
};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::{
    sync::{oneshot, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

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
    pub(super) fn poll(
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
