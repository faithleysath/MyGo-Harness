use super::{Call, Host, HostInput, Outcome, VmSlot};
use crate::{Engine, Result};
use mygo_state::store::tasks::{Observations, WAIT_LIMIT, Wait, WaitPoll};
use std::sync::Arc;
use tokio::{
    sync::{oneshot, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

async fn submit_trigger(
    wait: &Wait,
    engine: &Engine,
    code: String,
    cancel: CancellationToken,
) -> std::result::Result<oneshot::Receiver<Outcome>, String> {
    let (_, lease) = watch::channel(wait.start + WAIT_LIMIT);
    let (directory_id, permit) = engine
        .db()
        .reserve_trigger(wait.call.bid)
        .await
        .map_err(|e| e.to_string())?;
    let slot = VmSlot {
        _permit: permit,
        _worker: engine.workers.token(),
    };
    let host = Host::new(
        engine,
        &wait.call,
        HostInput {
            directory_id,
            deadline: lease,
            cancel: cancel.clone(),
            wake: None,
            observations: wait.observations.clone(),
            live: Arc::default(),
        },
    );
    let (done, finish) = oneshot::channel();
    engine.pool.submit(slot, host, code, cancel, done)?;
    Ok(finish)
}

pub async fn wait(
    engine: Arc<Engine>,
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
        let poll = engine
            .db()
            .poll_wait(
                wait.clone(),
                had_tasks,
                finish.is_some(),
                outcome.take().map(super::outcome_delivery),
            )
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
                return engine.db().finish_wait(wait, reply).await;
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
            match submit_trigger(&wait, &engine, code, cancel.clone()).await {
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
