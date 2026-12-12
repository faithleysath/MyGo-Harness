use super::{Call, Engine, Host, HostInput, Outcome, TaskPermit, VmSlot};
use crate::{
    App, Result,
    id::MessageId,
    native_ops::{
        HostError,
        live::{LiveState, ProgressFingerprint},
    },
};
use mygo_state::store::{
    Db, WakeDispatch,
    tasks::{TaskLaunch, TaskProgress},
};
use mygo_tools::Script;
use serde_json::Value;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, oneshot},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

struct Progress {
    live: Arc<Mutex<LiveState>>,
    previous: Option<ProgressFingerprint>,
}
impl TaskProgress for Progress {
    fn snapshot(&self, info: &mut Value) {
        let snapshot = self.live.lock().unwrap().snapshot();
        snapshot.write(info, true);
    }
    fn status(
        &mut self,
        info: &mut Value,
        stopping: bool,
        background: bool,
        deadline: Instant,
    ) -> bool {
        let live = self.live.lock().unwrap();
        let fingerprint = live.fingerprint(stopping, background, deadline);
        let unchanged = self.previous.as_ref() == Some(&fingerprint);
        let snapshot = live.snapshot();
        drop(live);
        snapshot.write(info, !unchanged);
        if !unchanged {
            self.previous = Some(fingerprint);
        }
        unchanged
    }
}
pub(crate) async fn status_from_host(
    host: &Host,
    id: MessageId,
) -> std::result::Result<Value, HostError> {
    host.cap
        .app
        .db
        .task_status(host.cap.bid, id, host.is_trigger())
        .await
        .map_err(|e| HostError::from(e.to_string()))
}
pub(crate) async fn renew_from_host(
    host: &Host,
    id: MessageId,
    seconds: u32,
) -> std::result::Result<Value, HostError> {
    if host.is_trigger() {
        return Err("task.renew is not available in trigger_code".into());
    }
    if id == host.cap.origin {
        return Err("a task cannot renew its own lease".into());
    }
    if !(1..=86400).contains(&seconds) {
        return Err("durationSeconds must be between 1 and 86400".into());
    }
    host.cap
        .app
        .db
        .renew_task(host.cap.bid, id, seconds)
        .await
        .map_err(|e| HostError::from(e.to_string()))
}
pub(crate) async fn kill_from_host(
    host: &Host,
    id: MessageId,
) -> std::result::Result<Value, HostError> {
    if host.is_trigger() {
        return Err("task.kill is not available in trigger_code".into());
    }
    host.cap
        .app
        .db
        .stop_and_wait(host.cap.bid, id, id == host.cap.origin, &host.cap.cancel)
        .await
        .map_err(|e| HostError::from(e.to_string()))
}

pub async fn run(app: App, call: Call, script: Script, hard: CancellationToken) -> Result<()> {
    let db = app.db.clone();
    let live = Arc::default();
    let progress = Box::new(Progress {
        live: Arc::clone(&live),
        previous: None,
    });
    let wait = db
        .start_task(
            call,
            script.label,
            hard.clone(),
            progress,
            move |call, launch| {
                let TaskLaunch {
                    directory_id,
                    lease,
                    cancel,
                    observations,
                    changed,
                    slot,
                } = launch;
                let dispatch = app.wake_dispatch();
                let host = Host::new(
                    &app,
                    call,
                    HostInput {
                        directory_id,
                        deadline: lease,
                        cancel,
                        wake: Some(dispatch.clone()),
                        observations,
                        live,
                    },
                );
                TaskSupervisor {
                    db: app.db.clone(),
                    dispatch,
                    stopping: app.stopping.clone(),
                    id: call.id,
                    changed,
                }
                .start(&app.codemode, &app.workers, slot, host, script.code);
            },
        )
        .await?;
    // A hard pause may publish the existing "result unknown" while cleanup continues.
    tokio::select! {_=wait=>{},_=hard.cancelled()=>{}};
    Ok(())
}

struct TaskSupervisor {
    db: Db,
    dispatch: WakeDispatch,
    stopping: CancellationToken,
    id: MessageId,
    changed: Arc<Notify>,
}
impl TaskSupervisor {
    fn start(
        self,
        engine: &Engine,
        workers: &TaskTracker,
        permit: TaskPermit,
        host: Host,
        code: String,
    ) {
        let slot = VmSlot {
            _permit: permit,
            _worker: workers.token(),
        };
        let cancel = host.cap.cancel.clone();
        let (done, finish) = oneshot::channel();
        let submitted = engine.pool.submit(slot, host, code, cancel, done);
        workers.spawn(crate::delegation::inherit(
            self.supervise(finish, submitted),
        ));
    }
    async fn supervise(
        self,
        mut finish: oneshot::Receiver<Outcome>,
        submitted: std::result::Result<(), String>,
    ) {
        let Self {
            db,
            dispatch,
            stopping,
            id,
            changed,
        } = self;
        let outcome = match submitted {
            Err(error) => Outcome::failed(error),
            Ok(()) => loop {
                let timer = match db.tick_task(id, dispatch.clone()).await {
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
        let outcome = Arc::new(super::outcome_delivery(outcome));
        loop {
            match db
                .complete_task(id, dispatch.clone(), outcome.clone())
                .await
            {
                Ok(()) => break,
                Err(e) => {
                    tracing::error!(%id, error=%e, "task result transaction failed");
                    if stopping.is_cancelled() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }
}
