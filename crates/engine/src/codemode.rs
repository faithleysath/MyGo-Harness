mod wait;
pub use wait::wait;
mod tasks;
pub use tasks::run;
pub(crate) use tasks::{kill_from_host, renew_from_host, status_from_host};
mod io;
mod sandbox;
mod vfs_ops;

use crate::Engine;
use mygo_host::live::LiveState;
use mygo_state::store::{
    WakeDispatch,
    tasks::{Call, Delivery, Observations, TaskPermit},
};
use mygo_tools::{HostError, Reply};
use mygo_types::id::HistoryId;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::{sync::watch, time::Instant};
use tokio_util::{sync::CancellationToken, task::task_tracker::TaskTrackerToken};

type Blocks = mygo_sandbox::Blocks<mygo_state::blobs::PreparedBlob>;
type Outcome = mygo_sandbox::Outcome<mygo_state::blobs::PreparedBlob>;

fn outcome_delivery(outcome: Outcome) -> Delivery {
    Delivery::new(outcome.output.into_output(), outcome.error)
}

pub(crate) struct VmSlot {
    _permit: TaskPermit,
    _worker: TaskTrackerToken,
}
struct HostInput {
    directory_id: String,
    deadline: watch::Receiver<Instant>,
    cancel: CancellationToken,
    wake: Option<WakeDispatch>,
    observations: Observations,
    live: Arc<Mutex<LiveState>>,
}
pub(crate) struct Host {
    delegation: Arc<mygo_trust::delegation::DelegationContext>,
    services: Arc<crate::Capabilities>,
    cap: crate::native_ops::CapabilityContext,
    directory_id: String,
    observations: Observations,
    wake: Option<WakeDispatch>,
    last_task_query: tokio::sync::Mutex<Option<Instant>>,
    deadline: watch::Receiver<Instant>,
}
impl Host {
    fn new(engine: &Engine, call: &Call, input: HostInput) -> Self {
        let HostInput {
            directory_id,
            deadline,
            cancel,
            wake,
            observations,
            live,
        } = input;
        Self {
            delegation: call.delegation.clone(),
            services: engine.capabilities().clone(),
            cap: crate::native_ops::CapabilityContext {
                live,
                bid: call.bid,
                origin: call.id,
                cancel,
                streams: Arc::default(),
            },
            directory_id,
            observations,
            wake,
            last_task_query: tokio::sync::Mutex::default(),
            deadline,
        }
    }
    fn is_trigger(&self) -> bool {
        self.wake.is_none()
    }
    async fn io(
        &self,
        op: String,
        args: Value,
        data: Option<Vec<u8>>,
    ) -> std::result::Result<Reply, HostError> {
        if self.cap.cancel.is_cancelled() || Instant::now() >= *self.deadline.borrow() {
            return Err("task stopped or expired".into());
        }
        io::execute(self, &op, args, data).await
    }

    async fn emit(&self, blocks: Blocks) -> std::result::Result<HistoryId, String> {
        let Some(wake) = &self.wake else {
            return Err("branch.emit is not available in trigger_code; return from trigger_code to finish waiting".into());
        };
        self.services
            .db
            .emit_task(
                self.cap.bid,
                self.cap.origin,
                Delivery::new(blocks.into_output(), None),
                wake.clone(),
            )
            .await
            .map_err(|e| e.to_string())
    }
    async fn detach(&self, blocks: Blocks) -> std::result::Result<Value, String> {
        let Some(wake) = &self.wake else {
            return Err("task.detach is not available in trigger_code".into());
        };
        self.services
            .db
            .detach_task(
                self.cap.bid,
                self.cap.origin,
                Delivery::new(blocks.into_output(), None),
                wake.clone(),
            )
            .await
            .map_err(|e| e.to_string())
    }
}
