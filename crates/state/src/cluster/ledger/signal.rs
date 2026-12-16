use std::sync::Mutex;
use tokio::sync::Notify;

#[derive(Default)]
pub struct DirtyBatch {
    pub gov: bool,
    pub records: bool,
    pub self_meta: bool,
}

pub struct ClusterSignal {
    state: Mutex<DirtyBatch>,
    notify: Notify,
}

impl Default for ClusterSignal {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterSignal {
    pub fn new() -> Self {
        Self {
            state: Mutex::default(),
            notify: Notify::new(),
        }
    }

    pub(crate) fn notify_gov(&self) {
        self.state.lock().unwrap().gov = true;
        self.notify.notify_one();
    }

    pub fn notify_changes(&self, catalog: bool, graph: bool) {
        if !catalog && !graph {
            return;
        }
        self.state.lock().unwrap().records = true;
        self.notify.notify_one();
    }

    pub fn notify_self_meta(&self) {
        self.state.lock().unwrap().self_meta = true;
        self.notify.notify_one();
    }

    pub fn take(&self) -> DirtyBatch {
        std::mem::take(&mut *self.state.lock().unwrap())
    }

    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}
