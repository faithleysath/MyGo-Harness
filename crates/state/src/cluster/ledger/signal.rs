use std::sync::Mutex;
use tokio::sync::Notify;

#[derive(Default)]
struct SignalState {
    gov: bool,
    catalog: bool,
    graph: bool,
    self_meta: bool,
}

#[derive(Default)]
pub struct DirtyBatch {
    pub gov: bool,
    pub catalog: bool,
    pub graph: bool,
    pub self_meta: bool,
}

pub struct ClusterSignal {
    state: Mutex<SignalState>,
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
        {
            let mut st = self.state.lock().unwrap();
            if catalog {
                st.catalog = true;
            }
            if graph {
                st.graph = true;
            }
        }
        self.notify.notify_one();
    }

    pub fn notify_self_meta(&self) {
        self.state.lock().unwrap().self_meta = true;
        self.notify.notify_one();
    }

    pub fn take(&self) -> DirtyBatch {
        let mut st = self.state.lock().unwrap();
        DirtyBatch {
            gov: std::mem::take(&mut st.gov),
            catalog: std::mem::take(&mut st.catalog),
            graph: std::mem::take(&mut st.graph),
            self_meta: std::mem::take(&mut st.self_meta),
        }
    }

    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}
