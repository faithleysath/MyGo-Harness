use super::{ClusterNet, report::summarize_net_report};
use iroh::Endpoint;
use std::sync::Arc;
impl ClusterNet {
    pub(super) async fn net_report_watch_loop(self: Arc<Self>, endpoint: Endpoint) {
        use iroh::Watcher as _;
        let mut watcher = endpoint.net_report();
        if let Some(ref rep) = watcher.get() {
            self.presence.set_local_net(Some(summarize_net_report(rep)));
        }
        loop {
            let next = tokio::select! {
                biased;
                _ = self.stopping.cancelled() => return,
                _ = endpoint.closed() => return,
                res = watcher.updated() => match res {
                    Ok(rep) => rep,
                    Err(_) => return,
                },
            };
            self.presence
                .set_local_net(next.as_ref().map(summarize_net_report));
        }
    }
}
