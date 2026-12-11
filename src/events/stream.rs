use super::{BRANCH_CHANNEL_CAPACITY, BranchId, Hub, Notice};
use serde_json::json;
use std::collections::VecDeque;
use tokio::sync::broadcast::{
    self,
    error::{RecvError, TryRecvError},
};
use tokio_util::sync::CancellationToken;
pub enum NextBranchNotice {
    Event(Notice),
    ClusterActive,
    Closed,
}

pub struct BranchEventStream {
    bid: BranchId,
    hub: Hub,
    sender: Option<broadcast::Sender<Notice>>,
    rx: broadcast::Receiver<Notice>,
    initial_payload: String,
    initial_view: String,
    initial_snapshot: Option<Notice>,
    min_seq: u64,
    min_remote_seq: u64,
    relay: Option<CancellationToken>,
    upstream: bool,
    queued: VecDeque<NextBranchNotice>,
}

impl Drop for BranchEventStream {
    fn drop(&mut self) {
        let sender = self.sender.take();
        self.hub.with_branch(self.bid, false, |s| {
            if self.upstream
                && let Some(tx) = s.tx.as_ref().and_then(|w| w.upgrade())
                && sender.as_ref().is_some_and(|ours| tx.same_channel(ours))
            {
                s.upstreams -= 1;
            }
            if let (Some(ours), Some(relay)) = (&self.relay, &mut s.relay)
                && ours == &relay.cancel
            {
                relay.browsers -= 1;
                if relay.browsers == 0 {
                    s.relay = None;
                }
            }
            drop(sender);
        });
    }
}

impl BranchEventStream {
    pub(crate) fn listen(
        hub: &Hub,
        bid: BranchId,
        initial_payload: String,
        upstream: bool,
        launch: Option<impl FnOnce() -> (CancellationToken, Option<String>)>,
    ) -> Self {
        let (sender, rx, initial_snapshot, initial_view, min_seq, relay) =
            hub.subscribe_branch(bid, upstream, launch);
        Self {
            bid,
            hub: hub.clone(),
            sender: Some(sender),
            rx,
            initial_payload,
            initial_view,
            initial_snapshot,
            min_seq,
            min_remote_seq: min_seq,
            relay,
            upstream,
            queued: VecDeque::new(),
        }
    }

    pub(crate) fn has_relay(&self) -> bool {
        self.relay.is_some()
    }
    pub(crate) fn enable_relay(
        &mut self,
        launch: impl FnOnce() -> (CancellationToken, Option<String>),
    ) {
        self.hub.with_branch(self.bid, true, |s| {
            self.relay = Some(s.join_relay(launch));
            self.min_remote_seq = s.next_seq;
            if s.relay.as_ref().is_some_and(|r| r.peer.is_some()) {
                self.initial_snapshot = s.current_draft(true).snapshot();
            }
        });
    }

    fn accepts(&self, n: &Notice) -> bool {
        n.seq >= self.min_seq
            && (!n.remote || (self.relay.is_some() && n.seq >= self.min_remote_seq))
            && (self.upstream || !matches!(n.name(), "draft.finished" | "draft.cleared"))
    }

    pub fn initial_payload(&self) -> &str {
        &self.initial_payload
    }

    pub fn initial_view(&self) -> &str {
        &self.initial_view
    }

    pub fn take_initial_snapshot(&mut self) -> Option<Notice> {
        self.initial_snapshot.take()
    }

    pub async fn next(&mut self, stopping: &CancellationToken) -> NextBranchNotice {
        self.next_inner(stopping, None).await
    }

    pub(crate) async fn next_or_cluster(
        &mut self,
        stopping: &CancellationToken,
        cluster_rx: &mut tokio::sync::watch::Receiver<bool>,
    ) -> NextBranchNotice {
        self.next_inner(stopping, Some(cluster_rx)).await
    }

    // Cancel-safe: every .await is a cancel-safe select over stopping/cluster_rx/rx.recv,
    // and lag recovery runs synchronously via Hub with no .await after recv() resolves.
    async fn next_inner(
        &mut self,
        stopping: &CancellationToken,
        mut cluster_rx: Option<&mut tokio::sync::watch::Receiver<bool>>,
    ) -> NextBranchNotice {
        loop {
            if let Some(ev) = self.queued.pop_front() {
                return ev;
            }
            enum Incoming {
                Msg(std::result::Result<Notice, RecvError>),
                ClusterChanged(std::result::Result<(), tokio::sync::watch::error::RecvError>),
            }
            let received = match cluster_rx.as_deref_mut() {
                Some(rx_cluster) => tokio::select! {
                    biased;
                    _ = stopping.cancelled() => return NextBranchNotice::Closed,
                    res = rx_cluster.changed() => Incoming::ClusterChanged(res),
                    msg = self.rx.recv() => Incoming::Msg(msg),
                },
                None => tokio::select! {
                    biased;
                    _ = stopping.cancelled() => return NextBranchNotice::Closed,
                    msg = self.rx.recv() => Incoming::Msg(msg),
                },
            };
            match received {
                Incoming::ClusterChanged(res) => {
                    if let Some(rx_cluster) = cluster_rx.as_deref_mut()
                        && res.is_ok()
                        && *rx_cluster.borrow_and_update()
                    {
                        return NextBranchNotice::ClusterActive;
                    }
                }
                Incoming::Msg(Ok(notice)) => {
                    if !self.accepts(&notice) {
                        continue;
                    }
                    return NextBranchNotice::Event(notice);
                }
                Incoming::Msg(Err(RecvError::Lagged(_))) => {
                    self.hub.record_lagged();
                    let (view, recovery, draft_seq) =
                        self.hub.lag_recovery(self.bid, self.relay.is_some());
                    self.min_seq = self.min_seq.max(draft_seq);
                    self.queued.clear();
                    if let Some(notice) = recovery {
                        self.queued.push_back(NextBranchNotice::Event(notice));
                    }
                    // Advance rx past pre-recovery messages already covered by resync + recovery
                    // so the ring buffer regains full headroom before returning resync.
                    for _ in 0..BRANCH_CHANNEL_CAPACITY {
                        match self.rx.try_recv() {
                            Ok(n) if !self.accepts(&n) => continue,
                            Ok(n) => {
                                self.queued.push_back(NextBranchNotice::Event(n));
                                break;
                            }
                            Err(
                                TryRecvError::Empty
                                | TryRecvError::Closed
                                | TryRecvError::Lagged(_),
                            ) => {
                                break;
                            }
                        }
                    }
                    return NextBranchNotice::Event(
                        Notice::json(0, "resync", None, &json!({"view": view})).unwrap(),
                    );
                }
                Incoming::Msg(Err(RecvError::Closed)) => return NextBranchNotice::Closed,
            }
        }
    }
}
