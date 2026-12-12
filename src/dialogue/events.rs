use crate::{
    App, Error, Result,
    events::{BranchEventStream, NextBranchNotice, Notice, text_frame},
    id::{BranchId, MessageId},
};
use axum::{
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderValue, header},
    response::{IntoResponse, Response},
};
use futures_util::{Stream, StreamExt};
use serde_json::json;
use std::{
    collections::{HashSet, VecDeque},
    convert::Infallible,
    time::Duration,
};
use tokio::sync::broadcast::error::RecvError;
use tokio_util::sync::CancellationToken;
fn sse_response(stream: impl Stream<Item = Bytes> + Send + 'static) -> Response {
    let interval = Duration::from_secs(15);
    let frames = futures_util::stream::unfold(
        (Box::pin(stream), Box::pin(tokio::time::sleep(interval))),
        move |(mut stream, mut timer)| async move {
            let frame = tokio::select! {
                biased;
                next = stream.next() => next?,
                _ = &mut timer => Bytes::from_static(b":\n\n"),
            };
            timer.as_mut().reset(tokio::time::Instant::now() + interval);
            Some((Ok::<_, Infallible>(frame), (stream, timer)))
        },
    );
    (
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        Body::from_stream(frames),
    )
        .into_response()
}

pub async fn subscribe_global(State(app): State<App>) -> Result<Response> {
    // Register on the writer thread so every change after this read is already queued.
    let (rx, cursor) = app
        .db
        .call(crate::store::Store::open_workspace_stream)
        .await?;
    Ok(sse_response(futures_util::stream::unfold(
        (Some(cursor), rx, app),
        |(ready, mut rx, app)| async move {
            let cursor_frame =
                |name, cursor| text_frame(name, &json!({"commit_cursor":cursor}).to_string());
            if let Some(cursor) = ready {
                return Some((cursor_frame("ready", cursor), (None, rx, app)));
            }
            let received = tokio::select! {
                biased;
                _ = app.stopping.cancelled() => return None,
                msg = rx.recv() => msg,
            };
            let frame = match received {
                Ok(msg) => msg.into_frame(),
                Err(RecvError::Lagged(_)) => {
                    app.streams.record_lagged();
                    let (fresh, cursor) = app
                        .db
                        .call(crate::store::Store::open_workspace_stream)
                        .await
                        .ok()?;
                    rx = fresh;
                    cursor_frame("resync", cursor)
                }
                Err(RecvError::Closed) => return None,
            };
            Some((frame, (None, rx, app)))
        },
    )))
}

fn launch_relay(app: &App, bid: BranchId) -> (CancellationToken, Option<String>) {
    let mut runner = app.exec.presence().watch_remote_runner(bid);
    let peer = runner.borrow_and_update().clone();
    let cancel = app.stopping.child_token();
    let exec = app.exec.clone();
    let hub = app.streams.clone();
    let initial = peer.clone();
    let token = cancel.clone();
    app.workers.spawn(async move {
        exec.run_event_relay(hub, bid, runner, initial, token).await;
    });
    (cancel, peer)
}

struct SeenSavedMessages {
    order: VecDeque<MessageId>,
    set: HashSet<MessageId>,
}

impl SeenSavedMessages {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            set: HashSet::new(),
        }
    }

    fn insert(&mut self, id: MessageId) -> bool {
        if !self.set.insert(id) {
            return false;
        }
        self.order.push_back(id);
        if self.order.len() > 256
            && let Some(old) = self.order.pop_front()
        {
            self.set.remove(&old);
        }
        true
    }

    fn accept(&mut self, n: &Notice) -> bool {
        n.name() != "message.saved" || n.message_id().is_none_or(|id| self.insert(id))
    }
}

pub async fn subscribe(State(app): State<App>, Path(bid): Path<BranchId>) -> Result<Response> {
    let shared = (app.exec.presence().known_peer_count() > 0).then(|| app.clone());
    let local = app
        .db
        .call(move |s| {
            s.open_branch_stream(
                bid,
                false,
                shared.map(|app| move || launch_relay(&app, bid)),
            )
        })
        .await?
        .ok_or_else(|| Error::from(rusqlite::Error::QueryReturnedNoRows))?;
    let initial_view = local.initial_view().to_owned();
    let cluster_rx = app.exec.presence().subscribe_cluster_active();
    enum BranchSsePhase {
        SendReady,
        Solo(tokio::sync::watch::Receiver<bool>),
        ActivateCluster,
        Cluster(SeenSavedMessages),
        Done,
    }
    struct BranchSseState {
        phase: BranchSsePhase,
        app: App,
        local: BranchEventStream,
        cluster_rx: Option<tokio::sync::watch::Receiver<bool>>,
    }
    let stream = futures_util::stream::unfold(
        BranchSseState {
            phase: BranchSsePhase::SendReady,
            app,
            local,
            cluster_rx: Some(cluster_rx),
        },
        move |mut st| async move {
            loop {
                match std::mem::replace(&mut st.phase, BranchSsePhase::Done) {
                    BranchSsePhase::SendReady => {
                        let frame = text_frame("ready", st.local.initial_payload());
                        let mut crx = st.cluster_rx.take().unwrap();
                        if !st.local.has_relay() && !*crx.borrow_and_update() {
                            st.phase = BranchSsePhase::Solo(crx);
                        } else {
                            drop(crx);
                            st.phase = BranchSsePhase::ActivateCluster;
                        }
                        return Some((frame, st));
                    }
                    BranchSsePhase::Solo(mut crx) => {
                        if let Some(snap) = st.local.take_initial_snapshot() {
                            st.phase = BranchSsePhase::Solo(crx);
                            return Some((snap.into_frame(), st));
                        }
                        match st.local.next_or_cluster(&st.app.stopping, &mut crx).await {
                            NextBranchNotice::Event(notice) => {
                                st.phase = BranchSsePhase::Solo(crx);
                                return Some((notice.into_frame(), st));
                            }
                            NextBranchNotice::Closed => return None,
                            NextBranchNotice::ClusterActive => {
                                drop(crx);
                                st.phase = BranchSsePhase::ActivateCluster;
                            }
                        }
                    }
                    BranchSsePhase::ActivateCluster => {
                        if !st.local.has_relay() {
                            st.local.enable_relay(|| launch_relay(&st.app, bid));
                        }
                        let snap = st.local.take_initial_snapshot();
                        st.phase = BranchSsePhase::Cluster(SeenSavedMessages::new());
                        if let Some(snap) = snap {
                            return Some((snap.into_frame(), st));
                        }
                    }
                    BranchSsePhase::Cluster(mut seen) => {
                        while let NextBranchNotice::Event(notice) =
                            st.local.next(&st.app.stopping).await
                        {
                            if seen.accept(&notice) {
                                st.phase = BranchSsePhase::Cluster(seen);
                                return Some((notice.into_frame(), st));
                            } else if notice.is_remote() {
                                st.app.streams.record_relayed_dedup();
                            }
                        }
                        return None;
                    }
                    BranchSsePhase::Done => return None,
                }
            }
        },
    );
    let mut res = sse_response(stream);
    if let Ok(hv) = HeaderValue::from_str(&initial_view) {
        res.headers_mut().insert("x-history-view", hv);
    }
    Ok(res)
}
