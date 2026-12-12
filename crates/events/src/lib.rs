mod draft;
mod frame;
mod sse;
mod stream;
use draft::{ActiveDraft, DraftItem, DraftState, RelayUpdate};
pub use frame::{Notice, text_frame};
use mygo_types::id::{BranchId, MessageId, RunId};
use serde::Serialize;
use serde_json::{Value, json};
pub use sse::SseLines;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
pub use stream::{BranchEventStream, NextBranchNotice};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
const GLOBAL_CHANNEL_CAPACITY: usize = 256;
const BRANCH_CHANNEL_CAPACITY: usize = 256;

#[derive(Debug)]
pub struct RelayError(&'static str);

impl std::fmt::Display for RelayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for RelayError {}

struct BranchRelay {
    browsers: usize,
    cancel: CancellationToken,
    peer: Option<String>,
    shadow: DraftState,
}

impl Drop for BranchRelay {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[derive(Default)]
struct BranchStream {
    tx: Option<broadcast::WeakSender<Notice>>,
    local: DraftState,
    relay: Option<BranchRelay>,
    upstreams: usize,
    next_seq: u64,
    view_changes: u64,
}

impl BranchStream {
    fn subscribers(&self) -> usize {
        self.tx
            .as_ref()
            .and_then(|w| w.upgrade())
            .map_or(0, |tx| tx.receiver_count())
    }

    fn send(&mut self, name: &'static str, message_id: Option<MessageId>, data: &impl Serialize) {
        if let Some(tx) = self.tx.as_ref().and_then(|w| w.upgrade())
            && tx.receiver_count() > 0
            && let Ok(notice) = Notice::json(self.next_seq, name, message_id, data)
        {
            self.next_seq = self.next_seq.wrapping_add(1);
            let _ = tx.send(notice);
        }
    }

    fn broadcast_remote(&mut self, mut notice: Notice) {
        if let Some(tx) = self.tx.as_ref().and_then(|w| w.upgrade()) {
            notice.seq = self.next_seq;
            notice.remote = true;
            self.next_seq = self.next_seq.wrapping_add(1);
            let _ = tx.send(notice);
        }
    }

    fn resync_relay(&mut self, view: String) {
        let Some(relay) = &mut self.relay else {
            return;
        };
        // A transport gap can resume the same call. A stream.clear would permanently close it in browsers.
        if let Some(draft) = &mut relay.shadow.draft {
            *draft = ActiveDraft::new(draft.run_id);
            relay.shadow.snapshot = None;
        }
        let fallback = relay.shadow.snapshot();
        let snapshot = if relay.peer.is_none() {
            self.local.snapshot().or(fallback)
        } else {
            fallback
        };
        self.broadcast_remote(Notice::json(0, "resync", None, &json!({"view": view})).unwrap());
        if let Some(n) = snapshot {
            self.broadcast_remote(n);
        }
    }

    fn join_relay(
        &mut self,
        launch: impl FnOnce() -> (CancellationToken, Option<String>),
    ) -> CancellationToken {
        let relay = self.relay.get_or_insert_with(|| {
            let (cancel, peer) = launch();
            BranchRelay {
                browsers: 0,
                cancel,
                peer,
                shadow: DraftState::default(),
            }
        });
        relay.browsers += 1;
        relay.cancel.clone()
    }

    fn current_draft(&mut self, browser: bool) -> &mut DraftState {
        if browser
            && let Some(relay) = &mut self.relay
            && relay.peer.is_some()
        {
            &mut relay.shadow
        } else {
            &mut self.local
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct HubStats {
    pub global_subscribers: usize,
    pub branch_subscribers: usize,
    pub active_drafts: usize,
    pub active_draft_bytes: usize,
    pub lagged_resyncs: u64,
    pub relayed_dedups: u64,
}

struct HubInner {
    global: broadcast::Sender<Notice>,
    instance_id: String,
    branches: Mutex<HashMap<BranchId, Arc<Mutex<BranchStream>>>>,
    lagged_resyncs: AtomicU64,
    relayed_dedups: AtomicU64,
}

#[derive(Clone)]
pub struct Hub(Arc<HubInner>);

impl Hub {
    pub fn new() -> Result<Self, getrandom::Error> {
        let mut raw = [0u8; 8];
        getrandom::fill(&mut raw)?;
        let instance_id: String = raw.iter().map(|b| format!("{b:02x}")).collect();
        let (global, _) = broadcast::channel(GLOBAL_CHANNEL_CAPACITY);
        Ok(Self(Arc::new(HubInner {
            global,
            instance_id,
            branches: Mutex::default(),
            lagged_resyncs: AtomicU64::new(0),
            relayed_dedups: AtomicU64::new(0),
        })))
    }

    fn with_branch<R>(
        &self,
        bid: BranchId,
        create: bool,
        f: impl FnOnce(&mut BranchStream) -> R,
    ) -> Option<R> {
        let stream = {
            let mut branches = self.0.branches.lock().unwrap();
            if create {
                branches.entry(bid).or_default().clone()
            } else {
                branches.get(&bid)?.clone()
            }
        };
        let mut state = stream.lock().unwrap();
        let result = f(&mut state);
        let idle = state.local.draft.is_none()
            && state.relay.is_none()
            && state.tx.as_ref().is_none_or(|w| w.strong_count() == 0);
        if idle {
            state.local.last_cleared = None;
            state.local.snapshot = None;
        }
        let retire = idle && state.view_changes == 0;
        drop(state);
        if retire {
            let mut branches = self.0.branches.lock().unwrap();
            // A concurrent publisher or subscriber can have revived (or replaced) this entry.
            if Arc::strong_count(&stream) == 2
                && branches.get(&bid).is_some_and(|s| Arc::ptr_eq(s, &stream))
            {
                let s = stream.lock().unwrap();
                if s.local.draft.is_none()
                    && s.relay.is_none()
                    && s.view_changes == 0
                    && s.tx.as_ref().is_none_or(|w| w.strong_count() == 0)
                {
                    branches.remove(&bid);
                }
            }
            drop(stream);
        }
        Some(result)
    }

    pub fn stats(&self) -> HubStats {
        let ids: Vec<_> = self.0.branches.lock().unwrap().keys().copied().collect();
        let mut stats = HubStats {
            global_subscribers: self.0.global.receiver_count(),
            branch_subscribers: 0,
            active_drafts: 0,
            active_draft_bytes: 0,
            lagged_resyncs: self.0.lagged_resyncs.load(Ordering::Relaxed),
            relayed_dedups: self.0.relayed_dedups.load(Ordering::Relaxed),
        };
        for bid in ids {
            self.with_branch(bid, false, |s| {
                stats.branch_subscribers += s.subscribers();
                stats.active_drafts += usize::from(s.local.draft.is_some());
                stats.active_draft_bytes += s.local.draft_bytes();
            });
        }
        stats
    }

    pub fn branch_stats(&self, bid: BranchId) -> (usize, usize) {
        self.with_branch(bid, false, |s| (s.subscribers(), s.local.draft_bytes()))
            .unwrap_or_default()
    }

    pub fn record_lagged(&self) {
        self.0.lagged_resyncs.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_relayed_dedup(&self) {
        self.0.relayed_dedups.fetch_add(1, Ordering::Relaxed);
    }

    pub fn subscribe_global(&self) -> (broadcast::Sender<Notice>, broadcast::Receiver<Notice>) {
        (self.0.global.clone(), self.0.global.subscribe())
    }

    pub fn has_global_subscribers(&self) -> bool {
        self.0.global.receiver_count() > 0
    }

    pub fn publish_global(&self, name: &'static str, data: Value) {
        self.publish_global_serializable(name, &data);
    }

    pub fn publish_global_serializable<T: Serialize>(&self, name: &'static str, data: &T) {
        if self.has_global_subscribers()
            && let Ok(notice) = Notice::json(0, name, None, data)
        {
            let _ = self.0.global.send(notice);
        }
    }

    fn view(&self, changes: u64) -> String {
        format!("{}:{}", self.0.instance_id, changes + 1)
    }

    pub fn view_token(&self, bid: BranchId) -> String {
        self.view(
            self.with_branch(bid, false, |s| s.view_changes)
                .unwrap_or_default(),
        )
    }

    pub fn bump_view_rev(&self, bid: BranchId) -> String {
        self.with_branch(bid, true, |s| {
            s.view_changes += 1;
            s.local.snapshot = None;
            self.view(s.view_changes)
        })
        .unwrap()
    }

    pub fn has_branch_subscribers(&self, bid: BranchId) -> bool {
        self.with_branch(bid, false, |s| s.subscribers() > 0)
            .unwrap_or(false)
    }

    pub fn publish_branch(&self, bid: BranchId, name: &'static str, data: Value) {
        self.publish_branch_serializable(bid, name, None, &data);
    }

    pub fn publish_branch_serializable<T: Serialize>(
        &self,
        bid: BranchId,
        name: &'static str,
        message_id: Option<MessageId>,
        data: &T,
    ) {
        self.with_branch(bid, false, |s| s.send(name, message_id, data));
    }

    fn subscribe_branch(
        &self,
        bid: BranchId,
        upstream: bool,
        launch: Option<impl FnOnce() -> (CancellationToken, Option<String>)>,
    ) -> (
        broadcast::Sender<Notice>,
        broadcast::Receiver<Notice>,
        Option<Notice>,
        String,
        u64,
        Option<CancellationToken>,
    ) {
        self.with_branch(bid, true, |entry| {
            let tx = entry
                .tx
                .as_ref()
                .and_then(|w| w.upgrade())
                .unwrap_or_else(|| {
                    let (tx, _) = broadcast::channel(BRANCH_CHANNEL_CAPACITY);
                    entry.tx = Some(tx.downgrade());
                    tx
                });
            let rx = tx.subscribe();
            entry.upstreams += usize::from(upstream);
            let relay = launch.map(|start| entry.join_relay(start));
            let snapshot =
                if relay.is_some() && entry.relay.as_ref().is_some_and(|r| r.peer.is_some()) {
                    entry.current_draft(true).snapshot()
                } else if entry
                    .local
                    .draft
                    .as_ref()
                    .is_some_and(|d| !d.items.is_empty())
                {
                    entry.local.snapshot()
                } else {
                    None
                };
            (
                tx,
                rx,
                snapshot,
                self.view(entry.view_changes),
                entry.next_seq,
                relay,
            )
        })
        .unwrap()
    }

    pub fn relay_event(
        &self,
        bid: BranchId,
        cancel: &CancellationToken,
        name: &str,
        data: &str,
        message_id: Option<MessageId>,
    ) -> Result<(), RelayError> {
        if name.is_empty() || name.contains(['\r', '\n']) {
            return Err(RelayError("invalid remote SSE event name"));
        }
        let update =
            RelayUpdate::parse(name, data).map_err(|_| RelayError("invalid remote draft event"))?;
        let notice =
            (!matches!(name, "draft.finished" | "draft.cleared" | "resync")).then(|| Notice {
                seq: 0,
                name_len: name.len(),
                remote: true,
                message_id,
                frame: text_frame(name, data),
            });
        self.with_branch(bid, false, |s| {
            let Some(relay) = &mut s.relay else {
                return Ok(());
            };
            if &relay.cancel != cancel || cancel.is_cancelled() {
                return Ok(());
            }
            if let Err(e) = update.apply(&mut relay.shadow) {
                relay.shadow = DraftState::default();
                return Err(e);
            }
            if let Some(n) = notice {
                s.broadcast_remote(n);
            } else if name == "resync" {
                s.resync_relay(self.view(s.view_changes));
            }
            Ok(())
        })
        .unwrap_or(Ok(()))
    }

    pub fn reset_relay(&self, bid: BranchId, cancel: &CancellationToken, peer: Option<String>) {
        self.with_branch(bid, false, |s| {
            let Some(relay) = &mut s.relay else {
                return;
            };
            if &relay.cancel != cancel || cancel.is_cancelled() {
                return;
            }
            relay.peer = peer;
            s.resync_relay(self.view(s.view_changes));
        });
    }

    fn lag_recovery(&self, bid: BranchId, browser: bool) -> (String, Option<Notice>, u64) {
        self.with_branch(bid, false, |s| {
            (
                self.view(s.view_changes),
                s.current_draft(browser).snapshot(),
                s.next_seq,
            )
        })
        .unwrap_or_else(|| (self.view(0), None, 0))
    }

    pub fn start_call(&self, bid: BranchId, run_id: RunId) {
        self.with_branch(bid, true, |entry| {
            entry.local.snapshot = None;
            entry.local.draft = Some(ActiveDraft::new(run_id));
        });
    }

    pub fn item_started(
        &self,
        bid: BranchId,
        run_id: RunId,
        output_index: u32,
        kind: String,
        name: Option<String>,
        call_id: Option<String>,
    ) {
        self.with_branch(bid, true, |entry| {
            if entry.subscribers() > 0 {
                #[derive(Serialize)]
                struct Started<'a> {
                    call_id: &'a Option<String>,
                    kind: &'a str,
                    run_id: RunId,
                    name: &'a Option<String>,
                    output_index: u32,
                }
                entry.send(
                    "message.started",
                    None,
                    &Started {
                        call_id: &call_id,
                        kind: &kind,
                        run_id,
                        name: &name,
                        output_index,
                    },
                );
            }
            entry
                .local
                .insert(run_id, DraftItem::new(output_index, kind, name, call_id));
        });
    }

    pub fn append_delta(
        &self,
        bid: BranchId,
        run_id: RunId,
        output_index: u32,
        field: &'static str,
        delta: &str,
    ) {
        if delta.is_empty() {
            return;
        }
        self.with_branch(bid, true, |entry| {
            entry.local.append(run_id, output_index, field, delta);
            #[derive(Serialize)]
            struct Delta<'a> {
                delta: &'a str,
                field: &'a str,
                run_id: RunId,
                output_index: u32,
            }
            entry.send(
                "message.delta",
                None,
                &Delta {
                    delta,
                    field,
                    run_id,
                    output_index,
                },
            );
        });
    }

    pub fn finish_item(&self, bid: BranchId, run_id: RunId, output_index: u32) {
        self.with_branch(bid, false, |entry| {
            if entry.local.finish(run_id, output_index) && entry.upstreams > 0 {
                // Saved history has no output index. Mirror the runner's exact removal on QUIC.
                entry.send(
                    "draft.finished",
                    None,
                    &json!({"run_id":run_id,"output_index":output_index}),
                );
            }
        });
    }

    pub fn clear_call(&self, bid: BranchId, run_id: RunId, emit_clear: bool) {
        self.with_branch(bid, false, |entry| {
            if let Some(had_items) = entry.local.clear(run_id) {
                if had_items && emit_clear {
                    entry.send("stream.clear", None, &json!({"run_id":run_id}));
                } else if entry.upstreams > 0 {
                    entry.send("draft.cleared", None, &json!({"run_id":run_id}));
                }
            }
        });
    }

    pub fn remove_branch(&self, bid: BranchId) {
        self.0.branches.lock().unwrap().remove(&bid);
    }
}
