use crate::{
    App, Error, Result,
    id::{CallId, ItemId, SessionId},
    store::session,
};
use axum::{
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderValue, header},
    response::{IntoResponse, Response},
};
use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::broadcast::{
    self,
    error::{RecvError, TryRecvError},
};
use tokio_util::sync::CancellationToken;

const MAX_DRAFT_FIELD_BYTES: usize = 256 * 1024;
const MAX_RELAY_DRAFT_BYTES: usize = 8 * 1024 * 1024;
const MAX_RELAY_DRAFT_ITEMS: usize = 4096;
const GLOBAL_CHANNEL_CAPACITY: usize = 256;
const SESSION_CHANNEL_CAPACITY: usize = 256;

#[derive(Clone)]
pub struct Notice {
    seq: u64,
    name_len: usize,
    remote: bool,
    item_id: Option<ItemId>,
    frame: Bytes,
}

impl Notice {
    fn json(
        seq: u64,
        name: &'static str,
        item_id: Option<ItemId>,
        value: &impl Serialize,
    ) -> serde_json::Result<Self> {
        let mut frame = Vec::new();
        frame.extend_from_slice(b"event: ");
        frame.extend_from_slice(name.as_bytes());
        frame.extend_from_slice(b"\ndata: ");
        serde_json::to_writer(&mut frame, value)?;
        frame.extend_from_slice(b"\n\n");
        Ok(Self {
            seq,
            name_len: name.len(),
            remote: false,
            item_id,
            frame: frame.into(),
        })
    }

    pub fn name(&self) -> &str {
        let start = b"event: ".len();
        std::str::from_utf8(&self.frame[start..start + self.name_len]).expect("SSE event name")
    }

    pub fn item_id(&self) -> Option<ItemId> {
        self.item_id
    }

    // Only compact JSON produced by json() enters a Notice.
    pub fn data(&self) -> &str {
        let start = b"event: ".len() + self.name_len + b"\ndata: ".len();
        std::str::from_utf8(&self.frame[start..self.frame.len() - 2]).expect("serialized JSON")
    }
}

fn text_frame(event: &str, data: &str) -> Bytes {
    assert!(!event.contains(['\r', '\n']));
    let mut out = Vec::with_capacity(event.len() + data.len() + 16);
    out.extend_from_slice(b"event: ");
    out.extend_from_slice(event.as_bytes());
    out.push(b'\n');
    if !data.is_empty() {
        out.extend_from_slice(b"data: ");
        for part in data.split_inclusive(['\r', '\n']) {
            out.extend_from_slice(part.as_bytes());
            if part.ends_with(['\r', '\n']) {
                out.extend_from_slice(b"data: ");
            }
        }
        out.push(b'\n');
    }
    out.push(b'\n');
    out.into()
}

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

#[derive(Serialize, Deserialize)]
struct DraftItem {
    // The former Value snapshot sorted these keys lexicographically.
    arguments: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    call_id: Option<String>,
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    output_index: u32,
    reasoning: String,
    text: String,
}

impl DraftItem {
    fn bytes(&self) -> usize {
        self.arguments.len() + self.text.len() + self.reasoning.len()
    }

    fn metadata_bytes(&self) -> usize {
        self.kind.len()
            + self.name.as_ref().map_or(0, String::len)
            + self.call_id.as_ref().map_or(0, String::len)
    }

    fn new(output_index: u32, kind: String, name: Option<String>, call_id: Option<String>) -> Self {
        Self {
            output_index,
            kind,
            name,
            call_id,
            text: String::new(),
            reasoning: String::new(),
            arguments: String::new(),
        }
    }
}

struct ActiveDraft {
    llm_call_id: CallId,
    items: BTreeMap<u32, DraftItem>,
    bytes: usize,
    metadata_bytes: usize,
}
impl ActiveDraft {
    fn new(llm_call_id: CallId) -> Self {
        Self {
            llm_call_id,
            items: BTreeMap::new(),
            bytes: 0,
            metadata_bytes: 0,
        }
    }
}

#[derive(Default)]
struct DraftState {
    draft: Option<ActiveDraft>,
    last_cleared: Option<CallId>,
    snapshot: Option<Notice>,
}

impl DraftState {
    fn draft_for(&mut self, call: CallId) -> &mut ActiveDraft {
        self.snapshot = None;
        if self.draft.as_ref().is_none_or(|d| d.llm_call_id != call) {
            self.draft = Some(ActiveDraft::new(call));
        }
        self.draft.as_mut().unwrap()
    }

    fn draft_bytes(&self) -> usize {
        self.draft.as_ref().map_or(0, |d| d.bytes)
    }

    fn insert(&mut self, call: CallId, item: DraftItem) {
        let draft = self.draft_for(call);
        draft.bytes += item.bytes();
        draft.metadata_bytes += item.metadata_bytes();
        if let Some(old) = draft.items.insert(item.output_index, item) {
            draft.bytes -= old.bytes();
            draft.metadata_bytes -= old.metadata_bytes();
        }
    }

    fn append(&mut self, llm_call_id: CallId, output_index: u32, field: &str, delta: &str) {
        let draft = self.draft_for(llm_call_id);
        let item = draft.items.entry(output_index).or_insert_with(|| {
            let kind = match field {
                "arguments" => "function_call",
                "reasoning" => "reasoning",
                _ => "message",
            };
            draft.metadata_bytes += kind.len();
            DraftItem::new(output_index, kind.to_owned(), None, None)
        });
        let target = match field {
            "reasoning" => &mut item.reasoning,
            "arguments" => &mut item.arguments,
            _ => &mut item.text,
        };
        if target.len() < MAX_DRAFT_FIELD_BYTES {
            let keep = delta.floor_char_boundary(MAX_DRAFT_FIELD_BYTES - target.len());
            target.push_str(&delta[..keep]);
            draft.bytes += keep;
        }
    }

    fn finish(&mut self, call: CallId, index: u32) -> bool {
        if let Some(draft) = &mut self.draft
            && draft.llm_call_id == call
            && let Some(item) = draft.items.remove(&index)
        {
            draft.bytes -= item.bytes();
            draft.metadata_bytes -= item.metadata_bytes();
            self.snapshot = None;
            true
        } else {
            false
        }
    }

    fn clear(&mut self, call: CallId) -> Option<bool> {
        if self.draft.as_ref()?.llm_call_id != call {
            return None;
        }
        let draft = self.draft.take()?;
        self.snapshot = None;
        self.last_cleared = Some(call);
        Some(!draft.items.is_empty())
    }

    fn snapshot(&mut self) -> Option<Notice> {
        if self.snapshot.is_none() {
            self.snapshot = if let Some(draft) = &self.draft {
                #[derive(Serialize)]
                struct Snapshot<'a> {
                    items: Items<'a>,
                    llm_call_id: CallId,
                }
                struct Items<'a>(&'a BTreeMap<u32, DraftItem>);
                impl Serialize for Items<'_> {
                    fn serialize<S: serde::Serializer>(
                        &self,
                        s: S,
                    ) -> std::result::Result<S::Ok, S::Error> {
                        s.collect_seq(self.0.values())
                    }
                }
                Notice::json(
                    0,
                    "stream.snapshot",
                    None,
                    &Snapshot {
                        items: Items(&draft.items),
                        llm_call_id: draft.llm_call_id,
                    },
                )
                .ok()
            } else {
                self.last_cleared.and_then(|id| {
                    Notice::json(0, "stream.clear", None, &json!({"llm_call_id":id})).ok()
                })
            };
        }
        self.snapshot.clone()
    }
}

#[derive(Deserialize)]
struct DraftPosition {
    llm_call_id: CallId,
    output_index: u32,
}

enum RelayUpdate {
    Snapshot {
        call: CallId,
        items: Vec<DraftItem>,
    },
    Start {
        call: CallId,
        item: DraftItem,
    },
    Delta {
        pos: DraftPosition,
        field: String,
        delta: String,
    },
    Finish(DraftPosition),
    Clear(CallId),
    Reset,
    None,
}

impl RelayUpdate {
    fn parse(event: &str, data: &str) -> serde_json::Result<Self> {
        #[derive(Deserialize)]
        struct Snapshot {
            llm_call_id: CallId,
            items: Vec<DraftItem>,
        }
        #[derive(Deserialize)]
        struct Start {
            #[serde(flatten)]
            pos: DraftPosition,
            kind: String,
            name: Option<String>,
            call_id: Option<String>,
        }
        #[derive(Deserialize)]
        struct Delta {
            #[serde(flatten)]
            pos: DraftPosition,
            field: String,
            delta: String,
        }
        #[derive(Deserialize)]
        struct Clear {
            llm_call_id: CallId,
        }
        Ok(match event {
            "stream.snapshot" => {
                let Snapshot { llm_call_id, items } = serde_json::from_str(data)?;
                Self::Snapshot {
                    call: llm_call_id,
                    items,
                }
            }
            "item.started" => {
                let Start {
                    pos,
                    kind,
                    name,
                    call_id,
                } = serde_json::from_str(data)?;
                let item = DraftItem::new(pos.output_index, kind, name, call_id);
                Self::Start {
                    call: pos.llm_call_id,
                    item,
                }
            }
            "item.delta" => {
                let Delta { pos, field, delta } = serde_json::from_str(data)?;
                Self::Delta { pos, field, delta }
            }
            "draft.finished" => Self::Finish(serde_json::from_str(data)?),
            "stream.clear" | "draft.cleared" => {
                Self::Clear(serde_json::from_str::<Clear>(data)?.llm_call_id)
            }
            "attempt.retry" => Self::Reset,
            _ => Self::None,
        })
    }

    fn apply(self, state: &mut DraftState) -> Result<()> {
        match self {
            Self::Snapshot { call, items } => {
                *state = DraftState::default();
                state.draft_for(call);
                for item in items {
                    if [&item.text, &item.arguments, &item.reasoning]
                        .iter()
                        .any(|s| s.len() > MAX_DRAFT_FIELD_BYTES)
                    {
                        return Err(Error::bad("remote draft field exceeds limit"));
                    }
                    state.insert(call, item);
                }
            }
            Self::Start { call, item } => state.insert(call, item),
            Self::Delta { pos, field, delta } => {
                state.append(pos.llm_call_id, pos.output_index, &field, &delta)
            }
            Self::Finish(pos) => {
                state.finish(pos.llm_call_id, pos.output_index);
            }
            Self::Clear(call) => {
                if state.draft.is_none() {
                    state.last_cleared = Some(call);
                    state.snapshot = None;
                } else {
                    state.clear(call);
                }
            }
            Self::Reset => {
                if let Some(draft) = &state.draft {
                    state.clear(draft.llm_call_id);
                }
            }
            Self::None => return Ok(()),
        }
        if state.draft.as_ref().is_some_and(|d| {
            d.items.len() > MAX_RELAY_DRAFT_ITEMS
                || d.bytes + d.metadata_bytes > MAX_RELAY_DRAFT_BYTES
        }) {
            return Err(Error::bad("remote draft exceeds snapshot limit"));
        }
        Ok(())
    }
}

struct SessionRelay {
    browsers: usize,
    cancel: CancellationToken,
    peer: Option<String>,
    shadow: DraftState,
}

impl Drop for SessionRelay {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[derive(Default)]
struct SessionStream {
    tx: Option<broadcast::WeakSender<Notice>>,
    local: DraftState,
    relay: Option<SessionRelay>,
    upstreams: usize,
    next_seq: u64,
    view_changes: u64,
}

impl SessionStream {
    fn subscribers(&self) -> usize {
        self.tx
            .as_ref()
            .and_then(|w| w.upgrade())
            .map_or(0, |tx| tx.receiver_count())
    }

    fn send(&mut self, name: &'static str, item_id: Option<ItemId>, data: &impl Serialize) {
        if let Some(tx) = self.tx.as_ref().and_then(|w| w.upgrade())
            && tx.receiver_count() > 0
            && let Ok(notice) = Notice::json(self.next_seq, name, item_id, data)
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
            *draft = ActiveDraft::new(draft.llm_call_id);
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

    fn join_relay(&mut self, app: &App, sid: SessionId) -> CancellationToken {
        let relay = self.relay.get_or_insert_with(|| {
            let mut runner = app.exec.presence().watch_remote_runner(sid);
            let peer = runner.borrow_and_update().clone();
            let cancel = app.stopping.child_token();
            let exec = app.exec.clone();
            let hub = app.streams.clone();
            let initial = peer.clone();
            let token = cancel.clone();
            app.workers.spawn(async move {
                exec.run_event_relay(hub, sid, runner, initial, token).await;
            });
            SessionRelay {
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
    pub session_subscribers: usize,
    pub active_drafts: usize,
    pub active_draft_bytes: usize,
    pub lagged_resyncs: u64,
    pub relayed_dedups: u64,
}

struct HubInner {
    global: broadcast::Sender<Notice>,
    instance_id: String,
    sessions: Mutex<HashMap<SessionId, Arc<Mutex<SessionStream>>>>,
    lagged_resyncs: AtomicU64,
    relayed_dedups: AtomicU64,
}

#[derive(Clone)]
pub struct Hub(Arc<HubInner>);

impl Hub {
    pub fn new() -> Result<Self> {
        let mut raw = [0u8; 8];
        getrandom::fill(&mut raw).map_err(|_| Error::internal("entropy unavailable"))?;
        let instance_id: String = raw.iter().map(|b| format!("{b:02x}")).collect();
        let (global, _) = broadcast::channel(GLOBAL_CHANNEL_CAPACITY);
        Ok(Self(Arc::new(HubInner {
            global,
            instance_id,
            sessions: Mutex::default(),
            lagged_resyncs: AtomicU64::new(0),
            relayed_dedups: AtomicU64::new(0),
        })))
    }

    fn with_session<R>(
        &self,
        sid: SessionId,
        create: bool,
        f: impl FnOnce(&mut SessionStream) -> R,
    ) -> Option<R> {
        let stream = {
            let mut sessions = self.0.sessions.lock().unwrap();
            if create {
                sessions.entry(sid).or_default().clone()
            } else {
                sessions.get(&sid)?.clone()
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
            let mut sessions = self.0.sessions.lock().unwrap();
            // A concurrent publisher or subscriber can have revived (or replaced) this entry.
            if Arc::strong_count(&stream) == 2
                && sessions.get(&sid).is_some_and(|s| Arc::ptr_eq(s, &stream))
            {
                let s = stream.lock().unwrap();
                if s.local.draft.is_none()
                    && s.relay.is_none()
                    && s.view_changes == 0
                    && s.tx.as_ref().is_none_or(|w| w.strong_count() == 0)
                {
                    sessions.remove(&sid);
                }
            }
            drop(stream);
        }
        Some(result)
    }

    pub fn stats(&self) -> HubStats {
        let ids: Vec<_> = self.0.sessions.lock().unwrap().keys().copied().collect();
        let mut stats = HubStats {
            global_subscribers: self.0.global.receiver_count(),
            session_subscribers: 0,
            active_drafts: 0,
            active_draft_bytes: 0,
            lagged_resyncs: self.0.lagged_resyncs.load(Ordering::Relaxed),
            relayed_dedups: self.0.relayed_dedups.load(Ordering::Relaxed),
        };
        for sid in ids {
            self.with_session(sid, false, |s| {
                stats.session_subscribers += s.subscribers();
                stats.active_drafts += usize::from(s.local.draft.is_some());
                stats.active_draft_bytes += s.local.draft_bytes();
            });
        }
        stats
    }

    pub fn session_stats(&self, sid: SessionId) -> (usize, usize) {
        self.with_session(sid, false, |s| (s.subscribers(), s.local.draft_bytes()))
            .unwrap_or_default()
    }

    fn record_lagged(&self) {
        self.0.lagged_resyncs.fetch_add(1, Ordering::Relaxed);
    }

    fn record_relayed_dedup(&self) {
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

    pub fn view_token(&self, sid: SessionId) -> String {
        self.view(
            self.with_session(sid, false, |s| s.view_changes)
                .unwrap_or_default(),
        )
    }

    pub fn bump_view_rev(&self, sid: SessionId) -> String {
        self.with_session(sid, true, |s| {
            s.view_changes += 1;
            s.local.snapshot = None;
            self.view(s.view_changes)
        })
        .unwrap()
    }

    pub fn has_session_subscribers(&self, sid: SessionId) -> bool {
        self.with_session(sid, false, |s| s.subscribers() > 0)
            .unwrap_or(false)
    }

    pub fn subscribed_sessions(&self) -> Vec<SessionId> {
        self.0
            .sessions
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(&sid, state)| (state.lock().unwrap().subscribers() > 0).then_some(sid))
            .collect()
    }

    pub fn publish_session(&self, sid: SessionId, name: &'static str, data: Value) {
        self.publish_session_serializable(sid, name, None, &data);
    }

    pub fn publish_session_serializable<T: Serialize>(
        &self,
        sid: SessionId,
        name: &'static str,
        item_id: Option<ItemId>,
        data: &T,
    ) {
        self.with_session(sid, false, |s| s.send(name, item_id, data));
    }

    fn subscribe_session(
        &self,
        sid: SessionId,
        upstream: bool,
        shared: Option<&App>,
    ) -> (
        broadcast::Sender<Notice>,
        broadcast::Receiver<Notice>,
        Option<Notice>,
        String,
        u64,
        Option<CancellationToken>,
    ) {
        self.with_session(sid, true, |entry| {
            let tx = entry
                .tx
                .as_ref()
                .and_then(|w| w.upgrade())
                .unwrap_or_else(|| {
                    let (tx, _) = broadcast::channel(SESSION_CHANNEL_CAPACITY);
                    entry.tx = Some(tx.downgrade());
                    tx
                });
            let rx = tx.subscribe();
            entry.upstreams += usize::from(upstream);
            let relay = shared.map(|app| entry.join_relay(app, sid));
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

    pub(crate) fn relay_event(
        &self,
        sid: SessionId,
        cancel: &CancellationToken,
        name: &str,
        data: &str,
        item_id: Option<ItemId>,
    ) -> Result<()> {
        if name.is_empty() || name.contains(['\r', '\n']) {
            return Err(Error::bad("invalid remote SSE event name"));
        }
        let update =
            RelayUpdate::parse(name, data).map_err(|_| Error::bad("invalid remote draft event"))?;
        let notice =
            (!matches!(name, "draft.finished" | "draft.cleared" | "resync")).then(|| Notice {
                seq: 0,
                name_len: name.len(),
                remote: true,
                item_id,
                frame: text_frame(name, data),
            });
        self.with_session(sid, false, |s| {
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

    pub(crate) fn reset_relay(
        &self,
        sid: SessionId,
        cancel: &CancellationToken,
        peer: Option<String>,
    ) {
        self.with_session(sid, false, |s| {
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

    fn lag_recovery(&self, sid: SessionId, browser: bool) -> (String, Option<Notice>, u64) {
        self.with_session(sid, false, |s| {
            (
                self.view(s.view_changes),
                s.current_draft(browser).snapshot(),
                s.next_seq,
            )
        })
        .unwrap_or_else(|| (self.view(0), None, 0))
    }

    pub fn start_call(&self, sid: SessionId, llm_call_id: CallId) {
        self.with_session(sid, true, |entry| {
            entry.local.snapshot = None;
            entry.local.draft = Some(ActiveDraft::new(llm_call_id));
        });
    }

    pub fn item_started(
        &self,
        sid: SessionId,
        llm_call_id: CallId,
        output_index: u32,
        kind: String,
        name: Option<String>,
        call_id: Option<String>,
    ) {
        self.with_session(sid, true, |entry| {
            if entry.subscribers() > 0 {
                #[derive(Serialize)]
                struct Started<'a> {
                    call_id: &'a Option<String>,
                    kind: &'a str,
                    llm_call_id: CallId,
                    name: &'a Option<String>,
                    output_index: u32,
                }
                entry.send(
                    "item.started",
                    None,
                    &Started {
                        call_id: &call_id,
                        kind: &kind,
                        llm_call_id,
                        name: &name,
                        output_index,
                    },
                );
            }
            entry.local.insert(
                llm_call_id,
                DraftItem::new(output_index, kind, name, call_id),
            );
        });
    }

    pub fn append_delta(
        &self,
        sid: SessionId,
        llm_call_id: CallId,
        output_index: u32,
        field: &'static str,
        delta: &str,
    ) {
        if delta.is_empty() {
            return;
        }
        self.with_session(sid, true, |entry| {
            entry.local.append(llm_call_id, output_index, field, delta);
            #[derive(Serialize)]
            struct Delta<'a> {
                delta: &'a str,
                field: &'a str,
                llm_call_id: CallId,
                output_index: u32,
            }
            entry.send(
                "item.delta",
                None,
                &Delta {
                    delta,
                    field,
                    llm_call_id,
                    output_index,
                },
            );
        });
    }

    pub fn finish_item(&self, sid: SessionId, llm_call_id: CallId, output_index: u32) {
        self.with_session(sid, false, |entry| {
            if entry.local.finish(llm_call_id, output_index) && entry.upstreams > 0 {
                // Saved history has no output index. Mirror the runner's exact removal on QUIC.
                entry.send(
                    "draft.finished",
                    None,
                    &json!({"llm_call_id":llm_call_id,"output_index":output_index}),
                );
            }
        });
    }

    pub fn clear_call(&self, sid: SessionId, llm_call_id: CallId, emit_clear: bool) {
        self.with_session(sid, false, |entry| {
            if let Some(had_items) = entry.local.clear(llm_call_id) {
                if had_items && emit_clear {
                    entry.send("stream.clear", None, &json!({"llm_call_id":llm_call_id}));
                } else if entry.upstreams > 0 {
                    entry.send("draft.cleared", None, &json!({"llm_call_id":llm_call_id}));
                }
            }
        });
    }

    pub fn remove_session(&self, sid: SessionId) {
        self.0.sessions.lock().unwrap().remove(&sid);
    }
}

pub async fn subscribe_global(State(app): State<App>) -> Response {
    let (tx, rx) = app.streams.subscribe_global();
    sse_response(futures_util::stream::unfold(
        (true, tx, rx, app),
        |(mut send_ready, tx, mut rx, app)| async move {
            if send_ready {
                send_ready = false;
                return Some((
                    Bytes::from_static(b"event: ready\ndata: {}\n\n"),
                    (send_ready, tx, rx, app),
                ));
            }
            let received = tokio::select! {
                biased;
                _ = app.stopping.cancelled() => return None,
                msg = rx.recv() => msg,
            };
            let frame = match received {
                Ok(msg) => msg.frame,
                Err(RecvError::Lagged(_)) => {
                    app.streams.record_lagged();
                    Bytes::from_static(b"event: resync\ndata: {}\n\n")
                }
                Err(RecvError::Closed) => return None,
            };
            Some((frame, (send_ready, tx, rx, app)))
        },
    ))
}

pub enum NextSessionNotice {
    Event(Notice),
    ClusterActive,
    Closed,
}

pub struct SessionEventStream {
    sid: SessionId,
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
    queued: VecDeque<NextSessionNotice>,
}

impl Drop for SessionEventStream {
    fn drop(&mut self) {
        let sender = self.sender.take();
        self.hub.with_session(self.sid, false, |s| {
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

impl SessionEventStream {
    fn listen(
        hub: &Hub,
        sid: SessionId,
        initial_payload: String,
        upstream: bool,
        shared: Option<&App>,
    ) -> Self {
        let (sender, rx, initial_snapshot, initial_view, min_seq, relay) =
            hub.subscribe_session(sid, upstream, shared);
        Self {
            sid,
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

    pub async fn open(app: &App, sid: SessionId, upstream: bool) -> Result<Option<Self>> {
        let shared = (!upstream && app.exec.presence().known_peer_count() > 0).then(|| app.clone());
        app.db
            .call(move |s| {
                let info = match session(&s.conn, sid) {
                    Ok(info) => info,
                    Err(e) if e.0 == axum::http::StatusCode::NOT_FOUND => return Ok(None),
                    Err(e) => return Err(e),
                };
                let payload = serde_json::to_string(&s.session_view(info))
                    .map_err(|e| Error::internal(e.to_string()))?;
                Ok(Some(Self::listen(
                    &s.streams,
                    sid,
                    payload,
                    upstream,
                    shared.as_ref(),
                )))
            })
            .await
    }

    fn enable_relay(&mut self, app: &App) {
        self.hub.with_session(self.sid, true, |s| {
            self.relay = Some(s.join_relay(app, self.sid));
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

    pub async fn next(&mut self, app: &App) -> NextSessionNotice {
        self.next_inner(&app.stopping, None).await
    }

    async fn next_or_cluster(
        &mut self,
        stopping: &CancellationToken,
        cluster_rx: &mut tokio::sync::watch::Receiver<bool>,
    ) -> NextSessionNotice {
        self.next_inner(stopping, Some(cluster_rx)).await
    }

    // Cancel-safe: every .await is a cancel-safe select over stopping/cluster_rx/rx.recv,
    // and lag recovery runs synchronously via Hub with no .await after recv() resolves.
    async fn next_inner(
        &mut self,
        stopping: &CancellationToken,
        mut cluster_rx: Option<&mut tokio::sync::watch::Receiver<bool>>,
    ) -> NextSessionNotice {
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
                    _ = stopping.cancelled() => return NextSessionNotice::Closed,
                    res = rx_cluster.changed() => Incoming::ClusterChanged(res),
                    msg = self.rx.recv() => Incoming::Msg(msg),
                },
                None => tokio::select! {
                    biased;
                    _ = stopping.cancelled() => return NextSessionNotice::Closed,
                    msg = self.rx.recv() => Incoming::Msg(msg),
                },
            };
            match received {
                Incoming::ClusterChanged(res) => {
                    if let Some(rx_cluster) = cluster_rx.as_deref_mut()
                        && res.is_ok()
                        && *rx_cluster.borrow_and_update()
                    {
                        return NextSessionNotice::ClusterActive;
                    }
                }
                Incoming::Msg(Ok(notice)) => {
                    if !self.accepts(&notice) {
                        continue;
                    }
                    return NextSessionNotice::Event(notice);
                }
                Incoming::Msg(Err(RecvError::Lagged(_))) => {
                    self.hub.record_lagged();
                    let (view, recovery, draft_seq) =
                        self.hub.lag_recovery(self.sid, self.relay.is_some());
                    self.min_seq = self.min_seq.max(draft_seq);
                    self.queued.clear();
                    if let Some(notice) = recovery {
                        self.queued.push_back(NextSessionNotice::Event(notice));
                    }
                    // Advance rx past pre-recovery messages already covered by resync + recovery
                    // so the ring buffer regains full headroom before returning resync.
                    for _ in 0..SESSION_CHANNEL_CAPACITY {
                        match self.rx.try_recv() {
                            Ok(n) if !self.accepts(&n) => continue,
                            Ok(n) => {
                                self.queued.push_back(NextSessionNotice::Event(n));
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
                    return NextSessionNotice::Event(
                        Notice::json(0, "resync", None, &json!({"view": view})).unwrap(),
                    );
                }
                Incoming::Msg(Err(RecvError::Closed)) => return NextSessionNotice::Closed,
            }
        }
    }
}

struct SeenSavedItems {
    order: VecDeque<ItemId>,
    set: HashSet<ItemId>,
}

impl SeenSavedItems {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            set: HashSet::new(),
        }
    }

    fn insert(&mut self, id: ItemId) -> bool {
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
        n.name() != "item.saved" || n.item_id().is_none_or(|id| self.insert(id))
    }
}

pub async fn subscribe(State(app): State<App>, Path(sid): Path<SessionId>) -> Result<Response> {
    let multi_node = app.exec.presence().known_peer_count() > 0;
    // Keep interest registered across the initial pull and installation of the live snapshot.
    let initial_subscription = if multi_node {
        let subscription = app
            .db
            .call(move |s| {
                Ok(SessionEventStream::listen(
                    &s.streams,
                    sid,
                    String::new(),
                    false,
                    None,
                ))
            })
            .await?;
        app.cluster.sync_session_on_demand(sid).await?;
        Some(subscription)
    } else {
        None
    };
    let local = SessionEventStream::open(&app, sid, false)
        .await?
        .ok_or_else(|| Error::from(rusqlite::Error::QueryReturnedNoRows))?;
    drop(initial_subscription);
    let initial_view = local.initial_view().to_owned();
    let cluster_rx = app.exec.presence().subscribe_cluster_active();
    enum SessionSsePhase {
        SendReady,
        Solo(tokio::sync::watch::Receiver<bool>),
        ActivateCluster,
        Cluster(SeenSavedItems),
        Done,
    }
    struct SessionSseState {
        phase: SessionSsePhase,
        app: App,
        sid: SessionId,
        multi_node: bool,
        local: SessionEventStream,
        cluster_rx: Option<tokio::sync::watch::Receiver<bool>>,
    }
    let stream = futures_util::stream::unfold(
        SessionSseState {
            phase: SessionSsePhase::SendReady,
            app,
            sid,
            multi_node,
            local,
            cluster_rx: Some(cluster_rx),
        },
        |mut st| async move {
            loop {
                match std::mem::replace(&mut st.phase, SessionSsePhase::Done) {
                    SessionSsePhase::SendReady => {
                        let frame = text_frame("ready", st.local.initial_payload());
                        let mut crx = st.cluster_rx.take().unwrap();
                        if st.local.relay.is_none()
                            && !st.multi_node
                            && !*crx.borrow_and_update()
                        {
                            st.phase = SessionSsePhase::Solo(crx);
                        } else {
                            drop(crx);
                            st.phase = SessionSsePhase::ActivateCluster;
                        }
                        return Some((frame, st));
                    }
                    SessionSsePhase::Solo(mut crx) => {
                        if let Some(snap) = st.local.take_initial_snapshot() {
                            st.phase = SessionSsePhase::Solo(crx);
                            return Some((snap.frame, st));
                        }
                        match st.local.next_or_cluster(&st.app.stopping, &mut crx).await {
                            NextSessionNotice::Event(notice) => {
                                st.phase = SessionSsePhase::Solo(crx);
                                return Some((notice.frame, st));
                            }
                            NextSessionNotice::Closed => return None,
                            NextSessionNotice::ClusterActive => {
                                drop(crx);
                                st.phase = SessionSsePhase::ActivateCluster;
                            }
                        }
                    }
                    SessionSsePhase::ActivateCluster => {
                        if !st.multi_node {
                            let _ = st.app.cluster.sync_session_on_demand(st.sid).await;
                        }
                        if st.local.relay.is_none() {
                            st.local.enable_relay(&st.app);
                        }
                        let snap = st.local.take_initial_snapshot();
                        st.phase = SessionSsePhase::Cluster(SeenSavedItems::new());
                        if let Some(snap) = snap {
                            return Some((snap.frame, st));
                        }
                    }
                    SessionSsePhase::Cluster(mut seen) => {
                        while let NextSessionNotice::Event(notice) = st.local.next(&st.app).await {
                            if seen.accept(&notice) {
                                st.phase = SessionSsePhase::Cluster(seen);
                                return Some((notice.frame, st));
                            } else if notice.remote {
                                st.app.streams.record_relayed_dedup();
                            }
                        }
                        return None;
                    }
                    SessionSsePhase::Done => return None,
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
