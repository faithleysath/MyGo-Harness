use crate::{
    App, Error, Result,
    cluster::exec::RelayedEvent,
    id::{CallId, ItemId, SessionId},
    store::session,
};
use axum::{
    extract::{Path, State},
    http::HeaderValue,
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
};
use futures_util::Stream;
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    borrow::Cow,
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
const GLOBAL_CHANNEL_CAPACITY: usize = 256;
const SESSION_CHANNEL_CAPACITY: usize = 256;

#[derive(Clone)]
pub struct Notice {
    seq: u64,
    name: &'static str,
    item_id: Option<ItemId>,
    data: Arc<str>,
}

impl Notice {
    fn into_event(self) -> Event {
        Event::default().event(self.name).data(self.data.as_ref())
    }
}

#[derive(Serialize)]
struct DraftItem {
    output_index: u32,
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    call_id: Option<String>,
    text: String,
    reasoning: String,
    arguments: String,
}

impl DraftItem {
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
}

#[derive(Default)]
struct SessionStream {
    tx: Option<broadcast::WeakSender<Notice>>,
    draft: Option<ActiveDraft>,
    last_cleared: Option<CallId>,
    next_seq: u64,
}

impl SessionStream {
    fn send(&mut self, name: &'static str, item_id: Option<ItemId>, data: Arc<str>) {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        if let Some(tx) = self.tx.as_ref().and_then(|w| w.upgrade())
            && tx.receiver_count() > 0
        {
            let _ = tx.send(Notice {
                seq,
                name,
                item_id,
                data,
            });
        }
    }
}

fn draft_snapshot(draft: &ActiveDraft) -> Value {
    json!({
        "llm_call_id": draft.llm_call_id,
        "items": draft.items.values().collect::<Vec<_>>(),
    })
}

#[derive(Default)]
struct HubState {
    sessions: HashMap<SessionId, SessionStream>,
    view_revs: HashMap<SessionId, u64>,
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
    state: Mutex<HubState>,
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
            state: Mutex::default(),
            lagged_resyncs: AtomicU64::new(0),
            relayed_dedups: AtomicU64::new(0),
        })))
    }

    pub fn stats(&self) -> HubStats {
        let state = self.0.state.lock().unwrap();
        let mut session_subscribers = 0usize;
        let mut active_drafts = 0usize;
        let mut active_draft_bytes = 0usize;
        for s in state.sessions.values() {
            if let Some(tx) = s.tx.as_ref().and_then(|w| w.upgrade()) {
                session_subscribers = session_subscribers.saturating_add(tx.receiver_count());
            }
            if let Some(d) = &s.draft {
                active_drafts += 1;
                for item in d.items.values() {
                    active_draft_bytes = active_draft_bytes
                        .saturating_add(item.text.len())
                        .saturating_add(item.reasoning.len())
                        .saturating_add(item.arguments.len());
                }
            }
        }
        HubStats {
            global_subscribers: self.0.global.receiver_count(),
            session_subscribers,
            active_drafts,
            active_draft_bytes,
            lagged_resyncs: self.0.lagged_resyncs.load(Ordering::Relaxed),
            relayed_dedups: self.0.relayed_dedups.load(Ordering::Relaxed),
        }
    }

    pub fn session_stats(&self, sid: SessionId) -> (usize, usize) {
        let state = self.0.state.lock().unwrap();
        let Some(s) = state.sessions.get(&sid) else {
            return (0, 0);
        };
        let subs = s
            .tx
            .as_ref()
            .and_then(|w| w.upgrade())
            .map_or(0, |tx| tx.receiver_count());
        let draft_bytes = s.draft.as_ref().map_or(0, |d| {
            d.items.values().fold(0usize, |acc, item| {
                acc.saturating_add(item.text.len())
                    .saturating_add(item.reasoning.len())
                    .saturating_add(item.arguments.len())
            })
        });
        (subs, draft_bytes)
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
        if self.0.global.receiver_count() > 0 {
            let _ = self.0.global.send(Notice {
                seq: 0,
                name,
                item_id: None,
                data: data.to_string().into(),
            });
        }
    }

    pub fn publish_global_serializable<T: Serialize>(&self, name: &'static str, data: &T) {
        if self.0.global.receiver_count() > 0
            && let Ok(text) = serde_json::to_string(data)
        {
            let _ = self.0.global.send(Notice {
                seq: 0,
                name,
                item_id: None,
                data: text.into(),
            });
        }
    }

    pub fn view_token(&self, sid: SessionId) -> String {
        let rev = self
            .0
            .state
            .lock()
            .unwrap()
            .view_revs
            .get(&sid)
            .copied()
            .unwrap_or(1);
        format!("{}:{rev}", self.0.instance_id)
    }

    pub fn bump_view_rev(&self, sid: SessionId) -> String {
        let mut state = self.0.state.lock().unwrap();
        let next = state.view_revs.get(&sid).copied().unwrap_or(1) + 1;
        state.view_revs.insert(sid, next);
        format!("{}:{next}", self.0.instance_id)
    }

    pub fn has_session_subscribers(&self, sid: SessionId) -> bool {
        let state = self.0.state.lock().unwrap();
        state
            .sessions
            .get(&sid)
            .and_then(|s| s.tx.as_ref())
            .and_then(|w| w.upgrade())
            .is_some_and(|tx| tx.receiver_count() > 0)
    }

    pub fn publish_session(&self, sid: SessionId, name: &'static str, data: Value) {
        let mut state = self.0.state.lock().unwrap();
        if let Some(entry) = state.sessions.get_mut(&sid)
            && entry
                .tx
                .as_ref()
                .and_then(|w| w.upgrade())
                .is_some_and(|tx| tx.receiver_count() > 0)
        {
            entry.send(name, None, data.to_string().into());
        }
    }

    pub fn publish_session_serializable<T: Serialize>(
        &self,
        sid: SessionId,
        name: &'static str,
        item_id: Option<ItemId>,
        data: &T,
    ) {
        let mut state = self.0.state.lock().unwrap();
        if let Some(entry) = state.sessions.get_mut(&sid)
            && entry
                .tx
                .as_ref()
                .and_then(|w| w.upgrade())
                .is_some_and(|tx| tx.receiver_count() > 0)
            && let Ok(text) = serde_json::to_string(data)
        {
            entry.send(name, item_id, text.into());
        }
    }

    fn subscribe_session(
        &self,
        sid: SessionId,
    ) -> (
        broadcast::Sender<Notice>,
        broadcast::Receiver<Notice>,
        Option<Value>,
        String,
        u64,
    ) {
        let mut state = self.0.state.lock().unwrap();
        let rev = state.view_revs.get(&sid).copied().unwrap_or(1);
        let view = format!("{}:{rev}", self.0.instance_id);
        let entry = state.sessions.entry(sid).or_default();
        let tx = match entry.tx.as_ref().and_then(|w| w.upgrade()) {
            Some(tx) => tx,
            None => {
                let (tx, _) = broadcast::channel(SESSION_CHANNEL_CAPACITY);
                entry.tx = Some(tx.downgrade());
                tx
            }
        };
        let rx = tx.subscribe();
        let draft_seq = entry.next_seq;
        let snapshot = entry
            .draft
            .as_ref()
            .filter(|d| !d.items.is_empty())
            .map(draft_snapshot);
        (tx, rx, snapshot, view, draft_seq)
    }

    fn lag_recovery(&self, sid: SessionId) -> (String, Option<(Cow<'static, str>, Arc<str>)>, u64) {
        let state = self.0.state.lock().unwrap();
        let rev = state.view_revs.get(&sid).copied().unwrap_or(1);
        let view = format!("{}:{rev}", self.0.instance_id);
        let Some(entry) = state.sessions.get(&sid) else {
            return (view, None, 0);
        };
        let recovery = if let Some(d) = &entry.draft {
            Some((
                Cow::Borrowed("stream.snapshot"),
                Arc::from(draft_snapshot(d).to_string()),
            ))
        } else {
            entry.last_cleared.map(|call_id| {
                (
                    Cow::Borrowed("stream.clear"),
                    Arc::from(json!({"llm_call_id": call_id}).to_string()),
                )
            })
        };
        (view, recovery, entry.next_seq)
    }

    pub fn start_call(&self, sid: SessionId, llm_call_id: CallId) {
        let mut state = self.0.state.lock().unwrap();
        let entry = state.sessions.entry(sid).or_default();
        entry.draft = Some(ActiveDraft {
            llm_call_id,
            items: BTreeMap::new(),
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
        let mut state = self.0.state.lock().unwrap();
        let entry = state.sessions.entry(sid).or_default();
        let draft = entry.draft.get_or_insert_with(|| ActiveDraft {
            llm_call_id,
            items: BTreeMap::new(),
        });
        if draft.llm_call_id != llm_call_id {
            *draft = ActiveDraft {
                llm_call_id,
                items: BTreeMap::new(),
            };
        }
        draft.items.insert(
            output_index,
            DraftItem::new(output_index, kind.clone(), name.clone(), call_id.clone()),
        );
        if entry
            .tx
            .as_ref()
            .and_then(|w| w.upgrade())
            .is_some_and(|tx| tx.receiver_count() > 0)
        {
            entry.send(
                "item.started",
                None,
                json!({
                    "llm_call_id": llm_call_id,
                    "output_index": output_index,
                    "kind": kind,
                    "name": name,
                    "call_id": call_id,
                })
                .to_string()
                .into(),
            );
        }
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
        let mut state = self.0.state.lock().unwrap();
        let entry = state.sessions.entry(sid).or_default();
        let draft = entry.draft.get_or_insert_with(|| ActiveDraft {
            llm_call_id,
            items: BTreeMap::new(),
        });
        if draft.llm_call_id != llm_call_id {
            *draft = ActiveDraft {
                llm_call_id,
                items: BTreeMap::new(),
            };
        }
        let item = draft.items.entry(output_index).or_insert_with(|| {
            let kind = match field {
                "arguments" => "function_call",
                "reasoning" => "reasoning",
                _ => "message",
            };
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
        }
        if entry
            .tx
            .as_ref()
            .and_then(|w| w.upgrade())
            .is_some_and(|tx| tx.receiver_count() > 0)
        {
            entry.send(
                "item.delta",
                None,
                json!({
                    "llm_call_id": llm_call_id,
                    "output_index": output_index,
                    "field": field,
                    "delta": delta,
                })
                .to_string()
                .into(),
            );
        }
    }

    pub fn finish_item(&self, sid: SessionId, llm_call_id: CallId, output_index: u32) {
        let mut state = self.0.state.lock().unwrap();
        let Some(entry) = state.sessions.get_mut(&sid) else {
            return;
        };
        if let Some(draft) = &mut entry.draft
            && draft.llm_call_id == llm_call_id
        {
            draft.items.remove(&output_index);
        }
    }

    pub fn clear_call(&self, sid: SessionId, llm_call_id: CallId, emit_clear: bool) {
        let mut state = self.0.state.lock().unwrap();
        if let Some(entry) = state.sessions.get_mut(&sid)
            && entry
                .draft
                .as_ref()
                .is_some_and(|d| d.llm_call_id == llm_call_id)
        {
            let old = entry.draft.take().unwrap();
            entry.last_cleared = Some(llm_call_id);
            if emit_clear
                && !old.items.is_empty()
                && entry
                    .tx
                    .as_ref()
                    .and_then(|w| w.upgrade())
                    .is_some_and(|tx| tx.receiver_count() > 0)
            {
                entry.send(
                    "stream.clear",
                    None,
                    json!({"llm_call_id": llm_call_id}).to_string().into(),
                );
            }
        }
        Self::remove_idle_stream(&mut state.sessions, sid);
    }

    fn remove_idle_stream(sessions: &mut HashMap<SessionId, SessionStream>, sid: SessionId) {
        if let std::collections::hash_map::Entry::Occupied(entry) = sessions.entry(sid) {
            let stream = entry.get();
            if stream.draft.is_none() && stream.tx.as_ref().is_none_or(|w| w.strong_count() == 0) {
                entry.remove();
            }
        }
    }

    pub fn remove_session(&self, sid: SessionId) {
        let mut state = self.0.state.lock().unwrap();
        state.sessions.remove(&sid);
        state.view_revs.remove(&sid);
    }
}

pub async fn subscribe_global(
    State(app): State<App>,
) -> Sse<impl Stream<Item = std::result::Result<Event, Infallible>>> {
    let (tx, mut rx) = app.streams.subscribe_global();
    let stream = async_stream::stream! {
        let _tx = tx;
        yield Ok(Event::default().event("ready").data("{}"));
        loop {
            let received = tokio::select! {
                biased;
                _ = app.stopping.cancelled() => break,
                msg = rx.recv() => msg,
            };
            match received {
                Ok(msg) => yield Ok(msg.into_event()),
                Err(RecvError::Lagged(_)) => {
                    app.streams.record_lagged();
                    yield Ok(Event::default().event("resync").data("{}"));
                }
                Err(RecvError::Closed) => break,
            }
        }
    };
    Sse::new(stream).keep_alive(KeepAlive::default())
}

pub enum NextSessionNotice {
    Event {
        event: Cow<'static, str>,
        item_id: Option<ItemId>,
        data: Arc<str>,
    },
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
    initial_snapshot: Option<Arc<str>>,
    min_seq: u64,
    queued: VecDeque<NextSessionNotice>,
}

impl Drop for SessionEventStream {
    fn drop(&mut self) {
        drop(self.sender.take());
        Hub::remove_idle_stream(&mut self.hub.0.state.lock().unwrap().sessions, self.sid);
    }
}

impl SessionEventStream {
    pub async fn open(app: &App, sid: SessionId) -> Result<Option<Self>> {
        let opened = app
            .db
            .call(move |s| {
                let info = match session(&s.conn, sid) {
                    Ok(v) => v,
                    Err(e) if e.0 == axum::http::StatusCode::NOT_FOUND => return Ok(None),
                    Err(e) => return Err(e),
                };
                let initial = s.session_view(info);
                let payload = serde_json::to_string(&initial)
                    .map_err(|e| Error::internal(e.to_string()))?;
                let (sender, rx, snapshot, initial_view, draft_seq) =
                    s.streams.subscribe_session(sid);
                Ok(Some((
                    sender,
                    rx,
                    payload,
                    initial_view,
                    snapshot,
                    draft_seq,
                )))
            })
            .await?;
        let Some((sender, rx, initial_payload, initial_view, snapshot, draft_seq)) = opened else {
            return Ok(None);
        };
        Ok(Some(Self {
            sid,
            hub: app.streams.clone(),
            sender: Some(sender),
            rx,
            initial_payload,
            initial_view,
            initial_snapshot: snapshot.map(|s| Arc::from(s.to_string())),
            min_seq: draft_seq,
            queued: VecDeque::new(),
        }))
    }

    pub fn initial_payload(&self) -> &str {
        &self.initial_payload
    }

    pub fn initial_view(&self) -> &str {
        &self.initial_view
    }

    pub fn take_initial_snapshot(&mut self) -> Option<Arc<str>> {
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
                    if notice.seq < self.min_seq {
                        continue;
                    }
                    return NextSessionNotice::Event {
                        event: Cow::Borrowed(notice.name),
                        item_id: notice.item_id,
                        data: notice.data,
                    };
                }
                Incoming::Msg(Err(RecvError::Lagged(_))) => {
                    self.hub.record_lagged();
                    let (view, recovery, draft_seq) = self.hub.lag_recovery(self.sid);
                    self.min_seq = self.min_seq.max(draft_seq);
                    self.queued.clear();
                    if let Some((event, data)) = recovery {
                        self.queued.push_back(NextSessionNotice::Event {
                            event,
                            item_id: None,
                            data,
                        });
                    }
                    // Advance rx past pre-recovery messages already covered by resync + recovery
                    // so the ring buffer regains full headroom before returning resync.
                    for _ in 0..SESSION_CHANNEL_CAPACITY {
                        match self.rx.try_recv() {
                            Ok(n) if n.seq < self.min_seq => continue,
                            Ok(n) => {
                                self.queued.push_back(NextSessionNotice::Event {
                                    event: Cow::Borrowed(n.name),
                                    item_id: n.item_id,
                                    data: n.data,
                                });
                                break;
                            }
                            Err(TryRecvError::Empty | TryRecvError::Closed | TryRecvError::Lagged(_)) => {
                                break;
                            }
                        }
                    }
                    return NextSessionNotice::Event {
                        event: Cow::Borrowed("resync"),
                        item_id: None,
                        data: Arc::from(json!({ "view": view }).to_string()),
                    };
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

    fn accept_local(&mut self, event: &str, item_id: Option<ItemId>) -> bool {
        if event != "item.saved" {
            return true;
        }
        let Some(id) = item_id else {
            return true;
        };
        self.insert(id)
    }

    fn accept_relayed(&mut self, event: &str, data: &str) -> bool {
        if event != "item.saved" {
            return true;
        }
        let Ok(v) = serde_json::from_str::<Value>(data) else {
            return true;
        };
        let Some(id) = v.get("id").and_then(Value::as_str).and_then(|s| s.parse().ok()) else {
            return true;
        };
        self.insert(id)
    }
}

struct ActiveRelay {
    peer_id: String,
    cancel: CancellationToken,
    rx: tokio::sync::mpsc::Receiver<RelayedEvent>,
}

impl Drop for ActiveRelay {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

pub async fn subscribe(State(app): State<App>, Path(sid): Path<SessionId>) -> Result<Response> {
    let multi_node = app.exec.presence().known_peer_count() > 0;
    if multi_node {
        app.cluster.ensure_session_watched(sid).await?;
    }
    let mut local = SessionEventStream::open(&app, sid)
        .await?
        .ok_or_else(|| Error::from(rusqlite::Error::QueryReturnedNoRows))?;
    let initial_view = local.initial_view().to_owned();
    let mut cluster_rx = app.exec.presence().subscribe_cluster_active();
    let stream = async_stream::stream! {
        yield Ok::<Event, Infallible>(Event::default().event("ready").data(local.initial_payload()));
        let mut snapshot_sent = false;
        if !multi_node && !*cluster_rx.borrow_and_update() {
            if let Some(snap) = local.take_initial_snapshot() {
                yield Ok(Event::default().event("stream.snapshot").data(snap.as_ref()));
            }
            snapshot_sent = true;
            loop {
                match local.next_or_cluster(&app.stopping, &mut cluster_rx).await {
                    NextSessionNotice::Event { event, data, .. } => {
                        yield Ok(Event::default().event(event).data(data.as_ref()));
                    }
                    NextSessionNotice::Closed => return,
                    NextSessionNotice::ClusterActive => break,
                }
            }
        }
        drop(cluster_rx);
        if !multi_node {
            let _ = app.cluster.ensure_session_watched(sid).await;
        }
        let mut runner_rx = app.exec.presence().watch_remote_runner(sid);
        let mut relay: Option<ActiveRelay> = None;
        let mut seen: Option<SeenSavedItems> = None;
        if let Some(peer_id) = runner_rx
            .borrow()
            .clone()
            .filter(|id| app.cluster.net.is_peer_online(id))
        {
            let cancel = app.stopping.child_token();
            let rx = app.exec.spawn_event_relay(peer_id.clone(), sid, cancel.clone());
            relay = Some(ActiveRelay { peer_id, cancel, rx });
            seen = Some(SeenSavedItems::new());
            local.take_initial_snapshot();
        } else if !snapshot_sent && let Some(snap) = local.take_initial_snapshot() {
            yield Ok(Event::default().event("stream.snapshot").data(snap.as_ref()));
        } else {
            local.take_initial_snapshot();
        }
        let mut retry_attempts: u32 = 0;
        let mut retry_at: Option<tokio::time::Instant> = None;
        loop {
            enum SseTurn {
                Local(NextSessionNotice),
                RunnerChanged(std::result::Result<(), tokio::sync::watch::error::RecvError>),
                Relayed(Option<RelayedEvent>),
                RetryTimer,
            }
            let turn = match (relay.as_mut(), retry_at) {
                (Some(active), _) => tokio::select! {
                    biased;
                    _ = app.stopping.cancelled() => break,
                    ch = runner_rx.changed() => SseTurn::RunnerChanged(ch),
                    ev = active.rx.recv() => SseTurn::Relayed(ev),
                    ev = local.next(&app) => SseTurn::Local(ev),
                },
                (None, Some(deadline)) => tokio::select! {
                    biased;
                    _ = app.stopping.cancelled() => break,
                    ch = runner_rx.changed() => SseTurn::RunnerChanged(ch),
                    _ = tokio::time::sleep_until(deadline) => SseTurn::RetryTimer,
                    ev = local.next(&app) => SseTurn::Local(ev),
                },
                (None, None) => tokio::select! {
                    biased;
                    _ = app.stopping.cancelled() => break,
                    ch = runner_rx.changed() => SseTurn::RunnerChanged(ch),
                    ev = local.next(&app) => SseTurn::Local(ev),
                },
            };
            match turn {
                SseTurn::RunnerChanged(Ok(())) => {
                    let next_peer = runner_rx
                        .borrow()
                        .clone()
                        .filter(|id| app.cluster.net.is_peer_online(id));
                    if relay.as_ref().map(|r| &r.peer_id) != next_peer.as_ref() {
                        if let Some(old) = relay.take() {
                            old.cancel.cancel();
                        }
                        retry_at = None;
                        retry_attempts = 0;
                        if let Some(peer_id) = next_peer {
                            let cancel = app.stopping.child_token();
                            let rx = app.exec.spawn_event_relay(peer_id.clone(), sid, cancel.clone());
                            relay = Some(ActiveRelay { peer_id, cancel, rx });
                            if seen.is_none() {
                                seen = Some(SeenSavedItems::new());
                            }
                        }
                    }
                }
                SseTurn::RunnerChanged(Err(_)) => break,
                SseTurn::RetryTimer => {
                    retry_at = None;
                    if relay.is_none()
                        && let Some(peer_id) = runner_rx
                            .borrow()
                            .clone()
                            .filter(|id| app.cluster.net.is_peer_online(id))
                    {
                        let cancel = app.stopping.child_token();
                        let rx = app.exec.spawn_event_relay(peer_id.clone(), sid, cancel.clone());
                        relay = Some(ActiveRelay { peer_id, cancel, rx });
                        if seen.is_none() {
                            seen = Some(SeenSavedItems::new());
                        }
                    }
                }
                SseTurn::Relayed(Some(RelayedEvent::Event { event, data })) => {
                    retry_attempts = 0;
                    let accept = seen
                        .as_mut()
                        .is_none_or(|s| s.accept_relayed(&event, &data));
                    if accept {
                        yield Ok(Event::default().event(event).data(data));
                    } else {
                        app.streams.record_relayed_dedup();
                    }
                }
                SseTurn::Relayed(Some(RelayedEvent::Disconnected)) | SseTurn::Relayed(None) => {
                    if let Some(old) = relay.take() {
                        old.cancel.cancel();
                    }
                    let view = app.streams.view_token(sid);
                    let payload = json!({ "view": view }).to_string();
                    yield Ok(Event::default().event("resync").data(payload));
                    if runner_rx.borrow().is_some() {
                        let shift = retry_attempts.min(3);
                        let delay_ms = 250u64 << shift;
                        retry_attempts = retry_attempts.saturating_add(1);
                        retry_at = Some(tokio::time::Instant::now() + Duration::from_millis(delay_ms));
                    } else {
                        retry_at = None;
                        retry_attempts = 0;
                    }
                }
                SseTurn::Local(NextSessionNotice::Event { event, item_id, data }) => {
                    let accept = seen
                        .as_mut()
                        .is_none_or(|s| s.accept_local(event.as_ref(), item_id));
                    if accept {
                        yield Ok(Event::default().event(event).data(data.as_ref()));
                    }
                }
                SseTurn::Local(NextSessionNotice::ClusterActive) => continue,
                SseTurn::Local(NextSessionNotice::Closed) => break,
            }
        }
        if let Some(old) = relay.take() {
            old.cancel.cancel();
        }
    };
    let mut res = Sse::new(stream).keep_alive(KeepAlive::default()).into_response();
    if let Ok(hv) = HeaderValue::from_str(&initial_view) {
        res.headers_mut().insert("x-history-view", hv);
    }
    Ok(res)
}
