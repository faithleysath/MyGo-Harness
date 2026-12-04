use crate::{
    App, Error, Result,
    cluster::exec::RelayedEvent,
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
const GLOBAL_CHANNEL_CAPACITY: usize = 256;
const SESSION_CHANNEL_CAPACITY: usize = 256;

#[derive(Clone)]
pub struct Notice {
    seq: u64,
    name: &'static str,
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
            name,
            item_id,
            frame: frame.into(),
        })
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    // Only compact JSON produced by json() enters a Notice.
    pub fn data(&self) -> &str {
        let start = b"event: ".len() + self.name.len() + b"\ndata: ".len();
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
    let timer = tokio::time::sleep(interval);
    let frames = async_stream::stream! {
        tokio::pin!(stream, timer);
        loop {
            let frame = tokio::select! {
                biased;
                next = stream.next() => match next { Some(bytes) => bytes, None => break },
                _ = &mut timer => Bytes::from_static(b":\n\n"),
            };
            timer.as_mut().reset(tokio::time::Instant::now() + interval);
            yield Ok::<_, Infallible>(frame);
        }
    };
    (
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        Body::from_stream(frames),
    )
        .into_response()
}

#[derive(Serialize)]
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
}
impl ActiveDraft {
    fn new(llm_call_id: CallId) -> Self {
        Self {
            llm_call_id,
            items: BTreeMap::new(),
            bytes: 0,
        }
    }
}

#[derive(Default)]
struct SessionStream {
    tx: Option<broadcast::WeakSender<Notice>>,
    draft: Option<ActiveDraft>,
    last_cleared: Option<CallId>,
    next_seq: u64,
    view_changes: u64,
    // Discarded on every draft mutation, even when no receiver advances next_seq.
    snapshot: Option<Notice>,
}

impl SessionStream {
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
        let idle = state.draft.is_none() && state.tx.as_ref().is_none_or(|w| w.strong_count() == 0);
        if idle {
            state.last_cleared = None;
            state.snapshot = None;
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
                if s.draft.is_none()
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
                stats.active_drafts += usize::from(s.draft.is_some());
                stats.active_draft_bytes += s.draft_bytes();
            });
        }
        stats
    }

    pub fn session_stats(&self, sid: SessionId) -> (usize, usize) {
        self.with_session(sid, false, |s| (s.subscribers(), s.draft_bytes()))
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
            s.snapshot = None;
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
    ) -> (
        broadcast::Sender<Notice>,
        broadcast::Receiver<Notice>,
        Option<Notice>,
        String,
        u64,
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
            let snapshot = if entry.draft.as_ref().is_some_and(|d| !d.items.is_empty()) {
                entry.snapshot()
            } else {
                None
            };
            (
                tx,
                rx,
                snapshot,
                self.view(entry.view_changes),
                entry.next_seq,
            )
        })
        .unwrap()
    }

    fn lag_recovery(&self, sid: SessionId) -> (String, Option<Notice>, u64) {
        self.with_session(sid, false, |s| {
            (self.view(s.view_changes), s.snapshot(), s.next_seq)
        })
        .unwrap_or_else(|| (self.view(0), None, 0))
    }

    pub fn start_call(&self, sid: SessionId, llm_call_id: CallId) {
        self.with_session(sid, true, |entry| {
            entry.snapshot = None;
            entry.draft = Some(ActiveDraft::new(llm_call_id));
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
            let draft = entry.draft_for(llm_call_id);
            if let Some(old) = draft.items.insert(
                output_index,
                DraftItem::new(output_index, kind, name, call_id),
            ) {
                draft.bytes -= old.bytes();
            }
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
            let draft = entry.draft_for(llm_call_id);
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
                draft.bytes += keep;
            }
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
            if let Some(draft) = &mut entry.draft
                && draft.llm_call_id == llm_call_id
            {
                if let Some(old) = draft.items.remove(&output_index) {
                    draft.bytes -= old.bytes();
                }
                entry.snapshot = None;
            }
        });
    }

    pub fn clear_call(&self, sid: SessionId, llm_call_id: CallId, emit_clear: bool) {
        self.with_session(sid, false, |entry| {
            if entry
                .draft
                .as_ref()
                .is_some_and(|d| d.llm_call_id == llm_call_id)
            {
                let old = entry.draft.take().unwrap();
                entry.snapshot = None;
                entry.last_cleared = Some(llm_call_id);
                if emit_clear && !old.items.is_empty() && entry.subscribers() > 0 {
                    entry.send("stream.clear", None, &json!({"llm_call_id":llm_call_id}));
                }
            }
        });
    }

    pub fn remove_session(&self, sid: SessionId) {
        self.0.sessions.lock().unwrap().remove(&sid);
    }
}

pub async fn subscribe_global(State(app): State<App>) -> Response {
    let (tx, mut rx) = app.streams.subscribe_global();
    sse_response(async_stream::stream! {
        let _tx = tx;
        yield Bytes::from_static(b"event: ready\ndata: {}\n\n");
        loop {
            let received = tokio::select! {
                biased;
                _ = app.stopping.cancelled() => break,
                msg = rx.recv() => msg,
            };
            match received {
                Ok(msg) => yield msg.frame,
                Err(RecvError::Lagged(_)) => {
                    app.streams.record_lagged();
                    yield Bytes::from_static(b"event: resync\ndata: {}\n\n");
                }
                Err(RecvError::Closed) => break,
            }
        }
    })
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
    queued: VecDeque<NextSessionNotice>,
}

impl Drop for SessionEventStream {
    fn drop(&mut self) {
        drop(self.sender.take());
        self.hub.with_session(self.sid, false, |_| ());
    }
}

impl SessionEventStream {
    fn listen(hub: &Hub, sid: SessionId, initial_payload: String) -> Self {
        let (sender, rx, initial_snapshot, initial_view, min_seq) = hub.subscribe_session(sid);
        Self {
            sid,
            hub: hub.clone(),
            sender: Some(sender),
            rx,
            initial_payload,
            initial_view,
            initial_snapshot,
            min_seq,
            queued: VecDeque::new(),
        }
    }

    pub async fn open(app: &App, sid: SessionId) -> Result<Option<Self>> {
        app.db
            .call(move |s| {
                let info = match session(&s.conn, sid) {
                    Ok(info) => info,
                    Err(e) if e.0 == axum::http::StatusCode::NOT_FOUND => return Ok(None),
                    Err(e) => return Err(e),
                };
                let payload = serde_json::to_string(&s.session_view(info))
                    .map_err(|e| Error::internal(e.to_string()))?;
                Ok(Some(Self::listen(&s.streams, sid, payload)))
            })
            .await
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
                    if notice.seq < self.min_seq {
                        continue;
                    }
                    return NextSessionNotice::Event(notice);
                }
                Incoming::Msg(Err(RecvError::Lagged(_))) => {
                    self.hub.record_lagged();
                    let (view, recovery, draft_seq) = self.hub.lag_recovery(self.sid);
                    self.min_seq = self.min_seq.max(draft_seq);
                    self.queued.clear();
                    if let Some(notice) = recovery {
                        self.queued.push_back(NextSessionNotice::Event(notice));
                    }
                    // Advance rx past pre-recovery messages already covered by resync + recovery
                    // so the ring buffer regains full headroom before returning resync.
                    for _ in 0..SESSION_CHANNEL_CAPACITY {
                        match self.rx.try_recv() {
                            Ok(n) if n.seq < self.min_seq => continue,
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
        #[derive(Deserialize)]
        #[serde(field_identifier, rename_all = "snake_case")]
        enum Field {
            Id,
            #[serde(other)]
            Other,
        }
        struct SavedId;
        impl<'de> serde::de::Visitor<'de> for SavedId {
            type Value = Option<ItemId>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("saved item")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut id = None;
                while let Some(field) = map.next_key::<Field>()? {
                    match field {
                        Field::Id => {
                            let raw = map.next_value::<&serde_json::value::RawValue>()?;
                            id = serde_json::from_str(raw.get()).ok();
                        }
                        Field::Other => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(id)
            }
        }
        let mut parser = serde_json::Deserializer::from_str(data);
        let id = serde::Deserializer::deserialize_map(&mut parser, SavedId)
            .ok()
            .flatten();
        parser.end().is_err() || id.is_none_or(|id| self.insert(id))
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
    // Keep interest registered across the initial pull and installation of the live snapshot.
    let initial_subscription = if multi_node {
        let subscription = app
            .db
            .call(move |s| Ok(SessionEventStream::listen(&s.streams, sid, String::new())))
            .await?;
        app.cluster.sync_session_on_demand(sid).await?;
        Some(subscription)
    } else {
        None
    };
    let mut local = SessionEventStream::open(&app, sid)
        .await?
        .ok_or_else(|| Error::from(rusqlite::Error::QueryReturnedNoRows))?;
    drop(initial_subscription);
    let initial_view = local.initial_view().to_owned();
    let mut cluster_rx = app.exec.presence().subscribe_cluster_active();
    let stream = async_stream::stream! {
        yield text_frame("ready", local.initial_payload());
        let mut snapshot_sent = false;
        if !multi_node && !*cluster_rx.borrow_and_update() {
            if let Some(snap) = local.take_initial_snapshot() {
                yield snap.frame;
            }
            snapshot_sent = true;
            loop {
                match local.next_or_cluster(&app.stopping, &mut cluster_rx).await {
                    NextSessionNotice::Event(notice) => {
                        yield notice.frame;
                    }
                    NextSessionNotice::Closed => return,
                    NextSessionNotice::ClusterActive => break,
                }
            }
        }
        drop(cluster_rx);
        if !multi_node {
            let _ = app.cluster.sync_session_on_demand(sid).await;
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
            yield snap.frame;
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
                        yield text_frame(&event, &data);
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
                    yield text_frame("resync", &payload);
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
                SseTurn::Local(NextSessionNotice::Event(notice)) => {
                    let accept = seen
                        .as_mut()
                        .is_none_or(|s| s.accept_local(notice.name, notice.item_id));
                    if accept {
                        yield notice.frame;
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
    let mut res = sse_response(stream);
    if let Ok(hv) = HeaderValue::from_str(&initial_view) {
        res.headers_mut().insert("x-history-view", hv);
    }
    Ok(res)
}
