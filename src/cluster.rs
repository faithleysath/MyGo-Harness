pub mod api;
pub mod cap;
pub mod dns;
pub mod exec;
pub mod identity;
pub mod ledger;
pub mod net;
pub mod relay;
pub mod stun;
pub mod sync;

pub const DEFAULT_P2P_PORT: u16 = 26947;
pub const DEFAULT_P2P_PORT_ATTEMPTS: u16 = 50;

use std::{
    borrow::Borrow,
    collections::{BTreeMap, HashSet},
    net::SocketAddr,
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, Mutex, Weak},
};

use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    Error, Result,
    events::Hub,
    id::{AttachmentId, SessionId},
    store::Db,
};

const MAX_STAGED_SESSIONS: usize = 4096;

struct WeakEntries<K, V> {
    values: BTreeMap<K, Weak<V>>,
    after: Option<K>,
    accesses: u8,
}

pub(crate) struct WeakMap<K, V>(Mutex<WeakEntries<K, V>>);

impl<K, V> Default for WeakMap<K, V> {
    fn default() -> Self {
        Self(Mutex::new(WeakEntries {
            values: BTreeMap::new(),
            after: None,
            accesses: 0,
        }))
    }
}

impl<K: Ord + Clone, V> WeakMap<K, V> {
    pub(crate) fn get_or_insert_with<Q>(&self, key: &Q, init: impl FnOnce() -> V) -> Arc<V>
    where
        K: Borrow<Q>,
        Q: Ord + ToOwned<Owned = K> + ?Sized,
    {
        let mut map = self.0.lock().unwrap();
        let value = map
            .values
            .get(key)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                let value = Arc::new(init());
                map.values.insert(key.to_owned(), Arc::downgrade(&value));
                value
            });
        map.accesses += 1;
        if map.accesses == 8 {
            map.accesses = 0;
            let start = map.after.as_ref().map_or(Unbounded, Excluded);
            let mut scanned = 0;
            let mut last = None;
            let mut expired = Vec::new();
            for (key, weak) in map.values.range::<K, _>((start, Unbounded)).take(16) {
                scanned += 1;
                last = Some(key);
                if weak.strong_count() == 0 {
                    expired.push(key.clone());
                }
            }
            map.after = if scanned == 16 { last.cloned() } else { None };
            for key in expired {
                map.values.remove::<K>(&key);
            }
        }
        value
    }

    pub(crate) fn remove<Q>(&self, key: &Q)
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.0.lock().unwrap().values.remove(key);
    }

    pub(crate) fn clear(&self) {
        let mut map = self.0.lock().unwrap();
        map.values.clear();
        map.after = None;
    }
}

#[derive(Default)]
struct SignalState {
    catalog: bool,
    sessions: HashSet<SessionId>,
    self_meta: bool,
    full_sync: bool,
}

#[derive(Default)]
pub struct DirtyBatch {
    pub catalog: bool,
    pub sessions: Vec<SessionId>,
    pub self_meta: bool,
    pub full_sync: bool,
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

    pub fn notify_changes(&self, catalog: bool, sessions: impl IntoIterator<Item = SessionId>) {
        let mut sessions = sessions.into_iter().peekable();
        if !catalog && sessions.peek().is_none() {
            return;
        }
        {
            let mut st = self.state.lock().unwrap();
            if catalog {
                st.catalog = true;
            }
            if !st.full_sync {
                for sid in sessions {
                    st.sessions.insert(sid);
                    if st.sessions.len() > MAX_STAGED_SESSIONS {
                        st.sessions.clear();
                        st.full_sync = true;
                        break;
                    }
                }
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
            catalog: std::mem::take(&mut st.catalog),
            sessions: st.sessions.drain().collect(),
            self_meta: std::mem::take(&mut st.self_meta),
            full_sync: std::mem::take(&mut st.full_sync),
        }
    }

    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}

#[derive(Clone, Debug, Default)]
pub struct ClusterConfig {
    pub local_only: bool,
    pub bind_addr: Option<SocketAddr>,
    pub public_addrs: Vec<SocketAddr>,
}

pub struct ClusterStart {
    pub db: Db,
    pub streams: Hub,
    pub signal: Arc<ClusterSignal>,
    pub presence: Arc<exec::PresenceState>,
    pub config: ClusterConfig,
    pub stopping: CancellationToken,
}

pub struct Cluster {
    db: Db,
    workers: TaskTracker,
    join_gate: Arc<AsyncMutex<()>>,
    presence: Arc<exec::PresenceState>,
    pub net: Arc<net::ClusterNet>,
    pub sync: Arc<sync::SyncEngine>,
}

impl Cluster {
    pub async fn start(start: ClusterStart, workers: &TaskTracker) -> Result<Arc<Self>> {
        let local = start
            .db
            .call(|s| identity::load_local_node(&s.conn))
            .await?;
        let bind_on_start =
            start.presence.known_peer_count() > 0 || start.config.bind_addr.is_some();
        let net = net::ClusterNet::new(
            start.db.clone(),
            local,
            start.config,
            start.signal.clone(),
            start.presence.clone(),
            start.stopping.clone(),
        );
        let sync = sync::SyncEngine::new(
            start.db.clone(),
            start.streams,
            net.clone(),
            start.signal.clone(),
        );
        net.attach_handler(Arc::downgrade(&sync));
        if bind_on_start {
            net.ensure_endpoint().await?;
        }
        sync.spawn_loops(start.stopping.clone(), workers);
        Ok(Arc::new(Self {
            db: start.db,
            workers: workers.clone(),
            join_gate: Arc::new(AsyncMutex::new(())),
            presence: start.presence,
            net,
            sync,
        }))
    }

    pub async fn shutdown(&self) {
        self.net.shutdown().await;
    }

    pub async fn join_cluster(&self, invite: String, force: bool) -> Result<identity::JoinOutcome> {
        let (secret, peer) = identity::decode_invite(&invite)?;
        if self.net.is_local_only()
            && !identity::has_direct_ip(&peer.addrs)
            && peer.domain.is_empty()
        {
            return Err(Error::bad(
                "local-only cluster invite must include at least one direct IP address or domain",
            ));
        }
        if peer.node_id == self.net.local_node_id() {
            return Err(Error::bad("cannot join own node invite"));
        }
        let db = self.db.clone();
        let net = self.net.clone();
        let sync = self.sync.clone();
        let join_gate = self.join_gate.clone();
        let presence = self.presence.clone();
        self.workers
            .spawn(async move {
                let _guard = join_gate.lock().await;
                let precheck_secret = secret;
                db.call(move |s| {
                    let local = identity::load_local_node(&s.conn)?;
                    let has_peers: bool = s.conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM cluster_peers)",
                        [],
                        |r| r.get(0),
                    )?;
                    if has_peers && local.cluster_secret != precheck_secret && !force {
                        return Err(Error::conflict(
                            "node already belongs to another cluster; pass force=true to switch clusters",
                        ));
                    }
                    Ok(())
                })
                .await?;
                let occupied = net.request_admission(&secret, &peer).await?;
                let (secret_changed, new_gen, new_secret, outcome) = db
                    .write(
                        move |tx| identity::apply_join(tx, secret, peer, &occupied, force),
                        move |s, (changed, next_gen, secret, outcome)| {
                            if changed {
                                presence.clear_all_remote();
                            }
                            if !outcome.renamed.providers.is_empty() {
                                s.publish_global("catalog.updated", serde_json::json!({}));
                            }
                            for r in &outcome.renamed.mcp_servers {
                                s.publish_global("mcp.updated", serde_json::json!({ "id": r.id }));
                            }
                            Ok((changed, next_gen, secret, outcome))
                        },
                    )
                    .await?;
                if secret_changed {
                    net.switch_membership(new_gen, new_secret);
                    sync.on_membership_switched();
                } else {
                    net.wake_dialer();
                }
                Ok(outcome)
            })
            .await
            .map_err(|e| Error::internal(format!("join task aborted: {e}")))?
    }

    pub async fn leave_cluster(&self) -> Result<identity::LocalNode> {
        let db = self.db.clone();
        let net = self.net.clone();
        let sync = self.sync.clone();
        let join_gate = self.join_gate.clone();
        let presence = self.presence.clone();
        self.workers
            .spawn(async move {
                let _guard = join_gate.lock().await;
                let (new_gen, new_secret, updated) = db
                    .write(
                        |tx| identity::apply_leave(tx),
                        move |_, res| {
                            presence.clear_all_remote();
                            Ok(res)
                        },
                    )
                    .await?;
                net.switch_membership(new_gen, new_secret);
                sync.on_membership_switched();
                Ok(updated)
            })
            .await
            .map_err(|e| Error::internal(format!("leave task aborted: {e}")))?
    }

    pub async fn sync_session_on_demand(&self, sid: SessionId) -> Result<()> {
        self.sync.sync_session_on_demand(sid).await
    }

    pub async fn ensure_attachment_data(&self, id: AttachmentId) -> Result<()> {
        self.sync.ensure_attachment_data(id).await
    }

    pub async fn ensure_session_attachments(&self, sid: SessionId) -> Result<()> {
        self.sync.ensure_session_attachments(sid).await
    }
}
