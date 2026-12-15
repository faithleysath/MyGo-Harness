#![recursion_limit = "256"]

mod cap;
mod exec;
mod net;
mod owner;
mod sync;
pub mod worker;

pub use cap::{ProxiedHttpResponse, ProxyBody};
pub use exec::{DeleteGateGuard, ExecPlane, WriterTarget};
pub use net::{ClusterNet, MAX_GLOBAL_INFLIGHT_RPC};
pub use sync::{SyncEngine, SyncSummary};

pub const DEFAULT_P2P_PORT: u16 = 26947;
const DEFAULT_P2P_PORT_ATTEMPTS: u16 = 50;

use mygo_engine::LocalNodePolicy;
use mygo_events::Hub;
use std::{
    borrow::Borrow,
    collections::BTreeMap,
    net::SocketAddr,
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, Mutex, Weak},
};

use mygo_state::cluster::{ClusterSignal, gov, identity, presence::PresenceState};
use mygo_trust::crypto;
use mygo_trust::gov::Membership;
use serde::Serialize;
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, SemaphorePermit};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use zeroize::Zeroizing;

use mygo_state::store::{Error, Result};
use mygo_state::{
    cluster::gov::{
        TicketWire, decode_identity_export, decode_offline_grant, decode_ticket, encode_ticket,
    },
    store::Db,
};
use mygo_trust::crypto::{generate_random_32, generate_ticket_id};
use net::ActiveTicket;

const DEFAULT_TICKET_TTL_SECS: i64 = 600;
const MIN_TICKET_TTL_SECS: i64 = 30;
const MAX_TICKET_TTL_SECS: i64 = 3600;

// Each plane (and the long-lived SSE lane) owns a separate instance. Keep the
// global permit until even a per-peer admission rejection has been delivered.
struct InboundLimit<const GLOBAL: usize, const PER_PEER: usize> {
    global: Semaphore,
    peers: WeakMap<String, Semaphore>,
}

impl<const GLOBAL: usize, const PER_PEER: usize> Default for InboundLimit<GLOBAL, PER_PEER> {
    fn default() -> Self {
        Self {
            global: Semaphore::new(GLOBAL),
            peers: WeakMap::default(),
        }
    }
}

impl<const GLOBAL: usize, const PER_PEER: usize> InboundLimit<GLOBAL, PER_PEER> {
    fn used(&self) -> usize {
        GLOBAL - self.global.available_permits()
    }

    async fn admit<F: Future<Output = ()>>(
        &self,
        peer: &str,
        global_error: &'static str,
        peer_error: &'static str,
        reject: impl FnOnce(&'static str) -> F,
    ) -> Option<(SemaphorePermit<'_>, OwnedSemaphorePermit)> {
        let Ok(global) = self.global.try_acquire() else {
            reject(global_error).await;
            return None;
        };
        let peer = self
            .peers
            .get_or_insert_with(peer, || Semaphore::new(PER_PEER));
        match peer.try_acquire_owned() {
            Ok(permit) => Some((global, permit)),
            Err(_) => {
                reject(peer_error).await;
                None
            }
        }
    }
}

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

#[derive(Clone, Debug, Default)]
pub struct ClusterConfig {
    pub workers: Vec<mygo_trust::identity::WorkerTarget>,
    pub bind_addr: Option<SocketAddr>,
}

pub struct ClusterStart {
    pub identity: mygo_state::store::NetworkIdentity,
    pub db: Db,
    pub streams: Hub,
    pub signal: Arc<ClusterSignal>,
    pub presence: Arc<PresenceState>,
    pub config: ClusterConfig,
    pub stopping: CancellationToken,
}

#[derive(Serialize)]
pub struct InitClusterOutcome {
    pub cluster_id: String,
}

#[derive(Serialize)]
pub struct IssuedTicketOutcome {
    pub target_node_id: String,
    pub ticket_id: String,
    pub ticket: String,
    pub ticket_expires_at: i64,
}

#[derive(Serialize)]
pub struct IssuedGrantOutcome {
    pub target_node_id: String,
    pub grant: String,
}

pub struct Cluster {
    pub local: Arc<LocalNodePolicy>,
    db: Db,
    workers: TaskTracker,
    join_gate: Arc<AsyncMutex<()>>,
    pub net: Arc<ClusterNet>,
    pub sync: Arc<SyncEngine>,
    pub exec: Arc<ExecPlane>,
}

// The daemon owns these services. The network only holds weak references back to them.
#[must_use = "dropping the services detaches incoming capability and execution requests"]
pub struct Inbound {
    _cap: Arc<cap::CapServer>,
    _exec: Arc<exec::ExecServer>,
}

impl Inbound {
    pub const MAX_CAP: usize = cap::CapServer::MAX_INBOUND;
    pub const MAX_EXEC: usize = exec::ExecServer::MAX_INBOUND;
    pub const MAX_REMOTE_SSE: usize = exec::ExecServer::MAX_REMOTE_SSE;
}

// Keep remote proofs and handshakes from filling Tokio's blocking pool. Hold the
// permit in the job itself so a cancelled handshake cannot release it early.
async fn run_crypto<T: Send + 'static>(
    job: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
    let slot = SLOTS.acquire().await.expect("crypto semaphore stays open");
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        job()
    })
    .await
    .map_err(|e| Error::internal(format!("cluster crypto job failed: {e}")))?
}

pub fn default_node_name() -> String {
    let raw = std::env::var("MYGO_NODE_NAME")
        .ok()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .or_else(|| std::env::var("COMPUTERNAME").ok())
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .filter(|out| out.status.success())
                .and_then(|out| String::from_utf8(out.stdout).ok())
        });
    raw.map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty() && !s.contains('\0') && s.len() <= 128)
        .unwrap_or_else(|| "mygo-node".to_owned())
}

impl Cluster {
    pub async fn start(mut start: ClusterStart, workers: &TaskTracker) -> Result<Arc<Self>> {
        let local = &start.identity.local;
        let bind_on_start = local.is_clustered()
            || start.presence.known_peer_count() > 0
            || start.config.bind_addr.is_some();
        let policy = Arc::new(LocalNodePolicy {
            node_id: local.node_id.clone(),
            workers: std::mem::take(&mut start.config.workers),
        });
        let net = ClusterNet::new(
            start.db.clone(),
            start.identity,
            policy.clone(),
            start.config,
            start.presence.clone(),
            start.stopping.clone(),
        );
        let sync = SyncEngine::new(
            start.db.clone(),
            start.streams,
            net.clone(),
            start.signal,
            policy.clone(),
        );
        let fetch: Arc<dyn mygo_state::store::BlobFetch> = sync.clone();
        start.db.attach_blob_fetch(Arc::downgrade(&fetch));
        let handler: Arc<dyn net::SyncHandler> = sync.clone();
        net.attach_handler(Arc::downgrade(&handler));
        if bind_on_start {
            net.ensure_endpoint().await?;
        }
        let exec = ExecPlane::new(
            start.db.clone(),
            net.clone(),
            start.presence,
            sync.clone(),
            start.stopping.clone(),
            workers.clone(),
        );
        net.attach_exec_plane(Arc::downgrade(&exec));
        sync.spawn_loops(start.stopping, workers);
        Ok(Arc::new(Self {
            local: policy,
            db: start.db,
            workers: workers.clone(),
            join_gate: Arc::new(AsyncMutex::new(())),
            net,
            sync,
            exec,
        }))
    }

    pub fn attach(self: &Arc<Self>, engine: &Arc<mygo_engine::Engine>) -> Inbound {
        self.exec.spawn_loops();
        let cap = Arc::new(cap::CapServer::new(
            self.clone(),
            engine.capabilities().clone(),
        ));
        let exec = Arc::new(exec::ExecServer::new(self.exec.clone(), engine.clone()));
        self.net.attach_cap_handler(Arc::downgrade(&cap));
        self.net.attach_exec_handler(Arc::downgrade(&exec));
        Inbound {
            _cap: cap,
            _exec: exec,
        }
    }

    async fn list_nodes(&self) -> Result<Vec<serde_json::Value>> {
        let nodes = self.db.list_cluster_nodes().await?;
        let mut out: Vec<_> = nodes
            .into_iter()
            .map(|node| {
                let online = node.id == self.local.node_id || self.net.is_peer_online(&node.id);
                let mut value = serde_json::json!(node);
                value["online"] = online.into();
                value
            })
            .collect();
        let registered = self
            .db
            .cluster_workers()
            .await?
            .unwrap_or_else(|| self.local.workers.clone());
        out.extend(registered.iter().map(
            |w| serde_json::json!({"id":w.node_id,"name":w.name,"role":"worker","exec_run":false}),
        ));
        Ok(out)
    }

    pub async fn shutdown(&self) {
        self.net.shutdown().await;
    }

    pub async fn init_cluster(&self, password: Zeroizing<String>) -> Result<InitClusterOutcome> {
        let _guard = self.join_gate.lock().await;
        let local = self.db.local_node().await?;
        if local.is_clustered() {
            return Err(Error::conflict("already in a cluster"));
        }
        let (list, vault) = run_crypto(move || {
            let owner = iroh::SecretKey::from_bytes(&*generate_random_32()?);
            let vault = mygo_trust::vault::SignedVault::seal(&owner, 1, &password)?;
            let list = Membership::empty(mygo_trust::crypto::TaggedPubKey::new(owner.public()))
                .revise(&owner, local.node_id, None, true, owner::tick(0)?)?;
            Ok((list, vault))
        })
        .await?;
        let public = list.list().owner_pubkey;
        let cluster_id = crypto::derive_cluster_id(&public)?;
        let net = self.net.clone();
        let sync = self.sync.clone();
        net.ensure_endpoint().await?;
        let cid = cluster_id.clone();
        self.db
            .commit_genesis(list, vault, move |generation| {
                net.switch_membership(generation, cid, Some(public));
                sync.on_membership_switched();
            })
            .await?;
        Ok(InitClusterOutcome { cluster_id })
    }
    pub async fn create_enrollment_ticket(
        &self,
        password: Zeroizing<String>,
        target_identity: String,
        ticket_ttl_secs: Option<i64>,
    ) -> Result<IssuedTicketOutcome> {
        let target_node_id = decode_identity_export(&target_identity)?.node_id;
        let ttl_secs = ticket_ttl_secs
            .unwrap_or(DEFAULT_TICKET_TTL_SECS)
            .clamp(MIN_TICKET_TTL_SECS, MAX_TICKET_TTL_SECS);
        let ticket_expires_at = mygo_base::utc::now_ms() + ttl_secs * 1000;
        let (base, next, ()) = self
            .sign_revision(
                password,
                owner::Revision::Admit(target_node_id.clone()),
                |_, _, _| Ok(()),
            )
            .await?;
        let local = base.local;
        let baseline = base.list.entry(&target_node_id).map_or(0, |e| e.epoch);
        let member = next
            .list()
            .member(&target_node_id)
            .ok_or_else(|| Error::internal("missing signed admission"))?
            .clone();
        let owner_pubkey = local
            .owner_pubkey
            .ok_or_else(|| Error::forbidden("missing Owner"))?;
        self.net.ensure_endpoint().await?;
        let ticket_id = generate_ticket_id()?;
        let ticket_secret = generate_random_32()?;
        let ticket = encode_ticket(&TicketWire {
            owner_pubkey,
            issuer_node_id: local.node_id,
            issuer_name: local.name,
            ticket_id: ticket_id.clone(),
            ticket_secret: *ticket_secret,
            ticket_expires_at,
        })?;
        self.net.register_active_ticket(ActiveTicket {
            ticket_id: ticket_id.clone(),
            cluster_id: local.cluster_id,
            membership_gen: local.membership_gen,
            ticket_secret,
            baseline,
            member,
            ticket_expires_at,
        })?;

        Ok(IssuedTicketOutcome {
            target_node_id,
            ticket_id,
            ticket,
            ticket_expires_at,
        })
    }

    pub async fn create_offline_grant(
        &self,
        password: Zeroizing<String>,
        target_identity: String,
    ) -> Result<IssuedGrantOutcome> {
        let target = decode_identity_export(&target_identity)?;
        self.net.ensure_endpoint().await?;
        let target_node_id = target.node_id.clone();
        if target_node_id == self.local.node_id.as_str() {
            return Err(Error::bad("cannot create offline grant for self"));
        }
        let (base, next, signature) = self
            .sign_revision(
                password,
                owner::Revision::Admit(target_node_id.clone()),
                move |key, base, next| {
                    Ok(key.sign(
                        &next
                            .list()
                            .grant_digest(&base.local.node_id, &target_node_id)?,
                    ))
                },
            )
            .await?;
        let grant = gov::encode_offline_grant(&gov::OfflineGrantWire {
            issuer_peer: identity::self_peer_info(&base.local),
            signature,
            target: target.node_id.clone(),
            membership: next.list().clone(),
        })?;
        self.finish_revision(base, next).await?;
        Ok(IssuedGrantOutcome {
            target_node_id: target.node_id,
            grant,
        })
    }

    pub async fn join_with_token(
        &self,
        token: String,
        force: bool,
    ) -> Result<identity::JoinOutcome> {
        let trimmed = token.trim().to_owned();
        let local_policy = self.local.clone();
        let (db, net, sync, join_gate) = (
            self.db.clone(),
            self.net.clone(),
            self.sync.clone(),
            self.join_gate.clone(),
        );

        self.workers
            .spawn(async move {
                let _guard = join_gate.lock().await;
                let (cid, owner, issuer_peer, membership, vault, occupied, ensure_ep) =
                    if trimmed.starts_with(gov::TICKET_PREFIX) {
                        let ticket = decode_ticket(&trimmed)?;
                        if ticket.issuer_node_id == local_policy.node_id {
                            return Err(Error::bad("cannot join own node ticket"));
                        }
                        let cid_pre = ticket.cluster_id()?;
                        db.check_ticket_cluster(cid_pre.clone(), force).await?;
                        let (issuer_peer, membership, vault, occupied) =
                            net.request_ticket_admission(&ticket).await?;
                        (
                            cid_pre,
                            ticket.owner_pubkey,
                            issuer_peer,
                            membership, vault,
                            Some(occupied),
                            false,
                        )
                    } else if trimmed.starts_with(gov::GRANT_PREFIX) {
                        let grant = decode_offline_grant(&trimmed)?;
                        if grant.target != local_policy.node_id {
                            return Err(Error::forbidden("wrong grant target"));
                        }
                        (
                            crypto::derive_cluster_id(&grant.membership.owner_pubkey)?,
                            grant.membership.owner_pubkey,
                            grant.issuer_peer,
                            grant.membership, None,
                            None,
                            true,
                        )
                    } else {
                        return Err(Error::bad(
                            "invalid cluster join token (expected mygo-ticket-v6:... or mygo-grant-v6:...)",
                        ));
                    };

                let membership = run_crypto(move || Ok(membership.verify(owner)?)).await?;
                let local = db.local_node().await?;
                if local.cluster_id == cid {
                    net.receive_list(local.membership_gen, membership, &issuer_peer.node_id, vault).await?;
                    let outcome = db.current_join_outcome(
                        issuer_peer, local.membership_gen,
                    ).await?;
                    net.wake_dialer();
                    return Ok(outcome);
                }
                let cid_sw = cid.clone();
                let (next_gen, outcome) = db
                    .join_cluster(identity::JoinCluster {
                        cluster_id: cid,
                        issuer_peer,
                        membership,
                        occupied,
                        force, vault,
                    })
                    .await?;
                net.switch_membership(next_gen, cid_sw, Some(owner));
                sync.on_membership_switched();
                if ensure_ep {
                    net.ensure_endpoint().await?;
                }
                Ok(outcome)
            })
            .await
            .map_err(|e| Error::internal(format!("join task aborted: {e}")))?
    }

    pub async fn revoke_node(&self, password: Zeroizing<String>, id: String) -> Result<()> {
        self.revise(password, owner::Revision::Remove(id)).await
    }
    pub async fn leave_cluster(&self) -> Result<identity::LocalNode> {
        let db = self.db.clone();
        let net = self.net.clone();
        let sync = self.sync.clone();
        let join_gate = self.join_gate.clone();
        self.workers
            .spawn(async move {
                let _guard = join_gate.lock().await;
                let (new_gen, updated) = db.leave_cluster().await?;
                net.switch_membership(new_gen, String::new(), None);
                sync.on_membership_switched();
                Ok(updated)
            })
            .await
            .map_err(|e| Error::internal(format!("leave task aborted: {e}")))?
    }
}

impl mygo_state::store::BlobFetch for SyncEngine {
    fn fetch(&self, hash: [u8; 32]) -> futures_util::future::BoxFuture<'_, Result<()>> {
        Box::pin(self.ensure_blob(hash))
    }
}
