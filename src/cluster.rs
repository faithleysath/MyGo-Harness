pub mod api;
mod baseline;
pub mod cap;
pub mod crypto;
pub mod dns;
pub mod exec;
pub mod gov;
pub(crate) mod history_gc;
pub mod identity;
pub mod ledger;
pub mod net;
pub(crate) mod ops;
pub mod portmap;
pub mod punch;
pub mod relay;
pub mod stun;
pub mod sync;

pub const DEFAULT_P2P_PORT: u16 = 26947;
pub const DEFAULT_P2P_PORT_ATTEMPTS: u16 = 50;

use std::{
    borrow::Borrow,
    collections::BTreeMap,
    net::SocketAddr,
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, Mutex, Weak},
};

use rusqlite::params;
use serde::Serialize;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use zeroize::Zeroizing;

use crate::{
    Error, Result,
    cluster::{
        crypto::{
            MlDsaKeyPair, RootKeyPair, derive_admin_key_id, entropy_to_mnemonic,
            generate_random_32, generate_ticket_id, is_valid_admin_key_id, is_valid_cluster_id,
            is_valid_node_id, open_admin_seed_async, seal_admin_seed_async,
            validate_admin_passphrase,
        },
        gov::{
            AclPreset, AdminRequestExport, EnrollmentAuthBody, GovAction, LocalAdminVaultRecord,
            LocalCapCeiling, NodeAcl, OfflineGrantWire, RootNodeOverride, TicketWire,
            allocate_local_admin_seq, decode_admin_request, decode_identity_export,
            decode_offline_grant, decode_ticket, encode_admin_request, encode_offline_grant,
            encode_ticket, load_all_gov_events, load_gov_node, load_local_admin_vault,
            max_root_seq, sign_enrollment_auth, sign_gov_event_admin, sign_gov_event_root,
        },
        net::ActiveTicket,
    },
    events::Hub,
    id::BranchId,
    store::Db,
};

fn peer_media_principal(node_id: &str) -> crate::media::MediaPrincipal {
    crate::media::MediaPrincipal(format!("peer:{node_id}"))
}

const DEFAULT_TICKET_TTL_SECS: i64 = 600;
const MIN_TICKET_TTL_SECS: i64 = 30;
const MAX_TICKET_TTL_SECS: i64 = 3600;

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
    gov: bool,
    catalog: bool,
    graph: bool,
    self_meta: bool,
    full_sync: bool,
}

#[derive(Default)]
pub struct DirtyBatch {
    pub gov: bool,
    pub catalog: bool,
    pub graph: bool,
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

    pub fn notify_gov(&self) {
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
    pub cap_ceiling: LocalCapCeiling,
}

pub struct ClusterStart {
    pub db: Db,
    pub streams: Hub,
    pub signal: Arc<ClusterSignal>,
    pub presence: Arc<exec::PresenceState>,
    pub config: ClusterConfig,
    pub stopping: CancellationToken,
}

#[derive(Serialize)]
pub struct InitClusterOutcome {
    pub cluster_id: String,
    pub admin_key_id: String,
    pub mnemonic: String,
}

#[derive(Serialize)]
pub struct IssuedTicketOutcome {
    pub ticket_id: String,
    pub ticket: String,
    pub preset: AclPreset,
    pub acl: NodeAcl,
    pub node_expires_at: Option<i64>,
    pub ticket_expires_at: i64,
}

#[derive(Serialize)]
pub struct IssuedGrantOutcome {
    pub target_node_id: String,
    pub grant: String,
    pub preset: AclPreset,
    pub acl: NodeAcl,
    pub expires_at: Option<i64>,
}

#[derive(Serialize)]
pub struct PreparedAdminOutcome {
    pub cluster_id: String,
    pub admin_key_id: String,
    pub admin_request: String,
}

#[derive(Serialize)]
pub struct RootGrantAdminOutcome {
    pub admin_key_id: String,
    pub bound_node_id: String,
    pub node_admitted: bool,
}

pub struct Cluster {
    db: Db,
    workers: TaskTracker,
    join_gate: Arc<AsyncMutex<()>>,
    pub(crate) presence: Arc<exec::PresenceState>,
    pub net: Arc<net::ClusterNet>,
    pub sync: Arc<sync::SyncEngine>,
}

fn validate_admin_label(label: Option<String>, fallback: &str) -> Result<String> {
    let resolved = label
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| fallback.to_owned());
    if resolved.len() > 128 || resolved.contains('\0') {
        return Err(Error::bad("invalid admin label"));
    }
    Ok(resolved)
}

fn positive_expires_at(secs: Option<i64>, field: &str) -> Result<Option<i64>> {
    match secs {
        Some(s) if s <= 0 => Err(Error::bad(format!("{field} must be positive"))),
        Some(s) => Ok(Some(crate::utc::now_ms() + s * 1000)),
        None => Ok(None),
    }
}

impl Cluster {
    pub async fn start(start: ClusterStart, workers: &TaskTracker) -> Result<Arc<Self>> {
        let local = start
            .db
            .call(|s| identity::load_local_node(&s.conn))
            .await?;
        let bind_on_start = local.is_clustered()
            || start.presence.known_peer_count() > 0
            || start.config.bind_addr.is_some();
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

    pub async fn init_cluster(
        &self,
        admin_passphrase: Zeroizing<String>,
        label: Option<String>,
    ) -> Result<InitClusterOutcome> {
        validate_admin_passphrase(&admin_passphrase)?;
        let _guard = self.join_gate.lock().await;
        let (local, hlc1, hlc2, hlc3) = self
            .db
            .call(|s| {
                let local = identity::load_local_node(&s.conn)?;
                if local.is_clustered() {
                    return Err(Error::conflict(
                        "node already belongs to a cluster; leave the current cluster first",
                    ));
                }
                s.transaction(|tx| {
                    let t1 = tx.tick_hlc()?;
                    let t2 = tx.tick_hlc()?;
                    let t3 = tx.tick_hlc()?;
                    Ok((local, t1, t2, t3))
                })
            })
            .await?;

        let admin_label = validate_admin_label(label, &local.name)?;

        let node_id = local.node_id.clone();
        let node_pq_pk = local.node_pq_pubkey.clone();
        let iroh_id = local.iroh_endpoint_id.clone();
        let now = crate::utc::now_ms();

        let mut baseline = baseline::Baseline::capture(&self.db, false).await?;
        baseline.for_genesis();
        let (cluster_id, root_pk, vault_rec, events, mnemonic, baseline, certificates) =
            tokio::task::spawn_blocking(move || -> Result<_> {
                let entropy = generate_random_32()?;
                let mnemonic = entropy_to_mnemonic(&entropy);
                let root_kp = RootKeyPair::from_entropy(&entropy);
                let root_pk = root_kp.public_key();
                let cluster_id = root_kp.cluster_id();

                let admin_seed = generate_random_32()?;
                let admin_kp = MlDsaKeyPair::from_seed(&admin_seed)?;
                let admin_pk = admin_kp.public_key();
                let admin_key_id = derive_admin_key_id(&admin_pk)?;
                let envelope = crypto::seal_admin_seed(
                    &cluster_id,
                    &admin_key_id,
                    &admin_passphrase,
                    &admin_seed,
                )?;

                let ev1 = sign_gov_event_root(
                    &root_kp,
                    cluster_id.clone(),
                    1,
                    hlc1,
                    GovAction::ClusterGenesis {
                        root_pubkey: root_pk.clone(),
                        created_at: now,
                    },
                )?;
                let ev2 = sign_gov_event_root(
                    &root_kp,
                    cluster_id.clone(),
                    2,
                    hlc2,
                    GovAction::GrantAdmin {
                        admin_key_id: admin_key_id.clone(),
                        admin_pubkey: admin_pk.clone(),
                        bound_node_id: node_id.clone(),
                        label: admin_label,
                        expires_at: None,
                    },
                )?;
                let certificates = baseline.certify(&admin_kp, &cluster_id, &node_id)?;
                let ev3 = sign_gov_event_root(
                    &root_kp,
                    cluster_id.clone(),
                    3,
                    hlc3,
                    GovAction::AdmitNode {
                        node_id,
                        node_pq_pubkey: node_pq_pk,
                        iroh_endpoint_id: iroh_id,
                        preset: AclPreset::Admin,
                        acl: NodeAcl::full_member(),
                        expires_at: None,
                        ticket_id: None,
                    },
                )?;
                let vault = LocalAdminVaultRecord {
                    admin_key_id,
                    cluster_id: cluster_id.clone(),
                    public_key: admin_pk,
                    vault_envelope: envelope,
                    next_admin_seq: 1,
                    created_at: now,
                };
                Ok((
                    cluster_id,
                    root_pk,
                    vault,
                    vec![ev1, ev2, ev3],
                    mnemonic,
                    baseline,
                    certificates,
                ))
            })
            .await
            .map_err(|e| Error::internal(format!("cluster init crypto task failed: {e}")))??;

        let admin_key_id = vault_rec.admin_key_id.clone();
        let cid_db = cluster_id.clone();
        let rpk_db = root_pk.clone();
        let presence = self.presence.clone();
        let (next_gen, _updated) = self
            .db
            .write(
                move |tx| {
                    baseline.check_cut(tx)?;
                    let signer = vault_rec.admin_key_id.clone();
                    let result =
                        identity::apply_init_cluster(tx, cid_db, rpk_db, vault_rec, &events)?;
                    baseline.store(tx, &signer, certificates)?;
                    Ok(result)
                },
                move |s, res| {
                    presence.clear_all_remote();
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(res)
                },
            )
            .await?;

        self.net
            .switch_membership(next_gen, cluster_id.clone(), Some(root_pk));
        self.sync.on_membership_switched();
        self.net.ensure_endpoint().await?;

        Ok(InitClusterOutcome {
            cluster_id,
            admin_key_id,
            mnemonic: (*mnemonic).clone(),
        })
    }

    pub async fn compact_epoch(&self, passphrase: Option<Zeroizing<String>>) -> Result<i64> {
        let _guard = self.join_gate.lock().await;
        let (local, peers) = self
            .db
            .call(|s| {
                Ok((
                    identity::load_local_node(&s.conn)?,
                    baseline::compaction_members(&s.conn, &s.local_node_id)?,
                ))
            })
            .await?;
        let mgen = local.membership_gen;
        if peers.iter().any(|p| !self.net.is_peer_online(&p.node_id)) {
            return Err(Error::conflict("an active writer is offline"));
        }
        for p in &peers {
            self.sync.catch_up(&p.node_id).await?;
        }
        let expected_writers: Vec<_> = peers
            .iter()
            .map(|p| (p.node_id.clone(), p.last_event_id.clone()))
            .collect();
        let (signer, seed) = if local.is_clustered() {
            let (_, vault, seed, _) = self
                .unlock_local_admin(passphrase.ok_or_else(|| {
                    Error::forbidden("cluster compaction requires admin_passphrase")
                })?)
                .await?;
            (vault.admin_key_id, seed)
        } else {
            (local.node_id.clone(), Zeroizing::new(local.node_pq_seed))
        };
        let snapshot = baseline::Baseline::capture(&self.db, true).await?;
        let aid = signer.clone();
        let (snapshot, certs, proposals) = tokio::task::spawn_blocking(move || -> Result<_> {
            let key = MlDsaKeyPair::from_seed(&seed)?;
            let certs = snapshot.certify(&key, &local.cluster_id, &local.node_id)?;
            let nonce = crate::blobs::hex_encode(generate_random_32()?.as_slice());
            let proposals = peers
                .iter()
                .map(|p| {
                    sync::barrier::SignedBarrier::sign(
                        &local.cluster_id,
                        &local.node_id,
                        &aid,
                        &key,
                        &nonce,
                        p,
                        snapshot.epoch(),
                        &snapshot.vectors,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((snapshot, certs, proposals))
        })
        .await
        .map_err(|e| Error::internal(e.to_string()))??;
        self.sync.prepare_barriers(mgen, &proposals).await?;
        let result = self
            .db
            .write(
                move |tx| {
                    snapshot.check_cut(tx)?;
                    let writers: Vec<_> = baseline::compaction_members(tx, tx.node_id)?
                        .into_iter()
                        .map(|p| (p.node_id, p.last_event_id))
                        .collect();
                    if writers != expected_writers
                        || tx
                            .prepare_cached("SELECT 1 FROM epoch_barriers LIMIT 1")?
                            .exists([])?
                    {
                        return Err(Error::conflict("membership or epoch proposal changed"));
                    }
                    if signer != tx.node_id
                        && !gov::list_gov_admins(tx)?.iter().any(|a| {
                            a.admin_key_id == signer
                                && !a.revoked
                                && a.expires_at.is_none_or(|t| t > crate::utc::now_ms())
                        })
                    {
                        return Err(Error::forbidden("admin approval expired"));
                    }
                    let epoch = snapshot.epoch();
                    history_gc::Retention::inspect(tx)?.prune(tx)?;
                    snapshot.store(tx, &signer, certs)?;
                    tx.execute("DELETE FROM blob_refs WHERE owner_kind='op' AND owner_id IN (SELECT op_id FROM ops WHERE epoch<?1)",[epoch])?;
                    tx.execute("DELETE FROM blob_refs WHERE owner_kind='epoch_source' AND owner_id<>CAST(?1 AS TEXT)||':'||scope",[epoch])?;
                    tx.execute("DELETE FROM ops WHERE epoch<?1", [epoch])?;
                    tx.execute("DELETE FROM sync_watermarks WHERE epoch<?1", [epoch])?;
                    tx.execute("DELETE FROM sync_epochs WHERE epoch<?1", [epoch])?;
                    tx.execute(
                        "DELETE FROM blob_refs WHERE owner_kind='epoch' AND slot<>?1",
                        [epoch.to_string()],
                    )?;
                    Ok(epoch)
                },
                |s, epoch| {
                    s.publish_global("cluster.updated", serde_json::json!({"epoch":epoch}));
                    Ok(epoch)
                },
            )
            .await;
        if result.is_err() {
            self.sync.abort_barriers(mgen, &proposals).await;
        } else {
            self.sync.announce_epoch(mgen, &proposals).await;
        }
        result
    }

    async fn unlock_local_admin(
        &self,
        passphrase: Zeroizing<String>,
    ) -> Result<(
        identity::LocalNode,
        LocalAdminVaultRecord,
        Zeroizing<[u8; 32]>,
        u64,
    )> {
        let (local, vault, root_epoch) = self
            .db
            .call(|s| {
                let local = identity::load_local_node(&s.conn)?;
                if !local.is_clustered() {
                    return Err(Error::bad("node is not in a cluster"));
                }
                let vault =
                    load_local_admin_vault(&s.conn, &local.cluster_id)?.ok_or_else(|| {
                        Error::forbidden("this node does not hold an admin key vault")
                    })?;
                let active = gov::list_gov_admins(&s.conn)?.into_iter().any(|a| {
                    a.admin_key_id == vault.admin_key_id
                        && !a.revoked
                        && a.expires_at.is_none_or(|exp| crate::utc::now_ms() < exp)
                });
                if !active {
                    return Err(Error::forbidden(
                        "local admin key is not authorized or has been revoked",
                    ));
                }
                let root_epoch = max_root_seq(&s.conn, &local.cluster_id)?;
                Ok((local, vault, root_epoch))
            })
            .await?;
        let admin_seed = open_admin_seed_async(
            local.cluster_id.clone(),
            vault.admin_key_id.clone(),
            passphrase,
            vault.vault_envelope.clone(),
        )
        .await?;
        Ok((local, vault, admin_seed, root_epoch))
    }

    fn apply_replay_disconnects(&self, outcome: &gov::ReplayOutcome, extra_peer: Option<&str>) {
        if outcome.self_revoked {
            self.net.disconnect_all_peers(b"self revoked");
        }
        for rev in &outcome.newly_revoked_peers {
            self.net.disconnect_peer(rev);
        }
        if let Some(peer) = extra_peer
            && peer != self.net.local_node_id()
        {
            self.net.disconnect_peer(peer);
        }
    }

    async fn sign_and_commit_admin_event<T: Send + 'static>(
        &self,
        passphrase: Zeroizing<String>,
        pre_check: impl FnOnce(&rusqlite::Connection, &str) -> Result<()> + Send + 'static,
        action: GovAction,
        post_tx: impl FnOnce(
            &mut crate::store::DbTx<'_>,
            &str,
            &gov::SignedGovEvent,
            gov::ReplayOutcome,
        ) -> Result<T>
        + Send
        + 'static,
    ) -> Result<(identity::LocalNode, crypto::TaggedPubKey, T)> {
        let (local, vault, admin_seed, root_epoch) = self.unlock_local_admin(passphrase).await?;
        let root_pk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let aid = vault.admin_key_id.clone();
        let (admin_seq, hlc_ts) = self
            .db
            .call(move |s| {
                pre_check(&s.conn, &aid)?;
                s.transaction(|tx| Ok((allocate_local_admin_seq(tx.conn, &aid)?, tx.tick_hlc()?)))
            })
            .await?;

        let cid = local.cluster_id.clone();
        let ev = tokio::task::spawn_blocking(move || -> Result<_> {
            let admin_kp = MlDsaKeyPair::from_seed(&admin_seed)?;
            sign_gov_event_admin(
                &admin_kp,
                cid,
                vault.admin_key_id,
                admin_seq,
                root_epoch,
                hlc_ts,
                action,
            )
        })
        .await
        .map_err(|e| Error::internal(format!("admin governance signing failed: {e}")))??;

        let cid_db = local.cluster_id.clone();
        let rpk_db = root_pk.clone();
        let res = self
            .db
            .write(
                move |tx| {
                    let (_, out) = gov::verify_and_insert_gov_events(
                        tx,
                        &cid_db,
                        &rpk_db,
                        std::slice::from_ref(&ev),
                    )?;
                    post_tx(tx, &cid_db, &ev, out)
                },
                |s, res| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(res)
                },
            )
            .await?;
        Ok((local, root_pk, res))
    }

    async fn sign_and_commit_root_events<P: Send + 'static>(
        &self,
        mnemonic: Zeroizing<String>,
        hlc_count: usize,
        prepare: impl FnOnce(&rusqlite::Connection, &identity::LocalNode) -> Result<P> + Send + 'static,
        build_actions: impl FnOnce(P) -> Vec<GovAction> + Send + 'static,
        purge_peer: Option<String>,
    ) -> Result<gov::ReplayOutcome> {
        let (local, next_root, hlcs, prep) = self
            .db
            .call(move |s| {
                let local = identity::load_local_node(&s.conn)?;
                if !local.is_clustered() {
                    return Err(Error::bad("node is not in a cluster"));
                }
                let prep = prepare(&s.conn, &local)?;
                let next_root = max_root_seq(&s.conn, &local.cluster_id)? + 1;
                let hlcs = s.transaction(|tx| {
                    let mut v = Vec::with_capacity(hlc_count);
                    for _ in 0..hlc_count {
                        v.push(tx.tick_hlc()?);
                    }
                    Ok(v)
                })?;
                Ok((local, next_root, hlcs, prep))
            })
            .await?;

        let expected_cid = local.cluster_id.clone();
        let expected_rpk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let events = tokio::task::spawn_blocking(move || -> Result<_> {
            let root_kp = RootKeyPair::from_mnemonic(&mnemonic)?;
            if root_kp.cluster_id() != expected_cid {
                return Err(Error::forbidden(
                    "root recovery mnemonic does not match this cluster",
                ));
            }
            let actions = build_actions(prep);
            let mut evs = Vec::with_capacity(actions.len());
            for (idx, (action, hlc)) in actions.into_iter().zip(hlcs).enumerate() {
                evs.push(sign_gov_event_root(
                    &root_kp,
                    expected_cid.clone(),
                    next_root + idx as u64,
                    hlc,
                    action,
                )?);
            }
            Ok(evs)
        })
        .await
        .map_err(|e| Error::internal(format!("root governance signing failed: {e}")))??;

        let cid_db = local.cluster_id;
        let purge_db = purge_peer.clone();
        let outcome = self
            .db
            .write(
                move |tx| {
                    let (_, out) =
                        gov::verify_and_insert_gov_events(tx, &cid_db, &expected_rpk, &events)?;
                    if let Some(ref pid) = purge_db {
                        let _ = identity::purge_peer_local_records(tx, pid);
                    }
                    Ok(out)
                },
                |s, out| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(out)
                },
            )
            .await?;
        self.apply_replay_disconnects(&outcome, purge_peer.as_deref());
        Ok(outcome)
    }

    pub async fn create_enrollment_ticket(
        &self,
        passphrase: Zeroizing<String>,
        preset: AclPreset,
        custom_acl: Option<NodeAcl>,
        node_expires_in_secs: Option<i64>,
        ticket_ttl_secs: Option<i64>,
    ) -> Result<IssuedTicketOutcome> {
        let acl = custom_acl.unwrap_or_else(|| preset.default_acl());
        acl.validate()?;
        let ttl_secs = ticket_ttl_secs
            .unwrap_or(DEFAULT_TICKET_TTL_SECS)
            .clamp(MIN_TICKET_TTL_SECS, MAX_TICKET_TTL_SECS);
        let ticket_expires_at = crate::utc::now_ms() + ttl_secs * 1000;
        let node_expires_at = positive_expires_at(node_expires_in_secs, "node_expires_in_secs")?;

        let (local, vault, admin_seed, root_epoch) = self.unlock_local_admin(passphrase).await?;
        let root_pk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let endpoint_addr = self.net.ensure_endpoint().await?.addr();
        let aid = vault.admin_key_id.clone();
        let (admin_seq, hlc_ts) = self
            .db
            .call(move |s| {
                s.transaction(|tx| Ok((allocate_local_admin_seq(tx.conn, &aid)?, tx.tick_hlc()?)))
            })
            .await?;

        let ticket_id = generate_ticket_id()?;
        let ticket_secret = generate_random_32()?;
        let enroll_seed = generate_random_32()?;
        let (cid, tid_clone, aid_clone, acl_clone, enroll_seed_clone) = (
            local.cluster_id.clone(),
            ticket_id.clone(),
            vault.admin_key_id.clone(),
            acl.clone(),
            enroll_seed.clone(),
        );

        let (auth_body_bytes, admin_sig) = tokio::task::spawn_blocking(move || -> Result<_> {
            let admin_kp = MlDsaKeyPair::from_seed(&admin_seed)?;
            let enroll_kp = MlDsaKeyPair::from_seed(&enroll_seed_clone)?;
            sign_enrollment_auth(
                &admin_kp,
                &EnrollmentAuthBody {
                    cluster_id: cid,
                    ticket_id: tid_clone,
                    issuer_admin_key_id: aid_clone,
                    issuer_admin_seq: admin_seq,
                    base_root_epoch: root_epoch,
                    enroll_pubkey: enroll_kp.public_key(),
                    preset,
                    acl: acl_clone,
                    node_expires_at,
                    ticket_expires_at,
                    hlc_ts,
                },
            )
        })
        .await
        .map_err(|e| Error::internal(format!("ticket signing task failed: {e}")))??;

        self.net.register_active_ticket(ActiveTicket {
            ticket_id: ticket_id.clone(),
            cluster_id: local.cluster_id.clone(),
            membership_gen: local.membership_gen,
            ticket_secret: ticket_secret.clone(),
            enroll_seed,
            auth_body_bytes,
            admin_sig,
            preset,
            acl: acl.clone(),
            node_expires_at,
            ticket_expires_at,
        })?;

        let self_info = identity::self_peer_info(&local, &endpoint_addr);
        let (issuer_addrs, bootstrap_peers) =
            self.net.collect_ticket_bootstrap(&self_info.addrs).await;
        let ticket = encode_ticket(&TicketWire {
            root_pubkey: root_pk,
            issuer_node_id: local.node_id,
            issuer_iroh_id: *endpoint_addr.id.as_bytes(),
            issuer_name: local.name,
            issuer_domain: local.domain,
            issuer_addrs,
            bootstrap_peers,
            ticket_id: ticket_id.clone(),
            ticket_secret: *ticket_secret,
            preset,
            acl: acl.clone(),
            node_expires_at,
            ticket_expires_at,
        })?;
        Ok(IssuedTicketOutcome {
            ticket_id,
            ticket,
            preset,
            acl,
            node_expires_at,
            ticket_expires_at,
        })
    }

    pub async fn create_offline_grant(
        &self,
        passphrase: Zeroizing<String>,
        target_identity: String,
        preset: AclPreset,
        custom_acl: Option<NodeAcl>,
        node_expires_in_secs: Option<i64>,
    ) -> Result<IssuedGrantOutcome> {
        let target = decode_identity_export(&target_identity)?;
        let acl = custom_acl.unwrap_or_else(|| preset.default_acl());
        acl.validate()?;
        let expires_at = positive_expires_at(node_expires_in_secs, "node_expires_in_secs")?;
        let endpoint_addr = self.net.ensure_endpoint().await?.addr();
        let target_node_id = target.node_id.clone();
        if target_node_id == self.net.local_node_id() {
            return Err(Error::bad("cannot create offline grant for self"));
        }
        let (local, root_pk, all_events) = self
            .sign_and_commit_admin_event(
                passphrase,
                |_, _| Ok(()),
                GovAction::AdmitNode {
                    node_id: target_node_id,
                    node_pq_pubkey: target.node_pq_pubkey,
                    iroh_endpoint_id: target.iroh_endpoint_id,
                    preset,
                    acl: acl.clone(),
                    expires_at,
                    ticket_id: None,
                },
                |tx, cid, _, _| load_all_gov_events(tx.conn, cid),
            )
            .await?;

        let bootstrap_peers = self
            .net
            .collect_bootstrap_peer_infos(gov::MAX_GRANT_BOOTSTRAP_PEERS)
            .await;
        let grant = encode_offline_grant(&OfflineGrantWire {
            cluster_id: local.cluster_id.clone(),
            root_pubkey: root_pk,
            issuer_peer: identity::self_peer_info(&local, &endpoint_addr),
            bootstrap_peers,
            gov_events: all_events,
        })?;
        Ok(IssuedGrantOutcome {
            target_node_id: target.node_id,
            grant,
            preset,
            acl,
            expires_at,
        })
    }

    pub async fn join_with_token(
        &self,
        token: String,
        force: bool,
        import_existing: bool,
    ) -> Result<identity::JoinOutcome> {
        let trimmed = token.trim().to_owned();
        let (db, net, sync, join_gate, presence) = (
            self.db.clone(),
            self.net.clone(),
            self.sync.clone(),
            self.join_gate.clone(),
            self.presence.clone(),
        );

        self.workers
            .spawn(async move {
                let _guard = join_gate.lock().await;
                let (cid, rpk, issuer_peer, bootstrap_peers, gov_events, occupied, ensure_ep) =
                    if trimmed.starts_with(gov::TICKET_PREFIX) {
                        let ticket = decode_ticket(&trimmed)?;
                        let has_reachable_direct = identity::has_direct_ip(&ticket.issuer_addrs)
                            || !ticket.issuer_domain.is_empty()
                            || ticket.bootstrap_peers.iter().any(|bp| {
                                identity::has_direct_ip(&bp.addrs) || !bp.domain.is_empty()
                            });
                        if net.is_local_only() && !has_reachable_direct {
                            return Err(Error::bad(
                                "local-only cluster ticket must include at least one direct IP or domain",
                            ));
                        }
                        if ticket.issuer_node_id == net.local_node_id() {
                            return Err(Error::bad("cannot join own node ticket"));
                        }
                        let cid_pre = ticket.cluster_id()?;
                        let cid_check = cid_pre.clone();
                        db.call(move |s| {
                            let local = identity::load_local_node(&s.conn)?;
                            if local.is_clustered() && local.cluster_id != cid_check && !force {
                                return Err(Error::conflict(
                                    "node already belongs to another cluster; pass force=true to switch clusters",
                                ));
                            }
                            Ok(())
                        })
                        .await?;
                        let (issuer_peer, bootstrap_peers, gov_events, occupied) =
                            net.request_ticket_admission(&ticket).await?;
                        (
                            cid_pre,
                            ticket.root_pubkey,
                            issuer_peer,
                            bootstrap_peers,
                            gov_events,
                            Some(occupied),
                            false,
                        )
                    } else if trimmed.starts_with(gov::GRANT_PREFIX) {
                        let grant = decode_offline_grant(&trimmed)?;
                        (
                            grant.cluster_id,
                            grant.root_pubkey,
                            grant.issuer_peer,
                            grant.bootstrap_peers,
                            grant.gov_events,
                            None,
                            true,
                        )
                    } else {
                        return Err(Error::bad(
                            "invalid cluster join token (expected mygo-ticket-v1:... or mygo-grant-v1:...)",
                        ));
                    };

                let (cid_sw, rpk_sw) = (cid.clone(), rpk.clone());
                let (changed, next_gen, outcome) = loop {
                    let snapshot = if import_existing {
                        match baseline::Baseline::capture(&db,false).await {Err(e) if baseline::cut_changed(&e)=>continue,other=>Some(other?)}
                    } else {None};
                    let (cid,rpk,issuer_peer,bootstrap_peers,gov_events,occupied) = (cid.clone(),rpk.clone(),issuer_peer.clone(),bootstrap_peers.clone(),gov_events.clone(),occupied.clone());
                    let presence=presence.clone();
                    let ceiling=net.local_cap_ceiling().clone();
                    let joined = db.write(
                        move |tx| {
                            if let Some(ref snapshot)=snapshot {snapshot.check_cut(tx)?;}
                            let result=identity::apply_join_cluster(
                                tx,
                                cid,
                                rpk,
                                issuer_peer,
                                &bootstrap_peers,
                                &gov_events,
                                occupied.as_ref(),
                                force,
                            )?;
                            if result.0 && let Some(snapshot)=snapshot {let acl=gov::self_effective_acl(tx,&ceiling)?;snapshot.import_existing(tx,&acl.data)?;}
                            Ok(result)
                        },
                        move |s, (changed, next_gen, outcome)| {
                            if changed {
                                presence.clear_all_remote();
                            }
                            if let Some(rn) = &outcome.renamed.node {
                                presence.set_local_node_name(rn.to.clone());
                            }
                            if !outcome.renamed.providers.is_empty() {
                                s.publish_global("catalog.updated", serde_json::json!({}));
                            }
                            for r in &outcome.renamed.mcp_servers {
                                s.publish_global("mcp.updated", serde_json::json!({ "id": r.id }));
                            }
                            s.publish_global("cluster.updated", serde_json::json!({}));
                            Ok((changed, next_gen, outcome))
                        },
                    )
                    .await;
                    match joined { Err(e) if baseline::cut_changed(&e)=>continue, result=>break result?, }
                };
                if ensure_ep {
                    net.ensure_endpoint().await?;
                }
                if changed {
                    net.switch_membership(next_gen, cid_sw, Some(rpk_sw));
                    sync.on_membership_switched();
                } else {
                    net.wake_dialer();
                }
                Ok(outcome)
            })
            .await
            .map_err(|e| Error::internal(format!("join task aborted: {e}")))?
    }

    pub async fn update_node_acl(
        &self,
        passphrase: Zeroizing<String>,
        target_node_id: String,
        preset: AclPreset,
        custom_acl: Option<NodeAcl>,
        expires_at: Option<i64>,
    ) -> Result<()> {
        if !is_valid_node_id(&target_node_id) {
            return Err(Error::bad("invalid target node_id"));
        }
        let acl = custom_acl.unwrap_or_else(|| preset.default_acl());
        acl.validate()?;
        let target_check = target_node_id.clone();
        let (_, _, outcome) = self
            .sign_and_commit_admin_event(
                passphrase,
                move |conn, aid| {
                    let target = load_gov_node(conn, &target_check)?.ok_or_else(|| {
                        Error::new(
                            axum::http::StatusCode::NOT_FOUND,
                            "node not found in governance".into(),
                        )
                    })?;
                    if target.revoked {
                        return Err(Error::conflict("cannot update ACL of a revoked node"));
                    }
                    let is_other_admin = gov::list_gov_admins(conn)?.into_iter().any(|a| {
                        !a.revoked && a.bound_node_id == target_check && a.admin_key_id != aid
                    });
                    if is_other_admin {
                        return Err(Error::forbidden(
                            "only the Root key can modify another Admin node",
                        ));
                    }
                    Ok(())
                },
                GovAction::UpdateNodeAcl {
                    node_id: target_node_id,
                    preset,
                    acl,
                    expires_at,
                },
                |_, _, _, out| Ok(out),
            )
            .await?;
        self.apply_replay_disconnects(&outcome, None);
        Ok(())
    }

    /// Signs and commits an arbitrary Admin-authorized governance action (such as `ExtApprove` /
    /// `ExtRevoke`), materializing it immediately and staging governance gossip to cluster peers.
    pub async fn sign_admin_gov_action(
        &self,
        passphrase: Zeroizing<String>,
        action: GovAction,
    ) -> Result<String> {
        let (_, _, event_id) = self
            .sign_and_commit_admin_event(
                passphrase,
                |_, _| Ok(()),
                action,
                |_, _, ev, _| Ok(ev.event_id.clone()),
            )
            .await?;
        Ok(event_id)
    }

    pub async fn revoke_node(
        &self,
        passphrase: Zeroizing<String>,
        target_node_id: String,
        reason: String,
    ) -> Result<()> {
        if !is_valid_node_id(&target_node_id) {
            return Err(Error::bad("invalid target node_id"));
        }
        if target_node_id == self.net.local_node_id() {
            return Err(Error::bad("cannot revoke the local node with Admin key"));
        }
        let target_check = target_node_id.clone();
        let tid_db = target_node_id.clone();
        self.sign_and_commit_admin_event(
            passphrase,
            move |conn, _| {
                if load_gov_node(conn, &target_check)?.is_none() {
                    return Err(Error::new(
                        axum::http::StatusCode::NOT_FOUND,
                        "node not found in governance".into(),
                    ));
                }
                let is_admin_node = gov::list_gov_admins(conn)?
                    .into_iter()
                    .any(|a| !a.revoked && a.bound_node_id == target_check);
                if is_admin_node {
                    return Err(Error::forbidden(
                        "only the Root key can revoke an Admin node",
                    ));
                }
                Ok(())
            },
            GovAction::RevokeNode {
                node_id: target_node_id.clone(),
                reason,
            },
            move |tx, _, _, _| identity::purge_peer_local_records(tx, &tid_db),
        )
        .await?;
        self.net.disconnect_peer(&target_node_id);
        Ok(())
    }

    pub async fn prepare_admin_vault(
        &self,
        passphrase: Zeroizing<String>,
        target_cluster_id: Option<String>,
        label: Option<String>,
    ) -> Result<PreparedAdminOutcome> {
        validate_admin_passphrase(&passphrase)?;
        let local = self.db.call(|s| identity::load_local_node(&s.conn)).await?;
        let cluster_id = if local.is_clustered() {
            if let Some(ref cid) = target_cluster_id
                && cid != &local.cluster_id
            {
                return Err(Error::conflict(
                    "target cluster_id does not match current cluster",
                ));
            }
            local.cluster_id.clone()
        } else {
            let cid = target_cluster_id.ok_or_else(|| {
                Error::bad(
                    "cluster_id is required when preparing an admin key on a standalone node",
                )
            })?;
            if !is_valid_cluster_id(&cid) {
                return Err(Error::bad("invalid cluster_id"));
            }
            cid
        };
        let admin_label = validate_admin_label(label, &local.name)?;

        let admin_seed = generate_random_32()?;
        let admin_kp = MlDsaKeyPair::from_seed(&admin_seed)?;
        let admin_pk = admin_kp.public_key();
        let admin_key_id = derive_admin_key_id(&admin_pk)?;
        let envelope = seal_admin_seed_async(
            cluster_id.clone(),
            admin_key_id.clone(),
            passphrase,
            admin_seed,
        )
        .await?;
        let now = crate::utc::now_ms();
        let (aid_db, cid_db, pk_db) = (admin_key_id.clone(), cluster_id.clone(), admin_pk.clone());
        self.db
            .write(
                move |tx| {
                    tx.conn
                        .execute("DELETE FROM local_admin_vault WHERE cluster_id=?1", [&cid_db])?;
                    tx.conn.execute(
                        "INSERT INTO local_admin_vault(
                            admin_key_id, cluster_id, alg, public_key, vault_envelope, next_admin_seq, created_at
                         ) VALUES(?1,?2,?3,?4,?5,1,?6)",
                        params![aid_db, cid_db, pk_db.alg as i64, pk_db.bytes, envelope, now],
                    )?;
                    Ok(())
                },
                |s, ()| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(())
                },
            )
            .await?;

        let admin_request = encode_admin_request(&AdminRequestExport {
            node_id: local.node_id,
            node_pq_pubkey: local.node_pq_pubkey,
            iroh_endpoint_id: local.iroh_endpoint_id,
            name: local.name,
            admin_key_id: admin_key_id.clone(),
            admin_pubkey: admin_pk,
            label: admin_label,
        })?;
        Ok(PreparedAdminOutcome {
            cluster_id,
            admin_key_id,
            admin_request,
        })
    }

    pub async fn root_grant_admin(
        &self,
        mnemonic: Zeroizing<String>,
        admin_request_str: String,
        expires_in_secs: Option<i64>,
    ) -> Result<RootGrantAdminOutcome> {
        let req = decode_admin_request(&admin_request_str)?;
        let expires_at = positive_expires_at(expires_in_secs, "expires_in_secs")?;
        let target_node_id = req.node_id.clone();
        let already_active = self
            .db
            .call(move |s| {
                Ok(load_gov_node(&s.conn, &target_node_id)?.is_some_and(|n| n.is_active()))
            })
            .await?;
        let req_clone = req.clone();
        self.sign_and_commit_root_events(
            mnemonic,
            2,
            |_, _| Ok(()),
            move |()| {
                vec![
                    GovAction::AdmitNode {
                        node_id: req_clone.node_id.clone(),
                        node_pq_pubkey: req_clone.node_pq_pubkey,
                        iroh_endpoint_id: req_clone.iroh_endpoint_id,
                        preset: AclPreset::Admin,
                        acl: NodeAcl::full_member(),
                        expires_at: None,
                        ticket_id: None,
                    },
                    GovAction::GrantAdmin {
                        admin_key_id: req_clone.admin_key_id,
                        admin_pubkey: req_clone.admin_pubkey,
                        bound_node_id: req_clone.node_id,
                        label: req_clone.label,
                        expires_at,
                    },
                ]
            },
            None,
        )
        .await?;

        Ok(RootGrantAdminOutcome {
            admin_key_id: req.admin_key_id,
            bound_node_id: req.node_id,
            node_admitted: !already_active,
        })
    }

    pub async fn root_revoke_admin(
        &self,
        mnemonic: Zeroizing<String>,
        admin_key_id: String,
        valid_through_seq: Option<u64>,
        reason: String,
        also_revoke_node: bool,
    ) -> Result<()> {
        if !is_valid_admin_key_id(&admin_key_id) {
            return Err(Error::bad("invalid admin_key_id"));
        }
        let aid_check = admin_key_id.clone();
        let bound_node_id = self
            .db
            .call(move |s| {
                let local = identity::load_local_node(&s.conn)?;
                if !local.is_clustered() {
                    return Err(Error::bad("node is not in a cluster"));
                }
                let admin = gov::list_gov_admins(&s.conn)?
                    .into_iter()
                    .find(|a| a.admin_key_id == aid_check)
                    .ok_or_else(|| {
                        Error::new(
                            axum::http::StatusCode::NOT_FOUND,
                            "admin_key_id not found in governance".into(),
                        )
                    })?;
                Ok(admin.bound_node_id)
            })
            .await?;
        let aid_prep = admin_key_id.clone();
        let bound_clone = bound_node_id.clone();
        let purge = also_revoke_node.then_some(bound_node_id);
        self.sign_and_commit_root_events(
            mnemonic,
            if also_revoke_node { 2 } else { 1 },
            move |conn, local| {
                Ok(match valid_through_seq {
                    Some(v) => v,
                    None => {
                        let known: i64 = conn.query_row(
                            "SELECT coalesce(max(signer_seq), 0) FROM gov_events
                             WHERE cluster_id=?1 AND signer_id=?2",
                            params![&local.cluster_id, &aid_prep],
                            |r| r.get(0),
                        )?;
                        known.max(0) as u64
                    }
                })
            },
            move |resolved_vts| {
                let mut actions = vec![GovAction::RevokeAdmin {
                    admin_key_id,
                    valid_through_seq: resolved_vts,
                    reason: reason.clone(),
                }];
                if also_revoke_node {
                    actions.push(GovAction::RootOverrideNode {
                        node_id: bound_clone,
                        state: RootNodeOverride::Revoke { reason },
                    });
                }
                actions
            },
            purge,
        )
        .await?;
        Ok(())
    }

    pub async fn root_override_node(
        &self,
        mnemonic: Zeroizing<String>,
        target_node_id: String,
        state: RootNodeOverride,
    ) -> Result<()> {
        if !is_valid_node_id(&target_node_id) {
            return Err(Error::bad("invalid target node_id"));
        }
        if let RootNodeOverride::SetAcl { ref acl, .. } = state {
            acl.validate()?;
        }
        let target_check = target_node_id.clone();
        let purge =
            matches!(state, RootNodeOverride::Revoke { .. }).then_some(target_node_id.clone());
        self.sign_and_commit_root_events(
            mnemonic,
            1,
            move |conn, _| {
                if load_gov_node(conn, &target_check)?.is_none() {
                    return Err(Error::new(
                        axum::http::StatusCode::NOT_FOUND,
                        "node not found in governance".into(),
                    ));
                }
                Ok(())
            },
            move |()| {
                vec![GovAction::RootOverrideNode {
                    node_id: target_node_id,
                    state,
                }]
            },
            purge,
        )
        .await?;
        Ok(())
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
                let (new_gen, updated) = db
                    .write(identity::apply_leave, move |s, res| {
                        presence.clear_all_remote();
                        s.publish_global("cluster.updated", serde_json::json!({}));
                        Ok(res)
                    })
                    .await?;
                net.switch_membership(new_gen, String::new(), None);
                sync.on_membership_switched();
                Ok(updated)
            })
            .await
            .map_err(|e| Error::internal(format!("leave task aborted: {e}")))?
    }

    pub async fn ensure_blob_ref(
        &self,
        kind: &str,
        owner: &str,
        slot: &str,
        hash: [u8; 32],
    ) -> Result<()> {
        self.sync.ensure_blob_ref(kind, owner, slot, hash).await
    }

    pub async fn ensure_branch_blobs(&self, bid: BranchId) -> Result<()> {
        self.sync.ensure_branch_blobs(bid).await
    }
}
