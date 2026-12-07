pub mod api;
pub mod cap;
pub mod crypto;
pub mod dns;
pub mod exec;
pub mod gov;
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
    id::{AttachmentId, SessionId},
    store::Db,
};

const MAX_STAGED_SESSIONS: usize = 4096;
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
    sessions: HashSet<SessionId>,
    self_meta: bool,
    full_sync: bool,
}

#[derive(Default)]
pub struct DirtyBatch {
    pub gov: bool,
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

    pub fn notify_gov(&self) {
        self.state.lock().unwrap().gov = true;
        self.notify.notify_one();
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
            gov: std::mem::take(&mut st.gov),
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

        let admin_label = label
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| local.name.clone());
        if admin_label.len() > 128 || admin_label.contains('\0') {
            return Err(Error::bad("invalid admin label"));
        }

        let node_id = local.node_id.clone();
        let node_pq_pk = local.node_pq_pubkey.clone();
        let iroh_id = local.iroh_endpoint_id.clone();
        let now = chrono::Utc::now().timestamp_millis();

        let (cluster_id, root_pk, vault_rec, events, mnemonic) =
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
                let envelope =
                    crypto::seal_admin_seed(&cluster_id, &admin_key_id, &admin_passphrase, &admin_seed)?;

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
                Ok((cluster_id, root_pk, vault, vec![ev1, ev2, ev3], mnemonic))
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
                move |tx| identity::apply_init_cluster(tx, cid_db, rpk_db, vault_rec, &events),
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

    async fn unlock_local_admin(
        &self,
        passphrase: Zeroizing<String>,
    ) -> Result<(identity::LocalNode, LocalAdminVaultRecord, Zeroizing<[u8; 32]>, u64)> {
        let (local, vault, root_epoch) = self
            .db
            .call(|s| {
                let local = identity::load_local_node(&s.conn)?;
                if !local.is_clustered() {
                    return Err(Error::bad("node is not in a cluster"));
                }
                let vault = load_local_admin_vault(&s.conn, &local.cluster_id)?.ok_or_else(|| {
                    Error::forbidden("this node does not hold an admin key vault")
                })?;
                let active = gov::list_gov_admins(&s.conn)?.into_iter().any(|a| {
                    a.admin_key_id == vault.admin_key_id
                        && !a.revoked
                        && a.expires_at
                            .is_none_or(|exp| chrono::Utc::now().timestamp_millis() < exp)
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
        let now_ms = chrono::Utc::now().timestamp_millis();
        let ticket_expires_at = now_ms + ttl_secs * 1000;
        let node_expires_at = match node_expires_in_secs {
            Some(secs) if secs <= 0 => {
                return Err(Error::bad("node_expires_in_secs must be positive"));
            }
            Some(secs) => Some(now_ms + secs * 1000),
            None => None,
        };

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
                s.transaction(|tx| {
                    let seq = allocate_local_admin_seq(tx.conn, &aid)?;
                    let hlc = tx.tick_hlc()?;
                    Ok((seq, hlc))
                })
            })
            .await?;

        let ticket_id = generate_ticket_id()?;
        let ticket_secret = generate_random_32()?;
        let enroll_seed = generate_random_32()?;
        let cid = local.cluster_id.clone();
        let tid_clone = ticket_id.clone();
        let aid_clone = vault.admin_key_id.clone();
        let acl_clone = acl.clone();
        let enroll_seed_clone = enroll_seed.clone();

        let (auth_body_bytes, admin_sig) = tokio::task::spawn_blocking(move || -> Result<_> {
            let admin_kp = MlDsaKeyPair::from_seed(&admin_seed)?;
            let enroll_kp = MlDsaKeyPair::from_seed(&enroll_seed_clone)?;
            let body = EnrollmentAuthBody {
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
            };
            sign_enrollment_auth(&admin_kp, &body)
        })
        .await
        .map_err(|e| Error::internal(format!("ticket signing task failed: {e}")))??;

        let active = ActiveTicket {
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
        };
        self.net.register_active_ticket(active)?;

        let self_info = identity::self_peer_info(&local, &endpoint_addr);
        let wire = TicketWire {
            cluster_id: local.cluster_id,
            root_pubkey: root_pk,
            issuer_node_id: local.node_id,
            issuer_iroh_id: local.iroh_endpoint_id,
            issuer_name: local.name,
            issuer_domain: local.domain,
            issuer_addrs: self_info.addrs,
            ticket_id: ticket_id.clone(),
            ticket_secret: *ticket_secret,
            preset,
            acl: acl.clone(),
            node_expires_at,
            ticket_expires_at,
        };
        let ticket = encode_ticket(&wire)?;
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
        let now_ms = chrono::Utc::now().timestamp_millis();
        let expires_at = match node_expires_in_secs {
            Some(secs) if secs <= 0 => {
                return Err(Error::bad("node_expires_in_secs must be positive"));
            }
            Some(secs) => Some(now_ms + secs * 1000),
            None => None,
        };

        let (local, vault, admin_seed, root_epoch) = self.unlock_local_admin(passphrase).await?;
        if target.node_id == local.node_id {
            return Err(Error::bad("cannot create offline grant for self"));
        }
        let root_pk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let endpoint_addr = self.net.ensure_endpoint().await?.addr();
        let aid = vault.admin_key_id.clone();
        let (admin_seq, hlc_ts) = self
            .db
            .call(move |s| {
                s.transaction(|tx| {
                    let seq = allocate_local_admin_seq(tx.conn, &aid)?;
                    let hlc = tx.tick_hlc()?;
                    Ok((seq, hlc))
                })
            })
            .await?;

        let cid = local.cluster_id.clone();
        let target_node_id = target.node_id.clone();
        let target_pq_pk = target.node_pq_pubkey;
        let target_iroh_id = target.iroh_endpoint_id;
        let acl_clone = acl.clone();
        let ev = tokio::task::spawn_blocking(move || -> Result<_> {
            let admin_kp = MlDsaKeyPair::from_seed(&admin_seed)?;
            sign_gov_event_admin(
                &admin_kp,
                cid,
                vault.admin_key_id,
                admin_seq,
                root_epoch,
                hlc_ts,
                GovAction::AdmitNode {
                    node_id: target_node_id,
                    node_pq_pubkey: target_pq_pk,
                    iroh_endpoint_id: target_iroh_id,
                    preset,
                    acl: acl_clone,
                    expires_at,
                    ticket_id: None,
                },
            )
        })
        .await
        .map_err(|e| Error::internal(format!("grant signing task failed: {e}")))??;

        let cid_db = local.cluster_id.clone();
        let rpk_db = root_pk.clone();
        let all_events = self
            .db
            .write(
                move |tx| {
                    gov::verify_and_insert_gov_events(tx, &cid_db, &rpk_db, &[ev])?;
                    load_all_gov_events(tx.conn, &cid_db)
                },
                |s, evs| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(evs)
                },
            )
            .await?;

        let grant = encode_offline_grant(&OfflineGrantWire {
            cluster_id: local.cluster_id.clone(),
            root_pubkey: root_pk,
            issuer_peer: identity::self_peer_info(&local, &endpoint_addr),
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
    ) -> Result<identity::JoinOutcome> {
        let trimmed = token.trim().to_owned();
        let db = self.db.clone();
        let net = self.net.clone();
        let sync = self.sync.clone();
        let join_gate = self.join_gate.clone();
        let presence = self.presence.clone();

        self.workers
            .spawn(async move {
                let _guard = join_gate.lock().await;
                if trimmed.starts_with(gov::TICKET_PREFIX) {
                    let ticket = decode_ticket(&trimmed)?;
                    if net.is_local_only()
                        && !identity::has_direct_ip(&ticket.issuer_addrs)
                        && ticket.issuer_domain.is_empty()
                    {
                        return Err(Error::bad(
                            "local-only cluster ticket must include at least one direct IP or domain",
                        ));
                    }
                    if ticket.issuer_node_id == net.local_node_id() {
                        return Err(Error::bad("cannot join own node ticket"));
                    }
                    let cid_pre = ticket.cluster_id.clone();
                    db.call(move |s| {
                        let local = identity::load_local_node(&s.conn)?;
                        if local.is_clustered() && local.cluster_id != cid_pre && !force {
                            return Err(Error::conflict(
                                "node already belongs to another cluster; pass force=true to switch clusters",
                            ));
                        }
                        Ok(())
                    })
                    .await?;
                    let (issuer_peer, gov_events, occupied) =
                        net.request_ticket_admission(&ticket).await?;
                    let cid = ticket.cluster_id.clone();
                    let rpk = ticket.root_pubkey.clone();
                    let cid_sw = cid.clone();
                    let rpk_sw = rpk.clone();
                    let (changed, next_gen, outcome) = db
                        .write(
                            move |tx| {
                                identity::apply_join_cluster(
                                    tx,
                                    cid,
                                    rpk,
                                    issuer_peer,
                                    &gov_events,
                                    Some(&occupied),
                                    force,
                                )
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
                                    s.publish_global(
                                        "mcp.updated",
                                        serde_json::json!({ "id": r.id }),
                                    );
                                }
                                s.publish_global("cluster.updated", serde_json::json!({}));
                                Ok((changed, next_gen, outcome))
                            },
                        )
                        .await?;
                    if changed {
                        net.switch_membership(next_gen, cid_sw, Some(rpk_sw));
                        sync.on_membership_switched();
                    } else {
                        net.wake_dialer();
                    }
                    Ok(outcome)
                } else if trimmed.starts_with(gov::GRANT_PREFIX) {
                    let grant = decode_offline_grant(&trimmed)?;
                    let cid = grant.cluster_id.clone();
                    let rpk = grant.root_pubkey.clone();
                    let cid_sw = cid.clone();
                    let rpk_sw = rpk.clone();
                    let (changed, next_gen, outcome) = db
                        .write(
                            move |tx| {
                                identity::apply_join_cluster(
                                    tx,
                                    cid,
                                    rpk,
                                    grant.issuer_peer,
                                    &grant.gov_events,
                                    None,
                                    force,
                                )
                            },
                            move |s, (changed, next_gen, outcome)| {
                                if changed {
                                    presence.clear_all_remote();
                                }
                                if let Some(rn) = &outcome.renamed.node {
                                    presence.set_local_node_name(rn.to.clone());
                                }
                                s.publish_global("cluster.updated", serde_json::json!({}));
                                Ok((changed, next_gen, outcome))
                            },
                        )
                        .await?;
                    net.ensure_endpoint().await?;
                    if changed {
                        net.switch_membership(next_gen, cid_sw, Some(rpk_sw));
                        sync.on_membership_switched();
                    } else {
                        net.wake_dialer();
                    }
                    Ok(outcome)
                } else {
                    Err(Error::bad(
                        "invalid cluster join token (expected mygo-ticket-v1:... or mygo-grant-v1:...)",
                    ))
                }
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
        let (local, vault, admin_seed, root_epoch) = self.unlock_local_admin(passphrase).await?;
        let root_pk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let aid = vault.admin_key_id.clone();
        let target_check = target_node_id.clone();
        let (admin_seq, hlc_ts) = self
            .db
            .call(move |s| {
                let target = load_gov_node(&s.conn, &target_check)?
                    .ok_or_else(|| Error(axum::http::StatusCode::NOT_FOUND, "node not found in governance".into()))?;
                if target.revoked {
                    return Err(Error::conflict("cannot update ACL of a revoked node"));
                }
                let is_other_admin = gov::list_gov_admins(&s.conn)?.into_iter().any(|a| {
                    !a.revoked && a.bound_node_id == target_check && a.admin_key_id != aid
                });
                if is_other_admin {
                    return Err(Error::forbidden(
                        "only the Root key can modify another Admin node",
                    ));
                }
                s.transaction(|tx| {
                    let seq = allocate_local_admin_seq(tx.conn, &aid)?;
                    let hlc = tx.tick_hlc()?;
                    Ok((seq, hlc))
                })
            })
            .await?;

        let cid = local.cluster_id.clone();
        let tid = target_node_id.clone();
        let ev = tokio::task::spawn_blocking(move || -> Result<_> {
            let admin_kp = MlDsaKeyPair::from_seed(&admin_seed)?;
            sign_gov_event_admin(
                &admin_kp,
                cid,
                vault.admin_key_id,
                admin_seq,
                root_epoch,
                hlc_ts,
                GovAction::UpdateNodeAcl {
                    node_id: tid,
                    preset,
                    acl,
                    expires_at,
                },
            )
        })
        .await
        .map_err(|e| Error::internal(format!("ACL update signing failed: {e}")))??;

        let cid_db = local.cluster_id.clone();
        let outcome = self
            .db
            .write(
                move |tx| {
                    let (_, out) = gov::verify_and_insert_gov_events(tx, &cid_db, &root_pk, &[ev])?;
                    Ok(out)
                },
                |s, out| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(out)
                },
            )
            .await?;
        for rev in outcome.newly_revoked_peers {
            self.net.disconnect_peer(&rev);
        }
        Ok(())
    }

    /// Signs and commits an arbitrary Admin-authorized governance action (such as `ExtApprove` /
    /// `ExtRevoke`), materializing it immediately and staging governance gossip to cluster peers.
    pub async fn sign_admin_gov_action(
        &self,
        passphrase: Zeroizing<String>,
        action: GovAction,
    ) -> Result<String> {
        let (local, vault, admin_seed, root_epoch) = self.unlock_local_admin(passphrase).await?;
        let root_pk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let aid = vault.admin_key_id.clone();
        let (admin_seq, hlc_ts) = self
            .db
            .call(move |s| {
                s.transaction(|tx| {
                    let seq = allocate_local_admin_seq(tx.conn, &aid)?;
                    let hlc = tx.tick_hlc()?;
                    Ok((seq, hlc))
                })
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
        .map_err(|e| Error::internal(format!("governance action signing failed: {e}")))??;

        let event_id = ev.event_id.clone();
        let cid_db = local.cluster_id.clone();
        self.db
            .write(
                move |tx| {
                    gov::verify_and_insert_gov_events(tx, &cid_db, &root_pk, &[ev])?;
                    Ok(())
                },
                |s, ()| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(())
                },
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
        let (local, vault, admin_seed, root_epoch) = self.unlock_local_admin(passphrase).await?;
        if target_node_id == local.node_id {
            return Err(Error::bad("cannot revoke the local node with Admin key"));
        }
        let root_pk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let aid = vault.admin_key_id.clone();
        let target_check = target_node_id.clone();
        let (admin_seq, hlc_ts) = self
            .db
            .call(move |s| {
                if load_gov_node(&s.conn, &target_check)?.is_none() {
                    return Err(Error(
                        axum::http::StatusCode::NOT_FOUND,
                        "node not found in governance".into(),
                    ));
                }
                let is_admin_node = gov::list_gov_admins(&s.conn)?
                    .into_iter()
                    .any(|a| !a.revoked && a.bound_node_id == target_check);
                if is_admin_node {
                    return Err(Error::forbidden(
                        "only the Root key can revoke an Admin node",
                    ));
                }
                s.transaction(|tx| {
                    let seq = allocate_local_admin_seq(tx.conn, &aid)?;
                    let hlc = tx.tick_hlc()?;
                    Ok((seq, hlc))
                })
            })
            .await?;

        let cid = local.cluster_id.clone();
        let tid = target_node_id.clone();
        let ev = tokio::task::spawn_blocking(move || -> Result<_> {
            let admin_kp = MlDsaKeyPair::from_seed(&admin_seed)?;
            sign_gov_event_admin(
                &admin_kp,
                cid,
                vault.admin_key_id,
                admin_seq,
                root_epoch,
                hlc_ts,
                GovAction::RevokeNode {
                    node_id: tid,
                    reason,
                },
            )
        })
        .await
        .map_err(|e| Error::internal(format!("revoke signing failed: {e}")))??;

        let cid_db = local.cluster_id.clone();
        let tid_db = target_node_id.clone();
        self.db
            .write(
                move |tx| {
                    gov::verify_and_insert_gov_events(tx, &cid_db, &root_pk, &[ev])?;
                    identity::purge_peer_local_records(tx, &tid_db)?;
                    Ok(())
                },
                |s, ()| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(())
                },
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
                Error::bad("cluster_id is required when preparing an admin key on a standalone node")
            })?;
            if !is_valid_cluster_id(&cid) {
                return Err(Error::bad("invalid cluster_id"));
            }
            cid
        };
        let admin_label = label
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| local.name.clone());
        if admin_label.len() > 128 || admin_label.contains('\0') {
            return Err(Error::bad("invalid admin label"));
        }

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
        let now = chrono::Utc::now().timestamp_millis();
        let aid_db = admin_key_id.clone();
        let cid_db = cluster_id.clone();
        let pk_db = admin_pk.clone();
        self.db
            .write(
                move |tx| {
                    tx.conn
                        .execute("DELETE FROM local_admin_vault WHERE cluster_id=?1", [&cid_db])?;
                    tx.conn.execute(
                        "INSERT INTO local_admin_vault(
                            admin_key_id, cluster_id, alg, public_key, vault_envelope, next_admin_seq, created_at
                         ) VALUES(?1,?2,?3,?4,?5,1,?6)",
                        params![
                            aid_db,
                            cid_db,
                            pk_db.alg as i64,
                            pk_db.bytes,
                            envelope,
                            now,
                        ],
                    )?;
                    Ok(())
                },
                |s, ()| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(())
                },
            )
            .await?;

        let req = AdminRequestExport {
            node_id: local.node_id,
            node_pq_pubkey: local.node_pq_pubkey,
            iroh_endpoint_id: local.iroh_endpoint_id,
            name: local.name,
            admin_key_id: admin_key_id.clone(),
            admin_pubkey: admin_pk,
            label: admin_label,
        };
        let admin_request = encode_admin_request(&req)?;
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
        let expires_at = match expires_in_secs {
            Some(secs) if secs <= 0 => return Err(Error::bad("expires_in_secs must be positive")),
            Some(secs) => Some(chrono::Utc::now().timestamp_millis() + secs * 1000),
            None => None,
        };
        let target_node_id = req.node_id.clone();
        let (local, next_root, already_active, hlc1, hlc2) = self
            .db
            .call(move |s| {
                let local = identity::load_local_node(&s.conn)?;
                if !local.is_clustered() {
                    return Err(Error::bad("node is not in a cluster"));
                }
                let next_root = max_root_seq(&s.conn, &local.cluster_id)? + 1;
                let active = load_gov_node(&s.conn, &target_node_id)?
                    .is_some_and(|n| n.is_active());
                let (hlc1, hlc2) = s.transaction(|tx| Ok((tx.tick_hlc()?, tx.tick_hlc()?)))?;
                Ok((local, next_root, active, hlc1, hlc2))
            })
            .await?;
        let expected_cid = local.cluster_id.clone();
        let expected_rpk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let req_clone = req.clone();
        let events = tokio::task::spawn_blocking(move || -> Result<_> {
            let root_kp = RootKeyPair::from_mnemonic(&mnemonic)?;
            if root_kp.cluster_id() != expected_cid {
                return Err(Error::forbidden(
                    "root recovery mnemonic does not match this cluster",
                ));
            }
            let mut evs = Vec::new();
            let mut seq = next_root;
            evs.push(sign_gov_event_root(
                &root_kp,
                expected_cid.clone(),
                seq,
                hlc1,
                GovAction::AdmitNode {
                    node_id: req_clone.node_id.clone(),
                    node_pq_pubkey: req_clone.node_pq_pubkey,
                    iroh_endpoint_id: req_clone.iroh_endpoint_id,
                    preset: AclPreset::Admin,
                    acl: NodeAcl::full_member(),
                    expires_at: None,
                    ticket_id: None,
                },
            )?);
            seq += 1;
            evs.push(sign_gov_event_root(
                &root_kp,
                expected_cid,
                seq,
                hlc2,
                GovAction::GrantAdmin {
                    admin_key_id: req_clone.admin_key_id,
                    admin_pubkey: req_clone.admin_pubkey,
                    bound_node_id: req_clone.node_id,
                    label: req_clone.label,
                    expires_at,
                },
            )?);
            Ok(evs)
        })
        .await
        .map_err(|e| Error::internal(format!("root grant signing failed: {e}")))??;

        let cid_db = local.cluster_id.clone();
        self.db
            .write(
                move |tx| {
                    gov::verify_and_insert_gov_events(tx, &cid_db, &expected_rpk, &events)?;
                    Ok(())
                },
                |s, ()| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(())
                },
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
        let (local, next_root, bound_node_id, resolved_vts, hlc1, hlc2) = self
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
                        Error(
                            axum::http::StatusCode::NOT_FOUND,
                            "admin_key_id not found in governance".into(),
                        )
                    })?;
                let resolved_vts = match valid_through_seq {
                    Some(v) => v,
                    None => {
                        let known: i64 = s.conn.query_row(
                            "SELECT coalesce(max(signer_seq), 0) FROM gov_events
                             WHERE cluster_id=?1 AND signer_id=?2",
                            params![&local.cluster_id, &aid_check],
                            |r| r.get(0),
                        )?;
                        known.max(0) as u64
                    }
                };
                let next_root = max_root_seq(&s.conn, &local.cluster_id)? + 1;
                let (hlc1, hlc2) = s.transaction(|tx| Ok((tx.tick_hlc()?, tx.tick_hlc()?)))?;
                Ok((local, next_root, admin.bound_node_id, resolved_vts, hlc1, hlc2))
            })
            .await?;

        let expected_cid = local.cluster_id.clone();
        let expected_rpk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let bound_clone = bound_node_id.clone();
        let events = tokio::task::spawn_blocking(move || -> Result<_> {
            let root_kp = RootKeyPair::from_mnemonic(&mnemonic)?;
            if root_kp.cluster_id() != expected_cid {
                return Err(Error::forbidden(
                    "root recovery mnemonic does not match this cluster",
                ));
            }
            let mut evs = vec![sign_gov_event_root(
                &root_kp,
                expected_cid.clone(),
                next_root,
                hlc1,
                GovAction::RevokeAdmin {
                    admin_key_id,
                    valid_through_seq: resolved_vts,
                    reason: reason.clone(),
                },
            )?];
            if also_revoke_node {
                evs.push(sign_gov_event_root(
                    &root_kp,
                    expected_cid,
                    next_root + 1,
                    hlc2,
                    GovAction::RootOverrideNode {
                        node_id: bound_clone,
                        state: RootNodeOverride::Revoke { reason },
                    },
                )?);
            }
            Ok(evs)
        })
        .await
        .map_err(|e| Error::internal(format!("root revoke signing failed: {e}")))??;

        let cid_db = local.cluster_id.clone();
        let bound_db = bound_node_id.clone();
        let outcome = self
            .db
            .write(
                move |tx| {
                    let (_, out) =
                        gov::verify_and_insert_gov_events(tx, &cid_db, &expected_rpk, &events)?;
                    if also_revoke_node {
                        let _ = identity::purge_peer_local_records(tx, &bound_db);
                    }
                    Ok(out)
                },
                |s, out| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(out)
                },
            )
            .await?;

        if outcome.self_revoked {
            self.net.disconnect_all_peers(b"self revoked");
        }
        for rev in outcome.newly_revoked_peers {
            self.net.disconnect_peer(&rev);
        }
        if also_revoke_node && bound_node_id != self.net.local_node_id() {
            self.net.disconnect_peer(&bound_node_id);
        }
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
        let (local, next_root, hlc) = self
            .db
            .call(move |s| {
                let local = identity::load_local_node(&s.conn)?;
                if !local.is_clustered() {
                    return Err(Error::bad("node is not in a cluster"));
                }
                if load_gov_node(&s.conn, &target_check)?.is_none() {
                    return Err(Error(
                        axum::http::StatusCode::NOT_FOUND,
                        "node not found in governance".into(),
                    ));
                }
                let next_root = max_root_seq(&s.conn, &local.cluster_id)? + 1;
                let hlc = s.transaction(|tx| tx.tick_hlc())?;
                Ok((local, next_root, hlc))
            })
            .await?;

        let expected_cid = local.cluster_id.clone();
        let expected_rpk = local
            .root_pubkey
            .clone()
            .ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;
        let tid = target_node_id.clone();
        let is_revoke = matches!(state, RootNodeOverride::Revoke { .. });
        let ev = tokio::task::spawn_blocking(move || -> Result<_> {
            let root_kp = RootKeyPair::from_mnemonic(&mnemonic)?;
            if root_kp.cluster_id() != expected_cid {
                return Err(Error::forbidden(
                    "root recovery mnemonic does not match this cluster",
                ));
            }
            sign_gov_event_root(
                &root_kp,
                expected_cid,
                next_root,
                hlc,
                GovAction::RootOverrideNode {
                    node_id: tid,
                    state,
                },
            )
        })
        .await
        .map_err(|e| Error::internal(format!("root override signing failed: {e}")))??;

        let cid_db = local.cluster_id.clone();
        let tid_db = target_node_id.clone();
        let outcome = self
            .db
            .write(
                move |tx| {
                    let (_, out) =
                        gov::verify_and_insert_gov_events(tx, &cid_db, &expected_rpk, &[ev])?;
                    if is_revoke {
                        let _ = identity::purge_peer_local_records(tx, &tid_db);
                    }
                    Ok(out)
                },
                |s, out| {
                    s.publish_global("cluster.updated", serde_json::json!({}));
                    Ok(out)
                },
            )
            .await?;

        if outcome.self_revoked {
            self.net.disconnect_all_peers(b"self revoked");
        }
        for rev in outcome.newly_revoked_peers {
            self.net.disconnect_peer(&rev);
        }
        if is_revoke && target_node_id != self.net.local_node_id() {
            self.net.disconnect_peer(&target_node_id);
        }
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
                    .write(
                        |tx| identity::apply_leave(tx),
                        move |s, res| {
                            presence.clear_all_remote();
                            s.publish_global("cluster.updated", serde_json::json!({}));
                            Ok(res)
                        },
                    )
                    .await?;
                net.switch_membership(new_gen, String::new(), None);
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
