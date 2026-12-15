mod control;
pub(super) use control::{PeerStream, SyncHandler, write_sync_request};
mod transport;
pub(crate) use transport::write_framed_chunks;
pub(crate) use transport::{
    FrameReadErr, PermittedBytes, read_frame_bounded, read_json_frame, write_frame_timed,
    write_json_frame,
};
mod accept;
mod addrs;
mod auth;
mod join;
mod peers;
mod report;
use report::endpoint_udp_ports;
mod nat_orch;

use std::{
    collections::{HashMap, HashSet},
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use iroh::{Endpoint, EndpointAddr, SecretKey, endpoint::Connection};
use mygo_base::net_addr::is_global_ip;
use mygo_netpath::{
    dns::DomainResolver,
    portmap::{PortMapLease, release_port_mapping},
    punch::Nat4DirectHub,
    relay::PeerRelayHub,
};
use tokio::sync::{Notify, OnceCell, Semaphore};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use zeroize::Zeroizing;

use crate::{
    DEFAULT_P2P_PORT, Error, Result, WeakMap,
    cap::CapServer,
    exec::{ExecPlane, ExecServer},
};
use mygo_state::{
    cluster::ClusterSignal,
    cluster::presence::PresenceState,
    store::{Db, NetworkIdentity},
};
use mygo_trust::crypto::TaggedPubKey;
use mygo_trust::gov::Member;

pub const CLUSTER_ALPN: &[u8] = b"mygo/cluster/1";
pub const CAP_ALPN: &[u8] = b"mygo/cap/1";
pub const EXEC_ALPN: &[u8] = b"mygo/exec/1";
const JOIN_ALPN: &[u8] = b"mygo/join/1";
pub const CLUSTER_WIRE_VERSION: u16 = 27;
const MAX_WITNESS_SESSIONS: usize = 4;
const MAX_JOIN_PROXY_SESSIONS: usize = 4;
const INCOMPATIBLE_WIRE: &str = "incompatible wire version; upgrade all nodes";
const MAX_CAP_CONNS_PER_PEER: usize = 4;
const MAX_EXEC_CONNS_PER_PEER: usize = 2;
const HANDSHAKE_MAX_BYTES: usize = 512 * 1024;
const ADMISSION_MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_ACTIVE_TICKETS: usize = 64;
pub const RPC_REQ_HEADER_MAX: usize = 2 * 1024 * 1024;
pub const RPC_RESP_HEADER_MAX: usize = 12 * 1024 * 1024;
pub const RPC_BODY_MAX: usize = 2 * 1024 * 1024;
pub const RPC_BYTE_UNIT: usize = 64 * 1024;
pub const MAX_RPC_BYTE_PERMITS: usize = 512; // 32 MiB global RPC frame budget
pub const MAX_GLOBAL_INFLIGHT_RPC: usize = 64;
pub const MAX_PEER_INFLIGHT_RPC: usize = 16;

const DIAL_TIMEOUT: Duration = Duration::from_secs(10);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const RECONNECT_INTERVAL: Duration = Duration::from_secs(15);
pub const RPC_READ_DEADLINE: Duration = Duration::from_secs(15);
pub const RPC_WRITE_DEADLINE: Duration = Duration::from_secs(20);

pub struct ActiveTicket {
    pub ticket_id: String,
    pub cluster_id: String,
    pub membership_gen: i64,
    pub ticket_secret: Zeroizing<[u8; 32]>,
    pub next_sig: iroh::Signature,
    pub version: i64,
    pub member: Member,
    pub ticket_expires_at: i64,
}

#[derive(Clone)]
struct PeerEntry {
    access: mygo_trust::acl::RemoteAccess,
    conn_id: u64,
    membership_gen: i64,
    conn: Connection,
    is_outbound: bool,
    connected_since: i64,
}

#[derive(Clone)]
struct AuxPeerEntry {
    conn_id: u64,
    membership_gen: i64,
    conn: Connection,
    peer_cancel: CancellationToken,
}

type AuxConnMap = Mutex<HashMap<String, Vec<AuxPeerEntry>>>;
type AuxLockMap = WeakMap<String, tokio::sync::Mutex<()>>;

struct NetAuthState {
    cluster_id: String,
    owner_pubkey: Option<TaggedPubKey>,
    membership_gen: i64,
    gen_cancel: CancellationToken,
}

#[derive(Default)]
struct PeerConnectState {
    peers: HashSet<String>,
}

#[derive(Clone, Copy)]
pub(super) enum AuxKind {
    Cap,
    Exec,
}

impl AuxKind {
    fn alpn(self) -> &'static [u8] {
        match self {
            Self::Cap => CAP_ALPN,
            Self::Exec => EXEC_ALPN,
        }
    }

    fn max_conns(self) -> usize {
        match self {
            Self::Cap => MAX_CAP_CONNS_PER_PEER,
            Self::Exec => MAX_EXEC_CONNS_PER_PEER,
        }
    }

    fn tag(self) -> &'static str {
        match self {
            Self::Cap => "cap",
            Self::Exec => "exec",
        }
    }
}

#[derive(Default)]
struct ExternalAddrState {
    persisted: Vec<SocketAddr>,
    portmap_v4: Option<SocketAddr>,
    stun_v4: Option<SocketAddr>,
    stun_v6: Option<SocketAddr>,
    peer_v4: Option<SocketAddr>,
    peer_v6: Option<SocketAddr>,
}

pub struct ClusterNet {
    db: Db,
    // Shutdown stores None if it wins the race with the first bind.
    endpoint: OnceCell<Option<Endpoint>>,
    secret_key: SecretKey,
    config: crate::ClusterConfig,
    auth: Mutex<NetAuthState>,
    active_tickets: Mutex<HashMap<String, ActiveTicket>>,
    ticket_changed: Notify,
    membership_gen_fast: AtomicI64,
    pub(super) local: Arc<crate::LocalNodePolicy>,
    relay_hub: Arc<PeerRelayHub>,
    punch_hub: Arc<Nat4DirectHub>,
    portmap_lease: Mutex<Option<PortMapLease>>,
    portmap_wake: Notify,
    nat1_probe_wake: Notify,
    direct_public_v4: Mutex<Option<Ipv4Addr>>,
    verified_nat1_ip: Mutex<Option<Ipv4Addr>>,
    known_public_witness_peers: Mutex<HashSet<String>>,
    witness_sem: Arc<Semaphore>,
    join_proxy_sem: Arc<Semaphore>,
    echo_rate: Mutex<HashMap<String, std::time::Instant>>,
    dns: Arc<DomainResolver>,
    external_addrs: Mutex<ExternalAddrState>,
    peers: Mutex<HashMap<String, PeerEntry>>,
    cap_peers: AuxConnMap,
    cap_dial_locks: AuxLockMap,
    exec_peers: AuxConnMap,
    exec_dial_locks: AuxLockMap,
    dialing: Mutex<HashSet<String>>,
    next_conn_id: AtomicU64,
    handler: Mutex<Option<Weak<dyn SyncHandler>>>,
    cap_handler: Mutex<Option<Weak<CapServer>>>,
    exec_handler: Mutex<Option<Weak<ExecServer>>>,
    exec_plane: Mutex<Option<Weak<ExecPlane>>>,
    connected_peers: Mutex<PeerConnectState>,
    connect_notify: Notify,
    dial_wake: Notify,
    signal: Arc<ClusterSignal>,
    presence: Arc<PresenceState>,
    pub(super) stopping: CancellationToken,
    tasks: TaskTracker,
    global_rpc_sem: Arc<Semaphore>,
    peer_rpc_sems: WeakMap<String, Semaphore>,
    rpc_byte_budget: Arc<Semaphore>,
}

struct DialGuard {
    net: Arc<ClusterNet>,
    peer_id: String,
}

impl Drop for DialGuard {
    fn drop(&mut self) {
        self.net.dialing.lock().unwrap().remove(&self.peer_id);
    }
}

impl ClusterNet {
    pub(crate) fn new(
        db: Db,
        NetworkIdentity {
            local,
            transport: secret_key,
        }: NetworkIdentity,
        policy: Arc<crate::LocalNodePolicy>,
        config: crate::ClusterConfig,
        signal: Arc<ClusterSignal>,
        presence: Arc<PresenceState>,
        stopping: CancellationToken,
    ) -> Arc<Self> {
        let gen_cancel = stopping.child_token();
        let relay_hub = PeerRelayHub::new(secret_key.public());
        let punch_hub = Nat4DirectHub::new();
        Arc::new(Self {
            db,
            endpoint: OnceCell::new(),
            secret_key,
            config,
            membership_gen_fast: AtomicI64::new(local.membership_gen),
            auth: Mutex::new(NetAuthState {
                cluster_id: local.cluster_id,
                owner_pubkey: local.owner_pubkey,
                membership_gen: local.membership_gen,
                gen_cancel,
            }),
            active_tickets: Mutex::default(),
            ticket_changed: Notify::new(),
            local: policy,
            relay_hub,
            punch_hub,
            portmap_lease: Mutex::default(),
            portmap_wake: Notify::new(),
            nat1_probe_wake: Notify::new(),
            direct_public_v4: Mutex::default(),
            verified_nat1_ip: Mutex::default(),
            known_public_witness_peers: Mutex::default(),
            witness_sem: Arc::new(Semaphore::new(MAX_WITNESS_SESSIONS)),
            join_proxy_sem: Arc::new(Semaphore::new(MAX_JOIN_PROXY_SESSIONS)),
            echo_rate: Mutex::default(),
            dns: Arc::new(DomainResolver::default()),
            external_addrs: Mutex::default(),
            peers: Mutex::default(),
            cap_peers: Mutex::default(),
            cap_dial_locks: WeakMap::default(),
            exec_peers: Mutex::default(),
            exec_dial_locks: WeakMap::default(),
            dialing: Mutex::default(),
            next_conn_id: AtomicU64::new(1),
            handler: Mutex::default(),
            cap_handler: Mutex::default(),
            exec_handler: Mutex::default(),
            exec_plane: Mutex::default(),
            connected_peers: Mutex::default(),
            connect_notify: Notify::new(),
            dial_wake: Notify::new(),
            signal,
            presence,
            stopping,
            tasks: TaskTracker::new(),
            global_rpc_sem: Arc::new(Semaphore::new(MAX_GLOBAL_INFLIGHT_RPC)),
            peer_rpc_sems: WeakMap::default(),
            rpc_byte_budget: Arc::new(Semaphore::new(MAX_RPC_BYTE_PERMITS)),
        })
    }

    fn endpoint(&self) -> Option<&Endpoint> {
        self.endpoint.get().and_then(Option::as_ref)
    }

    pub(super) fn attach_handler(&self, handler: Weak<dyn SyncHandler>) {
        *self.handler.lock().unwrap() = Some(handler);
    }

    pub(crate) fn attach_cap_handler(&self, handler: Weak<CapServer>) {
        *self.cap_handler.lock().unwrap() = Some(handler);
    }

    pub(crate) fn attach_exec_handler(&self, handler: Weak<ExecServer>) {
        *self.exec_handler.lock().unwrap() = Some(handler);
    }

    pub(crate) fn attach_exec_plane(&self, plane: Weak<ExecPlane>) {
        *self.exec_plane.lock().unwrap() = Some(plane);
    }

    pub fn peer_access(&self, id: &str) -> mygo_trust::acl::RemoteAccess {
        self.with_active_peer(id, |peer| peer.access.clone())
            .unwrap_or_default()
    }

    pub fn endpoint_addrs(&self) -> Vec<String> {
        mygo_state::cluster::identity::encode_endpoint_addrs(&self.endpoint_addr())
    }

    pub(super) fn endpoint_addr(&self) -> EndpointAddr {
        self.endpoint().map_or_else(
            || EndpointAddr::new(self.secret_key.public()),
            Endpoint::addr,
        )
    }

    pub fn bound_p2p_port(&self) -> Option<u16> {
        let ep = self.endpoint()?;
        let (v4, v6) = endpoint_udp_ports(ep);
        v4.or(v6)
    }

    pub fn default_p2p_port(&self) -> u16 {
        self.config
            .bind_addr
            .map(|a| a.port())
            .filter(|&p| p > 0)
            .unwrap_or(DEFAULT_P2P_PORT)
    }

    pub fn bound_addrs(&self) -> Vec<String> {
        let Some(ep) = self.endpoint() else {
            return Vec::new();
        };
        let mut out: Vec<String> = ep
            .bound_sockets()
            .into_iter()
            .map(|s| s.to_string())
            .collect();
        out.sort();
        out
    }

    pub fn public_addrs(&self) -> Vec<String> {
        let mut out: Vec<SocketAddr> = self
            .endpoint_addr()
            .ip_addrs()
            .copied()
            .filter(|sa| is_global_ip(sa.ip()))
            .collect();
        if out.is_empty() {
            out.extend(self.config.public_addrs.iter().copied());
        }
        out.sort();
        out.dedup();
        out.into_iter().map(|s| s.to_string()).collect()
    }

    pub(crate) fn register_active_ticket(&self, ticket: ActiveTicket) -> Result<()> {
        let now = mygo_base::utc::now_ms();
        let mut map = self.active_tickets.lock().unwrap();
        map.retain(|_, t| t.ticket_expires_at > now);
        if map.len() >= MAX_ACTIVE_TICKETS {
            return Err(Error::conflict("too many active enrollment tickets"));
        }
        map.insert(ticket.ticket_id.clone(), ticket);
        self.ticket_changed.notify_one();
        Ok(())
    }

    // Discard unredeemed invitations even on an idle daemon.
    async fn expire_tickets(self: Arc<Self>) {
        loop {
            let next = {
                let mut tickets = self.active_tickets.lock().unwrap();
                let now = mygo_base::utc::now_ms();
                tickets.retain(|_, t| t.ticket_expires_at > now);
                tickets
                    .values()
                    .map(|t| (t.ticket_expires_at - now) as u64)
                    .min()
            };
            tokio::select! {
                _ = self.stopping.cancelled() => return,
                _ = self.ticket_changed.notified() => (),
                _ = tokio::time::sleep(Duration::from_millis(next.unwrap_or_default())), if next.is_some() => (),
            }
        }
    }

    pub(crate) fn invalidate_tickets(&self) {
        self.active_tickets.lock().unwrap().clear();
    }

    pub fn active_ticket_count(&self, version: i64) -> usize {
        let now = mygo_base::utc::now_ms();
        let mut map = self.active_tickets.lock().unwrap();
        map.retain(|_, t| t.ticket_expires_at > now);
        map.values().filter(|t| t.version == version).count()
    }

    pub fn is_local_only(&self) -> bool {
        self.config.local_only
    }

    pub(crate) fn membership_gen(&self) -> i64 {
        self.membership_gen_fast.load(Ordering::Acquire)
    }

    pub(super) fn auth_context(&self) -> (i64, String, Option<TaggedPubKey>, CancellationToken) {
        let st = self.auth.lock().unwrap();
        (
            st.membership_gen,
            st.cluster_id.clone(),
            st.owner_pubkey,
            st.gen_cancel.clone(),
        )
    }

    pub(crate) fn rpc_byte_budget(&self) -> &Arc<Semaphore> {
        &self.rpc_byte_budget
    }

    pub(crate) fn peer_rpc_sem(&self, node_id: &str) -> Arc<Semaphore> {
        self.peer_rpc_sems
            .get_or_insert_with(node_id, || Semaphore::new(MAX_PEER_INFLIGHT_RPC))
    }

    pub(crate) async fn shutdown(&self) {
        self.stopping.cancel();
        self.auth.lock().unwrap().gen_cancel.cancel();
        self.active_tickets.lock().unwrap().clear();
        *self.handler.lock().unwrap() = None;
        *self.cap_handler.lock().unwrap() = None;
        *self.exec_handler.lock().unwrap() = None;
        *self.exec_plane.lock().unwrap() = None;
        let entries: Vec<PeerEntry> = self.peers.lock().unwrap().drain().map(|(_, v)| v).collect();
        for entry in entries {
            entry.conn.close(0u32.into(), b"shutdown");
        }
        self.drain_aux_all(AuxKind::Cap, 0, b"shutdown");
        self.drain_aux_all(AuxKind::Exec, 0, b"shutdown");
        self.relay_hub.clear_all();
        self.punch_hub.clear_all();
        self.known_public_witness_peers.lock().unwrap().clear();
        *self.verified_nat1_ip.lock().unwrap() = None;
        let active_lease = self.portmap_lease.lock().unwrap().take();
        if let Some(lease) = active_lease {
            release_port_mapping(&lease).await;
        }
        if let Some(endpoint) = self.endpoint.get_or_init(|| async { None }).await {
            endpoint.close().await;
        }
        self.tasks.close();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.tasks.wait()).await;
    }
}
