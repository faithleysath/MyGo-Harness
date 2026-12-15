use crate::{
    cap::CapServer,
    net::{CLUSTER_WIRE_VERSION, ClusterNet},
};
use futures_util::{StreamExt, stream};
use iroh::{
    Endpoint, EndpointAddr, RelayMode, SecretKey,
    endpoint::{Connection, RecvStream, SendStream, presets},
};
use mygo_host::Environment;
use mygo_tools::{HostError, Reply, StdioConfig};
use mygo_trust::{
    acl::CapPrimitives,
    crypto::{ED25519, node_key},
};
use mygo_trust::{
    crypto::TaggedPubKey,
    gov::{MAX_ROSTER_BYTES, Membership, Worker},
};
use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
use tokio::sync::Semaphore;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

const ALPN: &[u8] = b"mygo/worker/1";
const HEADER: [u8; 3] = [
    (CLUSTER_WIRE_VERSION >> 8) as u8,
    CLUSTER_WIRE_VERSION as u8,
    ED25519,
];

pub struct Runtime {
    pub native: Environment,
    pub caps: CapPrimitives,
    pub stdio: HashMap<String, StdioConfig>,
}

impl Runtime {
    pub(crate) async fn mcp(&self, op: &str, args: serde_json::Value) -> Result<Reply, HostError> {
        if op == "mcp.servers" {
            return Ok(Reply::value(
                self.stdio
                    .keys()
                    .map(|n| serde_json::json!({"name":n,"shared":false,"description":""}))
                    .collect(),
            ));
        }
        let config = args["server"]
            .as_str()
            .and_then(|name| self.stdio.get(name))
            .ok_or("unknown Worker MCP server")?;
        tokio::time::timeout(
            Duration::from_secs(60),
            mygo_mcp::execute_stdio(config.clone(), op, args),
        )
        .await
        .map_err(|_| HostError::from("Worker MCP timed out"))?
        .map_err(Into::into)
    }
}

struct Roster {
    owner: TaggedPubKey,
    path: std::path::PathBuf,
    entries: std::sync::Mutex<Membership>,
    _lock: std::fs::File,
}
impl Roster {
    fn load(owner: TaggedPubKey, worker: &str) -> io::Result<Self> {
        let dir = std::env::home_dir()
            .ok_or_else(|| io::Error::other("Worker requires a home directory"))?
            .join(".mygo")
            .join("workers");
        std::fs::create_dir_all(&dir)?;
        let path = dir.join(format!(
            "{}-{worker}",
            owner.key().map_err(io::Error::other)?
        ));
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path.with_extension("lock"))?;
        lock.try_lock().map_err(io::Error::other)?;
        let state = match std::fs::read(&path) {
            Ok(raw) if raw.len() <= MAX_ROSTER_BYTES => {
                let (list, tail) =
                    postcard::take_from_bytes::<Membership>(&raw).map_err(io::Error::other)?;
                if !tail.is_empty() {
                    return Err(io::Error::other("invalid Worker roster"));
                }
                list.verify(owner).map_err(io::Error::other)?.into_list()
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Membership::empty(owner),
            _ => return Err(io::Error::other("unreadable Worker roster")),
        };
        Ok(Self {
            owner,
            path,
            entries: std::sync::Mutex::new(state),
            _lock: lock,
        })
    }
    fn accept(&self, raw: &[u8], caller: &str, worker: &str, update: bool) -> crate::Result<()> {
        use std::io::Write;
        let denied = || crate::Error::forbidden("invalid Worker membership");
        let (list, tail) = postcard::take_from_bytes::<Membership>(raw).map_err(|_| denied())?;
        if !tail.is_empty() {
            return Err(denied());
        }
        if list.owner_pubkey != self.owner {
            return Err(denied());
        }
        let mut current = self.entries.lock().unwrap();
        if let Some(next) = current.merge(&list)? {
            let tmp = self.path.with_extension("next");
            let mut file = std::fs::File::create(&tmp)?;
            file.write_all(&postcard::to_allocvec(&next).map_err(|_| denied())?)?;
            file.sync_all()?;
            drop(file);
            std::fs::rename(tmp, &self.path)?;
            *current = next;
            #[cfg(unix)]
            std::fs::File::open(self.path.parent().unwrap())?.sync_all()?;
        }
        // Persist signed withdrawals even when the caller itself has been revoked.
        if current.member(caller).is_none()
            || *current != list
            || (!update
                && !current
                    .entry(worker)
                    .is_some_and(|e| e.active && e.worker.is_some()))
        {
            return Err(denied());
        }
        Ok(())
    }
}

pub async fn serve(
    runtime: Runtime,
    callers: HashSet<String>,
    owner: Option<TaggedPubKey>,
    seed: &[u8; 32],
    addr: SocketAddr,
    stop: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    let endpoint = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .secret_key(SecretKey::from_bytes(seed))
        .alpns(vec![ALPN.to_vec()])
        .clear_ip_transports()
        .bind_addr(addr)
        .map_err(io::Error::other)?
        .bind()
        .await
        .map_err(io::Error::other)?;
    let worker = endpoint.id().to_string();
    let roster = if let Some(owner) = owner {
        Some(Arc::new(
            tokio::task::spawn_blocking(move || Roster::load(owner, &worker)).await??,
        ))
    } else {
        None
    };
    let callers = Arc::new(callers);
    let workers = TaskTracker::new();
    let server = Arc::new(CapServer::worker(runtime, workers.clone()));
    let slots = Arc::new(Semaphore::new(128));
    let cancel = CancellationToken::new();
    println!("Worker {}", endpoint.id());
    tokio::pin!(stop);
    let result = loop {
        let incoming = tokio::select! {
            result=&mut stop=>break result,
            inc=endpoint.accept()=>match inc{Some(i)=>i,None=>break Ok(())}
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            incoming.refuse();
            continue;
        };
        let roster = roster.clone();
        let worker = endpoint.id().to_string();
        let (callers, server, token) = (callers.clone(), server.clone(), cancel.clone());
        workers.spawn(async move {
            let _slot = slot;
            let handshake = async {
                let conn = incoming.accept().ok()?.await.ok()?;
                let caller = conn.remote_id().to_string();
                if roster.is_none() && !callers.contains(&caller) {
                    return None;
                }
                let (mut send, mut recv) = conn.accept_bi().await.ok()?;
                let mut header = [0; 3];
                recv.read_exact(&mut header).await.ok()?;
                if header != HEADER {
                    return None;
                }
                let mut prelude = [0; 5];
                recv.read_exact(&mut prelude).await.ok()?;
                let len = u32::from_be_bytes(prelude[1..].try_into().ok()?) as usize;
                let update = prelude[0] == 1;
                if prelude[0] > 1 || len > MAX_ROSTER_BYTES || roster.is_some() != (len > 0) {
                    return None;
                }
                if let Some(roster) = roster {
                    let mut raw = vec![0; len];
                    recv.read_exact(&mut raw).await.ok()?;
                    let peer = caller.clone();
                    crate::run_crypto(move || roster.accept(&raw, &peer, &worker, update))
                        .await
                        .ok()?;
                }
                send.write_all(&[1]).await.ok()?;
                if update {
                    send.finish().ok()?;
                    let _ = send.stopped().await;
                    return None;
                }
                Some((conn, caller, send, recv))
            };
            let Ok(Some((_conn, caller, send, recv))) =
                tokio::time::timeout(Duration::from_secs(10), handshake).await
            else {
                return;
            };
            // One RPC owns the connection. Wait for the response ACK before dropping it.
            let stopped = send.stopped();
            server.handle_stream(caller, send, recv, token).await;
            let _ = tokio::time::timeout(Duration::from_secs(5), stopped).await;
        });
    };
    cancel.cancel();
    endpoint.close().await;
    workers.close();
    let _ = tokio::time::timeout(Duration::from_secs(5), workers.wait()).await;
    result
}

pub(crate) async fn open(
    net: &Arc<ClusterNet>,
    worker: &Worker,
    cancel: &CancellationToken,
) -> Result<(Connection, CancellationToken, SendStream, RecvStream), HostError> {
    let dial = async {
        let local = net.db.local_node().await.ok()?;
        let list = if local.is_clustered() {
            let list = net.db.membership(local.membership_gen, None).await.ok()?;
            if !list.workers().contains(worker) {
                return None;
            }
            Some(list)
        } else {
            if !net.local.workers.contains(worker) {
                return None;
            }
            None
        };
        let (conn, send, recv) = connect(net, worker, list.as_ref(), false).await?;
        Some((conn, cancel.child_token(), send, recv))
    };
    tokio::select! {
        _=cancel.cancelled()=>Err("cancelled".into()),
        r=tokio::time::timeout(Duration::from_secs(10),dial)=>r.ok().flatten().ok_or_else(||HostError::coded("ENODEUNREACH","Worker unavailable"))
    }
}

async fn connect(
    net: &Arc<ClusterNet>,
    worker: &Worker,
    list: Option<&Membership>,
    update: bool,
) -> Option<(Connection, SendStream, RecvStream)> {
    let mut addr = EndpointAddr::new(node_key(&worker.node_id).ok()?);
    for ip in &worker.addrs {
        addr = addr.with_ip_addr(*ip)
    }
    let conn = net
        .ensure_endpoint()
        .await
        .ok()?
        .connect(addr, ALPN)
        .await
        .ok()?;
    let (mut send, mut recv) = conn.open_bi().await.ok()?;
    let body = list
        .map(postcard::to_allocvec)
        .transpose()
        .ok()?
        .unwrap_or_default();
    send.write_all(&HEADER).await.ok()?;
    send.write_all(&[u8::from(update)]).await.ok()?;
    send.write_all(&(body.len() as u32).to_be_bytes())
        .await
        .ok()?;
    send.write_all(&body).await.ok()?;
    let mut ack = [0];
    recv.read_exact(&mut ack).await.ok()?;
    (ack == [1]).then_some((conn, send, recv))
}

pub(crate) async fn push(net: &Arc<ClusterNet>, list: &Membership, workers: &[Worker]) {
    stream::iter(workers)
        .for_each_concurrent(8, |worker| async move {
            let send = connect(net, worker, Some(list), true);
            if !matches!(tokio::time::timeout(Duration::from_secs(5), send).await, Ok(Some(_))) {
                tracing::warn!(worker = %worker.node_id, hlc = list.clock(), "Worker offline or unconfirmed; revocation pending");
            }
        })
        .await;
}
