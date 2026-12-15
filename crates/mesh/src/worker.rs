use crate::{
    cap::CapServer,
    net::{CLUSTER_WIRE_VERSION, ClusterNet},
};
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

pub async fn serve(
    runtime: Runtime,
    callers: HashSet<String>,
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
        let (callers, server, token) = (callers.clone(), server.clone(), cancel.clone());
        workers.spawn(async move {
            let _slot = slot;
            let handshake = async {
                let conn = incoming.accept().ok()?.await.ok()?;
                let caller = conn.remote_id().to_string();
                if !callers.contains(&caller) {
                    return None;
                }
                let (send, mut recv) = conn.accept_bi().await.ok()?;
                let mut header = [0; 3];
                recv.read_exact(&mut header).await.ok()?;
                if header != HEADER {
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
    id: &str,
    addr: SocketAddr,
    cancel: &CancellationToken,
) -> Result<(Connection, CancellationToken, SendStream, RecvStream), HostError> {
    let target = node_key(id).map_err(|_| HostError::from("invalid Worker id"))?;
    let dial = async {
        let endpoint = net.ensure_endpoint().await.ok()?;
        let conn = endpoint
            .connect(EndpointAddr::new(target).with_ip_addr(addr), ALPN)
            .await
            .ok()?;
        let (mut send, recv) = conn.open_bi().await.ok()?;
        send.write_all(&HEADER).await.ok()?;
        Some((conn, cancel.child_token(), send, recv))
    };
    tokio::select! {
        _=cancel.cancelled()=>Err("cancelled".into()),
        r=tokio::time::timeout(Duration::from_secs(10),dial)=>r.ok().flatten().ok_or_else(||HostError::coded("ENODEUNREACH","Worker unavailable"))
    }
}
