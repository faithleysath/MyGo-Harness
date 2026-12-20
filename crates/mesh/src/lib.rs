use base64::prelude::{BASE64_URL_SAFE_NO_PAD as B64, Engine as _};
use iroh::{
    Endpoint, SecretKey,
    endpoint::{Connection, presets},
};
use mygo_foundation::trust::{
    crypto::{TaggedPubKey, derive_cluster_id, generate_random_32, node_key},
    gov::Membership,
    vault::SignedVault,
};
use mygo_ports::{Network, Peer, Reply};
use serde_json::{Value as V, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{OnceCell, Semaphore},
    time::timeout,
};
use zeroize::Zeroizing;

const ALPN: &[u8] = b"mygo/mesh/2";
const LIMIT: usize = 12 << 20;
type Links = HashMap<String, Connection>;
pub struct Mesh {
    key: SecretKey,
    pub id: String,
    endpoint: OnceCell<Endpoint>,
    members: Mutex<HashSet<String>>,
    sources: Mutex<HashMap<String, mygo_ports::Source>>,
    links: Mutex<Links>,
    cluster: OnceCell<String>,
    handler: OnceCell<Arc<dyn Peer>>,
    quota: Arc<Semaphore>,
    channels: Arc<Semaphore>,
    relays: Semaphore,
    pub governance: tokio::sync::Mutex<()>,
}
impl Mesh {
    pub fn new(bytes: [u8; 32]) -> Arc<Self> {
        let key = SecretKey::from_bytes(&bytes);
        Arc::new(Self {
            id: key.public().to_string(),
            key,
            endpoint: OnceCell::new(),
            members: Mutex::default(),
            sources: Mutex::default(),
            links: Mutex::default(),
            cluster: OnceCell::new(),
            handler: OnceCell::new(),
            quota: Arc::new(Semaphore::new(16)),
            channels: Arc::new(Semaphore::new(24)),
            relays: Semaphore::new(32),
            governance: Default::default(),
        })
    }
    pub fn attach(&self, p: Arc<dyn Peer>) {
        let _ = self.handler.set(p);
    }
    pub async fn shutdown(&self) {
        if let Some(ep) = self.endpoint.get() {
            ep.close().await
        }
    }
    pub fn status(&self) -> V {
        json!({"nodeId":self.id,"clusterId":self.cluster.get(),"members":self.members.lock().unwrap().clone(),"online":self.connected()})
    }
    pub async fn activate(self: &Arc<Self>, data: &V) -> Option<()> {
        if data["roster"].is_null() {
            return Some(());
        }
        let list: Membership = serde_json::from_value(data["roster"].clone()).ok()?;
        let cid = derive_cluster_id(&list.owner_pubkey).ok()?;
        if self.cluster.get_or_init(|| async { cid.clone() }).await != &cid {
            return None;
        }
        let members = list
            .members()
            .into_iter()
            .map(|m| m.node_id)
            .collect::<HashSet<_>>();
        let active = members.contains(&self.id);
        {
            let mut sources = self.sources.lock().unwrap();
            sources.retain(|node, source| {
                let valid = active && list.member(node).is_some_and(|e| e.epoch == source.epoch);
                if !valid {
                    source.revoked.cancel()
                }
                valid
            });
            if active {
                for node in &members {
                    let epoch = list.member(node)?.epoch;
                    sources
                        .entry(node.clone())
                        .or_insert_with(|| mygo_ports::Source {
                            node: node.clone(),
                            epoch,
                            revoked: Default::default(),
                        });
                }
            }
        }
        *self.members.lock().unwrap() = members.clone();
        self.links.lock().unwrap().retain(|id, c| {
            if !active || !members.contains(id) {
                c.close(0u8.into(), b"revoked");
                false
            } else {
                true
            }
        });
        self.endpoint
            .get_or_try_init(|| async {
                use iroh::endpoint::{IdleTimeout, QuicTransportConfig};
                let transport = QuicTransportConfig::builder()
                    .keep_alive_interval(Duration::from_secs(2))
                    .max_idle_timeout(Some(
                        IdleTimeout::try_from(Duration::from_secs(7)).map_err(|_| ())?,
                    ))
                    .build();
                let ep = Endpoint::builder(presets::N0)
                    .transport_config(transport)
                    .secret_key(self.key.clone())
                    .alpns(vec![ALPN.to_vec()])
                    .bind()
                    .await
                    .map_err(|_| ())?;
                if let Ok(lookup) = ep.address_lookup()
                    && let Ok(mdns) = iroh_mdns_address_lookup::MdnsAddressLookup::builder()
                        .addr_filter(iroh::address_lookup::AddrFilter::ip_only())
                        .build(ep.id())
                {
                    lookup.add(mdns)
                }
                let endpoint = ep.clone();
                let weak = Arc::downgrade(self);
                tokio::spawn(async move {
                    let quota = Arc::new(Semaphore::new(32));
                    while let Some(incoming) = endpoint.accept().await {
                        let Ok(guard) = quota.clone().try_acquire_owned() else {
                            incoming.refuse();
                            continue;
                        };
                        let w = weak.clone();
                        tokio::spawn(async move {
                            let _guard = guard;
                            if let Ok(Ok(conn)) = timeout(Duration::from_secs(8), incoming).await
                                && let Some(m) = w.upgrade()
                            {
                                m.install(conn, false)
                            }
                        });
                    }
                });
                let weak = Arc::downgrade(self);
                tokio::spawn(async move { dial(weak).await });
                Ok::<_, ()>(ep)
            })
            .await
            .ok()?;
        Some(())
    }
    pub async fn relay(
        &self,
        peer: &str,
        branch: &str,
        mut emit: impl FnMut(V) -> Option<()>,
    ) -> Option<()> {
        let conn = self.links.lock().unwrap().get(peer)?.clone();
        let (mut send, mut recv) = conn.open_bi().await.ok()?;
        let data =
            serde_json::to_vec(&json!({"cluster":self.cluster.get()?,"watch":branch})).ok()?;
        send.write_all(&[1]).await.ok()?;
        send.write_all(&data).await.ok()?;
        send.finish().ok()?;
        loop {
            let mut len = [0; 4];
            recv.read_exact(&mut len).await.ok()?;
            let size = u32::from_be_bytes(len) as usize;
            if size > 2 << 20 {
                return None;
            }
            let mut data = vec![0; size];
            recv.read_exact(&mut data).await.ok()?;
            emit(serde_json::from_slice(&data).ok()?)?;
        }
    }
    pub fn origin(&self, identity: &V) -> Option<mygo_ports::Source> {
        let sources = self.sources.lock().unwrap();
        let source = sources.get(identity["node"].as_str()?)?;
        (source.epoch == identity["epoch"].as_u64()? && !source.revoked.is_cancelled())
            .then(|| source.clone())
    }
    fn allowed(&self, id: &str) -> bool {
        let members = self.members.lock().unwrap();
        members.contains(id) && members.contains(&self.id) && id != self.id
    }
    fn install(self: &Arc<Self>, conn: Connection, outgoing: bool) {
        let id = conn.remote_id().to_string();
        let Some(source) = self.sources.lock().unwrap().get(&id).cloned() else {
            return;
        };
        if !self.allowed(&id) {
            return;
        }
        {
            let mut links = self.links.lock().unwrap();
            if links.get(&id).is_some_and(|c| c.close_reason().is_none())
                && outgoing != (self.id < id)
            {
                return;
            }
            links.insert(id.clone(), conn.clone());
        }
        let m = self.clone();
        tokio::spawn(async move {
            'accept: while let Ok((mut send, mut recv)) = tokio::select! {biased;_=source.revoked.cancelled()=>{conn.close(0u8.into(),b"revoked");break 'accept},stream=conn.accept_bi()=>stream}
            {
                let Ok(guard) = m.quota.clone().try_acquire_owned() else {
                    continue;
                };
                let m = m.clone();
                let id = id.clone();
                let source = source.clone();
                tokio::spawn(async move {
                    let _ = async {
                        let mut first=[0];
                        timeout(Duration::from_secs(5),recv.read_exact(&mut first)).await.ok()?.ok()?;
                        if first[0]==0{
                            drop(guard);
                            let _slot=m.channels.try_acquire().ok()?;
                            let req:V=timeout(Duration::from_secs(5),async{
                                let mut len=[0;2];
                                recv.read_exact(&mut len).await.ok()?;
                                let n=u16::from_be_bytes(len) as usize;
                                if n>1024{return None}
                                let mut bytes=vec![0;n];
                                recv.read_exact(&mut bytes).await.ok()?;
                                serde_json::from_slice(&bytes).ok()
                            }).await.ok()??;
                            if req["cluster"]!=*m.cluster.get()?||!m.allowed(&id){return None}
                            let origin=m.sources.lock().unwrap().get(req["source"].as_str()?).cloned()?;
                            if origin.node!=source.node&&origin.epoch!=req["epoch"].as_u64()?{return None}
                            let tcp=mygo_host::service(req["service"].as_str()?).await?;
                            if origin.revoked.is_cancelled()||source.revoked.is_cancelled(){return None}
                            send.write_all(&[1]).await.ok()?;
                            let (r,w)=tcp.into_split();
                            let closed=send.stopped();
                            tokio::select!{_=closed=>(),_=origin.revoked.cancelled()=>(),_=source.revoked.cancelled()=>(),_=pump(r,w,recv,send)=>()}
                            return None
                        }
                        if first[0]!=1{return None}
                        let data=timeout(Duration::from_secs(10),recv.read_to_end(LIMIT)).await.ok()?.ok()?;
                        let req: V = serde_json::from_slice(&data).ok()?;
                        if source.revoked.is_cancelled()||!m.allowed(&id)
                            || req["cluster"].as_str() != m.cluster.get().map(String::as_str)
                        {
                            return None;
                        }
                        if let Some(branch)=req["watch"].as_str(){
 drop(guard);
 let _relay=m.relays.try_acquire().ok()?;
 let mut events=m.handler.get()?.subscribe(branch)?;
 loop{
 let event=tokio::select!{_=send.stopped()=>return None,r=events.recv()=>r?};
 if !m.allowed(&id){return None}
 let data=serde_json::to_vec(&event).ok()?;
 if data.len()>2<<20{return None}
 send.write_all(&(data.len() as u32).to_be_bytes()).await.ok()?;
 timeout(Duration::from_secs(15),send.write_all(&data)).await.ok()?.ok()?;
 }
 }
 let _guard=guard;
 let work=m.handler.get()?.receive(source.clone(),req["body"].clone());
 let delegated=req["body"].get("origin").is_some();
 let reply=tokio::select!{biased;_=source.revoked.cancelled()=>return None,_=send.stopped(),if delegated=>return None,result=timeout(Duration::from_secs(65),work)=>result.ok()??};
                        if !m.allowed(&id) {
                            return None;
                        }
                        let bytes = serde_json::to_vec(&reply).ok()?;
                        if bytes.len() > LIMIT {
                            return None;
                        }
                        timeout(Duration::from_secs(15),send.write_all(&bytes)).await.ok()?.ok()?;
                        send.finish().ok()
                    }
                    .await;
                });
            }
            m.links
                .lock()
                .unwrap()
                .retain(|_, c| c.stable_id() != conn.stable_id());
        });
    }
}
async fn dial(weak: Weak<Mesh>) {
    let mut pending = tokio::task::JoinSet::new();
    let mut busy = HashSet::new();
    while let Some(m) = weak.upgrade() {
        while let Some(Ok(id)) = pending.try_join_next() {
            busy.remove(&id);
        }
        if let Some(ep) = m.endpoint.get() {
            for id in m.members.lock().unwrap().clone() {
                if pending.len() >= 16 {
                    break;
                }
                if id == m.id
                    || !m
                        .links
                        .lock()
                        .unwrap()
                        .get(&id)
                        .is_none_or(|c| c.close_reason().is_some())
                    || !busy.insert(id.clone())
                {
                    continue;
                }
                let ep = ep.clone();
                let mesh = m.clone();
                pending.spawn(async move {
                    if mesh.allowed(&id)
                        && let Ok(key) = node_key(&id)
                        && let Ok(Ok(conn)) =
                            timeout(Duration::from_secs(10), ep.connect(key, ALPN)).await
                    {
                        mesh.install(conn, true)
                    }
                    id
                });
            }
        }
        drop(m);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
async fn pump(
    mut a: impl tokio::io::AsyncRead + Unpin,
    mut b: impl tokio::io::AsyncWrite + Unpin,
    mut c: impl tokio::io::AsyncRead + Unpin,
    mut d: impl tokio::io::AsyncWrite + Unpin,
) {
    // EOF in either direction cancels the opposite (possibly backpressured) copy.
    tokio::select! {_=tokio::io::copy(&mut a,&mut d)=>(),_=tokio::io::copy(&mut c,&mut b)=>()}
}
impl Network for Mesh {
    fn channel(
        &self,
        peer: String,
        service: String,
        source: mygo_ports::Source,
    ) -> mygo_ports::Channel {
        let slot = self.channels.clone().try_acquire_owned().ok();
        let local = peer == "local" || peer == self.id;
        let conn = self.links.lock().unwrap().get(&peer).cloned();
        let cluster = self.cluster.get().cloned();
        Box::pin(async move {
            let guard = slot?;
            if source.revoked.is_cancelled() || service.is_empty() || service.len() > 128 {
                return None;
            }
            let (client, server) = tokio::io::duplex(65536);
            let (r, w) = tokio::io::split(server);
            let (lifetime, closed) = tokio::sync::oneshot::channel();
            if local {
                let tcp = mygo_host::service(&service).await?;
                let (rx, tx) = tcp.into_split();
                tokio::spawn(async move {
                    let _guard = guard;
                    tokio::select! {_=closed=>(),_=source.revoked.cancelled()=>(),_=pump(r,w,rx,tx)=>()}
                });
            } else {
                let (tx, rx) = timeout(Duration::from_secs(6), async {
                    let (mut send, mut recv) = conn?.open_bi().await.ok()?;
                    let data = serde_json::to_vec(
                        &json!({"cluster":cluster?,"service":service,"source":source.node,"epoch":source.epoch}),
                    )
                    .ok()?;
                    send.write_all(&[0]).await.ok()?;
                    send.write_all(&(data.len() as u16).to_be_bytes())
                        .await
                        .ok()?;
                    send.write_all(&data).await.ok()?;
                    let mut ack = [0];
                    recv.read_exact(&mut ack).await.ok()?;
                    (ack == [1]).then_some((send, recv))
                })
                .await
                .ok()??;
                tokio::spawn(async move {
                    let _guard = guard;
                    tokio::select! {_=closed=>(),_=source.revoked.cancelled()=>(),_=pump(r,w,rx,tx)=>()}
                });
            }
            Some(mygo_ports::LiveChannel {
                stream: client,
                lifetime,
            })
        })
    }
    fn local_id(&self) -> &str {
        &self.id
    }
    fn connected(&self) -> Vec<String> {
        self.links
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, c)| c.close_reason().is_none())
            .map(|(id, _)| id.clone())
            .collect()
    }
    fn request(&self, peer: String, request: V) -> Reply {
        if peer == self.id {
            return self
                .handler
                .get()
                .expect("mesh attached")
                .receive(mygo_ports::Source::local(&peer), request);
        }
        let conn = self.links.lock().unwrap().get(&peer).cloned();
        let cluster = self.cluster.get().cloned();
        Box::pin(async move {
            timeout(Duration::from_secs(62), async {
                let bytes = serde_json::to_vec(&json!({"cluster":cluster?,"body":request})).ok()?;
                if bytes.len() > LIMIT {
                    return None;
                }
                let (mut send, mut recv) = conn?.open_bi().await.ok()?;
                send.write_all(&[1]).await.ok()?;
                send.write_all(&bytes).await.ok()?;
                send.finish().ok()?;
                serde_json::from_slice(&recv.read_to_end(LIMIT).await.ok()?).ok()
            })
            .await
            .ok()?
        })
    }
}
pub async fn govern(id: String, old: V, op: String, mut args: V) -> Option<(V, V)> {
    static KDF: Semaphore = Semaphore::const_new(2);
    let guard = KDF.try_acquire().ok()?;
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        let mut result = json!({});
        if op == "join" {
            let raw = B64.decode(args["code"].as_str()?).ok()?;
            let ticket: V = serde_json::from_slice(&raw).ok()?;
            let list: Membership = serde_json::from_value(ticket["roster"].clone()).ok()?;
            let issuer = ticket["issuer"].as_str()?;
            list.member(issuer)?;
            list.member(&id)?;
            list.owner_pubkey
                .key()
                .ok()?
                .verify(
                    &list.grant_digest(issuer, &id).ok()?,
                    &serde_json::from_value(ticket["signature"].clone()).ok()?,
                )
                .ok()?;
            return Some((json!({"roster":list}), result));
        }
        let pass = Zeroizing::new(args["password"].take().as_str()?.to_owned());
        let (list, vault) = if op == "create" {
            let key = SecretKey::from_bytes(&*generate_random_32().ok()?);
            let list = Membership::empty(TaggedPubKey::new(key.public()))
                .revise(&key, id, true, 1)
                .ok()?
                .into_list();
            (list, SignedVault::seal(&key, 1, &pass).ok()?)
        } else {
            let mut list: Membership = serde_json::from_value(old["roster"].clone()).ok()?;
            let mut vault = old["vault"].as_str()?.to_owned();
            let box_key = SignedVault::parse(&vault, list.owner_pubkey).ok()?;
            let epoch = box_key.epoch();
            let key = box_key.unlock(&pass).ok()?;
            match op.as_str() {
                "vault" => {
                    vault = SignedVault::seal(
                        &key,
                        epoch.checked_add(1)?,
                        &Zeroizing::new(args["newPassword"].take().as_str()?.to_owned()),
                    )
                    .ok()?
                }
                "grant" | "revoke" => {
                    let target = args["nodeId"].as_str()?;
                    node_key(target).ok()?;
                    list.member(&id)?;
                    if id == target {
                        return None;
                    }
                    let active = op == "grant";
                    if !active || list.member(target).is_none() {
                        let clock = list.clock().checked_add(1)?;
                        list = list
                            .revise(&key, target.to_owned(), active, clock)
                            .ok()?
                            .into_list();
                    }
                    if active {
                        let sig = key.sign(&list.grant_digest(&id, target).ok()?);
                        result["code"] = json!(
                            B64.encode(
                                serde_json::to_vec(
                                    &json!({"issuer":id,"roster":list,"signature":sig})
                                )
                                .ok()?
                            )
                        );
                    }
                }
                _ => return None,
            }
            (list, vault)
        };
        Some((json!({"roster":list,"vault":vault}), result))
    })
    .await
    .ok()?
}
