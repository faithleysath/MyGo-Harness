use crate::routes::{App, router};
use axum::{
    Json,
    body::{Body, to_bytes},
    extract::Request,
    response::{IntoResponse, Response},
};
use mygo_ports::{Network, Peer, Reply};
use mygo_state::{Error::*, Result};
use serde_json::{Value as V, json};
use std::{sync::Arc, time::Duration};
use tower::ServiceExt;

#[derive(Clone)]
pub struct Remote(pub mygo_ports::Source);
struct Adapter(App);

pub async fn start(app: App, roster: V) -> Option<()> {
    app.mesh.attach(Arc::new(Adapter(app.clone())));
    app.mesh.activate(&roster).await?;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            futures_util::stream::StreamExt::for_each_concurrent(
                futures_util::stream::iter(app.mesh.connected()),
                4,
                |id| async {
                    let _ = pull(&app, id, None).await;
                },
            )
            .await;
        }
    });
    Some(())
}
pub async fn govern(app: &App, op: String, args: V) -> Result<V> {
    if matches!(op.as_str(), "status" | "members") {
        return Ok(app.mesh.status());
    }
    let _guard = app.mesh.governance.try_lock().map_err(|_| Conflict)?;
    let (_, old) = app.db.identity().await?;
    let join = matches!(op.as_str(), "create" | "join");
    if old["roster"].is_null() != join {
        return Err(Conflict);
    }
    let (data, mut result) = mygo_mesh::govern(app.mesh.id.clone(), old, op, args)
        .await
        .ok_or(Forbidden)?;
    let roster = app.db.membership(data, join).await?;
    app.mesh.activate(&roster).await.ok_or(Storage)?;
    result["status"] = app.mesh.status();
    Ok(result)
}

pub async fn remote_call(app: &App, node: &str, id: &str, mut args: V, key: String) -> Result<V> {
    args.as_object_mut().ok_or(Invalid)?.remove("node");
    let request = json!({"op":"control","id":id,"args":args,"key":key});
    let result = app
        .mesh
        .request(node.into(), request)
        .await
        .ok_or(Missing)?;
    if result["unknown"] == true {
        return Err(DeliveryUnknown);
    }
    if result["conflict"] == true {
        return Err(Conflict);
    }
    Ok(result)
}
async fn fetch_blobs(app: &App, id: &str, package: &V) -> Option<()> {
    let get = |q: V| {
        app.mesh
            .request(id.to_owned(), json!({"op":"projection","args":q}))
    };
    for (hash, len) in package["blobs"].as_object()? {
        use base64::prelude::{BASE64_STANDARD as B64, Engine as _};
        if app.db.projection(json!({"have":hash})).await.ok()? == true {
            continue;
        }
        let len = usize::try_from(len.as_u64()?).ok()?;
        let mut incoming = app.db.begin_upload(len).await.ok()?;
        let mut pos = 0;
        while pos < len {
            let chunk = get(json!({"blob":hash,"offset":pos})).await?;
            let data = B64.decode(chunk.as_str()?).ok()?;
            if data.is_empty() || data.len() > 256 * 1024 {
                return None;
            }
            pos += data.len();
            for part in data.chunks(65536) {
                incoming.push(part.to_vec()).await.ok()?
            }
        }
        incoming.publish(hash).await.ok()?;
    }

    Some(())
}
async fn pull(app: &App, id: String, target: Option<mygo_foundation::id::EntryId>) -> Option<bool> {
    let get = |q: V| {
        app.mesh
            .request(id.clone(), json!({"op":"projection","args":q}))
    };
    let remote = get(json!({})).await?;
    app.db.observe(id.clone()).await.ok()?;
    let local = app.db.projection(json!({})).await.ok()?;
    if remote[""] == local[""] {
        return Some(true);
    }
    let mut failed = false;
    let mut ready = true;
    for (prefix, fp) in remote.as_object()? {
        if prefix.is_empty() || local[prefix] == *fp {
            continue;
        }
        let mut after = String::new();
        loop {
            let page = get(json!({"prefix":prefix,"after":after})).await?;
            let rows = page.as_array()?;
            if rows.is_empty() {
                break;
            }
            let last = rows.last()?[0].as_str()?;
            if last <= after.as_str() {
                return None;
            }
            after = last.to_owned();
            let missing = app.db.projection(json!({"items":page})).await.ok()?;
            for key in missing.as_array()? {
                let Some(package) = get(json!({"key":key})).await else {
                    failed = true;
                    continue;
                };
                if package["key"] != *key {
                    return None;
                }
                fetch_blobs(app, &id, &package).await?;
                if key.as_str()?.starts_with("cluster_membership:") {
                    let _guard = app.mesh.governance.lock().await;
                    app.db.import(package).await.ok()?;
                    app.mesh.activate(&app.db.identity().await.ok()?.1).await?;
                } else {
                    let inbox = key.as_str()?.starts_with("inbox:");
                    let affected =
                        inbox && target.is_some_and(|bid| package["row"][1] == bid.as_str());
                    let Err(e) = app.db.import(package).await else {
                        continue;
                    };
                    if inbox && matches!(e, Conflict) {
                        ready &= !affected;
                    } else {
                        failed = true;
                    }
                    if matches!(e, Conflict) {
                        app.engine
                            .hub
                            .publish_global("sync.conflict", json!({"key":key,"peer":id}));
                    }
                }
            }
            if rows.len() < 128 {
                break;
            }
        }
    }
    if failed {
        return None;
    }
    app.db.reconcile().await.ok()?;
    Some(ready)
}

impl Peer for Adapter {
    fn subscribe(&self, branch: &str) -> Option<tokio::sync::mpsc::Receiver<V>> {
        use mygo_events::{BranchEventStream, NextBranchNotice};
        use tokio_util::sync::CancellationToken;
        let bid = branch.parse().ok()?;
        let mut stream = BranchEventStream::listen(
            &self.0.engine.hub,
            bid,
            String::new(),
            true,
            None::<fn() -> (CancellationToken, Option<String>)>,
        );
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            let stop = CancellationToken::new();
            loop {
                let n = if let Some(first) = stream.take_initial_snapshot() {
                    first
                } else {
                    tokio::select! {
                    _=tx.closed()=>return,
                    next=stream.next(&stop)=>match next{NextBranchNotice::Event(n)=>n,_=>return}
                    }
                };
                if tx
                    .send(json!([n.name(), n.data(), n.record_id()]))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });
        Some(rx)
    }
    fn receive(&self, peer: mygo_ports::Source, mut req: V) -> Reply {
        let app = self.0.clone();
        Box::pin(async move {
            match req["op"].as_str()? {
                "control" => {
                    let id = req["id"].as_str()?.parse().ok()?;
                    let mut args = req["args"].take();
                    if !matches!(args["action"].as_str(), Some("start" | "pause" | "stop"))
                        || !args["node"].is_null()
                    {
                        return None;
                    }
                    args["id"] = json!(id);
                    if args["action"] == "start" && !pull(&app, peer.node.clone(), Some(id)).await?
                    {
                        return Some(json!({"conflict":true}));
                    }
                    Some(
                        app.engine
                            .call_from(id, args, req["key"].as_str()?.to_owned(), peer)
                            .await
                            .unwrap_or_else(
                                |e| json!({"conflict":true,"unknown":matches!(e,DeliveryUnknown)}),
                            ),
                    )
                }
                "delivery" => app.db.delivery(req["id"].as_str()?.into()).await.ok(),
                "dispatching" => {
                    let row = req["package"].take();
                    if row["row"][7] != peer.node
                        || row["row"][10] != 0
                        || !row["key"].as_str()?.starts_with("inbox:")
                    {
                        return None;
                    }
                    fetch_blobs(&app, &peer.node, &row).await?;
                    let msg = row["row"][0].as_str()?.to_owned();
                    app.db.import(row).await.ok()?;
                    let state = app.db.delivery(msg).await.ok()?;
                    if state["resolved"] != false || state["target"] != peer.node {
                        return None;
                    }
                    Some(json!(true))
                }
                "projection" => app.db.projection(req["args"].take()).await.ok(),
                "occupied" => Some(json!(
                    app.engine.occupied(req["id"].as_str()?.parse().ok()?)
                )),
                "proxy" => dispatch(app, req, peer).await,
                "mcp" | "cap" => {
                    let mut origin = match req.get("origin") {
                        Some(id) => app.mesh.origin(id)?,
                        None => peer.clone(),
                    };
                    let cancel = origin.revoked.child_token();
                    let _guard = cancel.clone().drop_guard();
                    origin.revoked = cancel.clone();
                    let work = async {
                        if req["op"] == "mcp" {
                            return mygo_mcp::call(
                                &crate::mcp::Store(app.db),
                                app.mesh.as_ref(),
                                req["args"].take(),
                            )
                            .await;
                        }
                        match app.engine.capability(origin, req["args"].take()).await {
                            Ok(v) => Some(v),
                            Err(Conflict) => Some(json!({"conflict":true})),
                            _ => None,
                        }
                    };
                    tokio::select! {biased;_=peer.revoked.cancelled()=>None,_=cancel.cancelled()=>None,r=work=>r}
                }
                "refresh" => {
                    let id = req["args"]["id"].as_str()?.to_owned();
                    mygo_mcp::renew(&crate::mcp::Store(app.db.clone()), req["args"].take()).await?;
                    app.db
                        .projection(json!({"key":format!("mcp_grants:{id}")}))
                        .await
                        .ok()
                }
                _ => None,
            }
        })
    }
}
pub async fn events(
    app: &App,
    bid: mygo_foundation::id::EntryId,
    peer: Option<String>,
) -> Result<Response> {
    use axum::http::header;
    use mygo_events::{BranchEventStream, NextBranchNotice};
    use tokio_util::sync::CancellationToken;

    app.db.space(bid).await?;
    let mut events = BranchEventStream::listen(
                &app.engine.hub,
                bid,
                String::new(),
                false,
                peer.map(|peer|move||{
 let stop=CancellationToken::new();
 let cancel=stop.clone();let mesh=app.mesh.clone();let hub=app.engine.hub.clone();let node=peer.clone();
 tokio::spawn(async move{
 let id=bid.to_string();
 tokio::select!{
 _=cancel.cancelled()=>(),
 _=mesh.relay(&node,&id,|v|hub.relay_event(bid,&cancel,v[0].as_str()?,v[1].as_str()?,v[2].as_str().and_then(|s|s.parse().ok())).ok())=>{let _=hub.relay_event(bid,&cancel,"resync","{}",None);}
 }
 });
 (stop,Some(peer))
 }),
            );
    let first = Some(
        events
            .take_initial_snapshot()
            .map(|n| n.into_frame())
            .unwrap_or_else(|| mygo_events::text_frame("resync", "{}")),
    );
    let stream = futures_util::stream::unfold(
        (events, first, CancellationToken::new()),
        |(mut events, first, stop)| async move {
            let data = if let Some(frame) = first {
                frame
            } else {
                match tokio::time::timeout(std::time::Duration::from_secs(15), events.next(&stop))
                    .await
                {
                    Ok(NextBranchNotice::Event(n)) => n.into_frame(),
                    Err(_) => mygo_events::text_frame("heartbeat", "{}"),
                    _ => return None,
                }
            };
            Some((
                Ok::<_, std::convert::Infallible>(data),
                (events, None, stop),
            ))
        },
    );
    Ok((
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}
fn permitted(path: &str) -> bool {
    let path = path.split('?').next().unwrap_or_default();
    path.starts_with("/v1/")
        && !path.contains(['%', '\\', '#'])
        && !path.split('/').any(|p| matches!(p, "." | ".."))
        && matches!(
            path.split('/').nth(2),
            Some(
                "fs" | "entries"
                    | "branches"
                    | "extensions"
                    | "installations"
                    | "snapshots"
                    | "providers"
                    | "models"
                    | "system"
            )
        )
}
async fn dispatch(app: App, v: V, source: mygo_ports::Source) -> Option<V> {
    let path = v["path"].as_str()?;
    if !permitted(path) {
        return None;
    }
    let mut req = Request::builder()
        .method(v["method"].as_str()?)
        .uri(path)
        .extension(Remote(source));
    if let Some(key) = v["key"].as_str() {
        req = req.header("idempotency-key", key)
    }
    let resp = router(app, false)
        .oneshot(req.body(Body::from(v["body"].as_str()?.to_owned())).ok()?)
        .await
        .ok()?;
    let status = resp.status().as_u16();
    let body = to_bytes(resp.into_body(), 4 << 20).await.ok()?;
    Some(json!({"status":status,"body":serde_json::from_slice::<V>(&body).unwrap_or_default()}))
}
pub async fn proxy(app: App, req: Request) -> Result<Response> {
    if req.headers().contains_key("upgrade") {
        return Err(Forbidden);
    }
    let (id, path) = req
        .uri()
        .path_and_query()
        .ok_or(Invalid)?
        .as_str()
        .strip_prefix("/v1/nodes/")
        .and_then(|p| p.split_once("/proxy/"))
        .ok_or(Invalid)?;
    let id = id.to_owned();
    let path = format!("/{path}");
    if !permitted(&path) {
        return Err(Forbidden);
    }
    if req.method() == "GET"
        && let Some(bid) = path
            .strip_prefix("/v1/branches/")
            .and_then(|p| p.strip_suffix("/events"))
    {
        return events(&app, bid.parse().map_err(|_| Invalid)?, Some(id)).await;
    }
    let mut v = json!({"op":"proxy","path":path,"method":req.method().as_str(),"key":req.headers().get("idempotency-key").and_then(|s|s.to_str().ok())});
    let data = to_bytes(req.into_body(), 262144).await.map_err(|_| Limit)?;
    v["body"] = json!(std::str::from_utf8(&data).map_err(|_| Invalid)?);
    let mut result = app.mesh.request(id, v).await.ok_or(Missing)?;
    let status = axum::http::StatusCode::from_u16(result["status"].as_u64().ok_or(Storage)? as u16)
        .map_err(|_| Storage)?;
    Ok((status, Json(result["body"].take())).into_response())
}
