use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Query as Params, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{MethodFilter, on},
};
use futures_util::StreamExt;
use mygo_state::{Collection, Command as C, Error, Ledger, Query as Q};
use serde_json::{Value as V, json};
use std::{collections::BTreeSet, sync::Arc};
use subtle::ConstantTimeEq;

pub(crate) mod channel;
mod web;
const SPEC: &str = include_str!("openapi.json");
#[derive(Clone, Copy)]
enum Route {
    Ticket,
    Upgrade,
    Asset,
    Govern,
    Proxy,
    Mcp,
    Context,
    Extensions,
    Notes,
    Actions,
    Events,
    Runs,
    Catalog(Collection),
    Read(Q),
    Write(C),
    Upload,
    Blob,
    Doctor,
    Docs,
    Spec,
    Runtime,
    WebTicket,
    WebSession,
}
use Route::*;
const ROUTES: &[(&str, &str, Route)] = &[
    ("GET", "/v1/cluster/status", Govern),
    ("GET", "/v1/cluster/members", Govern),
    ("POST", "/v1/cluster/create", Govern),
    ("POST", "/v1/cluster/join", Govern),
    ("POST", "/v1/cluster/grant", Govern),
    ("POST", "/v1/cluster/revoke", Govern),
    ("POST", "/v1/cluster/vault", Govern),
    ("GET", "/v1/nodes/{nid}/proxy/{*path}", Proxy),
    ("POST", "/v1/nodes/{nid}/proxy/{*path}", Proxy),
    ("DELETE", "/v1/nodes/{nid}/proxy/{*path}", Proxy),
    ("PUT", "/v1/nodes/{nid}/proxy/{*path}", Proxy),
    ("PATCH", "/v1/nodes/{nid}/proxy/{*path}", Proxy),
    ("GET", "/v1/mcp/servers", Mcp),
    ("POST", "/v1/mcp/{id}/oauth/start", Mcp),
    ("POST", "/v1/mcp/{id}/oauth/callback", Mcp),
    ("POST", "/v1/mcp/{id}/oauth/revoke", Mcp),
    ("GET", "/v1/extensions", Extensions),
    ("GET", "/v1/extensions/{id}/assets/{*path}", Asset),
    ("POST", "/v1/nodes/{nid}/channel/ticket", Ticket),
    ("GET", "/v1/nodes/{nid}/channel", Upgrade),
    (
        "PUT",
        "/v1/installations/{kind}/{subject_id}",
        Write(C::Install),
    ),
    ("GET", "/v1/entries/{id}/annotations", Notes),
    ("POST", "/v1/entries/{id}/annotations", Write(C::Call)),
    (
        "PATCH",
        "/v1/entries/{id}/annotations/{cid}",
        Write(C::Call),
    ),
    (
        "DELETE",
        "/v1/entries/{id}/annotations/{cid}",
        Write(C::Call),
    ),
    ("GET", "/v1/entries/{id}/context", Context),
    ("GET", "/v1/entries/{id}/actions", Actions),
    ("GET", "/v1/branches/{id}/events", Events),
    ("GET", "/v1/branches/{id}/runs", Runs),
    ("GET", "/v1/providers", Catalog(Collection::Providers)),
    ("POST", "/v1/providers", Catalog(Collection::Providers)),
    ("PUT", "/v1/providers", Catalog(Collection::Providers)),
    ("DELETE", "/v1/providers", Catalog(Collection::Providers)),
    ("GET", "/v1/models", Catalog(Collection::Models)),
    ("POST", "/v1/models", Catalog(Collection::Models)),
    ("PUT", "/v1/models", Catalog(Collection::Models)),
    ("DELETE", "/v1/models", Catalog(Collection::Models)),
    ("PUT", "/v1/secrets", Catalog(Collection::Secrets)),
    ("DELETE", "/v1/secrets", Catalog(Collection::Secrets)),
    ("GET", "/v1/fs", Read(Q::Read)),
    ("PUT", "/v1/fs", Write(C::Write)),
    ("DELETE", "/v1/fs", Write(C::Delete)),
    ("POST", "/v1/fs/mkdir", Write(C::Mkdir)),
    ("POST", "/v1/fs/mv", Write(C::Move)),
    ("POST", "/v1/fs/cp", Write(C::Copy)),
    ("POST", "/v1/fs/glob", Read(Q::Glob)),
    ("GET", "/v1/fs/list", Read(Q::List)),
    ("GET", "/v1/fs/stat", Read(Q::Stat)),
    ("GET", "/v1/entries/{id}", Read(Q::Entry)),
    ("GET", "/v1/entries/{id}/revisions", Read(Q::Revisions)),
    ("POST", "/v1/entries/{id}/call", Write(C::Call)),
    ("GET", "/v1/branches/{id}/records", Read(Q::Records)),
    ("GET", "/v1/branches/{id}/inbox", Read(Q::Inbox)),
    ("GET", "/v1/snapshots", Read(Q::Snapshots)),
    ("POST", "/v1/snapshots", Write(C::Snapshot)),
    ("POST", "/v1/uploads", Upload),
    ("GET", "/v1/blobs/{hash}", Blob),
    ("GET", "/v1/system/status", Read(Q::Status)),
    ("GET", "/v1/system/doctor", Doctor),
    ("GET", "/docs", Docs),
    ("GET", "/openapi.json", Spec),
    ("GET", "/_runtime", Runtime),
    ("POST", "/_webui/ticket", WebTicket),
    ("POST", "/_webui/session", WebSession),
];

pub fn mismatch() -> u64 {
    let Ok(v) = serde_json::from_str::<V>(SPEC) else {
        return 1;
    };
    let Some(paths) = v["paths"].as_object() else {
        return 1;
    };
    let mut actual = BTreeSet::new();
    for (p, item) in paths {
        let Some(item) = item.as_object() else {
            return 1;
        };
        for m in item.keys() {
            actual.insert((m.to_uppercase(), p.as_str()));
        }
    }
    let expected = ROUTES
        .iter()
        .map(|(m, p, _)| (m.to_string(), *p))
        .collect::<BTreeSet<_>>();
    (expected.symmetric_difference(&actual).count() + ROUTES.len() - expected.len()) as u64
}
#[derive(Clone)]
pub struct App {
    pub web: Arc<web::Access>,
    pub tickets: channel::Tickets,
    pub mesh: Arc<mygo_mesh::Mesh>,
    pub engine: Arc<mygo_engine::Engine>,
    pub db: Ledger,
    pub runtime: Arc<V>,
}
impl App {
    async fn errors(&self) -> Result<u64, Error> {
        Ok(self.db.doctor().await? + mismatch())
    }
}
pub fn router(app: App, ipc: bool) -> Router {
    let mut r = Router::new();
    for &(method, path, route) in ROUTES {
        if ipc != matches!(route, Runtime | WebTicket) {
            continue;
        }
        let filter = match method {
            "GET" => MethodFilter::GET,
            "POST" => MethodFilter::POST,
            "PUT" => MethodFilter::PUT,
            "PATCH" => MethodFilter::PATCH,
            "DELETE" => MethodFilter::DELETE,
            _ => unreachable!(),
        };
        r = r.route(
            path,
            on(
                filter,
                move |State(app): State<App>, req: Request| async move {
                    let Ok(result) = tokio::time::timeout(
                        std::time::Duration::from_secs(60),
                        handle(app, route, req),
                    )
                    .await
                    else {
                        return StatusCode::REQUEST_TIMEOUT.into_response();
                    };
                    match result {
                        Ok(resp) => resp,
                        Err(e) => {
                            let status = match e {
                                Error::Invalid => StatusCode::BAD_REQUEST,
                                Error::Conflict | Error::DeliveryUnknown => StatusCode::CONFLICT,
                                Error::Forbidden => StatusCode::FORBIDDEN,
                                Error::Missing => StatusCode::NOT_FOUND,
                                Error::Limit => StatusCode::PAYLOAD_TOO_LARGE,
                                _ => StatusCode::INTERNAL_SERVER_ERROR,
                            };
                            (status, Json(json!({"error":format!("{e:?}")}))).into_response()
                        }
                    }
                },
            ),
        );
    }
    if !ipc {
        use axum::routing::get;
        r=r.route("/",get(|State(app):State<App>|async move{
            let listener=app.runtime["listen"].as_str().unwrap_or_default();
            let mut random=[0;16];
            if getrandom::fill(&mut random).is_err(){return StatusCode::INTERNAL_SERVER_ERROR.into_response()}
            // srcdoc inherits this policy. Authorize inline artifact scripts without enabling arbitrary host scripts.
            let nonce=mygo_foundation::hex_encode(&random);
            let policy=format!("default-src 'self'; script-src 'self' 'nonce-{nonce}' 'wasm-unsafe-eval'; worker-src blob:; connect-src 'self' ws://{listener}; style-src 'self' 'unsafe-inline'; img-src 'self' blob: data:; media-src data:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'; object-src 'none'");
            let html=include_str!("webui/index.html").replace("<script ",&format!("<script nonce=\"{nonce}\" "));
            ([(header::CONTENT_SECURITY_POLICY,policy),(header::CACHE_CONTROL,"no-store".into())],axum::response::Html(html)).into_response()
        }));
        for (path, mime, data) in [
            (
                "/app.js",
                "text/javascript",
                include_bytes!("webui/app.js.gz").as_slice(),
            ),
            (
                "/app.css",
                "text/css",
                include_bytes!("webui/app.css.gz").as_slice(),
            ),
        ] {
            r = r.route(
                path,
                get(move || async move {
                    (
                        [
                            (header::CONTENT_TYPE, mime),
                            (header::CONTENT_ENCODING, "gzip"),
                        ],
                        data,
                    )
                }),
            );
        }
    }
    r.with_state(app)
}
fn one<'a>(h: &'a HeaderMap, k: &str) -> Option<&'a str> {
    let mut all = h.get_all(k).iter();
    let val = all.next()?.to_str().ok()?;
    all.next().is_none().then_some(val)
}
async fn handle(app: App, route: Route, req: Request) -> Result<Response, Error> {
    use Error::*;
    let h = req.headers();
    match route {
        Runtime => {
            return Ok((
                [(header::CACHE_CONTROL, "no-store")],
                Json((*app.runtime).clone()),
            )
                .into_response());
        }
        Docs => {
            return Ok(
                axum::response::Html("<a href='/openapi.json'>MyGo API (OpenAPI)</a>")
                    .into_response(),
            );
        }
        Spec => return Ok(([(header::CONTENT_TYPE, "application/json")], SPEC).into_response()),
        _ => (),
    }
    let source = req
        .extensions()
        .get::<crate::cluster::Remote>()
        .map(|r| r.0.clone());
    let remote = source.is_some();
    if matches!(route, Upgrade | Ticket | WebTicket | WebSession) && remote {
        return Err(Forbidden);
    }
    if matches!(route, WebTicket | WebSession) {
        return web::exchange(&app, route, req).await;
    }
    if matches!(route, Upgrade) {
        return channel::upgrade(app, req).await;
    }
    let asset = req
        .uri()
        .path()
        .split_once("/assets/")
        .map(|(_, s)| s.to_owned());
    if remote {
        if matches!(route, Govern | Proxy | Mcp | Catalog(Collection::Secrets)) {
            return Err(Forbidden);
        }
    } else {
        let auth = one(h, "authorization")
            .and_then(|s| s.strip_prefix("Bearer "))
            .ok_or(Forbidden)?;
        let expected = app.runtime["token"].as_str().ok_or(Storage)?;
        if !bool::from(auth.as_bytes().ct_eq(expected.as_bytes())) && !app.web.accepts(auth) {
            return Ok((
                StatusCode::FORBIDDEN,
                [("www-authenticate", "Bearer")],
                Json(json!({"error":"Forbidden"})),
            )
                .into_response());
        }
    }
    if matches!(route, Proxy) {
        return crate::cluster::proxy(app, req).await;
    }
    static IN_FLIGHT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(64);
    let _permit = IN_FLIGHT.try_acquire().map_err(|_| Limit)?;
    let body_key = matches!(route, Write(C::Call)) && !h.contains_key("idempotency-key");
    let mut key = if matches!(route, Write(_) | Upload) && !body_key {
        let key = one(h, "idempotency-key").ok_or(Invalid)?;
        if key.len() > 128 || key.is_empty() || !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Invalid);
        }
        key.to_string()
    } else {
        String::new()
    };
    if matches!(route, Upload) {
        let len = one(h, "content-length")
            .and_then(|s| s.parse().ok())
            .ok_or(Invalid)?;
        let mut upload = app.db.begin_upload(len).await?;
        let mut stream = req.into_body().into_data_stream();
        while let Some(chunk) = stream.next().await {
            for data in chunk.map_err(|_| Invalid)?.chunks(65536) {
                upload.push(data.to_vec()).await?;
            }
        }
        return Ok(Json(upload.finish(key).await?).into_response());
    }
    let method = req.method().to_string();
    let (target, sub, cid) = {
        let mut parts = req.uri().path().split('/').skip(3).map(str::to_owned);
        (parts.next(), parts.next(), parts.next())
    };
    let mut args: V = if req.method() == "GET" || req.method() == "HEAD" {
        let Params(p) =
            Params::<std::collections::BTreeMap<String, String>>::try_from_uri(req.uri())
                .map_err(|_| Invalid)?;
        json!(p)
    } else {
        let data = to_bytes(req.into_body(), 262144).await.map_err(|_| Limit)?;
        serde_json::from_slice(&data).map_err(|_| Invalid)?
    };
    if !args.is_object() {
        return Err(Invalid);
    }
    if matches!(route, Write(C::Call)) {
        if let Some(id) = args.as_object_mut().ok_or(Invalid)?.remove("commandId") {
            let value = id.as_str().ok_or(Invalid)?;
            if !body_key && key != value {
                return Err(Invalid);
            }
            key = value.to_owned();
        }
        if key.is_empty() || key.len() > 128 || !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Invalid);
        }
    }
    if matches!(route, Govern) {
        return Ok(
            Json(crate::cluster::govern(&app, target.ok_or(Invalid)?, args).await?).into_response(),
        );
    }
    if matches!(route, Mcp) {
        return Ok(
            Json(crate::mcp::handle(&app, target.ok_or(Invalid)?, cid, args).await?)
                .into_response(),
        );
    }
    if remote && args["node"].as_str().is_some_and(|n| n != "local") {
        return Err(Forbidden);
    }
    if matches!(route, Write(C::Call))
        && matches!(args["action"].as_str(), Some("start" | "pause" | "stop"))
        && let Some(node) = args["node"]
            .as_str()
            .filter(|n| *n != "local")
            .map(str::to_owned)
    {
        if node != app.mesh.id {
            return Ok(Json(
                crate::cluster::remote_call(&app, &node, &target.ok_or(Invalid)?, args, key)
                    .await?,
            )
            .into_response());
        }
        args["node"] = json!("local");
    }
    if matches!(route, Write(C::Install)) {
        args["kind"] = json!(target);
        args["subjectId"] = json!(sub);
    }
    if matches!(route, Write(C::Call)) && sub.as_deref() == Some("annotations") {
        args["action"] = json!(match method.as_str() {
            "POST" => "annotations.add",
            "PATCH" => "annotations.update",
            "DELETE" => "annotations.remove",
            _ => return Err(Invalid),
        });
        args["commentId"] = json!(cid);
    }
    if let Catalog(kind) = route {
        if matches!(kind, Collection::Providers) && matches!(method.as_str(), "PUT" | "POST") {
            args["baseUrl"] = json!(
                mygo_drivers::native::endpoint(args["baseUrl"].as_str().ok_or(Invalid)?)
                    .ok_or(Invalid)?
            );
        }
        return Ok(Json(app.db.catalog(kind, method, args).await?).into_response());
    }
    args.as_object_mut().unwrap().remove("id");
    if matches!(
        route,
        Context
            | Notes
            | Actions
            | Runs
            | Events
            | Read(Q::Entry | Q::Revisions | Q::Records | Q::Inbox)
            | Write(C::Call)
    ) {
        args["id"] = json!(target);
    }
    let id = || {
        args["id"]
            .as_str()
            .ok_or(Invalid)?
            .parse::<mygo_foundation::id::EntryId>()
            .map_err(|_| Invalid)
    };
    let disk = match route {
        Read(Q::Read) => Some("read"),
        Read(Q::Stat) => Some("stat"),
        Read(Q::List) => Some("list"),
        Write(C::Write) => Some("write"),
        Write(C::Delete) => Some("rm"),
        Write(C::Mkdir) => Some("mkdir"),
        Write(C::Copy) => Some("cp"),
        Write(C::Move) => Some("mv"),
        _ => None,
    };
    if let Some(op) = disk
        && let Some((mut v, data)) = app
            .engine
            .routed(
                source.as_ref(),
                remote,
                op,
                &args,
                args["text"].as_str().map(str::as_bytes),
            )
            .await?
    {
        if let Some(bytes) = data {
            v["text"] = json!(String::from_utf8(bytes).map_err(|_| Invalid)?)
        }
        return Ok(Json(v).into_response());
    }
    let out = match route {
        Extensions => match args["entry"].as_str() {
            Some(id) => {
                app.db
                    .view_package(id.parse().map_err(|_| Invalid)?)
                    .await?
            }
            None => app.db.extensions().await?,
        },
        Notes => app.db.annotations(id()?).await?,
        Context => {
            app.engine
                .context(
                    format!("mygo://{}", id()?),
                    source.unwrap_or_else(|| mygo_ports::Source::local(&app.mesh.id)),
                )
                .await?
        }
        Actions => app.engine.actions(id()?).await?,
        Runs => app.db.runs(id()?).await?,
        Write(C::Call) => {
            app.engine
                .call_from(
                    id()?,
                    args,
                    key,
                    source.unwrap_or_else(|| mygo_ports::Source::local(&app.mesh.id)),
                )
                .await?
        }
        Events => {
            return crate::cluster::events(&app, id()?, args["node"].as_str().map(str::to_owned))
                .await;
        }
        Read(q) => app.db.query(q, args).await?,
        Write(C::Delete) => app.engine.delete(args, key).await?,
        Write(c) => app.db.execute(c, args, key).await?,
        Doctor => json!({"errors":app.errors().await?}),
        Ticket => return channel::issue(&app, target.ok_or(Invalid)?, args),
        Asset | Blob => {
            if matches!(route, Asset) {
                let file = app
                    .db
                    .asset(
                        target.ok_or(Invalid)?,
                        asset.ok_or(Invalid)?,
                        args["revision"].as_str().ok_or(Invalid)?.into(),
                    )
                    .await?;
                args = json!({"owner_kind":"revision","owner_id":file["revision"],"hash":file["hash"],"slot":"0"});
            } else {
                args["hash"] = json!(target)
            }
            let reader = app.db.reader(args).await?;
            let stream = futures_util::stream::try_unfold(reader, |mut r| async move {
                let chunk = r
                    .next_chunk()
                    .await
                    .map_err(|_| std::io::Error::other("media read"))?;
                Ok::<_, std::io::Error>(chunk.map(|c| (c, r)))
            });
            return Ok((
                [
                    (header::CONTENT_TYPE, "application/octet-stream"),
                    (header::CACHE_CONTROL, "no-store"),
                ],
                Body::from_stream(stream),
            )
                .into_response());
        }
        _ => return Err(Invalid),
    };
    Ok(Json(out).into_response())
}
