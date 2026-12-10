use std::{
    io,
    path::{Path, PathBuf},
    pin::Pin,
    time::Duration,
};

use axum::{
    body::{Body, Bytes},
    http::{
        HeaderMap, Request, Uri,
        header::{self, HeaderName, HeaderValue},
    },
};
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use reqwest::{Method, Url};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

use super::{
    Host, HostError, Reply, files,
    live::{
        ByteRing, CommandGuard, CommandPreview, McpGuard, Stream, leading_utf8_continuations,
        trim_trailing_incomplete_utf8,
    },
    streams::{self, Reservation, Resource},
};
use crate::cluster::identity::ResolvedNode;

pub(crate) const BODY_LIMIT: usize = 8 * 1024 * 1024;
const OUTPUT_LIMIT: usize = 1024 * 1024;
const DRAIN_GRACE: Duration = Duration::from_millis(250);

const BODY_LIMIT_HINT: &str = "use stream: true for larger responses";
const MAX_HTTP_ERROR_BYTES: usize = 384;
const MAX_HTTP_TARGET_BYTES: usize = 160;
const MAX_HTTP_CAUSE_DEPTH: usize = 4;

pub(crate) type BoxBodyStream =
    Pin<Box<dyn futures_util::Stream<Item = Result<Bytes, HostError>> + Send>>;
pub(crate) type BoxUploadStream = BoxStream<'static, io::Result<Vec<u8>>>;

pub(crate) struct PreparedHttpResponse {
    pub status: u16,
    content_length: Option<u64>,
    pub headers: Map<String, Value>,
    pub stream: BoxBodyStream,
    pub target: String,
    pub stream_deadline: Option<(tokio::time::Instant, String)>,
}

pub(crate) fn command_output(
    exit_code: Option<i64>,
    signal: Option<i32>,
    timed_out: bool,
    stdout: String,
    stderr: String,
    truncated: bool,
) -> Value {
    Value::Object(Map::from_iter([
        ("exit_code".into(), exit_code.into()),
        ("signal".into(), signal.into()),
        ("timed_out".into(), timed_out.into()),
        ("stdout".into(), stdout.into()),
        ("stderr".into(), stderr.into()),
        ("truncated".into(), truncated.into()),
    ]))
}

pub async fn execute(
    host: &Host,
    op: &str,
    mut args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    if !args.is_object() {
        return Err(format!("{op} expects an options object").into());
    }
    match op {
        "cluster.nodes" => {
            if host.cancel.is_cancelled() {
                return Err("cancelled".into());
            }
            let net = host.app.cluster.net.clone();
            let nodes = host
                .app
                .db
                .call(move |s| crate::cluster::identity::list_cluster_nodes(&s.conn, &net))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            return Ok(Reply::value(Value::Array(nodes)));
        }
        "task.list" | "task.status" | "task.kill" | "task.renew" | "upload.open"
        | "stream.next" | "stream.write" | "stream.finish" | "sleep" => {
            return execute_orchestration(host, op, &args, data).await;
        }
        _ if op.starts_with("vfs.") || op.starts_with("blocks.") => {
            return super::vfs_ops::execute(host, op, args, data).await;
        }
        _ => {}
    }

    let Some(cap) = super::native::resolve_op(op) else {
        return Err(format!("unknown host operation {op}").into());
    };
    if host.cancel.is_cancelled() {
        return Err("cancelled".into());
    }

    let target = {
        let obj = args.as_object_mut().unwrap();
        match obj.remove("node").and_then(|v| match v {
            Value::String(s) => Some(s),
            _ => None,
        }) {
            Some(s) if !s.trim().is_empty() && !s.contains('\0') => s,
            _ => {
                return Err(HostError::coded(
                    "EINVAL",
                    format!("{op} requires a nonempty string 'node' target"),
                ));
            }
        }
    };

    let resolved = host
        .app
        .db
        .call(move |s| {
            Ok(crate::cluster::identity::resolve_node_target(
                &s.conn, &target,
            ))
        })
        .await
        .map_err(|e| HostError::from(e.to_string()))?
        .map_err(|(code, msg)| HostError::coded(code, msg))?;

    match resolved {
        ResolvedNode::Local { name, .. } => {
            super::native::dispatch_local(host, &name, cap, op, args, data).await
        }
        ResolvedNode::Remote(peer) => {
            crate::cluster::cap::execute_remote(host, peer, op, args, data).await
        }
    }
}

async fn execute_orchestration(
    host: &Host,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = async {
            match op {
                "task.list" | "task.status" => {
                    let id = match op {
                        "task.status" => Some(crate::id::ItemId::from_task_id(string(args, "id")?)?),
                        _ => None,
                    };
                    let mut last = host.last_task_query.lock().await;
                    if let Some(at) = *last {
                        tokio::time::sleep_until(at + Duration::from_millis(100)).await;
                    }
                    *last = Some(tokio::time::Instant::now());
                    drop(last);
                    match id {
                        Some(id) => super::status_from_host(host, id).await.map(Reply::value),
                        None => {
                            let bid = host.bid;
                            host.app
                                .db
                                .call(move |s| Ok(super::task_list(s, bid)))
                                .await
                                .map(Reply::value)
                                .map_err(|e| HostError::from(e.to_string()))
                        }
                    }
                }
                "task.kill" => {
                    let id = crate::id::ItemId::from_task_id(string(args, "id")?)?;
                    super::kill_from_host(host, id).await.map(Reply::value)
                }
                "task.renew" => {
                    let id = crate::id::ItemId::from_task_id(string(args, "id")?)?;
                    let raw = args
                        .get("durationSeconds")
                        .and_then(Value::as_u64)
                        .ok_or("durationSeconds must be an integer between 1 and 86400")?;
                    let seconds = u32::try_from(raw)
                        .ok()
                        .filter(|s| (1..=86400).contains(s))
                        .ok_or("durationSeconds must be between 1 and 86400")?;
                    super::renew_from_host(host, id, seconds)
                        .await
                        .map(Reply::value)
                }
                "upload.open" | "stream.next" | "stream.write" | "stream.finish" => {
                    host.streams.execute(op, &args["id"], data).await
                }
                "sleep" => {
                    let ms = args["ms"].as_u64().ok_or("ms must be a nonnegative integer")?;
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                    Ok(Reply::value(Value::Null))
                }
                _ => Err(format!("unknown host operation {op}").into()),
            }
        } => result,
    }
}

pub(crate) async fn execute_ext_op(
    app: &crate::App,
    bid: Option<crate::id::BranchId>,
    op: &str,
    args: &Value,
) -> Result<Reply, HostError> {
    match op {
        "ext.list" => {
            let val = app
                .extensions
                .codemode_list(app, bid)
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(val))
        }
        "ext.describe" => {
            let id = string(args, "id")?;
            let val = app
                .extensions
                .codemode_describe(app, bid, id)
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(val))
        }
        "ext.call" => {
            let id = string(args, "id")?;
            let method = string(args, "method")?;
            let call_args = args
                .get("args")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let val = app
                .extensions
                .codemode_call(app, bid, id, method, call_args)
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(val))
        }
        _ => Err(format!("unknown extension operation {op}").into()),
    }
}

pub(crate) async fn execute_local_ext_cancellable(
    host: &Host,
    op: &str,
    args: &Value,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        res = execute_ext_op(&host.app, Some(host.bid), op, args) => res,
    }
}

pub(crate) async fn execute_local_proc(
    host: &Host,
    node_name: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    // Managed processes must finish their own cancellation and group cleanup.
    Ok(Reply::value(
        command_local(host, node_name, args, data).await?,
    ))
}

pub(crate) async fn execute_local_fs_cancellable(
    host: &Host,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = local_fs(host, op, args, data) => result,
    }
}

pub(crate) async fn execute_local_mcp_cancellable(
    host: &Host,
    node_name: &str,
    op: &str,
    args: Value,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = async {
            let call = McpGuard::start(&host.live, node_name, op, &args);
            crate::mcp::execute(&host.app, host.bid, host.origin, op, args, |phase| {
                call.set_phase(phase);
            })
            .await
            .map_err(Into::into)
        } => result,
    }
}

pub(crate) async fn execute_local_request_cancellable(
    host: &Host,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = local_request(host, op, args, data) => result,
    }
}

async fn local_fs(
    host: &Host,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    match op {
        "fs.read" if files::flag(args, "stream", false)? => {
            let path = files::validate_stream_read(args, data.is_some())?;
            let slot = host.streams.reserve()?;
            let file = files::open_stream_read(&host.app, &path, &host.cancel).await?;
            Ok(Reply::value(json!(
                slot.insert(Resource::Reader(streams::async_reader(file)))
            )))
        }
        "fs.write" if files::flag(args, "stream", false)? => {
            let (path, append) = files::validate_stream_write(args, data.is_some())?;
            let slot = host.streams.reserve()?;
            let file = files::open_stream_write(&host.app, &path, append, &host.cancel).await?;
            Ok(Reply::value(json!(
                slot.insert(Resource::Writer(Box::new(file)))
            )))
        }
        "fs.readDir" => {
            let path = files::path_arg(args, "path")?
                .to_string_lossy()
                .into_owned();
            let slot = host.streams.reserve()?;
            let dir = files::open_read_dir(&host.app, &path, &host.cancel).await?;
            Ok(Reply::value(json!(
                slot.insert(Resource::Directory(Box::new(dir)))
            )))
        }
        _ => files::execute_local(&host.app, &host.cancel, op, args, data).await,
    }
}

fn string<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    args[key]
        .as_str()
        .ok_or_else(|| format!("{key} must be a string"))
}

pub(crate) fn timeout(args: &Value) -> Result<Option<Duration>, String> {
    args.get("timeoutMs")
        .map(|v| {
            v.as_u64()
                .filter(|ms| *ms > 0 && *ms <= 9_007_199_254_740_991)
                .map(Duration::from_millis)
                .ok_or_else(|| "timeoutMs must be a positive safe integer".to_owned())
        })
        .transpose()
}

struct HttpCtx<'a> {
    op: &'a str,
    target: Option<&'a str>,
}

impl<'a> HttpCtx<'a> {
    fn new(op: &'a str, target: Option<&'a str>) -> Self {
        Self { op, target }
    }
    fn err(&self, code: &'static str, stage: &str, detail: &str) -> HostError {
        http_err(code, self.op, stage, self.target, detail, None)
    }
    fn validate(&self, detail: &str) -> HostError {
        self.err("EINVAL", "validate", detail)
    }
    fn redirect(&self, detail: &str) -> HostError {
        self.err("EREDIRECT", "redirect", detail)
    }
}

fn parse_method(ctx: &HttpCtx<'_>, args: &Value) -> Result<Method, HostError> {
    match args.get("method") {
        Some(v) => Method::from_bytes(
            v.as_str()
                .ok_or_else(|| ctx.validate("method must be a string"))?
                .as_bytes(),
        )
        .map_err(|e| ctx.validate(&format!("invalid HTTP method: {e}"))),
        None => Ok(Method::GET),
    }
}

fn parse_req_headers(
    ctx: &HttpCtx<'_>,
    args: &Value,
    skip_sandbox: bool,
) -> Result<Vec<(HeaderName, HeaderValue)>, HostError> {
    let mut out = Vec::new();
    let Some(headers) = args.get("headers") else {
        return Ok(out);
    };
    for (name, value) in headers
        .as_object()
        .ok_or_else(|| ctx.validate("headers must be an object"))?
    {
        if skip_sandbox && name.eq_ignore_ascii_case(crate::extensions::runtime::SANDBOX_HEADER) {
            continue;
        }
        let hname = HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| ctx.validate(&format!("invalid header name: {e}")))?;
        let raw_val = value
            .as_str()
            .ok_or_else(|| ctx.validate("header values must be strings"))?;
        let hval = HeaderValue::from_str(raw_val)
            .map_err(|e| ctx.validate(&format!("invalid header value: {e}")))?;
        out.push((hname, hval));
    }
    Ok(out)
}

fn parse_stream_slot<'a>(
    host: &'a Host,
    op: &str,
    args: &Value,
) -> Result<(bool, Option<Reservation<'a>>), HostError> {
    let stream = match args.get("stream") {
        None => false,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| HttpCtx::new(op, None).validate("stream must be a boolean"))?,
    };
    let slot = stream.then(|| host.streams.reserve()).transpose()?;
    Ok((stream, slot))
}

fn collect_headers(map: &HeaderMap) -> Map<String, Value> {
    let mut headers = Map::new();
    for name in map.keys() {
        let mut values: Vec<_> = map
            .get_all(name)
            .iter()
            .map(|v| Value::String(String::from_utf8_lossy(v.as_bytes()).into_owned()))
            .collect();
        let value = if values.len() == 1 {
            values.remove(0)
        } else {
            Value::Array(values)
        };
        headers.insert(name.as_str().to_owned(), value);
    }
    headers
}

async fn local_request(
    host: &Host,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    let (stream_mode, slot) = parse_stream_slot(host, op, args)?;
    let upload = if let Some(id) = args.get("upload").filter(|v| !v.is_null()) {
        if data.is_some() {
            return Err(http_err(
                "EINVAL",
                op,
                "validate",
                None,
                "cannot pass both upload and body",
                None,
            ));
        }
        let (stream, closed) = host.streams.upload_stream(id, host.cancel.clone()).await?;
        Some((Box::pin(stream) as BoxUploadStream, Some(closed)))
    } else {
        None
    };
    let prep = if op == "http.request" {
        execute_http_prepared(&host.client, args, upload, data, stream_mode).await?
    } else {
        execute_mygo_prepared(&host.app, args, upload, data, stream_mode, true).await?
    };
    deliver_prepared_http(op, prep, slot).await
}

async fn deliver_prepared_http(
    op: &str,
    prep: PreparedHttpResponse,
    slot: Option<Reservation<'_>>,
) -> Result<Reply, HostError> {
    if let Some(slot) = slot {
        let reader = streams::HttpReader {
            stream: prep.stream,
            pending: Bytes::new(),
        };
        let id =
            slot.insert_with_deadline(Resource::Reader(Box::new(reader)), prep.stream_deadline);
        return Ok(Reply::value(json!({
            "status": prep.status,
            "headers": prep.headers,
            "body": id,
        })));
    }
    collect_http_body(op, prep).await
}

pub(crate) async fn execute_http_prepared(
    client: &reqwest::Client,
    args: &Value,
    mut upload: Option<(BoxUploadStream, Option<CancellationToken>)>,
    data: Option<Vec<u8>>,
    stream_mode: bool,
) -> Result<PreparedHttpResponse, HostError> {
    let pre = HttpCtx::new("http.request", None);
    let raw_url = string(args, "url").map_err(|e| pre.validate(&e))?;
    let url = Url::parse(raw_url).map_err(|e| pre.validate(&format!("invalid URL: {e}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(pre.validate("requires an HTTP(S) URL"));
    }
    let initial_target = sanitize_http_url(&url);
    let ctx = HttpCtx::new("http.request", Some(&initial_target));
    let follow_redirects = match args.get("followRedirects") {
        None => false,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| ctx.validate("followRedirects must be a boolean"))?,
    };
    if follow_redirects && upload.is_some() {
        return Err(ctx.validate("followRedirects is not supported with streaming request bodies"));
    }
    let mut req_headers = parse_req_headers(&ctx, args, false)?;
    let duration = timeout(args).map_err(|e| ctx.validate(&e))?;
    let deadline = duration.map(|d| tokio::time::Instant::now() + d);
    let mut current_url = url;
    let mut current_method = parse_method(&ctx, args)?;
    let mut current_body = data.map(Bytes::from);
    let mut redirects = 0u8;
    const MAX_REDIRECTS: u8 = 10;
    let response = loop {
        let hop_target = sanitize_http_url(&current_url);
        let hop_ctx = HttpCtx::new("http.request", Some(&hop_target));
        let mut request = client.request(current_method.clone(), current_url.clone());
        for (name, value) in &req_headers {
            request = request.header(name, value);
        }
        if let Some(at) = deadline {
            let remaining = at.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(hop_ctx.err("ETIMEDOUT", "send", "timed out"));
            }
            request = request.timeout(remaining);
        }
        let mut upload_closed = None;
        if let Some((stream, closed)) = upload.take() {
            request = request.body(reqwest::Body::wrap_stream(stream));
            upload_closed = closed;
        } else if follow_redirects {
            if let Some(body) = &current_body {
                request = request.body(body.clone());
            }
        } else if let Some(body) = current_body.take() {
            request = request.body(body);
        }
        let closed = async {
            match upload_closed {
                Some(closed) => closed.cancelled().await,
                None => std::future::pending().await,
            }
        };
        let resp = tokio::select! {
            biased;
            _ = closed => return Err("upload stopped".into()),
            reply = request.send() => reply.map_err(|e| classify_reqwest_error(e, &hop_target, false))?,
        };
        let status = resp.status();
        if follow_redirects && matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
            let Some(location) = resp.headers().get(header::LOCATION) else {
                break resp;
            };
            let location = location
                .to_str()
                .map_err(|_| hop_ctx.redirect("invalid redirect Location header"))?;
            if redirects >= MAX_REDIRECTS {
                return Err(hop_ctx.redirect(&format!("too many redirects (max {MAX_REDIRECTS})")));
            }
            redirects += 1;
            let next_url = current_url
                .join(location)
                .map_err(|e| hop_ctx.redirect(&format!("invalid redirect URL: {e}")))?;
            if !matches!(next_url.scheme(), "http" | "https") {
                return Err(hop_ctx.redirect("redirect target must be HTTP(S)"));
            }
            if next_url.origin() != current_url.origin() {
                req_headers.retain(|(name, _)| {
                    !matches!(
                        name.as_str(),
                        "authorization" | "proxy-authorization" | "cookie"
                    )
                });
            }
            let drop_body = status.as_u16() == 303
                || (matches!(status.as_u16(), 301 | 302) && current_method == Method::POST);
            if drop_body {
                current_method = Method::GET;
                current_body = None;
                req_headers.retain(|(name, _)| {
                    !matches!(name.as_str(), "content-length" | "content-type")
                });
            }
            current_url = next_url;
            continue;
        }
        break resp;
    };
    let final_target = sanitize_http_url(&current_url);
    let status = response.status().as_u16();
    let content_length = response.content_length();
    if !stream_mode && content_length.is_some_and(|n| n > BODY_LIMIT as u64) {
        return Err(http_too_large("http.request", &final_target));
    }
    let headers = collect_headers(response.headers());
    let stream_target = final_target.clone();
    let stream = Box::pin(
        response
            .bytes_stream()
            .map_err(move |e| classify_reqwest_error(e, &stream_target, true)),
    );
    let stream_deadline = deadline.map(|at| {
        (
            at,
            format_http_message(
                "http.request",
                "body",
                Some(&final_target),
                "timed out",
                None,
            ),
        )
    });
    Ok(PreparedHttpResponse {
        status,
        content_length,
        headers,
        stream,
        target: final_target,
        stream_deadline,
    })
}

pub(crate) async fn execute_mygo_prepared(
    app: &crate::App,
    args: &Value,
    upload: Option<(BoxUploadStream, Option<CancellationToken>)>,
    data: Option<Vec<u8>>,
    stream_mode: bool,
    from_sandbox: bool,
) -> Result<PreparedHttpResponse, HostError> {
    let pre = HttpCtx::new("mygo.request", None);
    let path = string(args, "path").map_err(|e| pre.validate(&e))?;
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.bytes().any(|b| b.is_ascii_control() || b == b' ')
    {
        return Err(pre.validate("requires a relative path starting with '/'"));
    }
    let uri: Uri = path
        .parse()
        .map_err(|e| pre.validate(&format!("invalid path: {e}")))?;
    if uri.scheme().is_some() || uri.authority().is_some() {
        return Err(pre.validate("requires a relative path starting with '/'"));
    }
    let target = sanitize_mygo_path(path);
    let ctx = HttpCtx::new("mygo.request", Some(&target));
    let mut builder = Request::builder().method(parse_method(&ctx, args)?).uri(uri);
    if from_sandbox {
        builder = builder.header(crate::extensions::runtime::SANDBOX_HEADER, "1");
    }
    for (name, value) in parse_req_headers(&ctx, args, true)? {
        if name
            .as_str()
            .eq_ignore_ascii_case(crate::extensions::runtime::SANDBOX_HEADER)
        {
            continue;
        }
        builder = builder.header(name, value);
    }
    let deadline = timeout(args)
        .map_err(|e| ctx.validate(&e))?
        .map(|d| tokio::time::Instant::now() + d);
    let mut upload_closed = None;
    let body = if let Some((stream, closed)) = upload {
        upload_closed = closed;
        Body::from_stream(stream)
    } else if let Some(data) = data {
        Body::from(data)
    } else {
        Body::empty()
    };
    let request = builder
        .body(body)
        .map_err(|e| ctx.validate(&format!("invalid request: {e}")))?;
    let router = app
        .internal_router
        .upgrade()
        .ok_or("internal router stopped")?;
    let closed = async {
        match upload_closed {
            Some(closed) => closed.cancelled().await,
            None => std::future::pending().await,
        }
    };
    let stream_deadline = deadline.map(|at| {
        (
            at,
            format_http_message("mygo.request", "body", Some(&target), "timed out", None),
        )
    });
    let dispatch = async {
        Ok::<_, HostError>(
            router
                .as_ref()
                .clone()
                .oneshot(request)
                .await
                .unwrap_or_else(|e| match e {}),
        )
    };
    let response = tokio::select! {
        biased;
        _ = closed => return Err("upload stopped".into()),
        reply = async {
            match deadline {
                Some(at) => tokio::time::timeout_at(at, dispatch)
                    .await
                    .map_err(|_| ctx.err("ETIMEDOUT", "send", "timed out"))?,
                None => dispatch.await,
            }
        } => reply?,
    };
    let is_sse = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("text/event-stream"))
        });
    if !stream_mode && is_sse {
        return Err(ctx.err(
            "EINVAL",
            "body",
            "text/event-stream responses require stream: true",
        ));
    }
    let content_length = response
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if !stream_mode && content_length.is_some_and(|n| n > BODY_LIMIT as u64) {
        return Err(http_too_large("mygo.request", &target));
    }
    let status = response.status().as_u16();
    let headers = collect_headers(response.headers());
    let stream_target = target.clone();
    let stream = Box::pin(response.into_body().into_data_stream().map_err(move |e| {
        http_err(
            "EHTTP",
            "mygo.request",
            "body",
            Some(&stream_target),
            &e.to_string(),
            None,
        )
    }));
    Ok(PreparedHttpResponse {
        status,
        content_length,
        headers,
        stream,
        target,
        stream_deadline,
    })
}

pub(crate) async fn collect_http_body(
    op: &str,
    mut prep: PreparedHttpResponse,
) -> Result<Reply, HostError> {
    let hint = prep.content_length.unwrap_or(0).min(BODY_LIMIT as u64) as usize;
    let mut data = Vec::with_capacity(hint);
    loop {
        let next = tokio::select! {
            biased;
            _ = async {
                match &prep.stream_deadline {
                    Some((at, _)) => tokio::time::sleep_until(*at).await,
                    None => std::future::pending().await,
                }
            } => {
                let msg = prep.stream_deadline.map_or_else(
                    || format_http_message(op, "body", Some(&prep.target), "timed out", None),
                    |(_, m)| m,
                );
                return Err(HostError::coded("ETIMEDOUT", msg));
            }
            item = prep.stream.next() => item,
        };
        let Some(chunk) = next.transpose()? else {
            break;
        };
        if chunk.len() > BODY_LIMIT - data.len() {
            return Err(http_too_large(op, &prep.target));
        }
        data.extend_from_slice(&chunk);
    }
    Ok(Reply {
        value: json!({"status": prep.status, "headers": prep.headers}),
        data: Some(data.into()),
    })
}

fn truncate_utf8_ellipsis(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let cut = s.floor_char_boundary(max_bytes.saturating_sub(3));
    let mut out = String::with_capacity(cut + 3);
    out.push_str(&s[..cut]);
    out.push('…');
    out
}

fn bound_target(raw: String) -> String {
    if raw.len() <= MAX_HTTP_TARGET_BYTES {
        return raw;
    }
    if let Some(base) = raw.strip_suffix("?[redacted]") {
        let keep = MAX_HTTP_TARGET_BYTES.saturating_sub("…?[redacted]".len());
        let cut = base.floor_char_boundary(keep);
        return format!("{}…?[redacted]", &base[..cut]);
    }
    truncate_utf8_ellipsis(&raw, MAX_HTTP_TARGET_BYTES)
}

fn sanitize_http_url(url: &Url) -> String {
    bound_target(crate::mcp::errors::sanitize_url(url))
}

fn sanitize_mygo_path(path: &str) -> String {
    let without_frag = path.split('#').next().unwrap_or(path);
    match without_frag.split_once('?') {
        Some((base, _)) => bound_target(format!("{base}?[redacted]")),
        None => bound_target(without_frag.to_owned()),
    }
}

pub(crate) fn http_timeout_message(op: &str, stage: &str, args: &Value) -> String {
    let target = if op == "http.request" {
        args.get("url")
            .and_then(Value::as_str)
            .and_then(|s| Url::parse(s).ok())
            .filter(|u| matches!(u.scheme(), "http" | "https"))
            .map(|u| sanitize_http_url(&u))
    } else if op == "mygo.request" {
        args.get("path")
            .and_then(Value::as_str)
            .filter(|p| {
                p.starts_with('/')
                    && !p.starts_with("//")
                    && !p.bytes().any(|b| b.is_ascii_control() || b == b' ')
            })
            .map(sanitize_mygo_path)
    } else {
        None
    };
    format_http_message(op, stage, target.as_deref(), "timed out", None)
}

pub(crate) fn http_validate_error(op: &str, detail: &str) -> HostError {
    http_err("EINVAL", op, "validate", None, detail, None)
}

fn format_http_message(
    op: &str,
    stage: &str,
    target: Option<&str>,
    detail: &str,
    hint: Option<&str>,
) -> String {
    let prefix = match target.filter(|t| !t.is_empty()) {
        Some(target) => format!("{op} [{stage}] {target}: "),
        None => format!("{op} [{stage}]: "),
    };
    let suffix = match hint {
        Some(hint) => format!(" ({hint})"),
        None => String::new(),
    };
    let detail_budget = MAX_HTTP_ERROR_BYTES
        .saturating_sub(prefix.len() + suffix.len())
        .max(32);
    let clean = crate::mcp::errors::sanitize_text(detail, detail_budget);
    let clean = truncate_utf8_ellipsis(&clean, detail_budget);
    format!("{prefix}{clean}{suffix}")
}

fn http_err(
    code: &'static str,
    op: &str,
    stage: &str,
    target: Option<&str>,
    detail: &str,
    hint: Option<&str>,
) -> HostError {
    HostError::coded(code, format_http_message(op, stage, target, detail, hint))
}

fn http_too_large(op: &str, target: &str) -> HostError {
    http_err(
        "EMSGSIZE",
        op,
        "body",
        Some(target),
        &format!("response exceeds {BODY_LIMIT} bytes"),
        Some(BODY_LIMIT_HINT),
    )
}

fn is_generic_wrapper(s: &str) -> bool {
    matches!(
        s,
        "client error (Connect)"
            | "client error (SendRequest)"
            | "error trying to connect"
            | "tcp connect error"
            | "dns error"
    )
}

fn push_dedup_segment(segments: &mut Vec<String>, clean: String) {
    let clean_lower = clean.to_ascii_lowercase();
    if let Some(last) = segments.last_mut() {
        let last_lower = last.to_ascii_lowercase();
        if last_lower.contains(&clean_lower) {
            return;
        }
        if clean_lower.contains(&last_lower) {
            *last = clean;
            return;
        }
    }
    if segments.len() < MAX_HTTP_CAUSE_DEPTH {
        segments.push(clean);
    }
}

fn inspect_io_error(io_err: &io::Error, is_tls: &mut bool, io_kind: &mut Option<io::ErrorKind>) {
    if io_err.kind() != io::ErrorKind::Other || io_kind.is_none() {
        *io_kind = Some(io_err.kind());
    }
    if let Some(inner) = io_err.get_ref() {
        if inner.is::<rustls::Error>() {
            *is_tls = true;
        }
        if let Some(inner_io) = inner.downcast_ref::<io::Error>() {
            inspect_io_error(inner_io, is_tls, io_kind);
        }
    }
}

fn classify_reqwest_error(e: reqwest::Error, target: &str, reading_body: bool) -> HostError {
    let mut is_tls = false;
    let mut io_kind = None;
    let mut segments = Vec::new();
    let mut cur = std::error::Error::source(&e);
    while let Some(err) = cur {
        let next = err.source();
        if err.is::<rustls::Error>() {
            is_tls = true;
        }
        if let Some(io_err) = err.downcast_ref::<io::Error>() {
            inspect_io_error(io_err, &mut is_tls, &mut io_kind);
        }
        let clean = crate::mcp::errors::sanitize_text(&err.to_string(), MAX_HTTP_ERROR_BYTES);
        if !clean.is_empty() && !(next.is_some() && is_generic_wrapper(&clean)) {
            push_dedup_segment(&mut segments, clean);
        }
        cur = next;
    }

    let (code, stage) = if e.is_timeout() {
        let stage = if reading_body {
            "body"
        } else if e.is_dns() {
            "dns"
        } else if is_tls {
            "tls"
        } else if e.is_connect() {
            "connect"
        } else {
            "send"
        };
        ("ETIMEDOUT", stage)
    } else if e.is_dns() {
        ("EDNS", "dns")
    } else if is_tls {
        ("ETLS", "tls")
    } else {
        let io_classified = io_kind.and_then(|kind| match kind {
            io::ErrorKind::ConnectionRefused => Some((
                "ECONNREFUSED",
                if reading_body { "body" } else { "connect" },
            )),
            io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof => Some((
                "ECONNRESET",
                if reading_body {
                    "body"
                } else if e.is_connect() {
                    "connect"
                } else {
                    "send"
                },
            )),
            io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::AddrNotAvailable => {
                Some(("ENETUNREACH", if reading_body { "body" } else { "connect" }))
            }
            _ => None,
        });
        io_classified.unwrap_or_else(|| {
            if e.is_connect() {
                ("ENETUNREACH", "connect")
            } else if e.is_redirect() {
                ("EREDIRECT", "redirect")
            } else if e.is_body() || e.is_decode() || reading_body {
                ("EHTTP", if reading_body { "body" } else { "send" })
            } else if e.is_builder() {
                ("EINVAL", "validate")
            } else {
                ("EHTTP", "send")
            }
        })
    };

    let detail = if !segments.is_empty() {
        segments.join(": ")
    } else if e.is_timeout() {
        "timed out".to_owned()
    } else {
        e.without_url().to_string()
    };
    http_err(code, "http.request", stage, Some(target), &detail, None)
}

pub(crate) fn validate_command(
    app: &crate::App,
    args: &Value,
) -> Result<(String, Vec<String>, PathBuf), String> {
    let program = string(args, "program")?.to_owned();
    let argv = match args.get("args") {
        None => Vec::new(),
        Some(v) => v
            .as_array()
            .ok_or("args must be a string array")?
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or("args must be a string array")
            })
            .collect::<Result<Vec<_>, _>>()?,
    };
    if program.is_empty() || program.contains('\0') || argv.iter().any(|arg| arg.contains('\0')) {
        return Err("invalid program or argument".into());
    }
    let cwd_arg = match args.get("cwd") {
        Some(value) => Some(value.as_str().ok_or("cwd must be a valid path")?),
        None => None,
    };
    let cwd = files::resolve_cwd(app.codemode.home_dir(), cwd_arg).map_err(|e| {
        if e.to_string() == "cwd must be a valid path" {
            e.to_string()
        } else {
            format!("spawn_failed: {e}")
        }
    })?;
    if let Some(env) = args.get("env") {
        for (k, v) in env.as_object().ok_or("env must be an object")? {
            if k.is_empty()
                || k.contains(['=', '\0'])
                || !v.as_str().is_some_and(|s| !s.contains('\0'))
            {
                return Err("invalid environment name or value".into());
            }
        }
    }
    let _ = timeout(args)?;
    Ok((program, argv, cwd))
}

pub(crate) async fn execute_command_validated(
    program: &str,
    argv: &[String],
    cwd: &Path,
    args: &Value,
    stdin: Option<Vec<u8>>,
    cancel: CancellationToken,
    preview: &CommandPreview<'_>,
) -> Result<Value, String> {
    #[cfg(unix)]
    use super::process::execute;
    #[cfg(windows)]
    use super::windows::execute;
    execute(program, argv, cwd, args, stdin, cancel, preview).await
}

struct TempDirCleanup(PathBuf);
impl Drop for TempDirCleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(crate) struct VfsMountGuard {
    vfs_path: String,
    sync_back: bool,
    cleanup: TempDirCleanup,
    baseline: std::collections::BTreeMap<String, [u8; 32]>,
}

/// Optional `vfsMount`: checks out a distributed VFS subtree to a temp directory, sets `MYGO_VFS_MOUNT`,
/// and defaults `cwd` to that directory when omitted. Shared by both local and remote `proc.exec`.
pub(crate) async fn prepare_vfs_mount(
    app: &crate::App,
    args: &Value,
    cwd: &mut PathBuf,
    effective_args: &mut Value,
) -> Result<Option<VfsMountGuard>, String> {
    let vfs_mount = match args.get("vfsMount") {
        Some(Value::String(p)) if !p.trim().is_empty() => Some((p.trim().to_owned(), true)),
        Some(Value::Object(obj)) => {
            let vp = obj
                .get("vfsPath")
                .or_else(|| obj.get("path"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or("vfsMount object requires nonempty vfsPath")?;
            let sb = obj.get("syncBack").and_then(Value::as_bool).unwrap_or(true);
            Some((vp.to_owned(), sb))
        }
        Some(Value::Null) | None => None,
        Some(_) => return Err("vfsMount must be a string path or { vfsPath, syncBack? }".into()),
    };
    let Some((vfs_path, sync_back)) = vfs_mount else {
        return Ok(None);
    };
    let norm = crate::vfs::normalize_path(&vfs_path).map_err(|e| e.to_string())?;
    crate::vfs::ensure_subtree_blobs(app, &norm)
        .await
        .map_err(|e| e.to_string())?;
    let uniq = crate::id::ItemId::new().map_err(|e| e.to_string())?;
    let tmp_dir = std::env::temp_dir().join(format!("mygo-vfsmount-{uniq}"));
    let cleanup = TempDirCleanup(tmp_dir.clone());
    let export_path = norm.clone();
    let exported = app
        .db
        .call(move |s| crate::vfs::collect_tree_for_export(&s.conn, &export_path))
        .await
        .map_err(|e| e.to_string())?;
    let export_dir = tmp_dir.clone();
    let dirs = exported.dirs;
    let files = exported.files;
    let baseline = exported.baseline;
    tokio::task::spawn_blocking(move || {
        crate::vfs::write_exported_tree_to_dir(&export_dir, &dirs, &files)
    })
    .await
    .map_err(|e| format!("vfsMount checkout task failed: {e}"))?
    .map_err(|e| e.to_string())?;
    if args
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_none()
    {
        *cwd = tmp_dir.clone();
    }
    if let Some(obj) = effective_args.as_object_mut() {
        if !obj.get("env").is_some_and(Value::is_object) {
            obj.insert("env".into(), Value::Object(Map::new()));
        }
        if let Some(em) = obj.get_mut("env").and_then(Value::as_object_mut) {
            em.insert("MYGO_VFS_MOUNT".into(), json!(tmp_dir.to_string_lossy()));
        }
    }
    Ok(Some(VfsMountGuard {
        vfs_path: norm,
        sync_back,
        cleanup,
        baseline,
    }))
}

pub(crate) async fn finalize_vfs_mount(
    app: &crate::App,
    mount_ctx: Option<VfsMountGuard>,
    out: &mut Value,
    host_bid: Option<crate::id::BranchId>,
) -> Result<(), String> {
    let Some(VfsMountGuard {
        vfs_path,
        sync_back,
        cleanup,
        baseline,
    }) = mount_ctx
    else {
        return Ok(());
    };
    let interrupted = out
        .get("timed_out")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || out.get("signal").is_some_and(|v| !v.is_null());
    if sync_back && interrupted {
        if let Some(obj) = out.as_object_mut() {
            obj.insert(
                "vfs_sync".into(),
                json!({ "written": 0, "deleted": 0, "skipped": 0, "skipped_reason": "command_interrupted" }),
            );
        }
    } else if sync_back {
        let sync_dir = cleanup.0.clone();
        let scan = tokio::task::spawn_blocking(move || {
            crate::vfs::scan_local_dir_for_sync(&sync_dir, &baseline)
        })
        .await
        .map_err(|e| format!("vfsMount sync-back scan failed: {e}"))?
        .map_err(|e| e.to_string())?;
        let art_id = crate::vfs::artifact_block_id_for_path(&vfs_path);
        let vp_evt = vfs_path.clone();
        let report = app
            .db
            .write(
                move |tx| {
                    let rep = crate::vfs::apply_scanned_sync_back(tx, &vfs_path, scan)?;
                    if (rep.written > 0 || rep.deleted > 0)
                        && let Some(bid) = host_bid
                    {
                        if let Some(blk_id) = art_id
                            && let Ok(blk) = crate::blocks::get_block(tx.conn, blk_id)
                        {
                            let chash = crate::blocks::list_comments(tx.conn, blk_id, Some("open"))
                                .map(|c| crate::blocks::comments_fingerprint(&c))
                                .unwrap_or_default();
                            let _ = crate::codemode::vfs_ops::record_observation(
                                tx,
                                bid,
                                "block",
                                blk_id.as_str(),
                                &blk.content_hash,
                                &chash,
                            );
                        }
                        if vfs_path.starts_with("/skills")
                            && let Ok(skills) = crate::vfs::list_skills(tx.conn)
                        {
                            let fp = crate::vfs::skills_catalog_fingerprint(&skills);
                            let _ = crate::codemode::vfs_ops::record_observation(
                                tx,
                                bid,
                                "skills_catalog",
                                "",
                                &fp,
                                "",
                            );
                        }
                    }
                    Ok(rep)
                },
                move |s, rep| {
                    if rep.written > 0 || rep.deleted > 0 {
                        s.publish_global(
                            "vfs.updated",
                            json!({ "path": &vp_evt, "op": "sync_back", "written": rep.written, "deleted": rep.deleted }),
                        );
                        if let Some(bid_art) = art_id {
                            s.publish_global("block.updated", json!({ "block_id": bid_art }));
                        }
                        if vp_evt.starts_with("/skills") {
                            s.publish_global("skills.updated", json!({ "path": &vp_evt }));
                        }
                    }
                    Ok(rep)
                },
            )
            .await
            .map_err(|e| e.to_string())?;
        if let Some(obj) = out.as_object_mut() {
            obj.insert(
                "vfs_sync".into(),
                serde_json::to_value(&report).unwrap_or(Value::Null),
            );
        }
    }
    drop(cleanup);
    Ok(())
}

async fn command_local(
    host: &Host,
    node_name: &str,
    args: &Value,
    stdin: Option<Vec<u8>>,
) -> Result<Value, String> {
    let (program, argv, mut cwd) = validate_command(&host.app, args)?;
    let mut effective_args = args.clone();
    let mount_ctx = prepare_vfs_mount(&host.app, args, &mut cwd, &mut effective_args).await?;

    let guard = CommandGuard::start(&host.live, node_name, &program, cwd.to_str());
    let preview = CommandPreview::Local(&guard);
    let mut out = execute_command_validated(
        &program,
        &argv,
        &cwd,
        &effective_args,
        stdin,
        host.cancel.clone(),
        &preview,
    )
    .await?;

    finalize_vfs_mount(&host.app, mount_ctx, &mut out, Some(host.bid)).await?;
    Ok(out)
}

pub(crate) fn program_not_found_error(program: &str, error: &io::Error) -> String {
    let hint = if program.bytes().any(|b| {
        b.is_ascii_whitespace() || matches!(b, b'|' | b'&' | b';' | b'>' | b'<' | b'$' | b'`')
    }) {
        " (proc.exec does not invoke a shell; pass arguments as an array or run sh/bash/cmd.exe explicitly)"
    } else {
        ""
    };
    format!("program_not_found: {program}: {error}{hint}")
}

pub(super) async fn drain(
    mut reader: impl AsyncRead + Unpin,
    finished: &CancellationToken,
    preview: Option<(&CommandPreview<'_>, Stream)>,
) -> io::Result<(String, bool)> {
    const HEAD_LIMIT: usize = 256 * 1024;
    const TAIL_LIMIT: usize = OUTPUT_LIMIT - HEAD_LIMIT;
    let deadline = async {
        finished.cancelled().await;
        tokio::time::sleep(DRAIN_GRACE).await;
    };
    tokio::pin!(deadline);
    let mut head = Vec::new();
    let mut tail = ByteRing::<TAIL_LIMIT>::default();
    let mut timed_out_drain = false;
    let mut chunk = vec![0u8; 8192];
    loop {
        let n = tokio::select! {
            biased;
            _ = &mut deadline => { timed_out_drain = true; break; }
            n = reader.read(&mut chunk) => n?,
        };
        if n == 0 {
            break;
        }
        if let Some((command, stream)) = &preview {
            command.append(stream, &chunk[..n]);
        }
        let mut slice = &chunk[..n];
        if head.len() < HEAD_LIMIT {
            let take = slice.len().min(HEAD_LIMIT - head.len());
            head.extend_from_slice(&slice[..take]);
            slice = &slice[take..];
        }
        if !slice.is_empty() {
            tail.push(slice);
        }
    }
    let mut dropped = tail.dropped();
    if dropped == 0 {
        head.extend(tail.into_vec());
        let text = String::from_utf8(head)
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
        return Ok((text, timed_out_drain));
    }
    let tail_bytes = tail.make_contiguous();
    let skip_tail = leading_utf8_continuations(tail_bytes);
    dropped = dropped.saturating_add(skip_tail as u64);
    let head_end = trim_trailing_incomplete_utf8(&head);
    dropped = dropped.saturating_add((head.len() - head_end) as u64);
    let out = format!(
        "{}\n... [truncated {dropped} bytes] ...\n{}",
        String::from_utf8_lossy(&head[..head_end]),
        String::from_utf8_lossy(&tail_bytes[skip_tail..])
    );
    Ok((out, true))
}
