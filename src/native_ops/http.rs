use super::internal::{dispatch_internal, internal_request};
use super::streams::{Reservation, Resource};
use super::{
    BODY_LIMIT, BODY_LIMIT_HINT, BoxUploadStream, CapabilityContext, HostError,
    MAX_HTTP_CAUSE_DEPTH, MAX_HTTP_ERROR_BYTES, MAX_HTTP_TARGET_BYTES, PreparedHttpResponse, Reply,
    streams, string, timeout,
};
use axum::{
    body::{Body, Bytes},
    http::{
        HeaderMap,
        header::{self, HeaderName, HeaderValue},
    },
};
use futures_util::{StreamExt, TryStreamExt};

use reqwest::{Method, Url};
use serde_json::{Map, Value, json};
use std::io;
use tokio_util::sync::CancellationToken;

pub(super) struct HttpCtx<'a> {
    op: &'a str,
    target: Option<&'a str>,
}

impl<'a> HttpCtx<'a> {
    pub(super) fn new(op: &'a str, target: Option<&'a str>) -> Self {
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

pub(super) fn parse_method(ctx: &HttpCtx<'_>, args: &Value) -> Result<Method, HostError> {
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
) -> Result<Vec<(HeaderName, HeaderValue)>, HostError> {
    let mut out = Vec::new();
    let Some(headers) = args.get("headers") else {
        return Ok(out);
    };
    for (name, value) in headers
        .as_object()
        .ok_or_else(|| ctx.validate("headers must be an object"))?
    {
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
    host: &'a CapabilityContext,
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

pub(super) async fn local_request(
    host: &CapabilityContext,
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
        execute_http_prepared(&host.app.native.client, args, upload, data, stream_mode).await?
    } else {
        execute_mygo_prepared(
            &host.app,
            crate::principal::MediaPrincipal(crate::principal::task_media(host.origin)),
            args,
            upload,
            data,
            stream_mode,
        )
        .await?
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
    let mut req_headers = parse_req_headers(&ctx, args)?;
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
    principal: crate::principal::MediaPrincipal,
    args: &Value,
    upload: Option<(BoxUploadStream, Option<CancellationToken>)>,
    data: Option<Vec<u8>>,
    stream_mode: bool,
) -> Result<PreparedHttpResponse, HostError> {
    let pre = HttpCtx::new("mygo.request", None);
    let path = string(args, "path").map_err(|e| pre.validate(&e))?;
    let target = sanitize_mygo_path(path);
    let ctx = HttpCtx::new("mygo.request", Some(&target));
    let mut builder =
        internal_request(path, parse_method(&ctx, args)?, principal).map_err(|e| {
            if e.0 == axum::http::StatusCode::BAD_REQUEST {
                pre.validate(&e.1)
            } else {
                HostError::coded("EACCES", e.1)
            }
        })?;
    for (name, value) in parse_req_headers(&ctx, args)? {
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
        dispatch_internal(app, request)
            .await
            .map_err(|e| HostError::from(e.1))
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
    bound_target(crate::redact::sanitize_url(url))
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
    let clean = crate::redact::sanitize_text(detail, detail_budget);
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
        let clean = crate::redact::sanitize_text(&err.to_string(), MAX_HTTP_ERROR_BYTES);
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

pub(crate) fn is_read_method(op: &str, args: &Value) -> Result<bool, HostError> {
    Ok(matches!(
        parse_method(&HttpCtx::new(op, None), args)?,
        Method::GET | Method::HEAD
    ))
}
