use super::CapabilityContext;
use crate::{Capabilities, Error, InternalBody, MediaActor};
use http::{Method, Request, StatusCode, Uri, header, request::Builder};
use mygo_host::http::{
    BoxUploadStream, HttpCtx, PreparedHttpResponse, collect_headers, deliver_prepared_http,
    execute_http_prepared, http_too_large, http_validate_error, parse_method, parse_req_headers,
    sanitize_mygo_path,
};
use mygo_host::streams::Reservation;
use mygo_host::{string, timeout};
use mygo_tools::limits::BODY_LIMIT;
use mygo_tools::{HostError, Reply};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

fn internal_request(path: &str, method: Method) -> crate::Result<Builder> {
    let uri: Uri = path
        .parse()
        .map_err(|_| Error::bad("invalid mygo.request path"))?;
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.bytes().any(|b| b.is_ascii_control() || b == b' ')
        || uri.scheme().is_some()
        || uri.authority().is_some()
    {
        return Err(Error::bad(
            "mygo.request requires a relative path starting with '/'",
        ));
    }
    Ok(Request::builder()
        .method(method)
        .uri(uri)
        .extension((*crate::delegation::current()?).clone()))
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

pub(super) async fn local_request(
    services: &Capabilities,
    host: &CapabilityContext,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    let (stream_mode, slot) = parse_stream_slot(host, op, args)?;
    let upload = if let Some(id) = args.get("upload").filter(|v| !v.is_null()) {
        if data.is_some() {
            return Err(http_validate_error(op, "cannot pass both upload and body"));
        }
        let (stream, closed) = host.streams.upload_stream(id, host.cancel.clone()).await?;
        Some((Box::pin(stream) as BoxUploadStream, Some(closed)))
    } else {
        None
    };
    let prep = services
        .prepare_http(
            op,
            MediaActor::Task(host.origin),
            args,
            upload,
            data,
            stream_mode,
        )
        .await?;
    deliver_prepared_http(op, prep, slot).await
}

impl Capabilities {
    pub async fn prepare_http(
        &self,
        op: &str,
        caller: MediaActor<'_>,
        args: &Value,
        upload: Option<(BoxUploadStream, Option<CancellationToken>)>,
        data: Option<Vec<u8>>,
        stream_mode: bool,
    ) -> Result<PreparedHttpResponse, HostError> {
        if op == "http.request" {
            return execute_http_prepared(&self.native.client, args, upload, data, stream_mode)
                .await;
        }
        if op != "mygo.request" {
            return Err("unsupported HTTP operation".into());
        }
        let pre = HttpCtx::new("mygo.request", None);
        let path = string(args, "path").map_err(|e| pre.validate(&e))?;
        let target = sanitize_mygo_path(path);
        let ctx = HttpCtx::new("mygo.request", Some(&target));
        let mut builder = internal_request(path, parse_method(&ctx, args)?).map_err(|e| {
            if e.0 == StatusCode::BAD_REQUEST {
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
            InternalBody::Upload(stream)
        } else if let Some(data) = data {
            InternalBody::Bytes(data)
        } else {
            InternalBody::Empty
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
        let stream_deadline = deadline.map(|at| (at, ctx.body_timeout()));
        let dispatch = async {
            self.internal
                .upgrade()
                .ok_or("internal router stopped")?
                .dispatch(request, caller, target.clone())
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
        let stream = response.into_body();
        Ok(PreparedHttpResponse {
            status,
            content_length,
            headers,
            stream,
            target,
            stream_deadline,
        })
    }
}
