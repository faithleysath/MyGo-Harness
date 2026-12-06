use std::time::Duration;

use axum::{
    Router,
    body::Bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{any, get},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use serde_json::{Map, Value, json};

use crate::{App, Error, Result};

use super::registry::{load_extension, validate_ext_id, validate_file_path};

const ROUTE_TIMEOUT: Duration = Duration::from_secs(30);

pub fn routes() -> Router<App> {
    Router::new()
        .route("/ext/{ext_id}/api", any(handle_ext_api_root))
        .route("/ext/{ext_id}/api/{*rest}", any(handle_ext_api))
        .route("/ext/{ext_id}/ui", get(handle_ext_ui_root))
        .route("/ext/{ext_id}/ui/", get(handle_ext_ui_root))
        .route("/ext/{ext_id}/ui/{*path}", get(handle_ext_ui))
}

async fn handle_ext_api_root(
    State(app): State<App>,
    Path(ext_id): Path<String>,
    req: Request,
) -> Result<Response> {
    dispatch_ext_api(app, ext_id, String::new(), req).await
}

async fn handle_ext_api(
    State(app): State<App>,
    Path((ext_id, rest)): Path<(String, String)>,
    req: Request,
) -> Result<Response> {
    dispatch_ext_api(app, ext_id, rest, req).await
}

async fn dispatch_ext_api(
    app: App,
    ext_id: String,
    rest: String,
    req: Request,
) -> Result<Response> {
    validate_ext_id(&ext_id)?;
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let eid = ext_id.clone();
    let ext = app
        .db
        .call(move |s| load_extension(&s.conn, &eid, &ceiling))
        .await?
        .ok_or_else(|| Error(StatusCode::NOT_FOUND, "extension not found".into()))?;

    if !ext.is_trusted() {
        return Err(Error::forbidden(format!(
            "extension {ext_id} is not trusted ({:?})",
            ext.trust_status
        )));
    }
    if !ext.has_perm("http.routes") {
        return Err(Error::forbidden(format!(
            "extension {ext_id} lacks http.routes permission"
        )));
    }
    if ext.manifest.entry.routes.is_none() {
        return Err(Error(
            StatusCode::NOT_FOUND,
            format!("extension {ext_id} defines no HTTP routes"),
        ));
    }

    let method = req.method().as_str().to_owned();
    let query_str = req.uri().query().unwrap_or("").to_owned();
    let mut query_map = Map::new();
    for (k, v) in form_urlencoded::parse(query_str.as_bytes()) {
        query_map.insert(k.into_owned(), Value::String(v.into_owned()));
    }
    let mut hdrs_map = Map::new();
    for (k, v) in req.headers() {
        let name = k.as_str().to_ascii_lowercase();
        // Never leak Authorization header into untrusted extension scripts
        if name == "authorization" || name == "cookie" {
            continue;
        }
        if let Ok(s) = v.to_str() {
            hdrs_map.insert(name, Value::String(s.to_owned()));
        }
    }
    let body_bytes: Bytes = axum::body::to_bytes(req.into_body(), 4 * 1024 * 1024)
        .await
        .map_err(|e| Error::bad(format!("failed to read request body: {e}")))?;
    let body_val = if body_bytes.is_empty() {
        Value::Null
    } else if let Ok(v) = serde_json::from_slice::<Value>(&body_bytes) {
        v
    } else if let Ok(s) = std::str::from_utf8(&body_bytes) {
        Value::String(s.to_owned())
    } else {
        json!({ "base64": BASE64_STANDARD.encode(&body_bytes) })
    };

    let req_obj = json!({
        "method": method,
        "path": format!("/{rest}"),
        "query": Value::Object(query_map),
        "raw_query": query_str,
        "headers": Value::Object(hdrs_map),
        "body": body_val,
        "node_id": app.cluster.net.local_node_id(),
    });

    let res = app
        .extensions
        .runner
        .call_route(&app, &ext, req_obj, ROUTE_TIMEOUT)
        .await?;

    // Check for SSE response format: { sse: true, events: [{ event?, data, id? }] }
    if res.get("sse").and_then(Value::as_bool) == Some(true) {
        let mut buf = String::new();
        if let Some(events) = res.get("events").and_then(Value::as_array) {
            for ev in events {
                if let Some(id) = ev.get("id").and_then(Value::as_str) {
                    buf.push_str(&format!("id: {id}\n"));
                }
                if let Some(name) = ev.get("event").and_then(Value::as_str) {
                    buf.push_str(&format!("event: {name}\n"));
                }
                let data_str = match ev.get("data") {
                    Some(Value::String(s)) => s.clone(),
                    Some(v) => v.to_string(),
                    None => String::new(),
                };
                for line in data_str.split('\n') {
                    buf.push_str(&format!("data: {line}\n"));
                }
                buf.push('\n');
            }
        }
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
            .header(header::CACHE_CONTROL, "no-cache")
            .body(axum::body::Body::from(buf))
            .unwrap());
    }

    // Standard HTTP response object: { status?, headers?, body? } or plain JSON value
    let (status_code, resp_headers, body_payload) =
        if let Some(obj) = res.as_object()
            && (obj.contains_key("status") || obj.contains_key("body") || obj.contains_key("headers"))
        {
            let st = obj
                .get("status")
                .and_then(Value::as_u64)
                .and_then(|n| u16::try_from(n).ok())
                .and_then(|c| StatusCode::from_u16(c).ok())
                .unwrap_or(StatusCode::OK);
            let hdrs = obj.get("headers").and_then(Value::as_object).cloned();
            let b = obj.get("body").cloned().unwrap_or(Value::Null);
            (st, hdrs, b)
        } else {
            (StatusCode::OK, None, res)
        };

    let mut builder = Response::builder().status(status_code);
    let mut has_ct = false;
    if let Some(hdrs) = resp_headers {
        for (k, v) in hdrs {
            if k.eq_ignore_ascii_case("content-type") {
                has_ct = true;
            }
            if let (Ok(hn), Some(vs)) = (HeaderName::from_bytes(k.as_bytes()), v.as_str())
                && let Ok(hv) = HeaderValue::from_str(vs)
            {
                builder = builder.header(hn, hv);
            }
        }
    }

    let bytes: Vec<u8> = match body_payload {
        Value::Null => Vec::new(),
        Value::String(s) => {
            if !has_ct {
                builder = builder.header(header::CONTENT_TYPE, "text/plain; charset=utf-8");
            }
            s.into_bytes()
        }
        Value::Object(ref m) if m.len() == 1 && m.get("base64").and_then(Value::as_str).is_some() => {
            if !has_ct {
                builder = builder.header(header::CONTENT_TYPE, "application/octet-stream");
            }
            BASE64_STANDARD
                .decode(m["base64"].as_str().unwrap())
                .map_err(|e| Error::internal(format!("invalid base64 in extension response: {e}")))?
        }
        other => {
            if !has_ct {
                builder = builder.header(header::CONTENT_TYPE, "application/json; charset=utf-8");
            }
            serde_json::to_vec(&other).unwrap_or_default()
        }
    };

    Ok(builder
        .body(axum::body::Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()))
}

async fn handle_ext_ui_root(
    State(app): State<App>,
    Path(ext_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response> {
    serve_ext_ui(app, ext_id, String::new(), headers).await
}

async fn handle_ext_ui(
    State(app): State<App>,
    Path((ext_id, path)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response> {
    serve_ext_ui(app, ext_id, path, headers).await
}

fn mime_for_path(path: &str) -> &'static str {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".html") || lower.ends_with(".htm") {
        "text/html; charset=utf-8"
    } else if lower.ends_with(".js") || lower.ends_with(".mjs") {
        "application/javascript; charset=utf-8"
    } else if lower.ends_with(".css") {
        "text/css; charset=utf-8"
    } else if lower.ends_with(".json") {
        "application/json; charset=utf-8"
    } else if lower.ends_with(".svg") {
        "image/svg+xml"
    } else if lower.ends_with(".png") {
        "image/png"
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".webp") {
        "image/webp"
    } else {
        "application/octet-stream"
    }
}

fn inject_importmap_and_meta(html: &str, ext_id: &str) -> String {
    let has_importmap = html.to_ascii_lowercase().contains("type=\"importmap\"")
        || html.to_ascii_lowercase().contains("type='importmap'");
    let mut inject = String::new();
    let ext_id_json = serde_json::to_string(ext_id).unwrap_or_else(|_| "\"\"".into());
    inject.push_str(&format!(
        "<script>window.__MYGO_EXT_ID__={ext_id_json};</script>"
    ));
    if !has_importmap {
        // Relative `./__mygo_sdk/...` works identically on local `/` and via `/nodes/{id}/api/ext/{ext}/ui/`.
        inject.push_str(
            r#"<script type="importmap">{"imports":{"preact":"./__mygo_sdk/preact.mjs","preact/hooks":"./__mygo_sdk/preact.mjs","mygo/preact":"./__mygo_sdk/preact.mjs","mygo/sdk":"./__mygo_sdk/sdk.mjs"}}</script>"#,
        );
    }
    if let Some(pos) = html.to_ascii_lowercase().find("<head>") {
        let idx = pos + "<head>".len();
        let mut out = String::with_capacity(html.len() + inject.len());
        out.push_str(&html[..idx]);
        out.push_str(&inject);
        out.push_str(&html[idx..]);
        out
    } else if let Some(pos) = html.to_ascii_lowercase().find("<head ")
        && let Some(end) = html[pos..].find('>')
    {
        let idx = pos + end + 1;
        let mut out = String::with_capacity(html.len() + inject.len());
        out.push_str(&html[..idx]);
        out.push_str(&inject);
        out.push_str(&html[idx..]);
        out
    } else {
        format!("{inject}{html}")
    }
}

async fn serve_ext_ui(
    app: App,
    ext_id: String,
    req_path: String,
    headers: HeaderMap,
) -> Result<Response> {
    validate_ext_id(&ext_id)?;

    // Serve offline embedded Preact & MyGo SDK directly under `/ext/{id}/ui/__mygo_sdk/*`
    // so relative importmap paths work behind any `/nodes/{node_id}/api` proxy prefix.
    if req_path == "__mygo_sdk/preact.mjs" || req_path.ends_with("/__mygo_sdk/preact.mjs") {
        return Ok(crate::webui::serve_ext_sdk_preact(&headers));
    }
    if req_path == "__mygo_sdk/sdk.mjs" || req_path.ends_with("/__mygo_sdk/sdk.mjs") {
        return Ok(crate::webui::serve_ext_sdk_host(&headers));
    }

    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let eid = ext_id.clone();
    let ext = app
        .db
        .call(move |s| load_extension(&s.conn, &eid, &ceiling))
        .await?
        .ok_or_else(|| Error(StatusCode::NOT_FOUND, "extension not found".into()))?;

    if !ext.is_trusted() {
        return Err(Error::forbidden(format!(
            "extension {ext_id} is not trusted ({:?})",
            ext.trust_status
        )));
    }
    if !ext.has_perm("ui.panel") {
        return Err(Error::forbidden(format!(
            "extension {ext_id} lacks ui.panel permission"
        )));
    }

    let rel = req_path.trim_start_matches('/');
    let resolved_path = if rel.is_empty() {
        ext.manifest
            .entry
            .ui
            .clone()
            .unwrap_or_else(|| "ui/index.html".into())
    } else if ext.files.contains_key(rel) {
        rel.to_owned()
    } else {
        // Also try under `ui/<rel>` if caller requested `/ext/{id}/ui/app.js`
        let prefixed = format!("ui/{rel}");
        if ext.files.contains_key(&prefixed) {
            prefixed
        } else {
            rel.to_owned()
        }
    };
    validate_file_path(&resolved_path)?;

    let etag_val = format!("\"{}:{}\"", &ext.content_hash[..16.min(ext.content_hash.len())], resolved_path);
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|p| p.trim() == etag_val))
    {
        return Ok((
            StatusCode::NOT_MODIFIED,
            [
                (header::ETAG, HeaderValue::from_str(&etag_val).unwrap()),
                (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
            ],
        )
            .into_response());
    }

    let content_type = mime_for_path(&resolved_path);
    let body_bytes = if content_type.starts_with("text/html") {
        let html = ext
            .file_utf8(&resolved_path)
            .ok_or_else(|| Error(StatusCode::NOT_FOUND, "UI file not found".into()))?;
        inject_importmap_and_meta(&html, &ext_id).into_bytes()
    } else {
        ext.files
            .get(&resolved_path)
            .cloned()
            .ok_or_else(|| Error(StatusCode::NOT_FOUND, "UI file not found".into()))?
    };

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::ETAG, etag_val)
        .body(axum::body::Body::from(body_bytes))
        .unwrap())
}
