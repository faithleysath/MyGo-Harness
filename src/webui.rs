use std::sync::OnceLock;

use axum::{
    Router,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};

struct Asset {
    content_type: &'static str,
    gzipped: bool,
    body: &'static [u8],
    hash: u64,
    etag: OnceLock<(String, HeaderValue)>,
}

const fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    let mut i = 0;
    while i < bytes.len() {
        hash ^= bytes[i] as u64;
        hash = hash.wrapping_mul(0x100000001b3);
        i += 1;
    }
    hash
}

impl Asset {
    const fn new(content_type: &'static str, gzipped: bool, body: &'static [u8]) -> Self {
        Self {
            content_type,
            gzipped,
            body,
            hash: fnv1a_64(body),
            etag: OnceLock::new(),
        }
    }

    fn etag(&self) -> (&str, &HeaderValue) {
        let (tag, value) = self.etag.get_or_init(|| {
            let tag = format!("\"{:016x}\"", self.hash);
            let value = HeaderValue::from_str(&tag).expect("hex ETag header");
            (tag, value)
        });
        (tag.as_str(), value)
    }

    fn serve(&'static self, headers: &HeaderMap) -> Response {
        let (tag, header_val) = self.etag();
        if headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.split(',').any(|part| part.trim() == tag))
        {
            return (
                StatusCode::NOT_MODIFIED,
                [
                    (header::ETAG, header_val.clone()),
                    (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
                ],
            )
                .into_response();
        }
        let mut resp = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, self.content_type)
            .header(header::CACHE_CONTROL, "no-cache")
            .header(header::ETAG, header_val.clone());
        if self.gzipped {
            resp = resp.header(header::CONTENT_ENCODING, "gzip");
        }
        resp.body(axum::body::Body::from(self.body)).unwrap()
    }
}

static INDEX_HTML: Asset = Asset::new(
    "text/html; charset=utf-8",
    false,
    include_bytes!("webui/index.html"),
);
static APP_JS_GZ: Asset = Asset::new(
    "application/javascript; charset=utf-8",
    true,
    include_bytes!("webui/app.js.gz"),
);
static APP_CSS_GZ: Asset = Asset::new(
    "text/css; charset=utf-8",
    true,
    include_bytes!("webui/app.css.gz"),
);
static EXT_SDK_PREACT_GZ: Asset = Asset::new(
    "application/javascript; charset=utf-8",
    true,
    include_bytes!("webui/ext-sdk-preact.mjs.gz"),
);
static EXT_SDK_HOST_GZ: Asset = Asset::new(
    "application/javascript; charset=utf-8",
    true,
    include_bytes!("webui/ext-sdk-sdk.mjs.gz"),
);

fn serve_cors_asset(asset: &'static Asset, headers: &HeaderMap) -> Response {
    let mut resp = asset.serve(headers);
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    resp
}

pub fn serve_ext_sdk_preact(headers: &HeaderMap) -> Response {
    serve_cors_asset(&EXT_SDK_PREACT_GZ, headers)
}

pub fn serve_ext_sdk_host(headers: &HeaderMap) -> Response {
    serve_cors_asset(&EXT_SDK_HOST_GZ, headers)
}

async fn node_index(uri: axum::http::Uri, headers: HeaderMap) -> Response {
    let node = uri
        .path()
        .strip_prefix("/nodes/")
        .unwrap_or("")
        .trim_end_matches('/');
    if !crate::cluster::crypto::is_valid_node_id(node) {
        return StatusCode::NOT_FOUND.into_response();
    }
    // The browser holds this daemon's credentials. Only data requests are proxied to the node.
    INDEX_HTML.serve(&headers)
}

pub fn asset_routes() -> Router {
    Router::new()
        .route(
            "/ui/app.js",
            get(|headers: HeaderMap| async move { APP_JS_GZ.serve(&headers) }),
        )
        .route(
            "/ui/app.css",
            get(|headers: HeaderMap| async move { APP_CSS_GZ.serve(&headers) }),
        )
        .route(
            "/ui/ext-sdk/preact.mjs",
            get(|headers: HeaderMap| async move { serve_ext_sdk_preact(&headers) }),
        )
        .route(
            "/ui/ext-sdk/sdk.mjs",
            get(|headers: HeaderMap| async move { serve_ext_sdk_host(&headers) }),
        )
}

pub fn routes() -> Router {
    Router::new()
        .route(
            "/",
            get(|headers: HeaderMap| async move { INDEX_HTML.serve(&headers) }),
        )
        .route("/nodes/{node_id}", get(node_index))
        .route("/nodes/{node_id}/", get(node_index))
        .merge(asset_routes())
}
