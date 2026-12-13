use crate::api::http::{ApiResult, Query};
use crate::{Error, daemon::App};
use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeFsRawQuery {
    path: String,
}

pub(crate) async fn read_node_fs_raw(
    State(app): State<App>,
    Path(target): Path<String>,
    Query(q): Query<NodeFsRawQuery>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let file = app.engine.read_host_node_file(&target, &q.path).await?;
    let (file, hash) = tokio::task::spawn_blocking(move || {
        let hash = blake3::hash(&file.bytes);
        (file, hash)
    })
    .await
    .map_err(|e| Error::internal(e.to_string()))?;
    let mime = file.mime.clone();
    let etag = format!("\"{}\"", &hash.to_hex()[..16]);
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|p| p.trim() == etag))
    {
        return Ok((
            StatusCode::NOT_MODIFIED,
            [
                (header::ETAG, HeaderValue::from_str(&etag).unwrap()),
                (
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("private, max-age=60"),
                ),
            ],
        )
            .into_response());
    }
    let mut res = Response::new(Body::from(axum::body::Bytes::from_owner(file)));
    *res.status_mut() = StatusCode::OK;
    if let Ok(v) = HeaderValue::from_str(&mime) {
        res.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    if let Ok(v) = HeaderValue::from_str(&etag) {
        res.headers_mut().insert(header::ETAG, v);
    }
    res.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=60"),
    );
    res.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    Ok(res)
}
