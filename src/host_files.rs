use crate::{App, Error, Query, Result};
use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use tokio::io::AsyncReadExt;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeFsRawQuery {
    path: String,
}

/// Reads a bounded file directly from the local or a remote cluster node's host filesystem
/// while strictly enforcing `LocalCapCeiling` and cluster `fs` ACLs. Never writes bytes to SQLite.
pub struct HostFile {
    pub mime: String,
    pub bytes: Vec<u8>,
    _capacity: tokio::sync::SemaphorePermit<'static>,
}
impl AsRef<[u8]> for HostFile {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

pub async fn read_host_node_file(app: &App, target: &str, path: &str) -> Result<HostFile> {
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);
    static BYTES: tokio::sync::Semaphore =
        tokio::sync::Semaphore::const_new(2 * crate::blobs::MAX_BLOB_BYTES);
    let busy = |_| {
        Error::new(
            StatusCode::TOO_MANY_REQUESTS,
            "host file read capacity exhausted".into(),
        )
    };
    let ctx = crate::delegation::checked_current(app).await?;
    ctx.require_cap(crate::cluster::gov::CapPrimitive::Fs)?;
    let _slot = SLOTS.try_acquire().map_err(busy)?;
    let target = target.trim();
    let path = path.trim();
    if target.is_empty() || path.is_empty() || path.contains('\0') {
        return Err(Error::bad("target and path are required"));
    }
    let ceiling = app.cluster.local.ceiling.clone();
    let target_owned = target.to_owned();
    let resolved_peer = app
        .db
        .call(move |s| {
            let local = crate::cluster::identity::load_local_node(&s.conn)?;
            if target_owned.eq_ignore_ascii_case("local")
                || target_owned.eq_ignore_ascii_case("self")
                || target_owned == local.node_id
            {
                if !ceiling.allowed_provide.fs {
                    return Err(Error::forbidden(
                        "local filesystem read disabled by node capability ceiling",
                    ));
                }
                return Ok(None);
            }
            use crate::cluster::identity::{ResolvedNode, resolve_node_target};
            if ctx.is_remote() && !target_owned.eq_ignore_ascii_case(&local.name) {
                return Err(Error::forbidden(
                    "multi-hop node filesystem access is not allowed",
                ));
            }
            let peer = match resolve_node_target(&s.conn, &target_owned) {
                Ok(ResolvedNode::Local { .. }) => return Ok(None),
                Ok(ResolvedNode::Remote(_)) if ctx.is_remote() => {
                    return Err(Error::forbidden(
                        "multi-hop node filesystem access is not allowed",
                    ));
                }
                Ok(ResolvedNode::Remote(p)) => p,
                Err(("ENODEAMBIGUOUS", msg)) => return Err(Error::conflict(msg)),
                Err(("ENODENOTFOUND", msg)) => return Err(Error::not_found(msg)),
                Err((_, msg)) => return Err(Error::internal(msg)),
            };
            let Some(target_gov) = crate::cluster::gov::load_gov_node(&s.conn, &peer.node_id)?
            else {
                return Err(Error::forbidden(
                    "target node is not admitted in governance",
                ));
            };
            if !target_gov.is_active() {
                return Err(Error::forbidden("target node is revoked or expired"));
            }
            let self_acl = crate::cluster::gov::self_effective_acl(&s.conn, &ceiling)?;
            let eff = crate::cluster::gov::effective_remote_capabilities(
                &self_acl,
                &target_gov.acl,
                &local.node_id,
                &peer.node_id,
                &crate::cluster::gov::LocalCapCeiling::default(),
            );
            if !eff.fs {
                return Err(Error::forbidden(
                    "remote filesystem read denied by cluster ACL",
                ));
            }
            Ok(Some(peer))
        })
        .await?;

    let capacity;
    let bytes = match resolved_peer {
        None => {
            let mut file =
                mygo_host::files::open_stream_read(app.native.home_dir(), path, &app.stopping)
                    .await
                    .map_err(|e| match e.code() {
                        Some("ENOENT") => Error::not_found(e.message().to_owned()),
                        Some("EACCES" | "EPERM") => Error::forbidden(e.message().to_owned()),
                        _ => Error::bad(e.message().to_owned()),
                    })?;
            let max_bytes = crate::blobs::MAX_BLOB_BYTES;
            let len = file.metadata().await?.len();
            if len > max_bytes as u64 {
                return Err(Error::bad("host file exceeds maximum preview size"));
            }
            capacity = BYTES.try_acquire_many(len as u32).map_err(busy)?;
            let mut buf = vec![0; len as usize];
            file.read_exact(&mut buf)
                .await
                .map_err(|e| Error::conflict(format!("file changed or could not be read: {e}")))?;
            if file.read(&mut [0]).await? != 0 {
                return Err(Error::conflict("file grew during read"));
            }
            buf
        }
        Some(peer) => {
            capacity = BYTES
                .try_acquire_many(crate::blobs::MAX_BLOB_BYTES as u32)
                .map_err(busy)?;
            crate::cluster::cap::read_remote_fs_bytes(
                app,
                &peer,
                path,
                crate::blobs::MAX_BLOB_BYTES,
            )
            .await
            .map_err(|e| match e.code() {
                Some("ENOENT") => Error::not_found(e.message().to_owned()),
                Some("EACCES" | "EPERM") => Error::forbidden(e.message().to_owned()),
                Some("ENODEUNREACH") => {
                    Error::new(StatusCode::SERVICE_UNAVAILABLE, e.message().to_owned())
                }
                _ => Error::bad(e.message().to_owned()),
            })?
        }
    };
    let mime = crate::mime_types::guess_mime(path).to_owned();
    Ok(HostFile {
        mime,
        bytes,
        _capacity: capacity,
    })
}

pub(crate) async fn read_node_fs_raw(
    State(app): State<App>,
    Path(target): Path<String>,
    Query(q): Query<NodeFsRawQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let file = read_host_node_file(&app, &target, &q.path).await?;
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
