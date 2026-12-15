use crate::{Engine, Error, Result};
use http::StatusCode;
use tokio::io::AsyncReadExt;
/// Reads a bounded file directly from the local or a remote cluster node's host filesystem
/// while strictly enforcing `LocalCapCeiling` and target `fs` permissions. Never writes bytes to SQLite.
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

impl Engine {
    pub async fn read_host_node_file(&self, target: &str, path: &str) -> Result<HostFile> {
        static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);
        static BYTES: tokio::sync::Semaphore =
            tokio::sync::Semaphore::const_new(2 * mygo_types::MAX_BLOB_BYTES);
        let busy = |_| {
            Error::new(
                StatusCode::TOO_MANY_REQUESTS,
                "host file read capacity exhausted".into(),
            )
        };
        let host = self.capabilities();
        let ctx = host.checked_current().await?;
        ctx.require_cap(mygo_tools::CapPrimitive::Fs)?;
        let _slot = SLOTS.try_acquire().map_err(busy)?;
        let target = target.trim();
        let path = path.trim();
        if target.is_empty() || path.is_empty() || path.contains('\0') {
            return Err(Error::bad("target and path are required"));
        }
        let ceiling = host.local.ceiling.clone();
        let resolved_peer = self
            .db()
            .resolve_host_file_peer(target.to_owned(), ctx, ceiling)
            .await?;

        let capacity;
        let bytes = match resolved_peer {
            None => {
                let mut file =
                    mygo_host::files::open_stream_read(host.home_dir(), path, &self.stopping)
                        .await
                        .map_err(|e| match e.code() {
                            Some("ENOENT") => Error::not_found(e.message().to_owned()),
                            Some("EACCES" | "EPERM") => Error::forbidden(e.message().to_owned()),
                            _ => Error::bad(e.message().to_owned()),
                        })?;
                let max_bytes = mygo_types::MAX_BLOB_BYTES;
                let len = file.metadata().await?.len();
                if len > max_bytes as u64 {
                    return Err(Error::bad("host file exceeds maximum preview size"));
                }
                capacity = BYTES.try_acquire_many(len as u32).map_err(busy)?;
                let mut buf = vec![0; len as usize];
                file.read_exact(&mut buf).await.map_err(|e| {
                    Error::conflict(format!("file changed or could not be read: {e}"))
                })?;
                if file.read(&mut [0]).await? != 0 {
                    return Err(Error::conflict("file grew during read"));
                }
                buf
            }
            Some(peer) => {
                capacity = BYTES
                    .try_acquire_many(mygo_types::MAX_BLOB_BYTES as u32)
                    .map_err(busy)?;
                host.nodes
                    .read_remote_file(&peer, path, mygo_types::MAX_BLOB_BYTES, &self.stopping)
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
        let mime = mygo_state::mime_types::guess_mime(path).to_owned();
        Ok(HostFile {
            mime,
            bytes,
            _capacity: capacity,
        })
    }
}
