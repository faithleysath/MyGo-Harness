use rustix::{
    fs::{AtFlags, FileType, Mode, statat, unlinkat},
    net::{self, AddressFamily, SocketAddrUnix, SocketType},
    process::{geteuid, umask},
};
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::io::{Read, Write};
use std::{
    env, fs, io,
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    sync::Arc,
};
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::{os::unix::net::UnixStream, time::Duration};
use tokio::net::UnixListener;

pub const RUNTIME_PATH: &str = "/_runtime";

#[derive(serde::Serialize, serde::Deserialize)]
pub struct RuntimeInfo {
    pub pid: u32,
    pub listen: SocketAddr,
    pub token: String,
    #[serde(default)]
    pub p2p_port: Option<u16>,
    #[serde(default = "default_p2p_port")]
    pub p2p_default_port: u16,
}

fn default_p2p_port() -> u16 {
    crate::cluster::DEFAULT_P2P_PORT
}

pub fn runtime_route(
    listen: SocketAddr,
    token: Arc<str>,
    net: Arc<crate::cluster::net::ClusterNet>,
) -> axum::Router {
    axum::Router::new().route(
        RUNTIME_PATH,
        axum::routing::get(move || {
            let token = token.clone();
            let net = net.clone();
            async move {
                (
                    [(axum::http::header::CACHE_CONTROL, "no-store")],
                    crate::Json(RuntimeInfo {
                        pid: std::process::id(),
                        listen,
                        token: token.to_string(),
                        p2p_port: net.bound_p2p_port(),
                        p2p_default_port: net.default_p2p_port(),
                    }),
                )
            }
        }),
    )
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) fn query_json<T: serde::de::DeserializeOwned>(
    path: &Path,
    route: &str,
) -> io::Result<Option<T>> {
    let mut stream = UnixStream::connect(path)?;
    let timeout = Some(Duration::from_secs(2));
    stream.set_read_timeout(timeout)?;
    stream.set_write_timeout(timeout)?;
    write!(
        stream,
        "GET {route} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )?;
    let mut buf = Vec::new();
    (&stream).take(65_536).read_to_end(&mut buf)?;
    let Some(split) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "malformed HTTP response",
        ));
    };
    let head = std::str::from_utf8(&buf[..split])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let status = head.lines().next().unwrap_or_default();
    if !(status.starts_with("HTTP/1.0 200") || status.starts_with("HTTP/1.1 200")) {
        return Ok(None);
    }
    let value: T = serde_json::from_slice(&buf[split + 4..]).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid daemon response for {route}"),
        )
    })?;
    Ok(Some(value))
}

#[cfg(target_os = "macos")]
pub(crate) fn call_json<T: serde::de::DeserializeOwned>(
    path: &Path,
    method: &str,
    route: &str,
    body: Option<&serde_json::Value>,
    timeout: Duration,
) -> io::Result<Option<T>> {
    let mut stream = UnixStream::connect(path)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    let payload = body
        .map(|v| serde_json::to_vec(v).map_err(|e| io::Error::other(e.to_string())))
        .transpose()?;
    if let Some(bytes) = payload.as_deref() {
        write!(
            stream,
            "{method} {route} HTTP/1.0\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            bytes.len()
        )?;
        stream.write_all(bytes)?;
    } else {
        write!(
            stream,
            "{method} {route} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )?;
    }
    let mut buf = Vec::new();
    (&stream).take(262_144).read_to_end(&mut buf)?;
    let Some(split) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "malformed HTTP response",
        ));
    };
    let head = std::str::from_utf8(&buf[..split])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let status_line = head.lines().next().unwrap_or_default();
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_bytes = &buf[split + 4..];
    if code == 204 {
        return Ok(None);
    }
    if !(200..300).contains(&code) {
        let msg = serde_json::from_slice::<serde_json::Value>(body_bytes)
            .ok()
            .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(str::to_owned))
            .unwrap_or_else(|| format!("daemon returned HTTP {code} for {method} {route}"));
        return Err(io::Error::other(msg));
    }
    let value: T = serde_json::from_slice(body_bytes).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid daemon response for {route}: {e}"),
        )
    })?;
    Ok(Some(value))
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub fn query_runtime(path: &Path) -> io::Result<Option<RuntimeInfo>> {
    query_json(path, RUNTIME_PATH)
}

fn runtime_dir(uid: u32) -> io::Result<PathBuf> {
    let dir = env::temp_dir().join(format!("mygo-{uid}"));
    match fs::DirBuilder::new().mode(0o700).create(&dir) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
        result => result?,
    }
    Ok(dir)
}

pub fn default_path() -> io::Result<PathBuf> {
    let uid = geteuid().as_raw();
    let dir = runtime_dir(uid)?;
    let meta = fs::symlink_metadata(&dir)?;
    if !dir.is_absolute() || !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "{} must be a private runtime directory owned by the current user",
                dir.display()
            ),
        ));
    }
    Ok(dir.join("mygo.sock"))
}

pub struct SocketFile {
    pub path: PathBuf,
    metadata: fs::Metadata,
}

fn lock_directory(path: &Path) -> io::Result<fs::File> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let dir = fs::File::open(parent)?;
    dir.try_lock().map_err(|e| {
        let err = io::Error::from(e);
        io::Error::new(
            err.kind(),
            format!(
                "lock socket directory {}: {err}; retry after the other operation completes",
                parent.display()
            ),
        )
    })?;
    Ok(dir)
}

fn remove_socket(dir: &fs::File, path: &Path, expected: &fs::Metadata) -> io::Result<()> {
    // Anchor inspection and unlink to the locked directory even if its path gets renamed.
    // A sticky directory (e.g. /tmp) protects our entry from other unprivileged users.
    let parent = dir.metadata()?;
    let uid = geteuid().as_raw();
    if (parent.uid() != uid && parent.uid() != 0)
        || (parent.mode() & 0o022 != 0 && parent.mode() & 0o1000 == 0)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "cannot safely remove a socket from this directory",
        ));
    }
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("missing socket name"))?;
    let current = statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
    if FileType::from_raw_mode(current.st_mode) != FileType::Socket
        || current.st_uid != uid
        || current.st_dev as u64 != expected.dev()
        || current.st_ino as u64 != expected.ino()
    {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "socket changed before removal",
        ));
    }
    Ok(unlinkat(dir, name, AtFlags::empty())?)
}

fn clear_stale(path: &Path, dir: &fs::File) -> io::Result<()> {
    let meta = match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        result => result?,
    };
    if !meta.file_type().is_socket() || meta.uid() != geteuid().as_raw() {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "refusing to remove a non-socket or a socket owned by another user",
        ));
    }
    let probe = net::socket(AddressFamily::UNIX, SocketType::STREAM, None)?;
    rustix::io::ioctl_fionbio(&probe, true)?;
    match net::connect(&probe, &SocketAddrUnix::new(path)?) {
        Err(rustix::io::Errno::NOENT) => return Ok(()),
        Err(rustix::io::Errno::CONNREFUSED) => (),
        Ok(()) | Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INPROGRESS) => {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "another listener is using this socket; choose --unix-socket <PATH> or --no-unix-socket",
            ));
        }
        Err(e) => {
            return Err(io::Error::new(
                io::Error::from(e).kind(),
                format!("cannot safely probe socket: {e}"),
            ));
        }
    }
    match remove_socket(dir, path, &meta) {
        Ok(()) => tracing::warn!(path = %path.display(), "removed stale Unix socket"),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    Ok(())
}

fn private_bind(path: &Path) -> io::Result<UnixListener> {
    // Darwin can bind through a dangling symlink without returning AddrInUse.
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_symlink() => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "refusing to bind through a symlink",
            ));
        }
        Ok(_) => (),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    // Single-threaded startup. Restore the process mask before probing or returning an error.
    let previous = umask(Mode::from_raw_mode(0o177));
    let bound = UnixListener::bind(path);
    umask(previous);
    bound
}

impl SocketFile {
    pub fn bind(path: Option<&Path>) -> io::Result<(UnixListener, Self)> {
        let path = match path {
            Some(path) => path.to_path_buf(),
            None => default_path()?,
        };
        // Hold the same lock across bind/listen, stale probing, unlink and the single retry.
        let dir = lock_directory(&path)?;
        let listener = match private_bind(&path) {
            Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                clear_stale(&path, &dir).and_then(|()| private_bind(&path))
            }
            result => result,
        }
        .map_err(|e| io::Error::new(e.kind(), format!("bind {}: {e}", path.display())))?;
        let metadata = fs::symlink_metadata(&path)?;
        Ok((listener, Self { path, metadata }))
    }
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        if let Err(error) = lock_directory(&self.path)
            .and_then(|dir| remove_socket(&dir, &self.path, &self.metadata))
            && error.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(path = %self.path.display(), %error, "could not remove Unix socket");
        }
    }
}
