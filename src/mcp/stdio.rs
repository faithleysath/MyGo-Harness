use super::client::McpError;
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{Mutex, mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::{
    codec::{FramedRead, LinesCodec, LinesCodecError},
    sync::CancellationToken,
};

#[derive(Clone)]
pub(super) struct StdioConfig {
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: Option<String>,
}

const STDERR_RING_BYTES: usize = 8 * 1024;

#[derive(Default)]
struct StderrRing {
    buf: VecDeque<u8>,
}

impl StderrRing {
    fn push(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if bytes.len() >= STDERR_RING_BYTES {
            self.buf.clear();
            self.buf.extend(&bytes[bytes.len() - STDERR_RING_BYTES..]);
            return;
        }
        let overflow = self
            .buf
            .len()
            .saturating_add(bytes.len())
            .saturating_sub(STDERR_RING_BYTES);
        if overflow > 0 {
            self.buf.drain(..overflow);
        }
        self.buf.extend(bytes);
    }

    fn snapshot(&self, secrets: &[String]) -> Option<String> {
        if self.buf.is_empty() {
            return None;
        }
        let raw: Vec<u8> = self.buf.iter().copied().collect();
        let mut text = String::from_utf8_lossy(&raw).into_owned();
        for secret in secrets {
            if secret.len() >= 4 {
                text = text.replace(secret, "[redacted]");
            }
        }
        let trimmed = text.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_owned())
        }
    }
}

pub(super) struct SpawnedChild {
    child: platform::Child,
    stdout: platform::Stdout,
    stdin: platform::Stdin,
    stderr: platform::Stderr,
    secrets: Vec<String>,
}

pub(super) fn spawn(
    config: StdioConfig,
    default_cwd: Option<std::path::PathBuf>,
) -> io::Result<SpawnedChild> {
    let resolved_cwd =
        crate::host_paths::resolve_cwd(default_cwd.as_deref(), config.cwd.as_deref())?;
    let secrets: Vec<String> = config
        .env
        .values()
        .filter(|v| v.len() >= 4)
        .cloned()
        .collect();
    let (child, stdout, stdin, stderr) = platform::spawn(config, resolved_cwd)?;
    Ok(SpawnedChild {
        child,
        stdout,
        stdin,
        stderr,
        secrets,
    })
}

type PendingMap = Arc<std::sync::Mutex<HashMap<u64, oneshot::Sender<Result<Value, McpError>>>>>;

struct WriteFrame {
    bytes: Vec<u8>,
    ack: Option<oneshot::Sender<Result<(), ()>>>,
}

pub(super) struct StdioTransport {
    writer_tx: mpsc::Sender<WriteFrame>,
    pending: PendingMap,
    closed: Arc<AtomicBool>,
    closed_detail: Arc<std::sync::Mutex<Option<String>>>,
    shutdown: CancellationToken,
    reader: Mutex<Option<JoinHandle<()>>>,
    pid: Option<u32>,
}

struct PendingGuard<'a> {
    id: u64,
    pending: &'a PendingMap,
    cancel_slot: Option<mpsc::Permit<'a, WriteFrame>>,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if self.pending.lock().unwrap().remove(&self.id).is_some()
            && let Some(slot) = self.cancel_slot.take()
        {
            let notice = json!({
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": {"requestId": self.id, "reason": "request cancelled"}
            });
            let mut bytes = notice.to_string().into_bytes();
            bytes.push(b'\n');
            slot.send(WriteFrame { bytes, ack: None });
        }
    }
}

impl StdioTransport {
    pub(super) fn start(spawned: SpawnedChild, cache_epoch: Arc<AtomicU64>) -> Self {
        let pid = spawned.child.pid();
        let (writer_tx, writer_rx) = mpsc::channel::<WriteFrame>(128);
        let pending = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let closed = Arc::new(AtomicBool::new(false));
        let closed_detail = Arc::new(std::sync::Mutex::new(None));
        let stderr_ring = Arc::new(std::sync::Mutex::new(StderrRing::default()));
        let shutdown = CancellationToken::new();

        let writer_closed = closed.clone();
        let writer_shutdown = shutdown.clone();
        let writer_handle = tokio::spawn(run_writer(
            spawned.stdin,
            writer_rx,
            writer_closed,
            writer_shutdown,
        ));

        let stderr_handle = tokio::spawn(run_stderr_reader(
            spawned.stderr,
            stderr_ring.clone(),
            shutdown.clone(),
        ));

        let task_writer_tx = writer_tx.clone();
        let task_pending = pending.clone();
        let task_closed = closed.clone();
        let task_closed_detail = closed_detail.clone();
        let task_shutdown = shutdown.clone();
        let reader = tokio::spawn(async move {
            run_reader(
                spawned.child,
                spawned.stdout,
                writer_handle,
                stderr_handle,
                stderr_ring,
                spawned.secrets,
                task_writer_tx,
                task_pending,
                task_closed,
                task_closed_detail,
                task_shutdown,
                cache_epoch,
            )
            .await;
        });

        Self {
            writer_tx,
            pending,
            closed,
            closed_detail,
            shutdown,
            reader: Mutex::new(Some(reader)),
            pid,
        }
    }

    fn closed_error(&self) -> McpError {
        if let Some(detail) = self.closed_detail.lock().unwrap().clone() {
            McpError::TransportClosedWithDetail(detail)
        } else {
            McpError::TransportClosed
        }
    }

    pub(super) fn pid(&self) -> Option<u32> {
        self.pid
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(super) fn cancel(&self) {
        self.closed.store(true, Ordering::Release);
        self.shutdown.cancel();
    }

    pub(super) async fn notify(&self, payload: Vec<u8>) -> Result<(), McpError> {
        if self.is_closed() {
            return Err(self.closed_error());
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        self.writer_tx
            .send(WriteFrame {
                bytes: payload,
                ack: Some(ack_tx),
            })
            .await
            .map_err(|_| self.closed_error())?;
        match ack_rx.await {
            Ok(Ok(())) => Ok(()),
            _ => Err(self.closed_error()),
        }
    }

    pub(super) async fn request(&self, id: u64, payload: Vec<u8>) -> Result<Value, McpError> {
        if self.is_closed() {
            return Err(self.closed_error());
        }
        // Admit the request and its possible cancellation together. Drop can then queue
        // the notice synchronously, behind the request, even when the pipe is backed up.
        let mut slots = self
            .writer_tx
            .reserve_many(2)
            .await
            .map_err(|_| self.closed_error())?;
        let request_slot = slots.next().unwrap();
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);
        let _guard = PendingGuard {
            id,
            pending: &self.pending,
            cancel_slot: slots.next(),
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        request_slot.send(WriteFrame {
            bytes: payload,
            ack: Some(ack_tx),
        });
        if !matches!(ack_rx.await, Ok(Ok(()))) {
            return Err(self.closed_error());
        }
        rx.await.unwrap_or_else(|_| Err(self.closed_error()))
    }

    pub(super) async fn close(&self, timeout: Duration) {
        self.cancel();
        if let Some(handle) = self.reader.lock().await.take() {
            let _ = tokio::time::timeout(timeout, handle).await;
        }
    }
}

impl Drop for StdioTransport {
    fn drop(&mut self) {
        self.cancel();
    }
}

async fn run_writer<W: tokio::io::AsyncWrite + Unpin>(
    mut stdin: W,
    mut rx: mpsc::Receiver<WriteFrame>,
    closed: Arc<AtomicBool>,
    shutdown: CancellationToken,
) {
    loop {
        let frame = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            frame = rx.recv() => match frame {
                Some(frame) => frame,
                None => break,
            },
        };
        let write_res = tokio::select! {
            biased;
            _ = shutdown.cancelled() => Err(()),
            res = async {
                stdin.write_all(&frame.bytes).await.map_err(|_| ())?;
                stdin.flush().await.map_err(|_| ())
            } => res,
        };
        let failed = write_res.is_err();
        if let Some(ack) = frame.ack {
            let _ = ack.send(write_res);
        }
        if failed {
            closed.store(true, Ordering::Release);
            shutdown.cancel();
            break;
        }
    }
}

async fn run_stderr_reader<R: tokio::io::AsyncRead + Unpin>(
    mut stderr: R,
    ring: Arc<std::sync::Mutex<StderrRing>>,
    shutdown: CancellationToken,
) {
    let mut buf = [0u8; 2048];
    loop {
        let n = tokio::select! {
            biased;
            res = stderr.read(&mut buf) => match res {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            },
            _ = shutdown.cancelled() => {
                // Drain briefly if bytes are already buffered after child exit, then exit.
                match tokio::time::timeout(Duration::from_millis(50), stderr.read(&mut buf)).await {
                    Ok(Ok(n)) if n > 0 => n,
                    _ => break,
                }
            }
        };
        ring.lock().unwrap().push(&buf[..n]);
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "stdio transport reader task takes child process, streams, pending map, and shutdown channels explicitly"
)]
async fn run_reader(
    mut child: platform::Child,
    stdout: platform::Stdout,
    writer_handle: JoinHandle<()>,
    stderr_handle: JoinHandle<()>,
    stderr_ring: Arc<std::sync::Mutex<StderrRing>>,
    secrets: Vec<String>,
    writer_tx: mpsc::Sender<WriteFrame>,
    pending: PendingMap,
    closed: Arc<AtomicBool>,
    closed_detail: Arc<std::sync::Mutex<Option<String>>>,
    shutdown: CancellationToken,
    cache_epoch: Arc<AtomicU64>,
) {
    let mut lines = FramedRead::new(stdout, LinesCodec::new_with_max_length(super::WIRE_LIMIT));
    let mut terminal_error = None;
    {
        let exit = child.leader_exit();
        tokio::pin!(exit);
        loop {
            let next = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = &mut exit => break,
                line = lines.next() => line,
            };
            let Some(result) = next else { break };
            let line = match result {
                Ok(line) => line,
                Err(LinesCodecError::MaxLineLengthExceeded) => {
                    terminal_error = Some(McpError::ResponseTooLarge(super::WIRE_LIMIT));
                    break;
                }
                Err(_) => break,
            };
            if line.trim().is_empty() {
                continue;
            }
            let Ok(msg) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if let Some(method) = msg.get("method").and_then(Value::as_str) {
                if let Some(req_id) = msg.get("id")
                    && !req_id.is_null()
                {
                    let reply = if method == "ping" {
                        json!({"jsonrpc":"2.0","id":req_id,"result":{}})
                    } else {
                        json!({"jsonrpc":"2.0","id":req_id,"error":{"code":-32601,"message":"method not found"}})
                    };
                    if let Ok(mut bytes) = serde_json::to_vec(&reply) {
                        bytes.push(b'\n');
                        let frame = WriteFrame { bytes, ack: None };
                        tokio::select! {
                            biased;
                            _ = shutdown.cancelled() => break,
                            _ = &mut exit => break,
                            sent = writer_tx.send(frame) => if sent.is_err() { break },
                        }
                    }
                } else if matches!(
                    method,
                    "notifications/tools/list_changed"
                        | "notifications/prompts/list_changed"
                        | "notifications/resources/list_changed"
                ) {
                    cache_epoch.fetch_add(1, Ordering::Release);
                }
                continue;
            }
            if let Some(id) = msg.get("id").and_then(Value::as_u64) {
                let res = super::client::parse_rpc_message(msg);
                if let Some(tx) = pending.lock().unwrap().remove(&id) {
                    let _ = tx.send(res);
                }
            }
        }
    }

    closed.store(true, Ordering::Release);
    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_millis(150), writer_handle).await;
    let _ = tokio::time::timeout(Duration::from_millis(150), child.leader_exit()).await;
    let _ = child.finish().await;
    let _ = tokio::time::timeout(Duration::from_millis(100), stderr_handle).await;

    if let Some(detail) = stderr_ring.lock().unwrap().snapshot(&secrets) {
        *closed_detail.lock().unwrap() = Some(detail.clone());
        if terminal_error.is_none() {
            terminal_error = Some(McpError::TransportClosedWithDetail(detail));
        }
    }

    let mut waiters = pending.lock().unwrap();
    for (_, tx) in waiters.drain() {
        let err = terminal_error.clone().unwrap_or(McpError::TransportClosed);
        let _ = tx.send(Err(err));
    }
}

#[cfg(unix)]
mod platform {
    use super::*;
    use rustix::process::Pid;
    use std::process::Stdio;
    use tokio::{
        process::{ChildStderr, ChildStdin, ChildStdout, Command},
        signal::unix::{SignalKind, signal},
    };

    pub(super) type Stdout = ChildStdout;
    pub(super) type Stdin = ChildStdin;
    pub(super) type Stderr = ChildStderr;

    pub(super) struct Child {
        inner: Option<std::process::Child>,
        child_pid: Pid,
        pgid: Pid,
        watcher: Option<crate::proc_cage::Watcher>,
        exits: tokio::signal::unix::Signal,
    }
    impl Child {
        pub(super) fn pid(&self) -> Option<u32> {
            self.inner.as_ref().map(std::process::Child::id)
        }
    }
    pub(super) fn spawn(
        config: StdioConfig,
        resolved_cwd: std::path::PathBuf,
    ) -> io::Result<(Child, Stdout, Stdin, Stderr)> {
        let mut cmd = Command::new(config.command);
        // Keep executable lookup and OS runtime paths; never inherit the daemon's secret environment.
        cmd.env_clear();
        for name in ["PATH", "HOME", "TMPDIR", "TMP", "TEMP", "LANG", "LC_ALL"] {
            if let Some(value) = std::env::var_os(name) {
                cmd.env(name, value);
            }
        }
        cmd.args(config.args).envs(config.env);
        cmd.current_dir(resolved_cwd);
        // Capture stderr into a bounded nonblocking ring buffer so startup crashes remain diagnosable.
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let exits = signal(SignalKind::child())?;
        let watcher = crate::proc_cage::try_watcher();
        let group_raw = watcher
            .as_ref()
            .map_or(0, crate::proc_cage::Watcher::group_raw);
        let inner = cmd.process_group(group_raw).as_std_mut().spawn()?;
        let child_pid = Pid::from_child(&inner);
        let pgid = watcher
            .as_ref()
            .map_or(child_pid, crate::proc_cage::Watcher::group);
        let mut guard = Child {
            inner: Some(inner),
            child_pid,
            pgid,
            watcher,
            exits,
        };
        // Own the process group before the fallible registrations with the async reactor.
        let child = guard.inner.as_mut().unwrap();
        let stdout = ChildStdout::from_std(
            child
                .stdout
                .take()
                .ok_or_else(|| io::Error::other("stdio stdout unavailable"))?,
        )?;
        let stdin = ChildStdin::from_std(
            child
                .stdin
                .take()
                .ok_or_else(|| io::Error::other("stdio stdin unavailable"))?,
        )?;
        let stderr = ChildStderr::from_std(
            child
                .stderr
                .take()
                .ok_or_else(|| io::Error::other("stdio stderr unavailable"))?,
        )?;
        Ok((guard, stdout, stdin, stderr))
    }
    impl Child {
        pub(super) async fn leader_exit(&mut self) -> io::Result<()> {
            crate::proc_cage::observe_exit(self.child_pid, &mut self.exits).await
        }
        pub(super) async fn finish(&mut self) -> io::Result<()> {
            if let Some(child) = self.inner.take() {
                crate::proc_cage::reap_group(child, self.pgid, self.watcher.take())
                    .await
                    .map_err(io::Error::other)??;
            }
            Ok(())
        }
    }
    impl Drop for Child {
        fn drop(&mut self) {
            let watcher = self.watcher.take();
            if let Some(child) = self.inner.take() {
                drop(crate::proc_cage::reap_group(child, self.pgid, watcher));
            } else if let Some(watcher) = watcher {
                tokio::task::spawn_blocking(move || drop(watcher));
            }
        }
    }
}

#[cfg(windows)]
mod platform {
    use super::*;
    use std::ffi::OsString;
    use tokio::net::windows::named_pipe::NamedPipeServer;

    pub(super) type Stdout = NamedPipeServer;
    pub(super) type Stdin = NamedPipeServer;
    pub(super) type Stderr = NamedPipeServer;

    pub(super) struct Child {
        inner: crate::proc_cage::JobProcess,
    }
    impl Child {
        pub(super) fn pid(&self) -> Option<u32> {
            None
        }
    }

    pub(super) fn spawn(
        config: StdioConfig,
        resolved_cwd: std::path::PathBuf,
    ) -> io::Result<(Child, Stdout, Stdin, Stderr)> {
        if std::path::Path::new(config.command.trim_end_matches([' ', '.']))
            .extension()
            .is_some_and(|s| s.eq_ignore_ascii_case("cmd") || s.eq_ignore_ascii_case("bat"))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "stdio requires a native executable",
            ));
        }
        // Keep executable lookup and OS runtime paths; never inherit the daemon's secret environment.
        // Put explicit overrides ahead of inherited keys so Windows case-insensitive dedup keeps overrides.
        let mut env_entries: Vec<(OsString, OsString)> = config
            .env
            .into_iter()
            .map(|(k, v)| (OsString::from(k), OsString::from(v)))
            .collect();
        for name in ["PATH", "USERPROFILE", "SystemRoot", "WINDIR", "TMP", "TEMP"] {
            if let Some(value) = std::env::var_os(name) {
                env_entries.push((OsString::from(name), value));
            }
        }
        let (inner, stdout, stdin, stderr) = crate::proc_cage::spawn_stdio_in_job(
            &config.command,
            &config.args,
            &resolved_cwd,
            env_entries,
        )?;
        Ok((Child { inner }, stdout, stdin, stderr))
    }

    impl Child {
        pub(super) async fn leader_exit(&mut self) -> io::Result<()> {
            self.inner.wait_exit().await
        }

        pub(super) async fn finish(&mut self) -> io::Result<()> {
            self.inner.terminate().await
        }
    }
}
