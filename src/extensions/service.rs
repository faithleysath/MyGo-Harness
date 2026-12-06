use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;

use crate::{App, Error, Result};

const MAX_SERVICES_PER_EXT: usize = 8;
const MAX_TOTAL_SERVICES: usize = 32;

#[derive(Clone, Debug, Deserialize)]
pub struct StartServiceSpec {
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ServiceStatusView {
    pub ext_id: String,
    pub name: String,
    pub program: String,
    pub running: bool,
    pub pid: Option<u32>,
    pub started_at: i64,
    pub events_emitted: u64,
    pub last_error: Option<String>,
}

struct RunningService {
    ext_id: String,
    name: String,
    program: String,
    pid: Option<u32>,
    started_at: i64,
    running: bool,
    events_emitted: u64,
    last_error: Option<String>,
    cancel: CancellationToken,
    stdin_tx: mpsc::Sender<String>,
}

#[derive(Default)]
pub struct ServiceManager {
    services: Mutex<HashMap<(String, String), Arc<Mutex<RunningService>>>>,
}

impl ServiceManager {
    pub fn list(&self, ext_id: Option<&str>) -> Vec<ServiceStatusView> {
        let map = self.services.lock().unwrap();
        let mut out = Vec::new();
        for ((eid, _), entry) in map.iter() {
            if let Some(filter) = ext_id
                && eid != filter
            {
                continue;
            }
            let s = entry.lock().unwrap();
            out.push(ServiceStatusView {
                ext_id: s.ext_id.clone(),
                name: s.name.clone(),
                program: s.program.clone(),
                running: s.running,
                pid: s.pid,
                started_at: s.started_at,
                events_emitted: s.events_emitted,
                last_error: s.last_error.clone(),
            });
        }
        out.sort_by(|a, b| a.ext_id.cmp(&b.ext_id).then_with(|| a.name.cmp(&b.name)));
        out
    }

    pub fn status(&self, ext_id: &str, name: &str) -> Option<ServiceStatusView> {
        let map = self.services.lock().unwrap();
        let entry = map.get(&(ext_id.to_owned(), name.to_owned()))?;
        let s = entry.lock().unwrap();
        Some(ServiceStatusView {
            ext_id: s.ext_id.clone(),
            name: s.name.clone(),
            program: s.program.clone(),
            running: s.running,
            pid: s.pid,
            started_at: s.started_at,
            events_emitted: s.events_emitted,
            last_error: s.last_error.clone(),
        })
    }

    pub async fn send(&self, ext_id: &str, name: &str, payload: Value) -> Result<()> {
        let tx = {
            let map = self.services.lock().unwrap();
            let entry = map
                .get(&(ext_id.to_owned(), name.to_owned()))
                .ok_or_else(|| Error::bad(format!("service {ext_id}/{name} is not running")))?;
            let s = entry.lock().unwrap();
            if !s.running {
                return Err(Error::bad(format!("service {ext_id}/{name} is not running")));
            }
            s.stdin_tx.clone()
        };
        let mut line = serde_json::to_string(&payload)
            .map_err(|e| Error::bad(format!("invalid service payload: {e}")))?;
        line.push('\n');
        tx.send(line)
            .await
            .map_err(|_| Error::bad(format!("service {ext_id}/{name} stdin closed")))
    }

    pub fn stop(&self, ext_id: &str, name: &str) -> bool {
        let removed = {
            let mut map = self.services.lock().unwrap();
            map.remove(&(ext_id.to_owned(), name.to_owned()))
        };
        if let Some(entry) = removed {
            let mut s = entry.lock().unwrap();
            s.running = false;
            s.cancel.cancel();
            true
        } else {
            false
        }
    }

    pub fn active_ext_ids(&self) -> Vec<String> {
        let map = self.services.lock().unwrap();
        let mut ids: Vec<String> = map
            .iter()
            .filter_map(|((eid, _), entry)| {
                entry
                    .lock()
                    .unwrap()
                    .running
                    .then(|| eid.clone())
            })
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    pub fn stop_ext(&self, ext_id: &str) -> usize {
        let entries: Vec<Arc<Mutex<RunningService>>> = {
            let mut map = self.services.lock().unwrap();
            let keys: Vec<(String, String)> = map
                .keys()
                .filter(|(eid, _)| eid == ext_id)
                .cloned()
                .collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        let count = entries.len();
        for entry in entries {
            let mut s = entry.lock().unwrap();
            s.running = false;
            s.cancel.cancel();
        }
        count
    }

    pub fn shutdown_all(&self) {
        let entries: Vec<Arc<Mutex<RunningService>>> = {
            let mut map = self.services.lock().unwrap();
            map.drain().map(|(_, v)| v).collect()
        };
        for entry in entries {
            let mut s = entry.lock().unwrap();
            s.running = false;
            s.cancel.cancel();
        }
    }

    pub async fn start(
        self: &Arc<Self>,
        app: &App,
        ext_id: String,
        pin_node_id: &str,
        name: String,
        spec: StartServiceSpec,
    ) -> Result<Value> {
        if name.is_empty() || name.len() > 64 {
            return Err(Error::bad("service name must be 1..=64 bytes"));
        }
        if spec.program.is_empty() || spec.program.contains('\0') {
            return Err(Error::bad("invalid service program"));
        }
        let local_node_id = app.cluster.net.local_node_id();
        if !pin_node_id.is_empty() && pin_node_id != local_node_id {
            return Ok(json!({
                "started": false,
                "skipped_reason": "pinned_to_other_node",
                "pin_node_id": pin_node_id,
                "local_node_id": local_node_id,
            }));
        }

        // Stop existing service with same key first
        self.stop(&ext_id, &name);

        {
            let map = self.services.lock().unwrap();
            let ext_count = map.keys().filter(|(eid, _)| eid == &ext_id).count();
            if ext_count >= MAX_SERVICES_PER_EXT || map.len() >= MAX_TOTAL_SERVICES {
                return Err(Error::bad("managed service quota reached"));
            }
        }

        let cwd = match spec.cwd {
            Some(ref c) if !c.is_empty() => PathBuf::from(c),
            _ => std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
        };
        if !cwd.is_dir() {
            return Err(Error::bad(format!("invalid service cwd: {}", cwd.display())));
        }

        let cancel = app.stopping.child_token();
        let (stdin_tx, stdin_rx) = mpsc::channel::<String>(64);
        let started_at = chrono::Utc::now().timestamp_millis();

        #[cfg(unix)]
        let pid = self
            .spawn_unix(
                app.clone(),
                ext_id.clone(),
                name.clone(),
                spec.clone(),
                cwd,
                cancel.clone(),
                stdin_rx,
            )
            .await?;

        #[cfg(windows)]
        let pid = self
            .spawn_windows(
                app.clone(),
                ext_id.clone(),
                name.clone(),
                spec.clone(),
                cwd,
                cancel.clone(),
                stdin_rx,
            )
            .await?;

        let entry = Arc::new(Mutex::new(RunningService {
            ext_id: ext_id.clone(),
            name: name.clone(),
            program: spec.program.clone(),
            pid,
            started_at,
            running: true,
            events_emitted: 0,
            last_error: None,
            cancel,
            stdin_tx,
        }));
        {
            let mut map = self.services.lock().unwrap();
            map.insert((ext_id.clone(), name.clone()), entry);
        }

        Ok(json!({
            "started": true,
            "ext_id": ext_id,
            "name": name,
            "pid": pid,
            "local_node_id": local_node_id,
        }))
    }

    #[cfg(unix)]
    #[allow(clippy::too_many_arguments)]
    async fn spawn_unix(
        self: &Arc<Self>,
        app: App,
        ext_id: String,
        name: String,
        spec: StartServiceSpec,
        cwd: PathBuf,
        cancel: CancellationToken,
        mut stdin_rx: mpsc::Receiver<String>,
    ) -> Result<Option<u32>> {
        use std::os::unix::process::CommandExt;
        use std::process::{Command, Stdio};

        let prog = spec.program.clone();
        let args = spec.args.clone();
        let env_map = spec.env.clone();
        let (mut child, watcher) = tokio::task::spawn_blocking(move || -> Result<_> {
            let watcher = crate::codemode::try_watcher();
            let mut cmd = Command::new(&prog);
            cmd.args(&args)
                .current_dir(&cwd)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .process_group(watcher.as_ref().map_or(0, |w| w.group_raw()));
            for (k, v) in env_map {
                cmd.env(k, v);
            }
            let child = cmd
                .spawn()
                .map_err(|e| Error::bad(format!("failed to spawn service {prog}: {e}")))?;
            Ok((child, watcher))
        })
        .await
        .map_err(|e| Error::internal(format!("service spawn task failed: {e}")))??;

        let child_pid = child.id();
        let pgid = watcher
            .as_ref()
            .map_or_else(|| rustix::process::Pid::from_child(&child), |w| w.group());

        let stdin_raw = child.stdin.take().ok_or_else(|| Error::internal("missing child stdin"))?;
        let stdout_raw = child.stdout.take().ok_or_else(|| Error::internal("missing child stdout"))?;
        let stderr_raw = child.stderr.take().ok_or_else(|| Error::internal("missing child stderr"))?;

        // Set nonblocking for tokio async pipe wrappers
        fn to_tokio_pipe<F: std::os::fd::AsRawFd>(f: &F) -> std::io::Result<()> {
            let flags = rustix::fs::fcntl_getfl(unsafe { std::os::fd::BorrowedFd::borrow_raw(f.as_raw_fd()) })?;
            rustix::fs::fcntl_setfl(
                unsafe { std::os::fd::BorrowedFd::borrow_raw(f.as_raw_fd()) },
                flags | rustix::fs::OFlags::NONBLOCK,
            )?;
            Ok(())
        }
        to_tokio_pipe(&stdin_raw)?;
        to_tokio_pipe(&stdout_raw)?;
        to_tokio_pipe(&stderr_raw)?;

        let mut stdin = tokio::net::unix::pipe::Sender::from_owned_fd(stdin_raw.into())?;
        let stdout = tokio::net::unix::pipe::Receiver::from_owned_fd(stdout_raw.into())?;
        let stderr = tokio::net::unix::pipe::Receiver::from_owned_fd(stderr_raw.into())?;

        let mgr = Arc::clone(self);
        app.workers.clone().spawn(async move {
            let stdin_cancel = cancel.clone();
            let stdin_task = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = stdin_cancel.cancelled() => break,
                        msg = stdin_rx.recv() => {
                            let Some(line) = msg else { break; };
                            if stdin.write_all(line.as_bytes()).await.is_err() {
                                break;
                            }
                            let _ = stdin.flush().await;
                        }
                    }
                }
            });

            let stderr_cancel = cancel.clone();
            let eid_err = ext_id.clone();
            let name_err = name.clone();
            let stderr_task = tokio::spawn(async move {
                let mut reader = BufReader::new(stderr).lines();
                loop {
                    tokio::select! {
                        biased;
                        _ = stderr_cancel.cancelled() => break,
                        line = reader.next_line() => {
                            match line {
                                Ok(Some(l)) if !l.trim().is_empty() => {
                                    tracing::debug!(ext_id = %eid_err, service = %name_err, stderr = %l, "ext service stderr");
                                }
                                _ => break,
                            }
                        }
                    }
                }
            });

            // Pump NDJSON lines from stdout into extension `on_event`.
            let mut reader = BufReader::new(stdout).lines();
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    line = reader.next_line() => {
                        match line {
                            Ok(Some(raw)) => {
                                let trimmed = raw.trim();
                                if trimmed.is_empty() {
                                    continue;
                                }
                                let payload: Value = serde_json::from_str(trimmed)
                                    .unwrap_or_else(|_| json!({ "line": trimmed }));
                                if let Some(entry) = mgr.services.lock().unwrap().get(&(ext_id.clone(), name.clone())).cloned() {
                                    entry.lock().unwrap().events_emitted += 1;
                                }
                                let ev = json!({
                                    "type": "service.message",
                                    "service": name,
                                    "payload": payload,
                                });
                                let app_c = app.clone();
                                let eid_c = ext_id.clone();
                                tokio::spawn(async move {
                                    if let Err(e) = app_c.extensions.dispatch_event(&app_c, &eid_c, ev).await {
                                        tracing::warn!(ext_id = %eid_c, error = %e, "ext service on_event failed");
                                    }
                                });
                            }
                            Ok(None) => break,
                            Err(e) => {
                                if let Some(entry) = mgr.services.lock().unwrap().get(&(ext_id.clone(), name.clone())).cloned() {
                                    entry.lock().unwrap().last_error = Some(e.to_string());
                                }
                                break;
                            }
                        }
                    }
                }
            }

            cancel.cancel();
            stdin_task.abort();
            stderr_task.abort();

            let _ = crate::codemode::reap_group(child, pgid, watcher).await;

            if let Some(entry) = mgr.services.lock().unwrap().get(&(ext_id, name)).cloned() {
                entry.lock().unwrap().running = false;
            }
        });

        Ok(Some(child_pid))
    }

    #[cfg(windows)]
    #[allow(clippy::too_many_arguments)]
    async fn spawn_windows(
        self: &Arc<Self>,
        app: App,
        ext_id: String,
        name: String,
        spec: StartServiceSpec,
        cwd: PathBuf,
        cancel: CancellationToken,
        mut stdin_rx: mpsc::Receiver<String>,
    ) -> Result<Option<u32>> {
        let env_entries: Vec<(std::ffi::OsString, std::ffi::OsString)> = spec
            .env
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        let (job, mut stdin, stdout, stderr) = crate::codemode::spawn_stdio_in_job(
            &spec.program,
            &spec.args,
            &cwd,
            env_entries,
        )
        .map_err(|e| Error::bad(format!("failed to spawn service {}: {e}", spec.program)))?;

        let mgr = Arc::clone(self);
        app.workers.clone().spawn(async move {
            let stdin_cancel = cancel.clone();
            let stdin_task = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = stdin_cancel.cancelled() => break,
                        msg = stdin_rx.recv() => {
                            let Some(line) = msg else { break; };
                            if stdin.write_all(line.as_bytes()).await.is_err() {
                                break;
                            }
                            let _ = stdin.flush().await;
                        }
                    }
                }
            });

            let stderr_cancel = cancel.clone();
            let stderr_task = tokio::spawn(async move {
                let mut reader = BufReader::new(stderr).lines();
                loop {
                    tokio::select! {
                        biased;
                        _ = stderr_cancel.cancelled() => break,
                        line = reader.next_line() => {
                            if !matches!(line, Ok(Some(_))) { break; }
                        }
                    }
                }
            });

            let mut reader = BufReader::new(stdout).lines();
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    line = reader.next_line() => {
                        match line {
                            Ok(Some(raw)) => {
                                let trimmed = raw.trim();
                                if trimmed.is_empty() { continue; }
                                let payload: Value = serde_json::from_str(trimmed)
                                    .unwrap_or_else(|_| json!({ "line": trimmed }));
                                if let Some(entry) = mgr.services.lock().unwrap().get(&(ext_id.clone(), name.clone())).cloned() {
                                    entry.lock().unwrap().events_emitted += 1;
                                }
                                let ev = json!({
                                    "type": "service.message",
                                    "service": name,
                                    "payload": payload,
                                });
                                let app_c = app.clone();
                                let eid_c = ext_id.clone();
                                tokio::spawn(async move {
                                    let _ = app_c.extensions.dispatch_event(&app_c, &eid_c, ev).await;
                                });
                            }
                            _ => break,
                        }
                    }
                }
            }

            cancel.cancel();
            stdin_task.abort();
            stderr_task.abort();
            let _ = job.terminate().await;
            if let Some(entry) = mgr.services.lock().unwrap().get(&(ext_id, name)).cloned() {
                entry.lock().unwrap().running = false;
            }
        });

        Ok(None)
    }
}
