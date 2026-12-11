use std::{
    collections::HashMap,
    future::Future,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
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
    instance_id: u64,
    delegation: Arc<crate::delegation::DelegationContext>,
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

impl RunningService {
    fn view(&self) -> ServiceStatusView {
        ServiceStatusView {
            ext_id: self.ext_id.clone(),
            name: self.name.clone(),
            program: self.program.clone(),
            running: self.running,
            pid: self.pid,
            started_at: self.started_at,
            events_emitted: self.events_emitted,
            last_error: self.last_error.clone(),
        }
    }

    fn stop(&mut self) {
        self.running = false;
        self.cancel.cancel();
    }
}

type ServiceRegistryMap = HashMap<(String, String), Arc<Mutex<RunningService>>>;

#[derive(Default)]
struct ServiceRegistry {
    entries: ServiceRegistryMap,
    // Replaced/stopping processes still consume quota until their process group is reaped.
    live: HashMap<u64, String>,
}

#[derive(Default)]
pub struct ServiceManager {
    services: Mutex<ServiceRegistry>,
    sequence: AtomicU64,
}

impl ServiceManager {
    pub fn list(&self, ext_id: Option<&str>) -> Vec<ServiceStatusView> {
        let map = self.services.lock().unwrap();
        let mut out: Vec<_> = map
            .entries
            .iter()
            .filter(|((eid, _), _)| ext_id.is_none_or(|filter| eid == filter))
            .map(|(_, entry)| entry.lock().unwrap().view())
            .collect();
        out.sort_by(|a, b| a.ext_id.cmp(&b.ext_id).then_with(|| a.name.cmp(&b.name)));
        out
    }

    pub fn status(&self, ext_id: &str, name: &str) -> Option<ServiceStatusView> {
        let map = self.services.lock().unwrap();
        let entry = map.entries.get(&(ext_id.to_owned(), name.to_owned()))?;
        Some(entry.lock().unwrap().view())
    }

    pub async fn send(&self, ext_id: &str, name: &str, payload: Value) -> Result<()> {
        let tx = {
            let map = self.services.lock().unwrap();
            let entry = map
                .entries
                .get(&(ext_id.to_owned(), name.to_owned()))
                .ok_or_else(|| Error::bad(format!("service {ext_id}/{name} is not running")))?;
            let s = entry.lock().unwrap();
            if !s.running {
                return Err(Error::bad(format!(
                    "service {ext_id}/{name} is not running"
                )));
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
        let removed = self
            .services
            .lock()
            .unwrap()
            .entries
            .remove(&(ext_id.to_owned(), name.to_owned()));
        if let Some(entry) = removed {
            entry.lock().unwrap().stop();
            true
        } else {
            false
        }
    }

    pub async fn reconcile(&self, app: &App) {
        let active: Vec<_> = self
            .services
            .lock()
            .unwrap()
            .entries
            .values()
            .filter_map(|entry| {
                let s = entry.lock().unwrap();
                s.running
                    .then(|| (entry.clone(), s.ext_id.clone(), s.delegation.clone()))
            })
            .collect();
        if active.is_empty() {
            return;
        }
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let node = app.cluster.net.local_node_id().to_owned();
        let _=app.db.call(move|store|{
            for (entry,id,ctx) in active {
                let mut ctx=(*ctx).clone();
                let allowed=ctx.refresh(&store.conn,&ceiling).is_ok() && ctx.effective_caps.proc && store.conn.prepare_cached("SELECT 1 FROM extensions WHERE id=? AND deleted=0 AND enabled=1 AND (pin_node_id='' OR pin_node_id=?)")?.exists((&id,&node))?;
                if !allowed {entry.lock().unwrap().stop();}
            }
            Ok(())
        }).await;
    }

    pub fn stop_ext(&self, ext_id: &str) -> usize {
        let entries: Vec<_> = {
            let mut map = self.services.lock().unwrap();
            let map = &mut map.entries;
            let keys: Vec<_> = map
                .keys()
                .filter(|(eid, _)| eid == ext_id)
                .cloned()
                .collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        let count = entries.len();
        for entry in entries {
            entry.lock().unwrap().stop();
        }
        count
    }

    pub fn shutdown_all(&self) {
        let entries: Vec<_> = self
            .services
            .lock()
            .unwrap()
            .entries
            .drain()
            .map(|(_, v)| v)
            .collect();
        for entry in entries {
            entry.lock().unwrap().stop();
        }
    }

    pub async fn start(
        self: &Arc<Self>,
        app: &App,
        ext: &super::registry::LoadedExtension,
        name: String,
        spec: StartServiceSpec,
    ) -> Result<Value> {
        let declaration = ext
            .manifest
            .services
            .iter()
            .find(|service| service.name == name)
            .ok_or_else(|| Error::bad("service is not declared in the extension manifest"))?;
        let pin = if ext.pin_node_id.is_empty() {
            declaration.default_pin_node.as_deref().unwrap_or("")
        } else {
            &ext.pin_node_id
        };
        let parent = crate::delegation::current()?;
        let ctx = if matches!(&parent.actor,crate::delegation::ActorKind::Extension{ext_id,content_hash,..} if ext_id==&ext.id && content_hash==&ext.actual_hash)
        {
            parent
        } else {
            let actor = crate::delegation::ActorKind::Extension {
                ext_id: ext.id.clone(),
                content_hash: ext.actual_hash.clone(),
                approved_perms: vec!["proc.service".into()],
            };
            Arc::new(parent.narrow(
                actor,
                &crate::extensions::registry::extension_caps(ext),
                None,
            )?)
        };
        crate::delegation::scope(
            ctx,
            self.start_authorized(app, ext.id.clone(), pin, name, spec),
        )
        .await
    }
    async fn start_authorized(
        self: &Arc<Self>,
        app: &App,
        ext_id: String,
        pin_node_id: &str,
        name: String,
        spec: StartServiceSpec,
    ) -> Result<Value> {
        crate::delegation::require_proc_spawn(app).await?;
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

        let cwd = match spec.cwd {
            Some(ref c) if !c.is_empty() => PathBuf::from(c),
            _ => std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
        };
        if !cwd.is_dir() {
            return Err(Error::bad(format!(
                "invalid service cwd: {}",
                cwd.display()
            )));
        }

        let cancel = app.stopping.child_token();
        let (stdin_tx, stdin_rx) = mpsc::channel::<String>(64);
        let started_at = crate::utc::now_ms();

        let instance_id = self
            .sequence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::internal("service instance IDs exhausted"))?;
        let key = (ext_id.clone(), name.clone());
        let entry = Arc::new(Mutex::new(RunningService {
            instance_id,
            delegation: crate::delegation::current()?,
            ext_id: ext_id.clone(),
            name: name.clone(),
            program: spec.program.clone(),
            pid: None,
            started_at,
            running: true,
            events_emitted: 0,
            last_error: None,
            cancel: cancel.clone(),
            stdin_tx,
        }));
        {
            let mut map = self.services.lock().unwrap();
            if map.live.len() >= MAX_TOTAL_SERVICES
                || map.live.values().filter(|id| *id == &ext_id).count() >= MAX_SERVICES_PER_EXT
            {
                return Err(Error::bad("managed service quota reached"));
            }
            // Keep stopped status available until space is needed for another entry.
            if map.entries.len() >= MAX_TOTAL_SERVICES && !map.entries.contains_key(&key) {
                map.entries.retain(|_, entry| entry.lock().unwrap().running);
            }
            map.live.insert(instance_id, ext_id.clone());
            if let Some(old) = map.entries.insert(key.clone(), entry.clone()) {
                old.lock().unwrap().stop();
            }
        }
        // The worker owns spawn and cleanup even when the requesting future is dropped.
        let manager = self.clone();
        let service_app = app.clone();
        let pid = app
            .workers
            .spawn(crate::delegation::inherit(async move {
                let result = manager
                    .spawn_child(service_app, entry.clone(), spec, cwd, cancel, stdin_rx)
                    .await;
                match result {
                    Ok(pid) => {
                        entry.lock().unwrap().pid = pid;
                        Ok(pid)
                    }
                    Err(err) => {
                        let mut map = manager.services.lock().unwrap();
                        map.live.remove(&instance_id);
                        if map
                            .entries
                            .get(&key)
                            .is_some_and(|e| e.lock().unwrap().instance_id == instance_id)
                        {
                            map.entries.remove(&key);
                        }
                        Err(err)
                    }
                }
            }))
            .await
            .map_err(|e| Error::internal(e.to_string()))??;

        Ok(json!({
            "started": true,
            "ext_id": ext_id,
            "name": name,
            "pid": pid,
            "local_node_id": local_node_id,
        }))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "service I/O pump wires child streams, cancellation, and restart callback explicitly"
    )]
    fn spawn_service_pump<W, R1, R2, F, Fut>(
        self: &Arc<Self>,
        app: App,
        instance: Arc<Mutex<RunningService>>,
        cancel: CancellationToken,
        mut stdin_rx: mpsc::Receiver<String>,
        mut stdin: W,
        stdout: R1,
        stderr: R2,
        cleanup: F,
    ) where
        W: AsyncWrite + Unpin + Send + 'static,
        R1: AsyncRead + Unpin + Send + 'static,
        R2: AsyncRead + Unpin + Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (ext_id, name) = {
            let s = instance.lock().unwrap();
            (s.ext_id.clone(), s.name.clone())
        };
        let mgr = Arc::clone(self);
        app.workers.clone().spawn(crate::delegation::inherit(async move {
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
                                Ok(Some(_)) => {}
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
                                instance.lock().unwrap().events_emitted += 1;
                                let ev = json!({
                                    "type": "service.message",
                                    "service": name,
                                    "payload": payload,
                                });
                                let result = tokio::select! {
                                    _ = cancel.cancelled() => break,
                                    res = app.extensions.dispatch_event(&app,&ext_id,ev) => res,
                                };
                                if let Err(e)=result {tracing::warn!(ext_id=%ext_id,error=%e,"ext service on_event failed");}
                            }
                            Ok(None) => break,
                            Err(e) => {
                                instance.lock().unwrap().last_error = Some(e.to_string());
                                break;
                            }
                        }
                    }
                }
            }

            cancel.cancel();
            stdin_task.abort();
            stderr_task.abort();
            cleanup().await;

            let instance_id = instance.lock().unwrap().instance_id;
            let mut registry = mgr.services.lock().unwrap();
            registry.live.remove(&instance_id);
            if let Some(current) = registry.entries.get(&(ext_id, name)) {
                let mut current = current.lock().unwrap();
                if current.instance_id == instance_id { current.running = false; }
            }
        }));
    }

    #[cfg(unix)]
    async fn spawn_child(
        self: &Arc<Self>,
        app: App,
        instance: Arc<Mutex<RunningService>>,
        spec: StartServiceSpec,
        cwd: PathBuf,
        cancel: CancellationToken,
        stdin_rx: mpsc::Receiver<String>,
    ) -> Result<Option<u32>> {
        use std::os::unix::process::CommandExt;
        use std::process::{Command, Stdio};

        let StartServiceSpec {
            program: prog,
            args,
            env: env_map,
            ..
        } = spec;
        let starting = cancel.clone();
        let (mut child, watcher) = tokio::task::spawn_blocking(move || -> Result<_> {
            if starting.is_cancelled() {
                return Err(Error::conflict("service start cancelled"));
            }
            let watcher = crate::proc_cage::try_watcher();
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
            for name in crate::proc_cage::STRIPPED_ENV {
                cmd.env_remove(name);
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

        let pipes = (|| -> std::io::Result<_> {
            // All three handles were requested with Stdio::piped at spawn.
            Ok((
                tokio::process::ChildStdin::from_std(child.stdin.take().expect("piped stdin"))?,
                tokio::process::ChildStdout::from_std(child.stdout.take().expect("piped stdout"))?,
                tokio::process::ChildStderr::from_std(child.stderr.take().expect("piped stderr"))?,
            ))
        })();
        let (stdin, stdout, stderr) = match pipes {
            Ok(pipes) => pipes,
            Err(err) => {
                let _ = crate::proc_cage::reap_group(child, pgid, watcher).await;
                return Err(err.into());
            }
        };

        self.spawn_service_pump(
            app,
            instance,
            cancel,
            stdin_rx,
            stdin,
            stdout,
            stderr,
            move || async move {
                let _ = crate::proc_cage::reap_group(child, pgid, watcher).await;
            },
        );
        Ok(Some(child_pid))
    }

    #[cfg(windows)]
    async fn spawn_child(
        self: &Arc<Self>,
        app: App,
        instance: Arc<Mutex<RunningService>>,
        spec: StartServiceSpec,
        cwd: PathBuf,
        cancel: CancellationToken,
        stdin_rx: mpsc::Receiver<String>,
    ) -> Result<Option<u32>> {
        let env_entries: Vec<(std::ffi::OsString, std::ffi::OsString)> = spec
            .env
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        let starting = cancel.clone();
        let (job, stdout, stdin, stderr) = tokio::task::spawn_blocking(move || {
            if starting.is_cancelled() {
                return Err(Error::conflict("service start cancelled"));
            }
            crate::proc_cage::spawn_stdio_in_job(&spec.program, &spec.args, &cwd, env_entries)
                .map_err(|e| Error::bad(format!("failed to spawn service {}: {e}", spec.program)))
        })
        .await
        .map_err(|e| Error::internal(format!("service spawn task failed: {e}")))??;

        self.spawn_service_pump(
            app,
            instance,
            cancel,
            stdin_rx,
            stdin,
            stdout,
            stderr,
            move || async move {
                let _ = job.terminate().await;
            },
        );
        Ok(None)
    }
}
