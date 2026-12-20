use super::*;
use bytes::Bytes;
use mygo_foundation::{
    HostError, JsMemorySnapshot, Reply,
    output::{OutputBlob, Part},
};
use mygo_host::{
    files, http,
    live::{CommandGuard, CommandPreview, LiveState},
};
use mygo_sandbox::{Host, Identity, Outcome, Request};
use tokio::sync::{OwnedSemaphorePermit, oneshot};

type Output = (V, Option<Vec<u8>>);
fn failed(s: &str) -> Output {
    (json!({"text":s,"error":true}), None)
}
pub(super) struct Attachment(Bytes);
impl OutputBlob for Attachment {
    fn prepare(bytes: Bytes) -> std::result::Result<Self, String> {
        Ok(Self(bytes))
    }
    fn valid_mime(_: &str, _: &str) -> bool {
        false
    }
}
fn output(out: std::result::Result<Outcome<Attachment>, oneshot::error::RecvError>) -> Output {
    let Ok(out) = out else {
        return failed("unknown");
    };
    if let Some(error) = out.error {
        return failed(&error[..error.floor_char_boundary(2048)]);
    }
    let (data, _guard) = out.output.into_output();
    let mut text = String::new();
    let mut full = None;
    for p in data.parts {
        match p {
            Part::Text(t) => text.push_str(&t),
            Part::Bytes { blob, .. } => full = Some(blob.0.to_vec()),
            _ => return failed("unsupported output"),
        }
    }
    if text.len() > 4096 {
        let preview = format!(
            "{}\n… [full output archived] …\n{}",
            &text[..text.floor_char_boundary(2048)],
            &text[text.ceil_char_boundary(text.len() - 2048)..]
        );
        if full.is_none() {
            full = Some(text.into_bytes())
        }
        text = preview
    }
    (json!({"text":text}), full)
}
pub(super) struct Worker {
    engine: Arc<Engine>,
    id: EntryId,
    space: String,
    canvas: String,
    job: JobId,
    cancel: CancellationToken,
    probe: bool,
    detach: Mutex<Option<oneshot::Sender<oneshot::Sender<bool>>>>,
    live: Mutex<LiveState>,
}
impl Engine {
    pub(super) async fn tool(
        self: &Arc<Self>,
        id: EntryId,
        run: RunId,
        a: RecordId,
        p: V,
        c: Arc<Control>,
    ) -> Result<()> {
        let call = p["callId"].as_str().ok_or(Invalid)?.to_owned();
        let wait = p["name"] == "codemode_wait";
        let (value, full) = if c.stop.is_cancelled() {
            failed("cancelled")
        } else if p["truncated"] == true {
            failed("truncated: not executed")
        } else if wait || p["name"] == "codemode" {
            let code = p["input"][if wait { "trigger_code" } else { "code" }].as_str();
            let event = async {
                let deadline = tokio::time::sleep(Duration::from_secs(3600));
                tokio::pin!(deadline);
                loop {
                    let notified = c.input.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self
                        .db
                        .query(Query::Inbox, json!({"id":id,"limit":"1"}))
                        .await
                        .is_ok_and(|v| v != json!([]))
                    {
                        return "input available";
                    }
                    if code.is_none()
                        && !self.tasks.lock().unwrap().values().any(|t| t.branch == id)
                    {
                        return "no active tasks";
                    }
                    tokio::select! {
                        _=notified=>continue,
                        _=c.pause.cancelled()=>return "paused",
                        _=&mut deadline=>return "timeout"
                    }
                }
            };
            if wait && code.is_none() {
                (json!({"text":event.await}), None)
            } else if let Some(code) = code.filter(|s| !s.is_empty() && s.len() <= 262144) {
                let job = JobId::new().map_err(|_| Storage)?;
                let cancel = c.stop.child_token();
                let guard = cancel.clone().drop_guard();
                let (tx, mut rx) = oneshot::channel();
                let (signal, mut detach) = oneshot::channel();
                let (space, canvas) = self.db.scope(id).await?;
                let worker = Worker {
                    engine: self.clone(),
                    id,
                    space,
                    canvas,
                    job,
                    cancel: cancel.clone(),
                    probe: wait,
                    detach: Mutex::new(Some(signal)),
                    live: Mutex::default(),
                };
                let slot = self.slots.clone().try_acquire_owned();
                if !slot.is_ok_and(|permit| {
                    self.pool
                        .submit(permit, worker, code.to_owned(), cancel.clone(), tx)
                        .is_ok()
                }) {
                    failed("JS capacity exceeded")
                } else if wait {
                    tokio::select! {biased;msg=event=>(json!({"text":msg}),None),r=&mut rx=>output(r)}
                } else {
                    let ack = tokio::select! {biased;Ok(ack)=&mut detach=>Some(ack),r=&mut rx=>{let (v,full)=output(r);self.db.tool(id,run,a,call,v,full).await?;self.changed(id);return Ok(())},_=tokio::time::sleep(Duration::from_secs(90))=>None};
                    let receipt = json!({"taskId":job,"text":format!("detached {job}")});
                    let permit = self.background.clone().try_acquire_owned();
                    let admission = match permit {
                        Ok(permit) => self
                            .db
                            .tool(id, run, a, call.clone(), receipt, None)
                            .await
                            .map(|_| permit),
                        Err(_) => Err(Limit),
                    };
                    let permit = match admission {
                        Ok(permit) => permit,
                        Err(e) => {
                            cancel.cancel();
                            drop(ack);
                            let _ = rx.await;
                            if matches!(e, Limit) {
                                self.db
                                    .tool(
                                        id,
                                        run,
                                        a,
                                        call,
                                        json!({"text":"background capacity exceeded","error":true}),
                                        None,
                                    )
                                    .await?;
                                self.changed(id);
                                return Ok(());
                            }
                            return Err(e);
                        }
                    };
                    let ended = CancellationToken::new();
                    self.tasks.lock().unwrap().insert(
                        job,
                        Background {
                            branch: id,
                            cancel: guard.disarm(),
                            ended: ended.clone(),
                        },
                    );
                    if let Some(ack) = ack {
                        let _ = ack.send(true);
                    }
                    let engine = self.clone();
                    tokio::spawn(async move {
                        let (value, full) = output(rx.await);
                        drop(permit);
                        let result = engine.db.complete(job.to_string(), value, full).await;
                        engine.tasks.lock().unwrap().remove(&job);
                        ended.cancel();
                        engine.input(id);
                        engine.changed(id);
                        if result.is_err() {
                            engine
                                .hub
                                .publish_branch(id, "task.error", json!({"id":job}))
                        }
                    });
                    self.changed(id);
                    return Ok(());
                }
            } else {
                failed("invalid code")
            }
        } else {
            failed("unknown tool")
        };
        self.db.tool(id, run, a, call, value, full).await?;
        self.changed(id);
        Ok(())
    }
}
fn err(e: mygo_state::Error) -> HostError {
    format!("{e:?}").into()
}
fn key() -> std::result::Result<String, HostError> {
    CommandId::new()
        .map(|k| k.to_string())
        .map_err(|_| "id generation failed".into())
}
type HostResult = std::result::Result<Reply, HostError>;
impl Host for Worker {
    type Blob = Attachment;
    type Permit = OwnedSemaphorePermit;
    fn identity(&self) -> Identity<'_> {
        Identity {
            branch: self.id,
            directory: &self.space,
            canvas: &self.canvas,
            task: Some(self.job.to_string()),
        }
    }
    fn close(&self, _: u32) {}
    fn log(&self, line: Option<&[u8]>) {
        self.live.lock().unwrap().log(line)
    }
    fn console_output(&self, failed: bool) -> Option<String> {
        self.live.lock().unwrap().console_output(failed)
    }
    fn memory_usage(&self, _: JsMemorySnapshot) {}
    async fn call(&self, request: Request<Attachment>) -> HostResult {
        match request {
            Request::Detach(_) if !self.probe => {
                let (ack, rx) = oneshot::channel();
                let tx = self
                    .detach
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or("already detached")?;
                tx.send(ack).map_err(|_| "detachment refused")?;
                rx.await.map_err(|_| "detachment failed")?;
                Ok(Reply::value(json!(self.job)))
            }
            Request::Io { op, args, data, .. } => {
                if self.probe
                    && !matches!(
                        op.as_str(),
                        "read" | "stat" | "list" | "glob" | "context" | "actions" | "sleep"
                    )
                {
                    return Err("read-only probe".into());
                }
                if op == "exec" {
                    return self.io(&op, args, data).await;
                }
                tokio::select! {biased;_=self.cancel.cancelled()=>Err("cancelled".into()),r=self.io(&op,args,data)=>r}
            }
            _ => Err("unsupported operation".into()),
        }
    }
}
impl Worker {
    fn path(&self, path: &str) -> String {
        if path.starts_with('/') || path.contains("://") {
            path.into()
        } else if path == "." {
            self.space.clone()
        } else {
            format!("{}/{}", self.space.trim_end_matches('/'), path)
        }
    }
    async fn io(&self, op: &str, mut v: V, data: Option<Vec<u8>>) -> HostResult {
        let home = std::env::home_dir();
        let db = &self.engine.db;
        match op {
            "sleep" => {
                tokio::time::sleep(Duration::from_millis(
                    v["ms"]
                        .as_u64()
                        .filter(|n| *n <= 3600000)
                        .ok_or("invalid duration")?,
                ))
                .await;
                return Ok(Reply::value(V::Null));
            }
            "exec" => {
                let cmd = mygo_host::Command::validate(home.as_deref(), v)?;
                let guard = CommandGuard::start(&self.live, "local", cmd.program(), None);
                return cmd
                    .execute(data, self.cancel.clone(), &CommandPreview::Local(&guard))
                    .await
                    .map(Reply::value)
                    .map_err(Into::into);
            }
            "http" => {
                let resp =
                    http::execute_http_prepared(&self.engine.http, &v, None, data, false).await?;
                return http::collect_http_body("http.fetch", resp).await;
            }
            _ => (),
        }
        let path = self.path(v["uri"].as_str().ok_or("missing URI")?);
        v["uri"] = json!(path);
        v.as_object_mut().ok_or("invalid arguments")?.remove("id");
        if let Some(to) = v["to"].as_str() {
            v["to"] = json!(self.path(to))
        }
        let disk = path
            .strip_prefix("node://local")
            .filter(|p| p.starts_with('/'));
        let target = v["to"]
            .as_str()
            .and_then(|s| s.strip_prefix("node://local"))
            .filter(|s| s.starts_with('/'))
            .map(str::to_string);
        if op == "cp" && (disk.is_some() || target.is_some()) {
            return self.copy(disk, target.as_deref(), v).await;
        }
        if let Some(local) = disk {
            if matches!(op, "list" | "glob") {
                let mut dir = tokio::fs::read_dir(local).await?;
                let mut out = vec![];
                while let Some(e) = dir.next_entry().await? {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if op == "list" || glob(&name, v["pattern"].as_str().ok_or("pattern")?) {
                        out.push(name)
                    }
                    if out.len() > 4096 {
                        return Err("directory limit".into());
                    }
                }
                return Ok(Reply::value(json!(out)));
            }
            v["path"] = json!(local);
            v.as_object_mut().unwrap().remove("encoding");
            let method = match op {
                "mv" => {
                    v["from"] = json!(local);
                    v["to"] = json!(target.ok_or("use cp across sources")?);
                    "fs.rename"
                }
                "rm" => "fs.remove",
                "read" => "fs.read",
                "write" => "fs.write",
                "stat" => "fs.stat",
                "mkdir" => "fs.mkdir",
                _ => return Err("unsupported node operation".into()),
            };
            return files::execute_local(home.as_deref(), &self.cancel, method, &v, data).await;
        }
        let value = match op {
            "context" => db.context(path).await.map_err(err)?,
            "actions" | "call" => {
                let e = match db.query(Query::Stat, v.clone()).await {
                    Err(Missing)
                        if v["action"] == "place" && path.ends_with("/.mygo/default.canvas") =>
                    {
                        let owner = path.strip_suffix("/.mygo/default.canvas").unwrap();
                        db.query(
                            Query::Stat,
                            json!({"uri":if owner.is_empty(){"/"}else{owner}}),
                        )
                        .await
                        .map_err(err)?
                    }
                    other => other.map_err(err)?,
                };
                let id = e["entryId"]
                    .as_str()
                    .ok_or("entry")?
                    .parse()
                    .map_err(|_| "id")?;
                if op == "actions" {
                    self.engine.actions(id).await.map_err(err)?
                } else {
                    if self.id == id && v["action"] == "stop" {
                        return Err("cannot wait on self".into());
                    }
                    let mut args = v["args"].take();
                    if !args.is_object() {
                        return Err("invalid args".into());
                    }
                    if v["action"] == "place"
                        && let Some(raw) = args["target"].as_str()
                        && raw.parse::<EntryId>().is_err()
                    {
                        args["target"] = json!(self.path(raw))
                    }
                    args["id"] = json!(id);
                    args["action"] = v["action"].take();
                    let command = match args
                        .as_object_mut()
                        .ok_or("invalid args")?
                        .remove("commandId")
                    {
                        Some(V::String(id)) => id,
                        Some(_) => return Err("invalid commandId".into()),
                        None => key()?,
                    };
                    self.engine.call(id, args, command).await.map_err(err)?
                }
            }
            "read" => {
                let cut = if path.starts_with("mygo://") {
                    path.split_once('#')
                } else {
                    None
                };
                if let Some((uri, cursor)) = cut {
                    v["uri"] = json!(uri);
                    v["cursor"] = json!(cursor)
                }
                let e = db.query(Query::Read, v.clone()).await.map_err(err)?;
                if e["kind"] == "stream" {
                    let page = db.query(Query::Records, v).await.map_err(err)?;
                    if cut.is_some() {
                        page.as_array()
                            .and_then(|a| a.last())
                            .cloned()
                            .ok_or("missing record")?
                    } else {
                        page
                    }
                } else if let Some(text) = e["text"].as_str().filter(|_| v["encoding"] != "bytes") {
                    json!(text)
                } else {
                    if e["length"].as_u64().is_none_or(|n| n > 8388608) {
                        return Err("use cp for large files".into());
                    }
                    let mut r = db.reader(source(&e)).await.map_err(err)?;
                    let mut bytes = vec![];
                    while let Some(chunk) = r.next_chunk().await.map_err(err)? {
                        bytes.extend(chunk)
                    }
                    return Ok(Reply {
                        value: V::Null,
                        data: Some(bytes.into()),
                    });
                }
            }
            "list" | "stat" | "glob" => db
                .query(
                    match op {
                        "list" => Query::List,
                        "stat" => Query::Stat,
                        _ => Query::Glob,
                    },
                    v,
                )
                .await
                .map_err(err)?,
            _ => {
                let cmd = match op {
                    "write" => {
                        let bytes = data.ok_or("data required")?;
                        let mut upload = db.begin_upload(bytes.len()).await.map_err(err)?;
                        for chunk in bytes.chunks(65536) {
                            upload.push(chunk.to_vec()).await.map_err(err)?
                        }
                        return upload.write(v).await.map(Reply::value).map_err(err);
                    }
                    "mv" => Op::Move,
                    "rm" => Op::Delete,
                    "cp" => Op::Copy,
                    "mkdir" => Op::Mkdir,
                    _ => return Err("invalid operation".into()),
                };
                db.execute(cmd, v, key()?).await.map_err(err)?
            }
        };
        Ok(Reply::value(value))
    }
    async fn copy(&self, from: Option<&str>, to: Option<&str>, v: V) -> HostResult {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let db = &self.engine.db;
        if let Some(path) = from {
            let mut input = tokio::fs::File::open(path).await?;
            let meta = input.metadata().await?;
            if !meta.is_file() {
                return Err("regular files only".into());
            }
            if let Some(dest) = to {
                let mut file = tokio::fs::File::create_new(dest).await?;
                return Ok(Reply::value(json!(
                    tokio::io::copy(&mut input, &mut file).await?
                )));
            }
            let mut u = db.begin_upload(meta.len() as usize).await.map_err(err)?;
            let mut buf = vec![0; 65536];
            loop {
                let n = input.read(&mut buf).await?;
                if n == 0 {
                    break;
                }
                u.push(buf[..n].to_vec()).await.map_err(err)?
            }
            return u
                .write(json!({"uri":v["to"],"baseRevision":v["baseRevision"]}))
                .await
                .map(Reply::value)
                .map_err(err);
        }
        let e = db.query(Query::Read, v).await.map_err(err)?;
        let mut r = db.reader(source(&e)).await.map_err(err)?;
        let mut file = tokio::fs::File::create_new(to.ok_or("destination")?).await?;
        while let Some(chunk) = r.next_chunk().await.map_err(err)? {
            file.write_all(&chunk).await?
        }
        Ok(Reply::value(e["length"].clone()))
    }
}
fn source(e: &V) -> V {
    json!({"owner_kind":"revision","slot":"0","owner_id":e["revision"],"hash":e["hash"]})
}
fn glob(name: &str, pattern: &str) -> bool {
    let (mut i, mut j, mut retry) = (0, 0, None);
    let p = pattern.as_bytes();
    let n = name.as_bytes();
    while i < n.len() {
        if p.get(j) == Some(&b'*') {
            j += 1;
            retry = Some((i, j))
        } else if p.get(j).is_some_and(|b| *b == b'?' || *b == n[i]) {
            i += 1;
            j += 1
        } else if let Some((k, r)) = retry {
            i = k + 1;
            j = r;
            retry = Some((i, j))
        } else {
            return false;
        }
    }
    p[j..].iter().all(|b| *b == b'*')
}
