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
struct Pipe {
    _lifetime: oneshot::Sender<()>,
    read: tokio::sync::Mutex<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    write: tokio::sync::Mutex<tokio::io::WriteHalf<tokio::io::DuplexStream>>,
    closed: CancellationToken,
}
pub(super) struct Worker {
    backend: Option<V>,
    pipes: Mutex<HashMap<String, Arc<Pipe>>>,
    source: mygo_ports::Source,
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
    async fn invoke(
        self: &Arc<Self>,
        backend: (String, V),
        args: V,
        annotation: V,
        source: mygo_ports::Source,
    ) -> Result<V> {
        static CALLS: Semaphore = Semaphore::const_new(8);
        let _slot = CALLS.try_acquire().map_err(|_| Limit)?;
        let (code, item) = backend;
        let id = item["entryId"]
            .as_str()
            .ok_or(Invalid)?
            .parse()
            .map_err(|_| Invalid)?;
        let cancel = source.revoked.child_token();
        let _guard = cancel.clone().drop_guard();
        let worker = Worker {
            source,
            engine: self.clone(),
            id,
            space: "/".into(),
            canvas: String::new(),
            job: JobId::new().map_err(|_| Storage)?,
            cancel: cancel.clone(),
            probe: args.is_null(),
            detach: Default::default(),
            live: Default::default(),
            pipes: Default::default(),
            backend: Some(json!({"item":item,"args":args,"annotation":annotation})),
        };
        let (tx, rx) = oneshot::channel();
        self.pool
            .submit(
                self.slots.clone().try_acquire_owned().map_err(|_| Limit)?,
                worker,
                code,
                cancel,
                tx,
            )
            .map_err(|_| Storage)?;
        let out = tokio::time::timeout(Duration::from_secs(8), rx)
            .await
            .map_err(|_| DeliveryUnknown)?
            .map_err(|_| DeliveryUnknown)?;
        if out.error.is_some() {
            return Err(Invalid);
        }
        let (blocks, _guard) = out.output.into_output();
        let [Part::Text(text)] = blocks.parts.as_slice() else {
            return Err(Invalid);
        };
        if text.len() > 262144 {
            return Err(Limit);
        }
        let result: V = serde_json::from_str(text).map_err(|_| Invalid)?;
        Ok(result)
    }
    pub async fn context(self: &Arc<Self>, uri: String, source: mygo_ports::Source) -> Result<V> {
        if !uri.contains('#') {
            let e = self.db.query(Query::Stat, json!({"uri":uri})).await?;
            let id = e["entryId"]
                .as_str()
                .ok_or(Invalid)?
                .parse()
                .map_err(|_| Invalid)?;
            if let Some(backend) = self.db.backend(id, None).await? {
                let parts = self.invoke(backend, V::Null, V::Null, source).await?;
                return self.db.context_parts(parts).await;
            }
        }
        self.db.context(uri).await
    }
    pub(super) async fn extension(
        self: &Arc<Self>,
        id: EntryId,
        mut args: V,
        key: String,
        source: mygo_ports::Source,
    ) -> Result<V> {
        let ticket = match self
            .db
            .reserve_extension(id, key.clone(), args.clone())
            .await?
        {
            Ok(t) => t,
            Err(v) => return Ok(v),
        };
        let backend = match self.db.backend(id, Some(args.clone())).await {
            Ok(Some(b)) => b,
            r => {
                return self
                    .db
                    .finish_extension(ticket, Err(r.err().unwrap_or(Forbidden)))
                    .await;
            }
        };
        args["commandId"] = json!(key);
        let result = self
            .invoke(backend, args, V::Null, source)
            .await
            .map_err(|_| DeliveryUnknown)?;
        self.db.finish_extension(ticket, Ok(result)).await
    }
    pub(super) async fn references(
        self: &Arc<Self>,
        id: EntryId,
        args: &V,
        source: mygo_ports::Source,
    ) -> Result<V> {
        let mut refs = vec![];
        let mut budget = 1048576usize;
        for p in args["payload"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .take(128)
        {
            refs.push(V::Null);
            if p["type"] != "ref" {
                continue;
            }
            let mut uri = p["uri"].as_str().ok_or(Invalid)?.to_owned();
            if uri.contains('#') {
                continue;
            }
            if !uri.starts_with('/') && !uri.contains("://") {
                uri = format!("{}/{}", self.db.space(id).await?.trim_end_matches('/'), uri)
            }
            let e = self.db.query(Query::Stat, json!({"uri":uri})).await?;
            let target = e["entryId"]
                .as_str()
                .ok_or(Invalid)?
                .parse()
                .map_err(|_| Invalid)?;
            if e["extType"].as_str().is_none_or(|t| t.starts_with("mygo/")) {
                continue;
            }
            let Some(backend) = self.db.backend(target, None).await? else {
                continue;
            };
            let mut snapshot =
                json!({"id":target,"revision":backend.1["revision"],"heads":backend.1["heads"]});
            let mut annotation = V::Null;
            if let Some(cid) = p.get("commentId") {
                let notes = self.db.annotations(target).await?;
                snapshot["notes"] = notes["revision"].clone();
                annotation = notes["comments"]
                    .as_array()
                    .and_then(|a| a.iter().find(|c| c["id"] == *cid))
                    .ok_or(Missing)?
                    .clone();
            }
            let parts = self
                .invoke(backend, V::Null, annotation, source.clone())
                .await?;
            budget = budget.checked_sub(parts.to_string().len()).ok_or(Limit)?;
            snapshot["parts"] = parts;
            *refs.last_mut().ok_or(Storage)? = snapshot;
        }
        Ok(V::Array(refs))
    }
    pub(super) async fn bridge(
        self: &Arc<Self>,
        id: EntryId,
        c: Arc<Control>,
        name: String,
        args: V,
    ) -> Option<V> {
        let wait = name == "codemode_wait";
        let code = args[if wait { "trigger_code" } else { "code" }]
            .as_str()
            .unwrap_or_default();
        let event = async {
            loop {
                let wake = c.input.notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                if !self
                    .db
                    .query(Query::Inbox, json!({"id":id,"limit":"1"}))
                    .await
                    .ok()?
                    .as_array()?
                    .is_empty()
                {
                    return Some(json!({"text":"input"}));
                }
                wake.await
            }
        };
        if wait && code.is_empty() {
            return tokio::select! {_=c.stop.cancelled()=>None,r=event=>r};
        }
        if code.is_empty() || code.len() > 262144 {
            return None;
        }
        let (space, canvas) = self.db.scope(id).await.ok()?;
        let cancel = c.stop.child_token();
        let _guard = cancel.clone().drop_guard();
        let (tx, rx) = oneshot::channel();
        let worker = Worker {
            source: c.source.clone(),
            engine: self.clone(),
            id,
            space,
            canvas,
            job: JobId::new().ok()?,
            cancel: cancel.clone(),
            probe: wait,
            detach: Mutex::new(None),
            live: Default::default(),
            backend: None,
            pipes: Default::default(),
        };
        self.pool
            .submit(
                self.slots.clone().try_acquire_owned().ok()?,
                worker,
                code.to_owned(),
                cancel,
                tx,
            )
            .ok()?;
        tokio::select! {biased;_=c.stop.cancelled()=>None,r=event,if wait=>r,r=rx=>Some(output(r).0),_=tokio::time::sleep(Duration::from_secs(90))=>None}
    }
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
                    source: c.source.clone(),
                    engine: self.clone(),
                    id,
                    space,
                    canvas,
                    job,
                    cancel: cancel.clone(),
                    probe: wait,
                    detach: Mutex::new(Some(signal)),
                    live: Mutex::default(),
                    backend: None,
                    pipes: Default::default(),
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
    fn backend(&self) -> Option<&V> {
        self.backend.as_ref()
    }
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
        if self.source.revoked.is_cancelled() {
            return Err("revoked".into());
        }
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
    async fn channel(&self, op: &str, v: V, data: Option<Vec<u8>>) -> HostResult {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        if op == "channel" {
            let stream = self
                .engine
                .net
                .channel(
                    v["target"].as_str().ok_or("target")?.into(),
                    v["service"].as_str().ok_or("service")?.into(),
                    self.source.clone(),
                )
                .await
                .ok_or("service unavailable")?;
            let (r, w) = tokio::io::split(stream.stream);
            let id = key()?;
            let mut pipes = self.pipes.lock().unwrap();
            if pipes.len() >= 4 {
                return Err("channel limit".into());
            }
            pipes.insert(
                id.clone(),
                Arc::new(Pipe {
                    _lifetime: stream.lifetime,
                    read: r.into(),
                    write: w.into(),
                    closed: Default::default(),
                }),
            );
            return Ok(Reply::value(json!(id)));
        }
        let id = v["id"].as_str().ok_or("channel")?;
        if op == "channel.close" {
            if let Some(p) = self.pipes.lock().unwrap().remove(id) {
                p.closed.cancel()
            }
            return Ok(Reply::value(V::Null));
        }
        let p = self
            .pipes
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or("closed")?;
        tokio::select! {_=p.closed.cancelled()=>Err("closed".into()),result=async{
            if op=="channel.read"{
                let mut bytes=vec![0;65536];
                let n=p.read.try_lock().map_err(|_|"pending read")?.read(&mut bytes).await?;
                bytes.truncate(n);
                return Ok(Reply{value:V::Null,data:Some(bytes.into())})
            }
            let data=data.filter(|v|v.len()<=65536).ok_or("chunk limit")?;
            p.write.try_lock().map_err(|_|"pending write")?.write_all(&data).await?;
            Ok(Reply::value(V::Null))
        }=>result}
    }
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
        if op.starts_with("channel") {
            return self.channel(op, v, data).await;
        }
        let home = std::env::home_dir();
        let db = &self.engine.db;
        if matches!(op, "exec" | "http" | "mcp") {
            use base64::prelude::{BASE64_STANDARD as B64, Engine as _};
            let mut target = v
                .as_object_mut()
                .ok_or("invalid")?
                .remove("target")
                .and_then(|s| s.as_str().map(str::to_owned))
                .ok_or("missing node")?;
            if target == "local" {
                target = self.engine.net.local_id().into()
            }
            if op == "mcp" || target != self.engine.net.local_id() {
                let mut r=self.engine.net.delegate(target,json!({"op":if op=="mcp"{"mcp"}else{"cap"},"args":{"method":op,"args":v,"space":self.space,"data":data.map(|d|B64.encode(d))}}),&self.source).await.ok_or("node operation unavailable")?;
                return Ok(Reply {
                    value: r["value"].take(),
                    data: r["data"]
                        .as_str()
                        .map(|s| B64.decode(s).map(Bytes::from))
                        .transpose()
                        .map_err(|_| "invalid response")?,
                });
            }
        }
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
        if matches!(
            op,
            "read" | "write" | "cp" | "mv" | "rm" | "list" | "stat" | "mkdir"
        ) && !(path.starts_with("node://local/")
            && (v["to"]
                .as_str()
                .is_some_and(|s| s.starts_with("node://local/"))
                || (v["to"].is_null() && op != "write")))
            && let Some((value, bytes)) = self
                .engine
                .routed(Some(&self.source), false, op, &v, data.as_deref())
                .await
                .map_err(err)?
        {
            return Ok(Reply {
                value,
                data: bytes.map(Bytes::from),
            });
        }
        let disk = path
            .strip_prefix("node://local")
            .filter(|p| p.starts_with('/'));
        let target = v["to"]
            .as_str()
            .and_then(|s| s.strip_prefix("node://local"))
            .filter(|s| s.starts_with('/'))
            .map(str::to_string);
        if let ("cp", Some(src), Some(dst)) = (op, disk, target.as_deref()) {
            let mut input = tokio::fs::File::open(src).await?;
            if !input.metadata().await?.is_file() {
                return Err("regular files only".into());
            }
            let mut out = tokio::fs::File::create_new(dst).await?;
            return Ok(Reply::value(json!(
                tokio::io::copy(&mut input, &mut out).await?
            )));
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
            "context" => self
                .engine
                .context(path, self.source.clone())
                .await
                .map_err(err)?,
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
                    self.engine
                        .call_from(id, args, command, self.source.clone())
                        .await
                        .map_err(err)?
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
                    "rm" => {
                        return self
                            .engine
                            .delete(v, key()?)
                            .await
                            .map(Reply::value)
                            .map_err(err);
                    }
                    "cp" => Op::Copy,
                    "mkdir" => Op::Mkdir,
                    _ => return Err("invalid operation".into()),
                };
                db.execute(cmd, v, key()?).await.map_err(err)?
            }
        };
        Ok(Reply::value(value))
    }
}
pub(super) fn source(e: &V) -> V {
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
