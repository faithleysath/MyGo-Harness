use super::{Blocks, Host, HostError, Job, Outcome, Reply};
use crate::id::{EntryId, MessageId, RevisionId, UploadId};
use crate::principal::BlobOwnerKind;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use rquickjs::{
    Array, AsyncContext, AsyncRuntime, Ctx, Error, Exception, Function, Object, Persistent,
    Promise, Result as JsResult, String as JsString, TypedArray, Value, context::EvalOptions,
    object::Property, qjs,
};
use std::{
    borrow::Cow,
    cell::{Cell, RefCell},
    collections::HashMap,
    future::{Future, poll_fn},
    io,
    rc::{Rc, Weak},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::Poll,
    thread,
    time::Instant,
};
use tokio::{
    runtime::Builder,
    sync::{Semaphore, SemaphorePermit, mpsc},
    task::{Id, JoinError, JoinSet, LocalSet},
};
use tokio_util::sync::CancellationToken;

const MIB: usize = 1024 * 1024;
const IO_BYTES: usize = 8 * MIB;
const METADATA_BYTES: usize = 256 * 1024;
const HOST_CALLS: usize = 16;
const JOBS_PER_TURN: usize = 64;
const SYNC_CPU_LIMIT_MS: u64 = 30_000;
const MAX_UNHANDLED_REJECTIONS: usize = 16;
static IO_SLOTS: Semaphore = Semaphore::const_new(32);

fn exempt_from_io_slots(op: &str) -> bool {
    matches!(
        op,
        "sleep" | "task.list" | "task.status" | "task.kill" | "task.renew" | "cluster.nodes"
    )
}

struct SyncTurnGuard<'a>(&'a AtomicU64);

impl<'a> SyncTurnGuard<'a> {
    fn enter(slot: &'a AtomicU64, origin: Instant) -> Self {
        let elapsed = u64::try_from(origin.elapsed().as_millis()).unwrap_or(u64::MAX - 1);
        slot.store(elapsed.saturating_add(1), Ordering::Relaxed);
        Self(slot)
    }
}

impl Drop for SyncTurnGuard<'_> {
    fn drop(&mut self) {
        self.0.store(0, Ordering::Relaxed);
    }
}

pub(crate) fn io_slots_stats() -> (usize, usize) {
    (32usize.saturating_sub(IO_SLOTS.available_permits()), 32)
}

struct Scripts {
    decoder: Box<[u8]>,
    webapi: Box<[u8]>,
    bootstrap: Box<[u8]>,
}

impl Scripts {
    fn get() -> io::Result<&'static Self> {
        static CACHE: OnceLock<Result<Scripts, String>> = OnceLock::new();
        CACHE
            .get_or_init(|| {
                let rt = rquickjs::Runtime::new().map_err(|e| e.to_string())?;
                let context = rquickjs::Context::full(&rt).map_err(|e| e.to_string())?;
                context.with(|ctx| {
                    let compile = |lz4: &[u8]| {
                        let source = crate::decompress_asset_str(lz4);
                        compile_factory(&ctx, &source).map_err(|e| describe(&ctx, e))
                    };
                    Ok(Self {
                        decoder: compile(include_bytes!(concat!(
                            env!("OUT_DIR"),
                            "/decoder.js.lz4"
                        )))?,
                        webapi: compile(include_bytes!(concat!(
                            env!("OUT_DIR"),
                            "/webapi.js.lz4"
                        )))?,
                        bootstrap: compile(include_bytes!(concat!(
                            env!("OUT_DIR"),
                            "/bootstrap.js.lz4"
                        )))?,
                    })
                })
            })
            .as_ref()
            .map_err(|e| io::Error::other(e.as_str()))
    }
}

pub(crate) fn compile_factory(ctx: &Ctx<'_>, source: &str) -> JsResult<Box<[u8]>> {
    compile_factory_with(ctx, source, true)
}

pub(crate) fn compile_factory_with(
    ctx: &Ctx<'_>,
    source: &str,
    strict: bool,
) -> JsResult<Box<[u8]>> {
    let source = std::ffi::CString::new(source)?;
    let mut flags = qjs::JS_EVAL_TYPE_GLOBAL | qjs::JS_EVAL_FLAG_COMPILE_ONLY;
    if strict {
        flags |= qjs::JS_EVAL_FLAG_STRICT;
    }
    // SAFETY: Eval requires a NUL terminator. The compiled value is owned by this
    // context. JS_WriteObject borrows it and returns a separately owned buffer.
    unsafe {
        let raw = ctx.as_raw().as_ptr();
        let compiled = qjs::JS_Eval(
            raw,
            source.as_ptr(),
            source.as_bytes().len() as _,
            c"eval_script".as_ptr(),
            flags as _,
        );
        if qjs::JS_IsException(compiled) {
            return Err(Error::Exception);
        }
        let compiled = Value::from_raw(ctx.clone(), compiled);
        let mut len = 0;
        let bytes = qjs::JS_WriteObject(
            raw,
            &mut len,
            compiled.as_raw(),
            qjs::JS_WRITE_OBJ_BYTECODE as _,
        );
        if bytes.is_null() {
            return Err(Error::Exception);
        }
        let saved = Box::from(std::slice::from_raw_parts(bytes, len as usize));
        qjs::js_free(raw, bytes.cast());
        Ok(saved)
    }
}

pub(crate) fn load_factory<'js>(ctx: &Ctx<'js>, bytes: &[u8]) -> JsResult<Function<'js>> {
    // SAFETY: the only callers pass immutable bytecode compiled in this process.
    // EvalFunction consumes the ReadObject reference even when execution throws.
    unsafe {
        let raw = ctx.as_raw().as_ptr();
        let compiled = qjs::JS_ReadObject(
            raw,
            bytes.as_ptr(),
            bytes.len() as _,
            qjs::JS_READ_OBJ_BYTECODE as _,
        );
        if qjs::JS_IsException(compiled) {
            return Err(Error::Exception);
        }
        let value = qjs::JS_EvalFunction(raw, compiled);
        if qjs::JS_IsException(value) {
            return Err(Error::Exception);
        }
        Function::from_value(Value::from_raw(ctx.clone(), value))
    }
}

struct Worker {
    sender: mpsc::UnboundedSender<Job>,
    active: Arc<AtomicUsize>,
}

pub struct Pool {
    workers: Vec<Worker>,
    next: AtomicUsize,
    stop: CancellationToken,
}

impl Pool {
    pub fn new(threads: usize) -> io::Result<Self> {
        if threads == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected at least one JS worker",
            ));
        }
        let mut pool = Self {
            workers: Vec::new(),
            next: AtomicUsize::new(0),
            stop: CancellationToken::new(),
        };
        for index in 0..threads {
            let rt = Builder::new_current_thread().build()?;
            let (sender, mut receiver) = mpsc::unbounded_channel();
            let active = Arc::new(AtomicUsize::new(0));
            let load = active.clone();
            let stop = pool.stop.clone();
            thread::Builder::new()
                .name(format!("codemode-js-{index}"))
                .stack_size(4 * MIB)
                .spawn(move || {
                    let local = LocalSet::new();
                    local.block_on(&rt, async {
                        while let Some(job) = receiver.recv().await {
                            let (load, stop) = (load.clone(), stop.clone());
                            tokio::task::spawn_local(async move {
                                run(job, stop).await;
                                load.fetch_sub(1, Ordering::Relaxed);
                            });
                        }
                    });
                    rt.block_on(local);
                })?;
            pool.workers.push(Worker { sender, active });
        }
        Ok(pool)
    }

    pub fn submit(&self, job: Job) -> Result<(), String> {
        let start = self.next.fetch_add(1, Ordering::Relaxed) % self.workers.len();
        let worker = self.workers[start..]
            .iter()
            .chain(&self.workers[..start])
            .filter(|w| !w.sender.is_closed())
            .min_by_key(|w| w.active.load(Ordering::Relaxed))
            .ok_or("JS workers have stopped")?;
        worker.active.fetch_add(1, Ordering::Relaxed);
        worker.sender.send(job).map_err(|_| {
            worker.active.fetch_sub(1, Ordering::Relaxed);
            "JS worker stopped".into()
        })
    }

    pub fn threads(&self) -> usize {
        self.workers.len()
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

// The permit also bounds completed responses waiting for their turn on a JS worker.
type HostResult = (Result<Reply, HostError>, Option<SemaphorePermit<'static>>);
type Completed = Result<(Id, HostResult), JoinError>;
type Callback = Persistent<Function<'static>>;
type Resolvers = RefCell<HashMap<Id, (Callback, Callback, Option<Callback>)>>;
type UnhandledRejections = Rc<RefCell<Vec<(Persistent<Value<'static>>, String)>>>;

struct Scope {
    scripts: &'static Scripts,
    host: Host,
    cancel: CancellationToken,
    stop: CancellationToken,
    accepting: Cell<bool>,
    jobs: RefCell<JoinSet<HostResult>>,
    output: RefCell<Blocks>,
}

impl Scope {
    fn stopped(&self) -> bool {
        self.cancel.is_cancelled() || self.stop.is_cancelled()
    }

    fn admit(&self, ctx: &Ctx<'_>) -> JsResult<()> {
        if self.stopped() || !self.accepting.get() {
            return Err(Exception::throw_message(ctx, "codemode task stopped"));
        }
        if self.jobs.borrow().len() >= HOST_CALLS {
            return Err(Exception::throw_message(
                ctx,
                "backpressure: too many pending host calls",
            ));
        }
        Ok(())
    }

    fn dispatch<'js>(
        &self,
        ctx: &Ctx<'js>,
        resolvers: &Weak<Resolvers>,
        permit: Option<SemaphorePermit<'static>>,
        text_delivery: Option<Function<'js>>,
        future: impl Future<Output = Result<Reply, HostError>> + Send + 'static,
    ) -> JsResult<Promise<'js>> {
        // Reading JavaScript arguments may have reentered another host binding.
        self.admit(ctx)?;
        let resolvers = resolvers
            .upgrade()
            .ok_or_else(|| Exception::throw_message(ctx, "codemode task closed"))?;
        let (promise, yes, no) = Promise::new(ctx)?;
        let delegation = self.host.delegation.clone();
        let app = self.host.app.clone();
        let task = self.jobs.borrow_mut().spawn_on(
            async move {
                let result = match delegation.checked(&app).await {
                    Ok(ctx) => crate::delegation::scope(std::sync::Arc::new(ctx), future).await,
                    Err(e) => Err(HostError::coded("EACCES", e.1)),
                };
                (result, permit)
            },
            &self.host.executor,
        );
        resolvers.borrow_mut().insert(
            task.id(),
            (
                Persistent::save(ctx, yes),
                Persistent::save(ctx, no),
                text_delivery.map(|f| Persistent::save(ctx, f)),
            ),
        );
        Ok(promise)
    }
}

async fn run(job: Job, stop: CancellationToken) {
    let scripts = match Scripts::get() {
        Ok(scripts) => scripts,
        Err(err) => {
            let _ = job.done.send(Outcome {
                error: Some(err.to_string()),
                output: Blocks::default(),
            });
            return;
        }
    };
    let scope = Rc::new(Scope {
        scripts,
        host: job.host,
        cancel: job.cancel,
        stop,
        accepting: Cell::new(true),
        jobs: RefCell::default(),
        output: RefCell::default(),
    });
    let mut error = drive(&scope, &job.code).await.err();
    scope.cancel.cancel();
    // Never abort a host future. Managed commands finish process-group cleanup inside it.
    let mut jobs = scope.jobs.take();
    while jobs.join_next().await.is_some() {}
    let mut output = scope.output.take();
    let console = scope
        .host
        .live
        .lock()
        .unwrap()
        .console_output(error.is_some());
    if let Some(logs) = console {
        if let Some(err) = &mut error {
            err.push_str("\n\nConsole output:\n");
            err.push_str(&logs);
        } else if let Err(e) = output.append_console(logs) {
            output = Blocks::default();
            error = Some(e);
        }
    }
    drop(scope); // Release unread file and HTTP bodies before reporting completion.
    if let Err(e) = output.prepare_text_on_worker() {
        output = Blocks::default();
        let message = format!("Could not preserve the full codemode output: {e}");
        match &mut error {
            Some(error) => {
                error.push('\n');
                error.push_str(&message);
            }
            None => error = Some(message),
        }
    }
    let _ = job.done.send(Outcome { error, output });
}

async fn drive(scope: &Rc<Scope>, code: &str) -> Result<(), String> {
    if scope.stopped() {
        return Err("codemode task cancelled".into());
    }
    let rt = AsyncRuntime::new().map_err(|e| e.to_string())?;
    rt.set_memory_limit(96 * MIB).await;
    rt.set_max_stack_size(256 * 1024).await;
    let origin = Instant::now();
    let turn_started_ms = Arc::new(AtomicU64::new(0));
    let cpu_tripped = Arc::new(AtomicBool::new(false));
    {
        let (cancel, stop) = (scope.cancel.clone(), scope.stop.clone());
        let turn_started = turn_started_ms.clone();
        let tripped = cpu_tripped.clone();
        rt.set_interrupt_handler(Some(Box::new(move || {
            if cancel.is_cancelled() || stop.is_cancelled() {
                return true;
            }
            let started = turn_started.load(Ordering::Relaxed);
            if started != 0 {
                let now = u64::try_from(origin.elapsed().as_millis())
                    .unwrap_or(u64::MAX - 1)
                    .saturating_add(1);
                if now.saturating_sub(started) >= SYNC_CPU_LIMIT_MS {
                    tripped.store(true, Ordering::Relaxed);
                    return true;
                }
            }
            false
        })))
        .await;
    }
    let unhandled: UnhandledRejections = Rc::default();
    {
        let unhandled_ref = unhandled.clone();
        rt.set_host_promise_rejection_tracker(Some(Box::new(
            move |ctx, promise, reason, is_handled| {
                let mut list = unhandled_ref.borrow_mut();
                if is_handled {
                    list.retain(|(saved, _)| {
                        saved
                            .clone()
                            .restore(&ctx)
                            .map(|v| v != promise)
                            .unwrap_or(false)
                    });
                } else if list.len() < MAX_UNHANDLED_REJECTIONS {
                    let msg = describe_value(reason);
                    list.push((Persistent::save(&ctx, promise), msg));
                }
            },
        )))
        .await;
    }
    let context = AsyncContext::full(&rt).await.map_err(|e| e.to_string())?;
    let outcome = drive_in_context(
        scope,
        code,
        &rt,
        &context,
        origin,
        &turn_started_ms,
        &cpu_tripped,
        &unhandled,
    )
    .await;
    unhandled.borrow_mut().clear();
    rt.set_host_promise_rejection_tracker(None).await;
    rt.set_interrupt_handler(None).await;
    outcome
}

#[allow(
    clippy::too_many_arguments,
    reason = "QuickJS execution driver wires runtime, scope, host channels, limits, and cancellation explicitly"
)]
async fn drive_in_context(
    scope: &Rc<Scope>,
    code: &str,
    rt: &AsyncRuntime,
    context: &AsyncContext,
    origin: Instant,
    turn_started_ms: &AtomicU64,
    cpu_tripped: &AtomicBool,
    unhandled: &UnhandledRejections,
) -> Result<(), String> {
    let map_js_err = |ctx: &Ctx<'_>, e: Error| {
        if cpu_tripped.load(Ordering::Relaxed) {
            "script exceeded 30s synchronous execution limit (event loop blocked)".to_owned()
        } else {
            describe(ctx, e)
        }
    };
    // Only weak references to these JS handles enter native functions owned by the VM.
    let resolvers = Rc::new(Resolvers::default());
    let root = {
        let _guard = SyncTurnGuard::enter(turn_started_ms, origin);
        context
            .with(|ctx| {
                let start = || {
                    install(&ctx, scope, &resolvers)?;
                    let mut options = EvalOptions::default();
                    options.filename = Some("codemode.js".into());
                    let body = format!("(async () => {{{code}\n}})()");
                    ctx.eval_with_options::<Persistent<Promise<'static>>, _>(body, options)
                };
                start().map_err(|e| {
                    scope.accepting.set(false);
                    map_js_err(&ctx, e)
                })
            })
            .await?
    };

    let check_root = |ctx: &Ctx<'_>| -> Result<bool, String> {
        let check = || {
            let promise = root.clone().restore(ctx)?;
            let Some(value) = promise.result::<Value>() else {
                return Ok(false);
            };
            // Returning a content block or describing an error can invoke JS getters.
            scope.accepting.set(false);
            let value = value?;
            if !value.is_undefined() {
                *scope.output.borrow_mut() = blocks(ctx, value, true)?;
            }
            Ok(true)
        };
        check().map_err(|e| map_js_err(ctx, e))
    };

    let mut ready = None;
    let mut last_mem_sample = Instant::now()
        .checked_sub(std::time::Duration::from_secs(1))
        .unwrap_or_else(Instant::now);
    loop {
        if last_mem_sample.elapsed() >= std::time::Duration::from_millis(250) {
            let usage = rt.memory_usage().await;
            let mut live = scope.host.live.lock().unwrap();
            live.js_memory = Some(super::live::JsMemorySnapshot {
                malloc_size: usage.malloc_size,
                malloc_limit: usage.malloc_limit,
                memory_used_size: usage.memory_used_size,
                obj_count: usage.obj_count,
                str_size: usage.str_size,
                atom_count: usage.atom_count,
            });
            last_mem_sample = Instant::now();
        }
        let mut idle = false;
        for turn in 0..JOBS_PER_TURN {
            if scope.stopped() {
                return Err("codemode task cancelled".into());
            }
            let finished = {
                let _guard = SyncTurnGuard::enter(turn_started_ms, origin);
                context.with(|ctx| check_root(&ctx)).await?
            };
            if finished {
                flush_unhandled_rejections(scope, context, &root, unhandled).await;
                return Ok(());
            }
            if turn == 0
                && let Some(done) = ready
                    .take()
                    .or_else(|| scope.jobs.borrow_mut().try_join_next_with_id())
            {
                let _guard = SyncTurnGuard::enter(turn_started_ms, origin);
                context
                    .with(|ctx| settle(&ctx, &resolvers, done).map_err(|e| map_js_err(&ctx, e)))
                    .await?;
            }
            let step = {
                let _guard = SyncTurnGuard::enter(turn_started_ms, origin);
                rt.execute_pending_job().await
            };
            match step {
                Ok(true) => (),
                Ok(false) => {
                    idle = true;
                    break;
                }
                Err(exception) => {
                    return Err(exception
                        .0
                        .with(|ctx| map_js_err(&ctx, Error::Exception))
                        .await);
                }
            }
        }
        if idle {
            if scope.jobs.borrow().is_empty() {
                // One final check in case the root promise settled on the last tick.
                let finished = {
                    let _guard = SyncTurnGuard::enter(turn_started_ms, origin);
                    context.with(|ctx| check_root(&ctx)).await?
                };
                if finished {
                    flush_unhandled_rejections(scope, context, &root, unhandled).await;
                    return Ok(());
                }
                return Err(
                    "codemode script deadlocked: top-level promise never settled with no pending host operations"
                        .into(),
                );
            }
            ready = tokio::select! {
                biased;
                _ = scope.cancel.cancelled() => return Err("codemode task cancelled".into()),
                _ = scope.stop.cancelled() => return Err("codemode task cancelled".into()),
                done = poll_fn(|cx| match scope.jobs.borrow_mut().poll_join_next_with_id(cx) {
                    Poll::Ready(None) => Poll::Pending,
                    other => other,
                }) => done,
            };
        } else {
            tokio::task::yield_now().await;
        }
    }
}

async fn flush_unhandled_rejections(
    scope: &Rc<Scope>,
    context: &AsyncContext,
    root: &Persistent<Promise<'static>>,
    unhandled: &UnhandledRejections,
) {
    let pending: Vec<(Persistent<Value<'static>>, String)> =
        unhandled.borrow_mut().drain(..).collect();
    if pending.is_empty() {
        return;
    }
    let messages = context
        .with(|ctx| {
            let root_val = root.clone().restore(&ctx).ok().map(|p| p.into_value());
            let mut out = Vec::new();
            for (saved, msg) in pending {
                let is_root = root_val
                    .as_ref()
                    .and_then(|rv| saved.restore(&ctx).ok().map(|v| &v == rv))
                    .unwrap_or(false);
                if !is_root {
                    out.push(msg);
                }
            }
            out
        })
        .await;
    if !messages.is_empty() {
        let mut live = scope.host.live.lock().unwrap();
        for msg in messages {
            let line = format!("warn: Unhandled promise rejection: {msg}");
            live.log(Some(line.as_bytes()));
        }
    }
}

fn settle<'js>(ctx: &Ctx<'js>, resolvers: &Resolvers, done: Completed) -> JsResult<()> {
    let (id, (reply, _permit)) = match done {
        Ok(done) => done,
        Err(e) => (e.id(), (Err(format!("host task failed: {e}").into()), None)),
    };
    let (yes, no, text_delivery) = resolvers
        .borrow_mut()
        .remove(&id)
        .ok_or_else(|| Exception::throw_message(ctx, "unknown host completion"))?;
    let value = match reply {
        Ok(reply) => reply_value(ctx, reply, text_delivery),
        Err(e) => {
            let error = Exception::from_message(ctx.clone(), e.message())?;
            if let Some(code) = e.code() {
                error.set("code", code)?;
            }
            Err(ctx.throw(error.into_value()))
        }
    };
    match value {
        Ok(value) => yes.restore(ctx)?.call((value,)),
        Err(Error::Exception) => no.restore(ctx)?.call((ctx.catch(),)),
        Err(e) => no
            .restore(ctx)?
            .call((Exception::from_message(ctx.clone(), &e.to_string())?,)),
    }
}

fn json_value<'js>(ctx: &Ctx<'js>, json: &serde_json::Value, depth: u8) -> JsResult<Value<'js>> {
    use serde_json::Value as Json;
    Ok(match json {
        Json::Null => Value::new_null(ctx.clone()),
        Json::Bool(b) => Value::new_bool(ctx.clone(), *b),
        Json::String(s) => JsString::from_str(ctx.clone(), s)?.into_value(),
        Json::Number(n) if n.is_f64() => Value::new_float(ctx.clone(), n.as_f64().unwrap()),
        Json::Number(n) if let Some(i) = n.as_i64().and_then(|i| i32::try_from(i).ok()) => {
            Value::new_int(ctx.clone(), i)
        }
        Json::Object(map) if depth < 2 && map.len() <= 16 => {
            let obj = Object::new(ctx.clone())?;
            for (key, value) in map {
                own_property(&obj, key, json_value(ctx, value, depth + 1)?)?;
            }
            obj.into_value()
        }
        _ => ctx.json_parse(json.to_string())?,
    })
}

fn reply_value<'js>(
    ctx: &Ctx<'js>,
    reply: Reply,
    text_delivery: Option<Callback>,
) -> JsResult<Value<'js>> {
    if let Some(check) = text_delivery
        && reply.value.is_null()
        && let Some(data) = &reply.data
        && data.len() <= IO_BYTES
        && check.restore(ctx)?.call::<_, bool>(())?
    {
        // Charge the same transient view and backing store as a binary reply.
        // The bytes stay on the host: only the decoded string is delivered.
        let mut len = Value::new_int(ctx.clone(), data.len() as i32).as_raw();
        // SAFETY: one immediate integer argument creates a VM-allocated Uint8Array.
        let _charge = unsafe {
            let v = qjs::JS_NewTypedArray(
                ctx.as_raw().as_ptr(),
                1,
                &mut len,
                qjs::JSTypedArrayEnum_JS_TYPED_ARRAY_UINT8,
            );
            if qjs::JS_IsException(v) {
                return Err(Error::Exception);
            }
            Value::from_raw(ctx.clone(), v)
        };
        return Ok(JsString::from_str(ctx.clone(), &String::from_utf8_lossy(data))?.into_value());
    }
    let value = json_value(ctx, &reply.value, 0)?;
    let Some(data) = reply.data else {
        return Ok(value);
    };
    let bytes = TypedArray::<u8>::new_copy(ctx.clone(), &data)?;
    if let Some(object) = value.as_object() {
        object.set("body", bytes)?;
        Ok(value)
    } else {
        Ok(bytes.into_value())
    }
}

fn install<'js>(ctx: &Ctx<'js>, scope: &Rc<Scope>, resolvers: &Rc<Resolvers>) -> JsResult<()> {
    let io = {
        let scope = scope.clone();
        let resolvers = Rc::downgrade(resolvers);
        Function::new(
            ctx.clone(),
            move |ctx: Ctx<'js>,
                  op: String,
                  meta: JsString<'js>,
                  data: Value<'js>,
                  text_delivery: Option<Function<'js>>| {
                scope.admit(&ctx)?;
                let permit = if exempt_from_io_slots(&op) {
                    None
                } else {
                    Some(IO_SLOTS.try_acquire().map_err(|_| {
                        Exception::throw_message(&ctx, "backpressure: global I/O limit reached")
                    })?)
                };
                let counts_io_slot = permit.is_some();
                let meta = meta.to_cstring()?;
                if meta.len() > METADATA_BYTES {
                    return Err(Exception::throw_range(
                        &ctx,
                        "host arguments exceed 256 KiB",
                    ));
                }
                let args = serde_json::from_slice(string_bytes(&meta))
                    .map_err(|e| Exception::throw_type(&ctx, &e.to_string()))?;
                let data = input_bytes(&ctx, data)?;
                let in_bytes = data.as_ref().map_or(0u64, |b| b.len() as u64);
                let host = scope.host.clone();
                scope.dispatch(&ctx, &resolvers, permit, text_delivery, async move {
                    struct IoSlotGuard {
                        live: Arc<std::sync::Mutex<super::live::LiveState>>,
                        counted: bool,
                    }
                    impl Drop for IoSlotGuard {
                        fn drop(&mut self) {
                            if self.counted {
                                let mut live = self.live.lock().unwrap();
                                live.io_slots_used = live.io_slots_used.saturating_sub(1);
                            }
                        }
                    }
                    {
                        let mut live = host.live.lock().unwrap();
                        if counts_io_slot {
                            live.io_slots_used = live.io_slots_used.saturating_add(1);
                        }
                        live.record_host_call(&op, in_bytes);
                    }
                    let _guard = IoSlotGuard {
                        live: host.live.clone(),
                        counted: counts_io_slot,
                    };
                    let res = host.io(op, args, data).await;
                    if let Ok(ref reply) = res
                        && let Some(ref out_bytes) = reply.data
                    {
                        let mut live = host.live.lock().unwrap();
                        live.host_calls.io_bytes = live
                            .host_calls
                            .io_bytes
                            .saturating_add(out_bytes.len() as u64);
                    }
                    res
                })
            },
        )?
    };
    let emit = {
        let scope = scope.clone();
        let resolvers = Rc::downgrade(resolvers);
        Function::new(ctx.clone(), move |ctx: Ctx<'js>, value: Value<'js>| {
            scope.admit(&ctx)?;
            let mut blocks = blocks(&ctx, value, false)?;
            blocks
                .prepare_text_on_worker()
                .map_err(|e| Exception::throw_message(&ctx, &e))?;
            let host = scope.host.clone();
            scope.dispatch(&ctx, &resolvers, None, None, async move {
                let id = host.emit(blocks).await?;
                Ok(Reply {
                    value: serde_json::json!({"event_id":id}),
                    data: None,
                })
            })
        })?
    };
    let detach = {
        let scope = scope.clone();
        let resolvers = Rc::downgrade(resolvers);
        Function::new(ctx.clone(), move |ctx: Ctx<'js>, value: Value<'js>| {
            scope.admit(&ctx)?;
            let mut blocks = if value.is_undefined() {
                Blocks::default()
            } else {
                blocks(&ctx, value, true)?
            };
            blocks
                .prepare_text_on_worker()
                .map_err(|e| Exception::throw_message(&ctx, &e))?;
            let host = scope.host.clone();
            scope.dispatch(&ctx, &resolvers, None, None, async move {
                let value = host.detach(blocks).await?;
                Ok(Reply { value, data: None })
            })
        })?
    };
    let log = {
        let scope = scope.clone();
        Function::new(ctx.clone(), move |line: Option<JsString<'_>>| {
            if !scope.accepting.get() || scope.stopped() {
                return;
            }
            match line {
                Some(line) => {
                    if let Ok(raw) = line.to_cstring() {
                        scope
                            .host
                            .live
                            .lock()
                            .unwrap()
                            .log(Some(string_bytes(&raw)));
                    }
                }
                None => scope.host.live.lock().unwrap().log(None),
            }
        })?
    };
    let streams = scope.host.streams.clone();
    let close = Function::new(ctx.clone(), move |id: u32| streams.close(id))?;
    let decode = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, data: TypedArray<'js, u8>, fatal: bool| {
            // SAFETY: decoding finishes before the next JS call.
            let bytes = unsafe { data.as_bytes() }
                .ok_or_else(|| Exception::throw_type(&ctx, "detached Uint8Array"))?;
            if bytes.len() > IO_BYTES {
                return Err(Exception::throw_range(&ctx, "response exceeds 8 MiB"));
            }
            if fatal {
                let text = std::str::from_utf8(bytes)
                    .map_err(|_| Exception::throw_type(&ctx, "invalid UTF-8"))?;
                JsString::from_str(ctx, text)
            } else {
                JsString::from_str(ctx, &String::from_utf8_lossy(bytes))
            }
        },
    )?;
    let encode = Function::new(ctx.clone(), |ctx: Ctx<'js>, text: JsString<'js>| {
        let raw = text.to_cstring()?;
        let bytes = string_bytes(&raw);
        if bytes.len() > IO_BYTES {
            return Err(Exception::throw_range(&ctx, "encoded text exceeds 8 MiB"));
        }
        if std::str::from_utf8(bytes).is_ok() {
            return TypedArray::<u8>::new_copy(ctx, bytes);
        }
        let mut owned = bytes.to_vec();
        wtf8_to_utf8(&mut owned);
        TypedArray::<u8>::new_copy(ctx, &owned)
    })?;
    load_factory(ctx, &scope.scripts.decoder)?.call::<_, ()>((
        decode.clone(),
        encode,
        Function::new(ctx.clone(), encode_into)?,
    ))?;
    install_web_apis(ctx, &scope.scripts.webapi)?;
    let task_id = (!scope.host.trigger).then(|| scope.host.origin.task_id());
    let init = load_factory(ctx, &scope.scripts.bootstrap)?;
    let bridge = Object::new(ctx.clone())?;
    bridge.set("io", io)?;
    bridge.set("emit", emit)?;
    bridge.set("detach", detach)?;
    bridge.set("close", close)?;
    bridge.set("decode", decode)?;
    bridge.set("log", log)?;
    bridge.set("branchId", scope.host.bid.as_str())?;
    bridge.set("directoryId", scope.host.directory_id.as_str())?;
    bridge.set("taskId", task_id)?;
    init.call((bridge,))
}

fn own_property<'js>(
    obj: &Object<'js>,
    key: &str,
    value: impl rquickjs::IntoJs<'js>,
) -> JsResult<()> {
    obj.prop(
        key,
        Property::from(value).writable().enumerable().configurable(),
    )
}

fn encode_into<'js>(
    ctx: Ctx<'js>,
    text: JsString<'js>,
    dest: TypedArray<'js, u8>,
    expected: f64,
) -> JsResult<Value<'js>> {
    // Use the interpreter's indexed stores for shared or immutable backing stores.
    // SAFETY: the view owns the returned buffer; both stay live for the class checks.
    let writable = unsafe {
        let raw = qjs::JS_GetTypedArrayBuffer(
            ctx.as_raw().as_ptr(),
            dest.as_value().as_raw(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        );
        if qjs::JS_IsException(raw) {
            return Err(Error::Exception);
        }
        let buf = Value::from_raw(ctx.clone(), raw);
        qjs::JS_IsArrayBuffer(buf.as_raw()) && qjs::JS_IsImmutableArrayBuffer(buf.as_raw()) == 0
    };
    if !writable {
        return Ok(Value::new_undefined(ctx));
    }
    // The JS caller bounds the source in UTF-16 units before native conversion.
    let Ok(raw) = text.to_cstring() else {
        // A wide string can need temporary WTF-8 storage near the heap limit.
        // The original code-unit loop still works without this allocation.
        ctx.catch();
        return Ok(Value::new_undefined(ctx));
    };
    let bytes = string_bytes(&raw);
    let Some(mut ptr) = dest.as_raw() else {
        return Ok(Value::new_undefined(ctx));
    };
    if ptr.len() as f64 != expected {
        return Ok(Value::new_undefined(ctx));
    }
    // SAFETY: this is the checked, offset-adjusted Uint8Array view. No JS calls
    // or engine allocations occur while the exclusive byte slice is live.
    let out = unsafe { ptr.as_mut() };
    let n = bytes.len().min(out.len());
    let (mut read, mut written) = (0, 0);
    if bytes[..n].is_ascii() {
        out[..n].copy_from_slice(&bytes[..n]);
        (read, written) = (n, n);
    } else {
        while written < n {
            let b = bytes[written];
            let width = match b {
                0..=0x7f => 1,
                0xc0..=0xdf => 2,
                0xe0..=0xef => 3,
                _ => 4,
            };
            let end = written + width;
            if end > n {
                break;
            }
            let src = if b == 0xed && bytes[written + 1] >= 0xa0 {
                "�".as_bytes()
            } else {
                &bytes[written..end]
            };
            out[written..end].copy_from_slice(src);
            read += if width == 4 { 2 } else { 1 };
            written = end;
        }
    }
    let result = Object::new(ctx)?;
    own_property(&result, "read", read)?;
    own_property(&result, "written", written)?;
    Ok(result.into_value())
}

fn url_state_value<'js>(ctx: &Ctx<'js>, u: &reqwest::Url) -> JsResult<Value<'js>> {
    let hostname = u.host_str().unwrap_or("");
    let port = u.port().map(|p| p.to_string()).unwrap_or_default();
    let host = if port.is_empty() {
        Cow::Borrowed(hostname)
    } else {
        Cow::Owned(format!("{hostname}:{port}"))
    };
    let search = match u.query() {
        Some(q) if !q.is_empty() => Cow::Owned(format!("?{q}")),
        _ => Cow::Borrowed(""),
    };
    let hash = match u.fragment() {
        Some(f) if !f.is_empty() => Cow::Owned(format!("#{f}")),
        _ => Cow::Borrowed(""),
    };
    let obj = Object::new(ctx.clone())?;
    obj.set("href", u.as_str())?;
    obj.set("origin", u.origin().ascii_serialization())?;
    obj.set("protocol", format!("{}:", u.scheme()))?;
    obj.set("username", u.username())?;
    obj.set("password", u.password().unwrap_or(""))?;
    obj.set("host", host.as_ref())?;
    obj.set("hostname", hostname)?;
    obj.set("port", port)?;
    obj.set("pathname", u.path())?;
    obj.set("search", search.as_ref())?;
    obj.set("hash", hash.as_ref())?;
    Ok(obj.into_value())
}

fn split_host_port(value: &str) -> (&str, Option<&str>) {
    if let Some(rest) = value.strip_prefix('[')
        && let Some(end) = rest.find(']')
    {
        let after = &rest[end + 1..];
        let host = &value[..end + 2];
        if let Some(port) = after.strip_prefix(':') {
            return (host, Some(port));
        }
        return (host, None);
    }
    if let Some((host, port)) = value.rsplit_once(':')
        && !host.contains(':')
    {
        return (host, Some(port));
    }
    (value, None)
}

fn install_web_apis<'js>(ctx: &Ctx<'js>, bytecode: &'static [u8]) -> JsResult<()> {
    let parse_url = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, input: String, base: Option<String>| {
            let url = match base {
                Some(b) => {
                    let base = reqwest::Url::parse(&b).map_err(|e| {
                        Exception::throw_type(&ctx, &format!("Invalid base URL: {e}"))
                    })?;
                    base.join(&input)
                        .map_err(|e| Exception::throw_type(&ctx, &format!("Invalid URL: {e}")))?
                }
                None => reqwest::Url::parse(&input)
                    .map_err(|e| Exception::throw_type(&ctx, &format!("Invalid URL: {e}")))?,
            };
            url_state_value(&ctx, &url)
        },
    )?;
    let update_url = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, href: String, field: String, value: String| {
            let url = if field == "href" {
                reqwest::Url::parse(&value)
                    .map_err(|e| Exception::throw_type(&ctx, &format!("Invalid URL: {e}")))?
            } else {
                let mut url = reqwest::Url::parse(&href)
                    .map_err(|e| Exception::throw_type(&ctx, &format!("Invalid URL: {e}")))?;
                match field.as_str() {
                    "protocol" => {
                        let scheme = value.split(':').next().unwrap_or(&value);
                        let _ = url.set_scheme(scheme);
                    }
                    "username" => {
                        let _ = url.set_username(&value);
                    }
                    "password" => {
                        let _ = url.set_password((!value.is_empty()).then_some(value.as_str()));
                    }
                    "host" => {
                        let (host, port) = split_host_port(&value);
                        if !host.is_empty()
                            && url.set_host(Some(host)).is_ok()
                            && let Some(port) = port
                        {
                            if port.is_empty() {
                                let _ = url.set_port(None);
                            } else if let Ok(p) = port.parse::<u16>() {
                                let _ = url.set_port(Some(p));
                            }
                        }
                    }
                    "hostname" => {
                        if !value.is_empty() {
                            let _ = url.set_host(Some(value.as_str()));
                        }
                    }
                    "port" => {
                        if value.is_empty() {
                            let _ = url.set_port(None);
                        } else if let Ok(p) = value.parse::<u16>() {
                            let _ = url.set_port(Some(p));
                        }
                    }
                    "pathname" => {
                        url.set_path(&value);
                    }
                    "search" => {
                        let q = value.strip_prefix('?').unwrap_or(&value);
                        url.set_query((!q.is_empty()).then_some(q));
                    }
                    "hash" => {
                        let h = value.strip_prefix('#').unwrap_or(&value);
                        url.set_fragment((!h.is_empty()).then_some(h));
                    }
                    _ => {}
                }
                url
            };
            url_state_value(&ctx, &url)
        },
    )?;
    let parse_params = Function::new(ctx.clone(), |ctx: Ctx<'js>, query: String| {
        let out = Array::new(ctx.clone())?;
        for (i, (k, v)) in form_urlencoded::parse(query.as_bytes()).enumerate() {
            let pair = Array::new(ctx.clone())?;
            pair.set(0, k.as_ref())?;
            pair.set(1, v.as_ref())?;
            out.set(i, pair)?;
        }
        Ok::<_, Error>(out)
    })?;
    let format_params = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, pairs: Value<'js>| -> JsResult<String> {
            let arr = pairs
                .as_array()
                .ok_or_else(|| Exception::throw_type(&ctx, "expected pairs array"))?;
            let mut ser = form_urlencoded::Serializer::new(String::new());
            for i in 0..arr.len() {
                let pair_val: Value<'js> = arr.get(i)?;
                let pair = pair_val
                    .as_array()
                    .ok_or_else(|| Exception::throw_type(&ctx, "expected [key, value] pair"))?;
                let k: String = pair.get(0)?;
                let v: String = pair.get(1)?;
                ser.append_pair(&k, &v);
            }
            Ok(ser.finish())
        },
    )?;
    let atob = Function::new(ctx.clone(), |ctx: Ctx<'js>, text: JsString<'js>| {
        let raw = text.to_cstring()?;
        let bytes = string_bytes(&raw);
        let space = |b: &u8| matches!(b, b'\t' | b'\n' | 0x0c | b'\r' | b' ');
        let clean: Cow<'_, [u8]> = if bytes.iter().any(space) {
            Cow::Owned(bytes.iter().copied().filter(|b| !space(b)).collect())
        } else {
            Cow::Borrowed(bytes)
        };
        if clean.len() > base64::encoded_len(IO_BYTES, true).unwrap_or(usize::MAX) {
            return Err(Exception::throw_range(&ctx, "atob input exceeds 8 MiB"));
        }
        let engine = if clean.ends_with(b"=") {
            BASE64_STANDARD
        } else {
            base64::prelude::BASE64_STANDARD_NO_PAD
        };
        let decoded = engine.decode(clean.as_ref()).map_err(|_| {
            Exception::throw_type(&ctx, "The string to be decoded is not correctly encoded.")
        })?;
        if decoded.len() > IO_BYTES {
            return Err(Exception::throw_range(&ctx, "atob output exceeds 8 MiB"));
        }
        let out: String = decoded.into_iter().map(char::from).collect();
        JsString::from_str(ctx, &out)
    })?;
    let btoa = Function::new(ctx.clone(), |ctx: Ctx<'js>, text: JsString<'js>| {
        let raw = text.to_cstring()?;
        let bytes = string_bytes(&raw);
        let s = std::str::from_utf8(bytes).map_err(|_| {
            Exception::throw_type(
                &ctx,
                "The string to be encoded contains characters outside of the Latin1 range.",
            )
        })?;
        if s.is_ascii() {
            if s.len() > IO_BYTES {
                return Err(Exception::throw_range(&ctx, "btoa input exceeds 8 MiB"));
            }
            return Ok(BASE64_STANDARD.encode(bytes));
        }
        let mut out = Vec::with_capacity(s.len());
        for ch in s.chars() {
            let code = ch as u32;
            if code > 0xff {
                return Err(Exception::throw_type(
                    &ctx,
                    "The string to be encoded contains characters outside of the Latin1 range.",
                ));
            }
            if out.len() >= IO_BYTES {
                return Err(Exception::throw_range(&ctx, "btoa input exceeds 8 MiB"));
            }
            out.push(code as u8);
        }
        Ok(BASE64_STANDARD.encode(&out))
    })?;
    let can_parse = Function::new(
        ctx.clone(),
        |input: String, base: Option<String>| match base {
            Some(base) => reqwest::Url::parse(&base)
                .and_then(|base| base.join(&input))
                .is_ok(),
            None => reqwest::Url::parse(&input).is_ok(),
        },
    )?;
    load_factory(ctx, bytecode)?.call((
        parse_url,
        update_url,
        parse_params,
        format_params,
        atob,
        btoa,
        can_parse,
    ))
}

// QuickJS may encode an unpaired JS surrogate as WTF-8. Validate or decode lossily
// at each boundary before constructing a Rust str.
fn string_bytes<'a>(s: &'a rquickjs::CString<'_>) -> &'a [u8] {
    // SAFETY: CString owns this possibly NUL-containing buffer for the borrow.
    unsafe { std::slice::from_raw_parts(s.as_ptr().cast(), s.len()) }
}

// Replace QuickJS 3-byte WTF-8 lone surrogates (ED A0..BF 80..BF) with UTF-8 U+FFFD.
fn wtf8_to_utf8(bytes: &mut [u8]) {
    let mut i = 0;
    while i + 3 <= bytes.len() {
        if bytes[i] == 0xed
            && (0xa0..=0xbf).contains(&bytes[i + 1])
            && (0x80..=0xbf).contains(&bytes[i + 2])
        {
            bytes[i..i + 3].copy_from_slice(&[0xef, 0xbf, 0xbd]);
            i += 3;
        } else {
            i += 1;
        }
    }
}

fn input_bytes(ctx: &Ctx<'_>, value: Value<'_>) -> JsResult<Option<Vec<u8>>> {
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    let copy = |bytes: &[u8]| {
        if bytes.len() > IO_BYTES {
            return Err(Exception::throw_range(ctx, "host data exceeds 8 MiB"));
        }
        Ok(Some(bytes.to_vec()))
    };
    if let Some(text) = value.as_string() {
        let text = text.clone().to_cstring()?;
        let bytes = string_bytes(&text);
        if std::str::from_utf8(bytes).is_err() {
            return Err(Exception::throw_type(ctx, "expected valid UTF-8 text"));
        }
        return copy(bytes);
    }
    let data = TypedArray::<u8>::from_value(value)?;
    // SAFETY: copy only examines the slice and creates owned Rust data.
    let bytes = unsafe { data.as_bytes() }
        .ok_or_else(|| Exception::throw_type(ctx, "detached Uint8Array"))?;
    copy(bytes)
}

fn raw_binary(value: &Value<'_>) -> bool {
    use rquickjs::qjs;
    let raw = value.as_raw();
    // SAFETY: these predicates only inspect the class of a live JS value.
    unsafe {
        qjs::JS_IsArrayBuffer(raw) || qjs::JS_GetTypedArrayType(raw) >= 0 || qjs::JS_IsDataView(raw)
    }
}

const BINARY_HINT: &str =
    "raw binary data must be wrapped in an image, audio or video block or decoded with TextDecoder";

#[derive(Clone, Copy, PartialEq, Eq)]
enum BlockMatch {
    Matched,
    NotBlock,
}

fn blocks<'js>(ctx: &Ctx<'js>, value: Value<'js>, returning: bool) -> JsResult<Blocks> {
    let text_block = |text: String| {
        let mut blocks = Blocks::default();
        if !returning || !text.trim().is_empty() {
            blocks
                .push_text(text)
                .map_err(|e| Exception::throw_message(ctx, &e))?;
        }
        Ok(blocks)
    };
    if let Some(text) = value.as_string() {
        return text_block(text.to_string()?);
    }
    if raw_binary(&value) {
        return Err(Exception::throw_type(ctx, BINARY_HINT));
    }
    if returning {
        let mut single = Blocks::default();
        if try_parse_block(ctx, &value, &mut single, false, true)? == BlockMatch::Matched {
            return Ok(single);
        }
    }
    if let Some(array) = value.as_array() {
        // Array::len assumes a small integer; QuickJS also permits huge sparse arrays.
        let len: f64 = array.as_object().get("length")?;
        if len > (super::output::TASK_BYTES / 2) as f64 {
            return Err(Exception::throw_range(
                ctx,
                "array exceeds task output budget",
            ));
        }
        let len = len as usize;
        if !returning {
            if !(1..=1024).contains(&len) {
                return Err(Exception::throw_range(
                    ctx,
                    "expected 1 to 1024 content blocks",
                ));
            }
            let mut out = Blocks::default();
            for index in 0..len {
                let item: Value = array.get(index)?;
                try_parse_block(ctx, &item, &mut out, true, false)?;
            }
            return Ok(out);
        } else if (1..=1024).contains(&len) {
            let mut candidate = Blocks::default();
            let mut all_blocks = true;
            for index in 0..len {
                let item: Value = array.get(index)?;
                if try_parse_block(ctx, &item, &mut candidate, false, true)? == BlockMatch::NotBlock
                {
                    all_blocks = false;
                    break;
                }
            }
            if all_blocks {
                return Ok(candidate);
            }
        }
    } else if !returning {
        return Err(Exception::throw_type(
            ctx,
            "expected text or a content block array",
        ));
    }
    let replacer = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, _key: Value<'js>, item: Value<'js>| {
            if raw_binary(&item) {
                return Err(Exception::throw_type(&ctx, BINARY_HINT));
            }
            Ok(item)
        },
    )?;
    let json = ctx
        .json_stringify_replacer(value, replacer)?
        .ok_or_else(|| Exception::throw_type(ctx, "return value cannot be serialized as JSON"))?;
    text_block(json.to_string()?)
}

fn try_parse_block<'js>(
    ctx: &Ctx<'js>,
    value: &Value<'js>,
    blocks: &mut Blocks,
    strict: bool,
    skip_empty_text: bool,
) -> JsResult<BlockMatch> {
    let reject = |msg: &str| -> JsResult<BlockMatch> {
        if strict {
            Err(Exception::throw_type(ctx, msg))
        } else {
            Ok(BlockMatch::NotBlock)
        }
    };
    if raw_binary(value) {
        return reject(BINARY_HINT);
    }
    let Some(part) = value.as_object() else {
        return reject("expected a content block");
    };
    if value.is_array() || value.is_function() {
        return reject("expected a content block");
    }
    let kind_val: Value = part.get("type")?;
    let Some(kind_js) = kind_val.as_string() else {
        return reject("expected a text, image, audio or video block");
    };
    let kind = kind_js.to_string()?;
    let result = match kind.as_str() {
        "text" => {
            if !has_exact_keys(part, &["type", "text"])? {
                return reject("expected block fields type, text");
            }
            let text_val: Value = part.get("text")?;
            let Some(text_js) = text_val.as_string() else {
                return reject("expected string text field");
            };
            let text = text_js.to_string()?;
            if skip_empty_text && text.trim().is_empty() {
                return Ok(BlockMatch::Matched);
            }
            blocks.push_text(text)
        }
        "image" | "audio" | "video" | "file" => {
            if has_exact_keys(part, &["type", "upload_id"])? {
                let Some(id) =
                    string_field(part, "upload_id")?.and_then(|s| s.parse::<UploadId>().ok())
                else {
                    return reject("expected a valid upload_id");
                };
                blocks.push_upload(kind, id)
            } else if has_exact_keys(part, &["type", "vfs_path"])? {
                let Some(path) = string_field(part, "vfs_path")?.filter(|s| !s.trim().is_empty())
                else {
                    return reject("expected nonempty string vfs_path");
                };
                blocks.push_vfs_ref(kind, path)
            } else if has_block_keys(part, &["type", "entry_id"], &["revision_id"])? {
                let Some(id) =
                    string_field(part, "entry_id")?.and_then(|s| s.parse::<EntryId>().ok())
                else {
                    return reject("expected a valid entry_id");
                };
                let rev = if part.contains_key("revision_id")? {
                    let Some(rev) = string_field(part, "revision_id")?
                        .and_then(|s| s.parse::<RevisionId>().ok())
                    else {
                        return reject("expected a valid revision_id");
                    };
                    Some(rev)
                } else {
                    None
                };
                blocks.push_entry_ref(kind, id, rev)
            } else if has_block_keys(
                part,
                &["type", "source"],
                &["blob_hash", "mime_type", "filename"],
            )? {
                let source: Value = part.get("source")?;
                let Some(source) = source.as_object() else {
                    return reject("expected a blob source handle");
                };
                if !has_exact_keys(source, &["owner_kind", "owner_id", "slot"])? {
                    return reject("expected owner_kind, owner_id and slot in source");
                }
                let (Some(owner_kind), Some(owner_id), Some(slot)) = (
                    string_field(source, "owner_kind")?,
                    string_field(source, "owner_id")?,
                    string_field(source, "slot")?,
                ) else {
                    return reject("invalid blob source handle");
                };
                let Ok(owner_kind) = owner_kind.parse::<BlobOwnerKind>() else {
                    return reject("invalid blob source handle");
                };
                let valid = match owner_kind {
                    BlobOwnerKind::Revision => {
                        owner_id.parse::<RevisionId>().is_ok() && slot.is_empty()
                    }
                    BlobOwnerKind::TempUpload => {
                        owner_id.parse::<UploadId>().is_ok() && slot.is_empty()
                    }
                    BlobOwnerKind::MessagePart => {
                        owner_id.parse::<MessageId>().is_ok()
                            && slot.parse::<usize>().is_ok_and(|n| n.to_string() == slot)
                    }
                    _ => false,
                };
                if !valid {
                    return reject("invalid blob source handle");
                }
                let hash = string_field(part, "blob_hash")?;
                let mime = string_field(part, "mime_type")?;
                let filename = string_field(part, "filename")?;
                if (part.contains_key("blob_hash")?
                    && !hash
                        .as_deref()
                        .is_some_and(|s| crate::blobs::hex_decode_32(s).is_ok()))
                    || (part.contains_key("mime_type")?
                        && !mime
                            .as_deref()
                            .is_some_and(|s| super::output::valid_mime(&kind, s)))
                    || (part.contains_key("filename")? && filename.is_none())
                {
                    // This shape names an actual byte source. Invalid metadata must fail
                    // here, including for a normal return, before the generic JSON fallback.
                    return Err(Exception::throw_type(
                        ctx,
                        "invalid blob reference metadata",
                    ));
                }
                let source = crate::blobs::BlobSource {
                    owner_kind,
                    owner_id,
                    slot,
                };
                blocks.push_blob_ref(kind, source, hash, mime, filename)
            } else {
                if !has_exact_keys(part, &["type", "mime_type", "data"])? {
                    return reject(
                        "expected media bytes, a VFS path, an entry, an upload or a source handle",
                    );
                }
                let mime_val: Value = part.get("mime_type")?;
                let data_val: Value = part.get("data")?;
                if !strict && (!mime_val.is_string() || !raw_binary(&data_val)) {
                    return Ok(BlockMatch::NotBlock);
                }
                let mime = mime_val
                    .as_string()
                    .ok_or_else(|| Exception::throw_type(ctx, "expected string mime_type"))?
                    .to_string()?;
                let data = TypedArray::<u8>::from_value(data_val)
                    .map_err(|e| Exception::throw_type(ctx, &e.to_string()))?;
                // SAFETY: push_bytes reserves its budget and copies without calling JS.
                let bytes = unsafe { data.as_bytes() }
                    .ok_or_else(|| Exception::throw_type(ctx, "detached Uint8Array"))?;
                blocks.push_bytes(kind, mime, bytes)
            }
        }
        "blob" => {
            if !strict && !part.get::<_, Value>("data").is_ok_and(|v| raw_binary(&v)) {
                return Ok(BlockMatch::NotBlock);
            }
            return Err(Exception::throw_type(
                ctx,
                "MCP resource blob cannot be sent as model content; use block.data in the script or save it with node.fs.write",
            ));
        }
        _ => return reject("expected a text, image, audio or video block"),
    };
    result.map_err(|e| Exception::throw_type(ctx, &e))?;
    Ok(BlockMatch::Matched)
}

fn string_field(part: &Object<'_>, key: &str) -> JsResult<Option<String>> {
    let value: Value = part.get(key)?;
    value.as_string().map(|v| v.to_string()).transpose()
}

fn has_exact_keys(part: &Object<'_>, expected: &[&str]) -> JsResult<bool> {
    has_block_keys(part, expected, &[])
}

fn has_block_keys(part: &Object<'_>, required: &[&str], optional: &[&str]) -> JsResult<bool> {
    let mut found = 0;
    for key in part.keys::<JsString>() {
        let key = key?.to_string()?;
        if required.contains(&key.as_str()) {
            found += 1;
        } else if !optional.contains(&key.as_str()) {
            return Ok(false);
        }
    }
    Ok(found == required.len())
}

pub(crate) fn describe(ctx: &Ctx<'_>, error: Error) -> String {
    if !matches!(error, Error::Exception) {
        return error.to_string();
    }
    describe_value(ctx.catch())
}

fn describe_value(thrown: Value<'_>) -> String {
    let bounded = |s: JsString<'_>| -> Option<String> {
        let s = s.to_cstring().ok()?;
        let bytes = string_bytes(&s);
        Some(String::from_utf8_lossy(&bytes[..bytes.len().min(4096)]).into_owned())
    };
    if let Some(object) = thrown.as_object() {
        let field = |key: &str| object.get::<_, JsString>(key).ok().and_then(bounded);
        let name = field("name").unwrap_or_else(|| "Error".into());
        let message = field("message").unwrap_or_default();
        let stack = field("stack").unwrap_or_default();
        format!("{name}: {message}\n{stack}").trim_end().to_owned()
    } else {
        thrown
            .as_string()
            .cloned()
            .and_then(bounded)
            .or_else(|| thrown.as_number().map(|n| n.to_string()))
            .unwrap_or_else(|| format!("threw {}", thrown.type_name()))
    }
}
