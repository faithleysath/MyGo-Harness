mod bindings;
mod blocks;
mod web_api;

use crate::js_runtime::{Factory, compile_factory, describe, describe_value, load_factory};
use bindings::{install, settle};
use blocks::blocks;

use super::{Blocks, Host, Outcome, Request};
use mygo_foundation::limits::{
    BODY_LIMIT as IO_BYTES, GLOBAL_IO_SLOTS, HOST_CALLS, MEMORY_BYTES, STACK_BYTES,
};
use mygo_foundation::{HostError, JsMemorySnapshot, Reply};
use rquickjs::{
    AsyncContext, AsyncRuntime, Ctx, Error, Exception, Function, Persistent, Promise,
    Result as JsResult, Value, context::EvalOptions,
};
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    future::poll_fn,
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
    runtime::{Builder, Handle},
    sync::{Semaphore, SemaphorePermit, mpsc, oneshot},
    task::{Id, JoinError, JoinSet, LocalSet},
};
use tokio_util::sync::CancellationToken;

const MIB: usize = 1024 * 1024;
const METADATA_BYTES: usize = 256 * 1024;
const JOBS_PER_TURN: usize = 64;
const SYNC_CPU_LIMIT_MS: u64 = 30_000;
const MAX_UNHANDLED_REJECTIONS: usize = 16;
static IO_SLOTS: Semaphore = Semaphore::const_new(GLOBAL_IO_SLOTS);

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

pub fn io_slots_stats() -> (usize, usize) {
    (
        GLOBAL_IO_SLOTS.saturating_sub(IO_SLOTS.available_permits()),
        GLOBAL_IO_SLOTS,
    )
}

fn backend<'js>(ctx: &Ctx<'js>, code: &str) -> JsResult<rquickjs::Module<'js>> {
    use std::sync::Mutex;
    type Cache = Vec<(String, Arc<[u8]>)>;
    static CACHE: Mutex<Cache> = Mutex::new(Vec::new());
    let hit = CACHE
        .lock()
        .unwrap()
        .iter()
        .find(|(s, _)| s == code)
        .map(|(_, bytes)| bytes.clone());
    if let Some(bytes) = hit {
        // SAFETY: only bytecode produced by this runtime build, never supplied by packages.
        return unsafe { rquickjs::Module::load(ctx.clone(), &bytes) };
    }
    let module = rquickjs::Module::declare(ctx.clone(), "backend.js", code)?;
    let bytes = module.write(Default::default())?;
    if code.len() + bytes.len() <= 1 << 20 {
        let mut cache = CACHE.lock().unwrap();
        if cache.len() == 8 {
            cache.remove(0);
        }
        cache.push((code.to_owned(), bytes.into()));
    }
    Ok(module)
}
struct Scripts {
    decoder: Factory,
    webapi: Factory,
    bootstrap: Factory,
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
                        let source = mygo_foundation::decompress_asset_str(lz4);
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

struct Job<H: Host> {
    _permit: H::Permit,
    code: String,
    cancel: CancellationToken,
    host: H,
    executor: Handle,
    done: oneshot::Sender<Outcome<H::Blob>>,
}

struct Worker<H: Host> {
    sender: mpsc::UnboundedSender<Job<H>>,
    active: Arc<AtomicUsize>,
}

pub struct Pool<H: Host> {
    workers: Vec<Worker<H>>,
    next: AtomicUsize,
    stop: CancellationToken,
}

impl<H: Host> Pool<H> {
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

    pub fn submit(
        &self,
        permit: H::Permit,
        host: H,
        code: String,
        cancel: CancellationToken,
        done: oneshot::Sender<Outcome<H::Blob>>,
    ) -> Result<(), String> {
        let job = Job {
            _permit: permit,
            code,
            cancel,
            host,
            executor: Handle::current(),
            done,
        };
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

impl<H: Host> Drop for Pool<H> {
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

struct Scope<H: Host> {
    scripts: &'static Scripts,
    host: Arc<H>,
    executor: Handle,
    cancel: CancellationToken,
    stop: CancellationToken,
    accepting: Cell<bool>,
    jobs: RefCell<JoinSet<HostResult>>,
    output: RefCell<Blocks<H::Blob>>,
}

impl<H: Host> Scope<H> {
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
        request: Request<H::Blob>,
    ) -> JsResult<Promise<'js>> {
        // Reading JavaScript arguments may have reentered another host binding.
        self.admit(ctx)?;
        let resolvers = resolvers
            .upgrade()
            .ok_or_else(|| Exception::throw_message(ctx, "codemode task closed"))?;
        let (promise, yes, no) = Promise::new(ctx)?;
        let host = self.host.clone();
        let task = self.jobs.borrow_mut().spawn_on(
            async move { (host.call(request).await, permit) },
            &self.executor,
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

async fn run<H: Host>(job: Job<H>, stop: CancellationToken) {
    let scripts = match Scripts::get() {
        Ok(scripts) => scripts,
        Err(err) => {
            let _ = job.done.send(Outcome::failed(err.to_string()));
            return;
        }
    };
    let scope = Rc::new(Scope {
        scripts,
        host: Arc::new(job.host),
        executor: job.executor,
        cancel: job.cancel,
        stop,
        accepting: Cell::new(true),
        jobs: RefCell::default(),
        output: RefCell::default(),
    });
    let mut error = if scope.stopped() {
        Some("cancelled".to_owned())
    } else {
        let result = drive(&scope, &job.code).await;
        // Once JS has started, interruption cannot rule out completed host effects.
        if scope.stopped() {
            Some("unknown".to_owned())
        } else {
            result.err()
        }
    };
    scope.cancel.cancel();
    // Never abort a host future. Managed commands finish process-group cleanup inside it.
    let mut jobs = scope.jobs.take();
    while jobs.join_next().await.is_some() {}
    let mut output = scope.output.take();
    let console = scope.host.console_output(error.is_some());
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

async fn drive<H: Host>(scope: &Rc<Scope<H>>, code: &str) -> Result<(), String> {
    let rt = AsyncRuntime::new().map_err(|e| e.to_string())?;
    rt.set_memory_limit(MEMORY_BYTES).await;
    rt.set_max_stack_size(STACK_BYTES).await;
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
        (origin, &turn_started_ms, &cpu_tripped),
        &unhandled,
    )
    .await;
    unhandled.borrow_mut().clear();
    rt.set_host_promise_rejection_tracker(None).await;
    rt.set_interrupt_handler(None).await;
    outcome
}

async fn drive_in_context<H: Host>(
    scope: &Rc<Scope<H>>,
    code: &str,
    rt: &AsyncRuntime,
    context: &AsyncContext,
    (origin, turn_started_ms, cpu_tripped): (Instant, &AtomicU64, &AtomicBool),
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
                    if scope.host.backend().is_some() {
                        let invoke: Function = ctx.globals().get("invokeBackend")?;
                        let (module, ready) = backend(&ctx, code)?.eval()?;
                        let promise: Promise = invoke.call((ready, module.namespace()?))?;
                        return Ok(Persistent::save(&ctx, promise));
                    }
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
            scope.host.memory_usage(JsMemorySnapshot {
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

async fn flush_unhandled_rejections<H: Host>(
    scope: &Rc<Scope<H>>,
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
        for msg in messages {
            let line = format!("warn: Unhandled promise rejection: {msg}");
            scope.host.log(Some(line.as_bytes()));
        }
    }
}
