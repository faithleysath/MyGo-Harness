mod maintenance;
use mygo_base::utc;
use mygo_events::Hub;
use mygo_host::proc_cage::{DAEMON_CHILD_ENV as CHILD_ENV, DAEMON_LOG_ENV as LOG_ENV};
use serde::{Deserialize, Serialize};
use std::{
    env,
    io::{self, BufRead, BufReader, IsTerminal, Write},
    net::SocketAddr,
    process::{self, Command, Stdio},
};

use crate::daemon_log::{LOG, LogMessage, LogSender, open_log, start_log};

#[derive(Serialize, Deserialize)]
pub struct Ready {
    pub listen: SocketAddr,
    #[cfg(unix)]
    pub socket: Option<String>,
    pub token: Option<String>,
}

impl Ready {
    fn log(&self, pid: u32) {
        #[cfg(unix)]
        if let Some(path) = &self.socket {
            tracing::info!(%path, "Unix socket ready");
        }
        tracing::info!(pid, listen = %self.listen, "TCP ready");
    }

    fn print_token_to_terminal(&self) {
        if let Some(token) = &self.token
            && io::stderr().is_terminal()
        {
            let _ = writeln!(io::stderr(), "TCP Bearer token: {token}");
        }
    }

    pub fn announce(mut self, parent: &mut Option<io::Stdout>) -> io::Result<()> {
        if let Some(out) = parent.take() {
            reply(out, Ok(&self))?;
            self.token = None;
        }
        self.print_token_to_terminal();
        self.log(process::id());
        Ok(())
    }
}

fn reply(out: io::Stdout, result: Result<&Ready, String>) -> io::Result<()> {
    let mut out = out.lock();
    serde_json::to_writer(&mut out, &result)?;
    writeln!(out)?;
    out.flush()
}

pub fn start(options: super::DaemonOptions) -> Result<(), Box<dyn std::error::Error>> {
    if options.foreground {
        return run(options, &mut None);
    }
    if env::var_os(CHILD_ENV).is_none() {
        return Ok(launch()?);
    }
    let mut parent = Some(io::stdout());
    #[cfg(unix)]
    let result = rustix::process::setsid()
        .map_err(Into::into)
        .and_then(|_| run(options, &mut parent));
    #[cfg(not(unix))]
    let result = run(options, &mut parent);
    if let (Err(error), Some(out)) = (&result, parent) {
        reply(out, Err(error.to_string()))?;
    }
    result
}

fn launch() -> io::Result<()> {
    let log =
        open_log(LOG.as_ref()).map_err(|e| io::Error::new(e.kind(), format!("open {LOG}: {e}")))?;
    let mut command = Command::new(env::current_exe()?);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x00000008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x00000200;
        command.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }
    let mut child = command
        .args(env::args_os().skip(1))
        .env(CHILD_ENV, "1")
        .env(LOG_ENV, LOG)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(log)
        .spawn()?;
    let mut line = String::new();
    // Consume one frame. Waiting for EOF would keep the launcher alive with the daemon.
    let result = BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .and_then(|_| {
            serde_json::from_str::<Result<Ready, String>>(&line).map_err(io::Error::other)
        });
    match result {
        Ok(Ok(ready)) => {
            ready.print_token_to_terminal();
            ready.log(child.id());
            Ok(())
        }
        Ok(Err(message)) => {
            child.wait()?;
            Err(io::Error::other(message))
        }
        Err(error) => {
            let _ = child.kill();
            child.wait()?;
            Err(io::Error::other(format!(
                "daemon startup interrupted: {error}; see {LOG}"
            )))
        }
    }
}

#[cfg(windows)]
use crate::service;
#[cfg(unix)]
use crate::socket;
use crate::{
    DEFAULT_PORT, DEFAULT_PORT_ATTEMPTS, DaemonOptions, api, catalog, cluster, docs, observability,
    system, update, webui,
};
use mygo_state::{store, store::Db};
use std::{fmt, net::Ipv4Addr, path::Path, sync::Arc, time::Duration};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
struct StderrSubscriber(std::sync::atomic::AtomicU64, Option<LogSender>);

struct LineVisitor {
    message: String,
    fields: String,
}

impl tracing::field::Visit for LineVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
        use std::fmt::Write;
        if field.name() == "message" {
            let _ = write!(&mut self.message, "{value:?}");
        } else {
            if !self.fields.is_empty() {
                self.fields.push(' ');
            }
            let _ = write!(&mut self.fields, "{}={value:?}", field.name());
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            if !self.fields.is_empty() {
                self.fields.push(' ');
            }
            self.fields.push_str(field.name());
            self.fields.push('=');
            self.fields.push_str(value);
        }
    }
}

impl tracing::Subscriber for StderrSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::INFO
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(
            self.0
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                .max(1),
        )
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        use std::io::Write;
        if !self.enabled(event.metadata()) {
            return;
        }
        let mut visitor = LineVisitor {
            message: String::new(),
            fields: String::new(),
        };
        event.record(&mut visitor);
        let ts = utc::format_rfc3339_ms(utc::now_ms());
        let level = event.metadata().level();
        let sep = if visitor.message.is_empty() || visitor.fields.is_empty() {
            ""
        } else {
            " "
        };
        let mut line = format!("{ts} {level:>5} {}{sep}{}", visitor.message, visitor.fields);
        if let Some(sender) = &self.1 {
            if line.len() > 16 * 1024 {
                line.truncate(line.floor_char_boundary(16 * 1024));
                line.shrink_to_fit();
            }
            line.push('\n');
            let _ = sender.try_send(LogMessage::Line(line));
        } else {
            let _ = writeln!(io::stderr().lock(), "{line}");
        }
    }

    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

#[derive(Clone)]
pub(crate) struct App {
    pub(crate) engine: Arc<mygo_engine::Engine>,
    pub(crate) db: Db,
    pub(crate) cluster: Arc<cluster::Cluster>,
    pub(crate) exec: Arc<cluster::exec::ExecPlane>,
    pub(crate) client: reqwest::Client,
    pub(crate) mcp: Arc<mygo_mcp::Mcp>,
    pub(crate) discovery: Arc<catalog::Discovery>,
    pub(crate) system: Arc<system::SystemState>,
    pub(crate) streams: Hub,
    pub(crate) stopping: CancellationToken,
    pub(crate) workers: TaskTracker,
}

impl App {
    pub async fn shutdown(&self) -> crate::Result<()> {
        let mut stopped = self.db.shutdown_runs().await;
        self.stopping.cancel();
        self.workers.close();
        if tokio::time::timeout(Duration::from_secs(5), self.workers.wait())
            .await
            .is_err()
        {
            let forced = self.db.force_stop_runs().await;
            stopped = stopped.and(forced);
            if tokio::time::timeout(Duration::from_secs(5), self.workers.wait())
                .await
                .is_err()
            {
                tracing::warn!("shutdown deadline reached with unfinished work");
            }
        }
        stopped.and(mygo_mcp::close(&self.mcp).await)
    }
}
fn run(
    options: DaemonOptions,
    parent: &mut Option<io::Stdout>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(serve(options, parent));
    // Blocking filesystem calls may outlive their cancelled owner on an unresponsive volume.
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}

async fn bind_tcp(listen: Option<SocketAddr>) -> io::Result<tokio::net::TcpListener> {
    if let Some(addr) = listen {
        return tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| io::Error::new(e.kind(), format!("bind TCP {addr}: {e}")));
    }
    for offset in 0..DEFAULT_PORT_ATTEMPTS {
        let Some(port) = DEFAULT_PORT.checked_add(offset) else {
            break;
        };
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        match tokio::net::TcpListener::bind(addr).await {
            Err(err) if err.kind() == io::ErrorKind::AddrInUse => continue,
            Err(e) => return Err(io::Error::new(e.kind(), format!("bind TCP {addr}: {e}"))),
            Ok(listener) => return Ok(listener),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AddrInUse,
        format!(
            "all loopback ports {DEFAULT_PORT}..={} are in use",
            DEFAULT_PORT.saturating_add(DEFAULT_PORT_ATTEMPTS - 1)
        ),
    ))
}

struct StartedDaemon {
    app: App,
    _internal_router: Arc<api::InternalRouter>,
    _cap_server: Arc<cluster::cap::CapServer>,
    _exec_server: Arc<cluster::exec::ExecServer>,
    server: std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>>,
    signal: std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>>,
}

async fn serve(
    options: DaemonOptions,
    parent: &mut Option<io::Stdout>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    observability::mark_started();
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    let pending_update = update::begin_pending_update(Path::new("."))?;
    let started = match start_daemon_components(options, parent).await {
        Ok(parts) => {
            #[cfg(any(target_os = "macos", target_os = "linux", windows))]
            if let Some(pending) = pending_update.as_ref() {
                update::settle_pending_update(Path::new("."), pending);
            }
            parts
        }
        Err(err) => {
            #[cfg(any(target_os = "macos", target_os = "linux", windows))]
            if let Some(pending) = pending_update.as_ref()
                && pending.attempts >= update::MAX_PENDING_ATTEMPTS
            {
                let note = update::rollback_pending_update(Path::new("."), pending);
                return Err(format!("{err} ({note})").into());
            }
            return Err(err);
        }
    };
    let StartedDaemon {
        app,
        _internal_router,
        _cap_server,
        _exec_server,
        server,
        signal,
    } = started;
    tokio::pin!(server);
    let (exit, workers) = tokio::select! {
        result = &mut server => (result, app.shutdown().await),
        signal_result = signal => {
            let (workers, http) = tokio::join!(app.shutdown(), tokio::time::timeout(Duration::from_secs(6), server));
            (signal_result.and(http.unwrap_or(Ok(()))), workers)
        }
    };
    app.cluster.shutdown().await;
    let mark = app
        .db
        .flush_wal_mark()
        .await
        .inspect_err(|err| tracing::warn!(%err, "final WAL sentinel mark failed on shutdown"));
    exit?;
    workers?;
    mark?;
    Ok(())
}

async fn start_daemon_components(
    options: DaemonOptions,
    parent: &mut Option<io::Stdout>,
) -> std::result::Result<StartedDaemon, Box<dyn std::error::Error>> {
    let generated = options.token.is_none();
    let token = match options.token {
        Some(value) if !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic()) => value,
        Some(_) => {
            return Err("--token must contain visible ASCII characters without spaces".into());
        }
        None => {
            let mut bytes = [0u8; 32];
            getrandom::fill(&mut bytes)?;
            bytes.iter().map(|byte| format!("{byte:02x}")).collect()
        }
    };
    let listener = bind_tcp(options.listen).await?;
    let listen = listener.local_addr()?;
    #[cfg(unix)]
    let unix = (!options.no_unix_socket)
        .then(|| socket::SocketFile::bind(options.unix_socket.as_deref()))
        .transpose()?;
    let threads = options.js_threads.map_or_else(
        || std::thread::available_parallelism().map_or(1, |n| n.get().min(4)),
        |n| n.get(),
    );
    let app = {
        let make_client = || {
            reqwest::Client::builder()
                // Record each attempt against the frozen input plan.
                .retry(reqwest::retry::never())
                .connect_timeout(Duration::from_secs(30))
                .redirect(reqwest::redirect::Policy::none())
                .build()
        };
        let streams = Hub::new().map_err(crate::Error::from)?;
        let signal = Arc::new(mygo_state::cluster::ClusterSignal::new());
        let presence = mygo_state::cluster::presence::PresenceState::new();
        let (db, identity) = Db::open(
            Path::new("mygo.sqlite3"),
            options.allow_db_rollback,
            streams.clone(),
            signal.clone(),
            presence.clone(),
            options.cap_ceiling.clone(),
            cluster::default_node_name,
        )?;
        let client = make_client()?;
        let stopping = CancellationToken::new();
        let workers = TaskTracker::new();
        let cluster = cluster::Cluster::start(
            cluster::ClusterStart {
                identity,
                db: db.clone(),
                streams: streams.clone(),
                signal,
                presence: presence.clone(),
                config: cluster::ClusterConfig {
                    local_only: options.cluster_local,
                    bind_addr: options.cluster_bind,
                    public_addrs: options.cluster_public_addrs,
                },
                cap_ceiling: options.cap_ceiling,
                stopping: stopping.clone(),
            },
            &workers,
        )
        .await?;
        let exec = cluster::exec::ExecPlane::new(
            db.clone(),
            cluster.net.clone(),
            presence,
            cluster.sync.clone(),
            stopping.clone(),
            workers.clone(),
        );
        cluster.net.attach_exec_plane(Arc::downgrade(&exec));
        let native = mygo_host::Environment::new(make_client()?);
        let mcp = mygo_mcp::Mcp::new(
            db.clone(),
            client.clone(),
            exec.clone(),
            workers.clone(),
            stopping.clone(),
            mygo_mcp::Settings {
                node_id: cluster.local.node_id.clone(),
                ceiling: cluster.local.ceiling.clone(),
                home_dir: native.home_dir().map(Path::to_path_buf),
                version: crate::VERSION,
            },
        );
        let mcp = Arc::new(mcp);
        let internal_router = Arc::new(api::InternalRouter::default());
        let internal = Arc::downgrade(&internal_router);
        let capabilities = mygo_engine::Capabilities::new(
            db.clone(),
            cluster.local.clone(),
            native,
            mcp.clone(),
            cluster.clone(),
            cluster.sync.clone(),
            internal,
        );
        let engine = mygo_engine::Engine::new(
            capabilities,
            client.clone(),
            streams.clone(),
            workers.clone(),
            stopping.clone(),
            threads,
            exec.clone(),
        )?;
        let app = App {
            engine,
            mcp,
            discovery: Arc::default(),
            system: Arc::default(),
            db,
            cluster,
            exec: exec.clone(),
            client,
            streams,
            stopping,
            workers,
        };
        let routes = api::bind_routes(&app, &internal_router);
        exec.spawn_loops();
        let cap_server = Arc::new(cluster::cap::CapServer::new(
            app.cluster.clone(),
            app.engine.capabilities().clone(),
        ));
        app.cluster
            .net
            .attach_cap_handler(Arc::downgrade(&cap_server));
        let exec_server = Arc::new(cluster::exec::ExecServer::new(
            exec.clone(),
            app.engine.clone(),
        ));
        app.cluster
            .net
            .attach_exec_handler(Arc::downgrade(&exec_server));
        (app, routes, internal_router, cap_server, exec_server)
    };
    let (app, routes, _internal_router, _cap_server, _exec_server) = app;
    app.workers
        .spawn(mygo_mcp::reap_idle(app.db.clone(), app.stopping.clone()));
    app.workers.spawn(maintenance::reap_orphan_blobs(
        app.db.clone(),
        app.stopping.clone(),
    ));
    app.workers.spawn(catalog::reap_idle(
        app.discovery.clone(),
        app.stopping.clone(),
    ));
    app.workers
        .spawn(store::keep_wal_mark(app.db.clone(), app.stopping.clone()));
    let web = webui::routes();
    let docs = listen.ip().is_loopback().then(docs::routes);
    #[cfg(not(windows))]
    let signal = shutdown_signal()?;
    #[cfg(windows)]
    let signal = {
        let service_stop = service::publish_runtime(
            listen,
            Arc::from(token.as_str()),
            app.cluster.net.clone(),
            app.stopping.clone(),
            app.workers.clone(),
        )?;
        async move {
            match service_stop {
                Some(stop) => stop.await.map_err(io::Error::other),
                None => shutdown_signal()?.await,
            }
        }
    };
    Ready {
        listen,
        #[cfg(unix)]
        socket: unix
            .as_ref()
            .map(|(_, file)| file.path.display().to_string()),
        token: generated.then(|| token.clone()),
    }
    .announce(parent)?;
    let token = Arc::<str>::from(token);
    let mut tcp_routes = routes
        .clone()
        .layer(axum::middleware::from_fn_with_state(
            token.clone(),
            api::authorize_tcp,
        ))
        .merge(web.clone());
    if let Some(docs) = docs {
        tcp_routes = tcp_routes.merge(docs);
    }
    let tcp_server = axum::serve(listener, tcp_routes)
        .with_graceful_shutdown(app.stopping.clone().cancelled_owned());
    #[cfg(unix)]
    let unix_net = app.cluster.net.clone();
    #[cfg(unix)]
    let unix_stopping = app.stopping.clone();
    let server: std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>> = Box::pin(async move {
        #[cfg(unix)]
        if let Some((listener, _socket_file)) = unix {
            let unix_server = axum::serve(
                listener,
                routes
                    .merge(web)
                    .merge(socket::runtime_route(listen, token, unix_net)),
            )
            .with_graceful_shutdown(unix_stopping.cancelled_owned());
            return tokio::try_join!(tcp_server.into_future(), unix_server.into_future())
                .map(|_| ());
        }
        tcp_server.await
    });
    let signal: std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>> = Box::pin(signal);
    Ok(StartedDaemon {
        app,
        _internal_router,
        _cap_server,
        _exec_server,
        server,
        signal,
    })
}

fn shutdown_signal() -> io::Result<impl Future<Output = io::Result<()>>> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        Ok(async move {
            tokio::select! { _ = interrupt.recv() => Ok(()), _ = term.recv() => Ok(()) }
        })
    }
    #[cfg(not(unix))]
    Ok(tokio::signal::ctrl_c())
}

pub(crate) fn run_command(options: DaemonOptions) -> std::process::ExitCode {
    use std::process::ExitCode;
    let logger = match std::env::var_os(LOG_ENV)
        .map(|p| start_log(Path::new(&p)))
        .transpose()
    {
        Ok(logger) => logger,
        Err(e) => return crate::cli_error(e),
    };
    let _ = tracing::subscriber::set_global_default(StderrSubscriber(
        std::sync::atomic::AtomicU64::new(1),
        logger.as_ref().map(|(sender, _)| sender.clone()),
    ));
    let status = match start(options) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "server failed");
            ExitCode::FAILURE
        }
    };
    if let Some((sender, worker)) = logger {
        let _ = sender.send(LogMessage::Stop);
        let _ = worker.join();
    }
    status
}
