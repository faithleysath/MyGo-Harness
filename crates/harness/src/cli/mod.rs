mod cluster;
mod daemon_client;
mod exec;
pub(crate) mod style;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
pub(crate) mod webui;
pub(crate) mod worker;

#[cfg(target_os = "macos")]
use crate::platform::macos;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
use crate::platform::{install, service};
use crate::{BIN_NAME, DEFAULT_PORT, DEFAULT_PORT_ATTEMPTS, VERSION, update};
#[cfg(unix)]
use std::path::PathBuf;
use std::{
    ffi::{OsStr, OsString},
    net::SocketAddr,
    num::NonZeroUsize,
    process::ExitCode,
};
use style::Style;
fn help() {
    let s = Style::stdout();
    println!("{} {VERSION}", s.heading("MyGo Harness"));
    println!("A single-binary AI agent runtime with a built-in WebUI and P2P clustering.\n");
    s.usage("mygo <COMMAND> [OPTIONS]");
    s.section("Commands:");
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    {
        s.row("webui", "Open the local WebUI and sign in automatically");
        s.row(
            "service",
            "Manage the background service for the current user",
        );
        #[cfg(target_os = "macos")]
        s.row(
            "permissions",
            "Check and grant macOS permissions for unattended runs",
        );
    }
    s.row(
        "exec",
        "Run a prompt against the daemon or attach to an existing session",
    );
    s.row("cluster", "Pair and remove repository devices");
    s.row(
        "worker",
        "Run a standalone capability endpoint without a repository",
    );
    s.row(
        "daemon",
        "Start the agent daemon with WebUI, HTTP/SSE API and P2P clustering",
    );
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    {
        s.row("update", "Verify and install the latest release in place");
        #[cfg(unix)]
        s.row(
            "install",
            "Install the executable for the current user or system-wide",
        );
        #[cfg(windows)]
        s.row(
            "install",
            "Install the executable and launcher shortcuts for the current user",
        );
        s.row(
            "uninstall",
            "Stop and unregister the service and remove the executable, keeping data and logs",
        );
    }
    s.section("Options:");
    s.help_option();
    s.row("-V, --version", "Print the version");
    println!(
        "\n{}",
        s.dim("Run 'mygo <command> --help' for command options.")
    );
}

fn daemon_help() {
    let s = Style::stdout();
    s.usage("mygo daemon [OPTIONS]");
    println!("Start the agent daemon in the background and log to ./mygo.log.");
    s.section("Options:");
    s.row(
        "--foreground",
        "Stay attached to this terminal and log to stderr",
    );
    s.row(
        "--js-threads <COUNT>",
        "JavaScript workers (default: up to four logical CPUs)",
    );
    s.row("--listen <IP:PORT>", &format!("Bind once at this address (0 picks a free port). Default: try {DEFAULT_PORT_ATTEMPTS} ports from 127.0.0.1:{DEFAULT_PORT}"));
    s.row(
        "--token <TOKEN>",
        "TCP Bearer token (default: generate and show once on a terminal)",
    );
    s.row("--cluster-local", "Disable public relay and DNS discovery");
    s.row(
        "--cluster-relay-url <HTTPS_URL>",
        "Use custom iroh relays without n0 discovery (repeat up to 4, excludes --cluster-local)",
    );
    s.row(
        "--cluster-bind <IP:PORT>",
        &format!(
            "Bind the cluster endpoint to this UDP address (default: dual-stack UDP {})",
            mygo_mesh::DEFAULT_P2P_PORT
        ),
    );
    s.row(
        "--cluster-public-addr <IP:PORT>",
        "Advertise an explicit public UDP address for this node (repeatable)",
    );
    s.row(
        "--cap-deny <LIST>",
        "Deny capability primitives locally (comma-separated: fs,http,proc,mcp,mygo_api)",
    );
    s.row(
        "--allow-remote <LIST>",
        "Enable inbound ai,fs,proc,http,mcp,mygo_api (default none)",
    );
    s.row(
        "--worker <ID@IP:PORT>",
        "Configure an independent Worker by public key and address (repeatable)",
    );
    s.row(
        "--allow-db-rollback",
        "Accept a SQLite database whose WAL mark is behind the local sentinel file",
    );
    #[cfg(unix)]
    {
        s.row(
            "--unix-socket <PATH>",
            "Local socket (default: mygo-<uid>/mygo.sock in the system temp directory)",
        );
        s.row(
            "--no-unix-socket",
            "Disable the local socket and serve only TCP",
        );
    }
    s.help_option();
}

pub(crate) struct DaemonOptions {
    pub(crate) foreground: bool,
    pub(crate) js_threads: Option<NonZeroUsize>,
    pub(crate) listen: Option<SocketAddr>,
    pub(crate) token: Option<String>,
    pub(crate) cluster_local: bool,
    pub(crate) cluster_bind: Option<SocketAddr>,
    pub(crate) cluster_public_addrs: Vec<SocketAddr>,
    pub(crate) cluster_relay_urls: Vec<mygo_mesh::RelayUrl>,
    pub(crate) workers: Vec<mygo_trust::identity::WorkerTarget>,
    pub(crate) cap_ceiling: mygo_trust::acl::LocalCapCeiling,
    pub(crate) allow_db_rollback: bool,
    #[cfg(unix)]
    pub(crate) unix_socket: Option<PathBuf>,
    #[cfg(unix)]
    pub(crate) no_unix_socket: bool,
}

pub(crate) enum Cli {
    Run(DaemonOptions),
    Worker(worker::Options),
    Exec(exec::Options),
    Cluster(cluster::Options),
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    Manage(install::Scope, service::Action),
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    Webui(webui::Options),
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    Update(install::Scope, Option<String>, Option<String>),
    #[cfg(target_os = "macos")]
    Permissions(macos::cli::Action),
    #[cfg(windows)]
    Launcher,
    Exit(ExitCode),
}

fn split_long_eq(arg: &OsStr) -> Option<(&str, OsString)> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        let bytes = arg.as_bytes();
        let eq = bytes.iter().position(|&b| b == b'=')?;
        let key = std::str::from_utf8(&bytes[..eq]).ok()?;
        Some((key, OsString::from_vec(bytes[eq + 1..].to_vec())))
    }
    #[cfg(not(unix))]
    {
        let text = arg.to_str()?;
        let (key, val) = text.split_once('=')?;
        Some((key, OsString::from(val)))
    }
}

pub(crate) struct CliArgs<I: Iterator<Item = OsString>> {
    iter: std::iter::Peekable<I>,
    seen: std::collections::HashSet<String>,
}

impl<I: Iterator<Item = OsString>> CliArgs<I> {
    pub(crate) fn new(iter: I) -> Self {
        Self {
            iter: iter.peekable(),
            seen: Default::default(),
        }
    }

    pub(crate) fn next_raw(&mut self) -> Option<OsString> {
        self.iter.next()
    }

    #[cfg(unix)]
    pub(crate) fn next_if(&mut self, pred: impl FnOnce(&OsString) -> bool) -> Option<OsString> {
        self.iter.next_if(pred)
    }

    pub(crate) fn next_flag(
        &mut self,
    ) -> std::result::Result<Option<(String, Option<OsString>)>, String> {
        let Some(arg) = self.iter.next() else {
            return Ok(None);
        };
        self.flag(arg).map(Some)
    }

    pub(crate) fn flag(&mut self, arg: OsString) -> Result<(String, Option<OsString>), String> {
        let (key, inline) = match split_long_eq(&arg) {
            Some((key, val)) => (key.to_owned(), Some(val)),
            None => (
                arg.into_string()
                    .map_err(|_| "unexpected non-UTF-8 argument")?,
                None,
            ),
        };
        let canonical = match key.as_str() {
            "-b" => "--branch",
            "-m" => "--model",
            "-y" => "--yes",
            "-h" => "--help",
            "-f" => "--follow",
            "-n" => "--lines",
            "--description" => "--desc",
            "--preset" => "--role",
            "--socket" => "--unix-socket",
            other => other,
        };
        if !matches!(
            canonical,
            "--cluster-public-addr" | "--cluster-relay-url" | "--worker" | "--caller" | "--stdio"
        ) && !self.seen.insert(canonical.to_owned())
        {
            return Err(format!("duplicate option '{canonical}'"));
        }
        Ok((key, inline))
    }

    pub(crate) fn take_os(
        &mut self,
        inline: Option<OsString>,
        flag: &str,
    ) -> std::result::Result<OsString, String> {
        match inline {
            Some(value) => Ok(value),
            None => match self.iter.next() {
                Some(value) if !value.as_encoded_bytes().starts_with(b"-") => Ok(value),
                _ => Err(format!(
                    "a value is required for '{flag}' but none was supplied"
                )),
            },
        }
    }

    pub(crate) fn take_str(
        &mut self,
        inline: Option<OsString>,
        flag: &str,
    ) -> std::result::Result<String, String> {
        self.take_os(inline, flag)?
            .into_string()
            .map_err(|_| format!("invalid UTF-8 value for '{flag}'"))
    }
}

pub(crate) fn nonempty(value: String, error: &str) -> Result<String, String> {
    if value.trim().is_empty() {
        Err(error.to_owned())
    } else {
        Ok(value)
    }
}

pub(crate) fn parse() -> std::result::Result<Cli, String> {
    let mut args = std::env::args_os().skip(1);
    let Some(command) = args.next() else {
        cfg_select! {
            windows => { return Ok(Cli::Launcher); }
            target_os = "macos" => {
                if macos::cli::is_app_relaunch(None) {
                    return Ok(Cli::Permissions(macos::cli::Action::AppRelaunch));
                }
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            _ => {
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
        }
    };
    #[cfg(target_os = "macos")]
    if macos::cli::is_app_relaunch(command.to_str()) {
        return Ok(Cli::Permissions(macos::cli::Action::AppRelaunch));
    }
    match command.to_str() {
        Some("-h" | "--help" | "-V" | "--version") => {
            if let Some(extra) = args.next() {
                return Err(format!("unexpected argument {extra:?}"));
            }
            if command == "-V" || command == "--version" {
                println!("{BIN_NAME} {VERSION}");
            } else {
                help();
            }
        }
        Some("webui") => return webui::parse(args),
        Some("exec") => return exec::parse(args),
        Some("cluster") => return cluster::parse(args),
        Some("worker") => return worker::parse(args),
        Some("daemon") => return DaemonOptions::parse(args),
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        Some("update") => return update::parse(args),
        Some("permissions") => {
            cfg_select! {
                target_os = "macos" => { return macos::cli::parse(args); }
                _ => { return Err("permissions is only supported on macOS".into()); }
            }
        }
        Some(name @ ("install" | "uninstall" | "service")) => return service::parse(name, args),
        _ => {
            return Err(format!(
                "unknown command {command:?}\nRun 'mygo --help' to see available commands."
            ));
        }
    }
    Ok(Cli::Exit(ExitCode::SUCCESS))
}

impl DaemonOptions {
    fn parse(args: impl Iterator<Item = OsString>) -> std::result::Result<Cli, String> {
        let mut args = CliArgs::new(args);
        let mut foreground = false;
        let mut js_threads: Option<NonZeroUsize> = None;
        let mut listen: Option<SocketAddr> = None;
        let mut token: Option<String> = None;
        let mut cluster_local = false;
        let mut cluster_bind: Option<SocketAddr> = None;
        let mut cluster_public_addrs: Vec<SocketAddr> = Vec::new();
        let mut cluster_relay_urls = Vec::new();
        let mut workers = Vec::new();
        let mut cap_ceiling = mygo_trust::acl::LocalCapCeiling::default();
        let mut allow_db_rollback = false;
        #[cfg(unix)]
        let mut unix_socket: Option<PathBuf> = None;
        #[cfg(unix)]
        let mut no_unix_socket = false;

        while let Some((flag, inline)) = args.next_flag()? {
            match flag.as_str() {
                "-h" | "--help" if inline.is_none() => {
                    daemon_help();
                    return Ok(Cli::Exit(ExitCode::SUCCESS));
                }
                "--foreground" if inline.is_none() => {
                    foreground = true;
                }
                "--js-threads" => {
                    let val = args.take_str(inline, "--js-threads")?;
                    js_threads =
                        Some(val.parse::<NonZeroUsize>().map_err(|e| {
                            format!("invalid value '{val}' for '--js-threads': {e}")
                        })?);
                }
                "--listen" => {
                    let val = args.take_str(inline, "--listen")?;
                    listen = Some(
                        val.parse::<SocketAddr>()
                            .map_err(|e| format!("invalid value '{val}' for '--listen': {e}"))?,
                    );
                }
                "--token" => {
                    token = Some(args.take_str(inline, "--token")?);
                }
                "--cluster-local" if inline.is_none() => {
                    cluster_local = true;
                }
                "--cluster-bind" => {
                    let val = args.take_str(inline, "--cluster-bind")?;
                    cluster_bind =
                        Some(val.parse::<SocketAddr>().map_err(|e| {
                            format!("invalid value '{val}' for '--cluster-bind': {e}")
                        })?);
                }
                "--cluster-relay-url" => {
                    let raw = args.take_str(inline, &flag)?;
                    if cluster_relay_urls.len() >= 4 {
                        return Err("at most 4 cluster relay URLs are allowed".into());
                    }
                    let invalid = "expected an HTTPS relay origin without credentials, path, query or fragment";
                    if raw.len() > 500 || raw.contains('@') {
                        return Err(invalid.into());
                    }
                    let url = raw.parse::<mygo_mesh::RelayUrl>().map_err(|_| invalid)?;
                    if url.scheme() != "https"
                        || url.host().is_none()
                        || url.port() == Some(0)
                        || !url.username().is_empty()
                        || url.password().is_some()
                        || url.query().is_some()
                        || url.fragment().is_some()
                        || url.path() != "/"
                    {
                        return Err(invalid.into());
                    }
                    cluster_relay_urls.push(url);
                }
                "--cluster-public-addr" => {
                    let val = args.take_str(inline, "--cluster-public-addr")?;
                    let addr = val.parse::<SocketAddr>().map_err(|e| {
                        format!("invalid value '{val}' for '--cluster-public-addr': {e}")
                    })?;
                    if addr.port() == 0 {
                        return Err(
                            "value for '--cluster-public-addr' must include a non-zero port".into(),
                        );
                    }
                    if cluster_public_addrs.len() >= 8 {
                        return Err("at most 8 '--cluster-public-addr' values are allowed".into());
                    }
                    if !cluster_public_addrs.contains(&addr) {
                        cluster_public_addrs.push(addr);
                    }
                }
                "--cap-deny" => {
                    let val = args.take_str(inline, "--cap-deny")?;
                    let allowed = mygo_trust::acl::LocalCapCeiling::parse_deny_list(&val)
                        .map_err(|e| e.to_string())?;
                    cap_ceiling.allowed_provide = cap_ceiling.allowed_provide.intersect(&allowed);
                }
                "--allow-remote" => {
                    cap_ceiling.remote =
                        mygo_trust::acl::RemoteAccess::parse(&args.take_str(inline, &flag)?)
                            .map_err(|e| e.to_string())?;
                }
                "--worker" => {
                    let w = worker::target(&args.take_str(inline, &flag)?)?;
                    if workers.len() >= 64
                        || workers
                            .iter()
                            .any(|p: &mygo_trust::identity::WorkerTarget| p.node_id == w.node_id)
                    {
                        return Err("duplicate Worker or more than 64 Workers".into());
                    }
                    workers.push(w);
                }
                "--allow-db-rollback" if inline.is_none() => {
                    allow_db_rollback = true;
                }
                #[cfg(unix)]
                "--unix-socket" => {
                    if no_unix_socket {
                        return Err(
                            "the argument '--unix-socket <PATH>' cannot be used with '--no-unix-socket'"
                                .into(),
                        );
                    }
                    unix_socket = Some(PathBuf::from(args.take_os(inline, "--unix-socket")?));
                }
                #[cfg(unix)]
                "--no-unix-socket" if inline.is_none() => {
                    if unix_socket.is_some() {
                        return Err(
                            "the argument '--no-unix-socket' cannot be used with '--unix-socket <PATH>'"
                                .into(),
                        );
                    }
                    no_unix_socket = true;
                }
                other => {
                    return Err(format!("unexpected argument '{other}' found"));
                }
            }
        }
        if cluster_local && !cluster_relay_urls.is_empty() {
            return Err("--cluster-local conflicts with --cluster-relay-url".into());
        }
        cap_ceiling.remote.caps = cap_ceiling
            .remote
            .caps
            .intersect(&cap_ceiling.allowed_provide);
        Ok(Cli::Run(Self {
            workers,
            foreground,
            js_threads,
            listen,
            token,
            cluster_local,
            cluster_bind,
            cluster_public_addrs,
            cluster_relay_urls,
            cap_ceiling,
            allow_db_rollback,
            #[cfg(unix)]
            unix_socket,
            #[cfg(unix)]
            no_unix_socket,
        }))
    }
}
