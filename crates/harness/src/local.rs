use crate::routes::{self, App};
use axum::serve::Listener;
use mygo_foundation::id::CommandId;
use mygo_state::Ledger;
use serde_json::{Value as V, json};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::{fs, io, path::Path, time::Duration};
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const HELP:&str="mygo webui | daemon [--allow-rollback] | doctor [--offline|--online]
mygo cluster <status|create|grant|join|members|revoke|vault> [JSON via stdin]
mygo fs <mkdir|write|read|stat|list|glob|mv|cp|delete> JSON
mygo stream <create|append|fork|records> JSON
mygo inbox <enqueue|withdraw|list> JSON
Writes accept an optional final idempotency key. Use uri, baseRevision (null on create), id and expectedHead (null on empty stream).";

#[cfg(unix)]
fn owned(path: &Path) -> Result<()> {
    let m = path.symlink_metadata()?;
    if m.uid() != rustix::process::geteuid().as_raw()
        || m.file_type().is_symlink()
        || m.mode() & 0o077 != 0
    {
        return Err("unsafe local permissions".into());
    }
    Ok(())
}
#[cfg(windows)]
struct Private(mygo_host::pipe::Listener);
#[cfg(windows)]
impl Listener for Private {
    type Io = tokio::net::windows::named_pipe::NamedPipeServer;
    type Addr = ();
    async fn accept(&mut self) -> (Self::Io, ()) {
        loop {
            if let Ok(pair) = self.0.accept().await {
                return pair;
            }
            tokio::time::sleep(Duration::from_millis(100)).await
        }
    }
    fn local_addr(&self) -> io::Result<()> {
        Ok(())
    }
}
#[cfg(unix)]
struct Private(UnixListener);
#[cfg(unix)]
impl Listener for Private {
    type Io = UnixStream;
    type Addr = tokio::net::unix::SocketAddr;
    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (s, a) = Listener::accept(&mut self.0).await;
            if s.peer_cred()
                .is_ok_and(|p| p.uid() == rustix::process::geteuid().as_raw())
            {
                return (s, a);
            }
        }
    }
    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}
async fn daemon(dir: &Path, allow: bool) -> Result<()> {
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("daemon.lock"))?;
    lock.try_lock().map_err(|_| "daemon already running")?;
    let (db, worker) = Ledger::open(
        dir.join("mygo.db"),
        allow,
        mygo_state::Semantics {
            context: mygo_extensions::builtin::context,
            edit: mygo_extensions::builtin::edit,
            anchor: mygo_extensions::builtin::anchor,
            environment: mygo_engine::environment,
            manifest: mygo_extensions::package::parse,
        },
    )
    .map_err(|e| format!("ledger: {e:?}"))?;
    let tcp = TcpListener::bind(("127.0.0.1", 0)).await?;
    #[cfg(windows)]
    let ipc = Private(mygo_host::pipe::Listener::bind(Path::new(
        &mygo_host::pipe::pipe_name()?,
    ))?);
    #[cfg(unix)]
    let socket = dir.join("mygo.sock");
    #[cfg(unix)]
    if socket.try_exists()? {
        fs::remove_file(&socket)?;
    }
    #[cfg(unix)]
    let ipc = Private(UnixListener::bind(&socket)?);
    let mut key = [0; 32];
    getrandom::fill(&mut key)?;
    let runtime = json!({"pid":std::process::id(),"listen":tcp.local_addr()?,"token":mygo_foundation::hex_encode(&key)});
    let hub = mygo_events::Hub::new()?;
    let (seed, roster) = db.identity().await.map_err(|_| "invalid identity")?;
    let mesh = mygo_mesh::Mesh::new(seed);
    let engine = mygo_engine::Engine::new(
        db.clone(),
        hub.clone(),
        mygo_drivers::native::Native::new(hub)?,
        mygo_extensions::builtin::actions,
        mesh.clone(),
        mygo_drivers::external::Host(mygo_extensions::package::adapter),
    )?;
    let tickets = Default::default();
    let app = App {
        tickets,
        web: Default::default(),
        mesh: mesh.clone(),
        engine,
        db: db.clone(),
        runtime: runtime.into(),
    };
    crate::cluster::start(app.clone(), roster)
        .await
        .ok_or("mesh unavailable")?;
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    #[cfg(unix)]
    let terminate = term.recv();
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let server = routes::router(app.clone(), false);
    let tickets = app.tickets.clone();
    let local = routes::router(app, true);
    let result = tokio::select! {
    r=axum::serve(tcp,server)=>r,
    r=axum::serve(ipc,local)=>r,
    r=tokio::signal::ctrl_c()=>r,
    _=terminate=>Ok(()),
    r=async {
        let mut cursor=Default::default();
        loop {
            tick.tick().await;
            routes::channel::sweep(&tickets);
            match db.maintain(cursor).await{
                Ok(next)=>cursor=next,
                Err(_)=>break Err(io::Error::other("maintenance failed")),
            }
        }
    }=>r
    };
    #[cfg(unix)]
    fs::remove_file(socket)?;
    mesh.shutdown().await;
    db.shutdown().await.map_err(|_| "writer stopped")?;
    tokio::time::timeout(
        Duration::from_secs(3),
        tokio::task::spawn_blocking(move || worker.join().is_ok_and(|r| r.is_ok())),
    )
    .await??
    .then_some(())
    .ok_or("writer failed")?;
    result?;
    Ok(())
}
fn client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
}
async fn ipc(_dir: &Path, ticket: bool) -> Result<V> {
    #[cfg(windows)]
    let runtime: V = tokio::time::timeout(Duration::from_secs(4), async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut pipe = mygo_host::pipe::client()?;
        let request:&[u8]=if ticket {b"POST /_webui/ticket HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"} else {b"GET /_runtime HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"}; pipe.write_all(request)
            .await?;
        let mut bytes = Vec::new();
        pipe.take(8192).read_to_end(&mut bytes).await?;
        let pos = bytes
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or("bad IPC")?;
        Ok::<V, Box<dyn std::error::Error>>(serde_json::from_slice(&bytes[pos + 4..])?)
    })
    .await??;
    #[cfg(unix)]
    let runtime: V = {
        let sock = _dir.join("mygo.sock");
        if sock.symlink_metadata()?.uid() != rustix::process::geteuid().as_raw() {
            return Err("invalid socket owner".into());
        }
        let client = client().unix_socket(sock).build()?;
        let req = if ticket {
            client.post("http://localhost/_webui/ticket")
        } else {
            client.get("http://localhost/_runtime")
        };
        let runtime: V =
            serde_json::from_slice(&req.send().await?.error_for_status()?.bytes().await?)?;
        runtime
    };

    Ok(runtime)
}
async fn webui(dir: &Path) -> Result<()> {
    let reply = if let Ok(reply) = ipc(dir, true).await {
        reply
    } else {
        crate::platform::service::start()?;
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if let Ok(reply) = ipc(dir, true).await {
                    break reply;
                }
            }
        })
        .await
        .map_err(|_| "daemon not ready")?
    };
    let addr: std::net::SocketAddr = reply["listen"]
        .as_str()
        .ok_or("missing listener")?
        .parse()?;
    let ticket = reply["ticket"].as_str().ok_or("missing ticket")?;
    if !addr.ip().is_loopback()
        || ticket.len() != 64
        || !ticket.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err("invalid launcher response".into());
    }
    Ok(crate::platform::service::open(&format!(
        "http://{addr}/#ticket={ticket}"
    ))?)
}
async fn remote(dir: &Path, a: &[String]) -> Result<V> {
    let runtime = ipc(dir, false).await?;
    let addr: std::net::SocketAddr = runtime["listen"]
        .as_str()
        .ok_or("missing listener")?
        .parse()?;
    if !addr.ip().is_loopback() {
        return Err("nonlocal daemon".into());
    }
    let cmd = a[0].as_str();
    let action = a.get(1).map(String::as_str).unwrap_or("");
    let mut v: V = if cmd == "doctor" || cmd == "cluster" && matches!(action, "status" | "members")
    {
        json!({})
    } else if cmd == "cluster" && a.len() == 2 {
        serde_json::from_reader(io::stdin().lock())?
    } else {
        serde_json::from_str(a.get(2).ok_or(HELP)?)?
    };
    if !v.is_object() {
        return Err(HELP.into());
    }
    let (method, path) = match (cmd, action) {
        ("cluster", "status" | "members") => ("GET", format!("cluster/{action}")),
        ("cluster", "create" | "grant" | "join" | "revoke" | "vault") => {
            ("POST", format!("cluster/{action}"))
        }
        ("doctor", "" | "--online") => ("GET", "system/doctor".into()),
        ("fs", "read") => ("GET", "fs".into()),
        ("fs", "stat" | "list") => ("GET", format!("fs/{action}")),
        ("fs", "mkdir" | "glob" | "mv" | "cp") => ("POST", format!("fs/{action}")),
        ("fs", "write") => ("PUT", "fs".into()),
        ("fs", "delete") => ("DELETE", "fs".into()),
        ("stream", "create") => {
            v["kind"] = json!("stream");
            v["baseRevision"] = V::Null;
            ("PUT", "fs".into())
        }
        ("stream", "records" | "append" | "fork") | ("inbox", "enqueue" | "withdraw" | "list") => {
            let id = v["id"]
                .as_str()
                .ok_or(HELP)?
                .parse::<mygo_foundation::id::EntryId>()?;
            if matches!(action, "records" | "list") {
                (
                    "GET",
                    format!(
                        "branches/{id}/{}",
                        if action == "list" { "inbox" } else { "records" }
                    ),
                )
            } else {
                v["action"] = json!(action);
                ("POST", format!("entries/{id}/call"))
            }
        }
        _ => return Err(HELP.into()),
    };
    let mut url = reqwest::Url::parse(&format!("http://{addr}/v1/{path}"))?;
    if method == "GET" {
        for (k, x) in v.as_object().unwrap() {
            if k == "limit" && x.is_u64() {
                url.query_pairs_mut().append_pair(k, &x.to_string());
            } else {
                url.query_pairs_mut()
                    .append_pair(k, x.as_str().ok_or(HELP)?);
            }
        }
    }
    let mut req = client()
        .build()?
        .request(method.parse()?, url)
        .bearer_auth(runtime["token"].as_str().ok_or("missing credential")?);
    if method != "GET" {
        let key = a.get(3).cloned().unwrap_or(CommandId::new()?.to_string());
        req = req
            .header("Idempotency-Key", key)
            .header("Content-Type", "application/json")
            .body(v.to_string());
    }
    let resp = req.send().await?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()).into());
    }
    Ok(serde_json::from_slice(&resp.bytes().await?)?)
}
pub async fn run() -> Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let a: Vec<_> = std::env::args().skip(1).collect();
    #[cfg(target_os = "macos")]
    if a.as_slice() == ["install"] {
        return Ok(crate::platform::install::install()?);
    }
    #[cfg(target_os = "macos")]
    let a = if crate::platform::service::app_launch(&a) {
        vec!["webui".to_string()]
    } else {
        a
    };
    let cmd = a.first().map(String::as_str).unwrap_or("");
    if cmd == "--version" {
        println!("mygo {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if matches!(cmd, "" | "--help" | "-h") {
        #[cfg(target_os = "macos")]
        println!("mygo install  (user app and local signing identity)");
        println!("MYGO_CHANNELS: JSON service name to loopback TCP port map");
        println!("{HELP}");
        return Ok(());
    }
    let dir = std::env::home_dir().ok_or("no home")?.join(".mygo");
    if matches!(cmd, "daemon" | "webui") && !dir.try_exists()? {
        #[cfg(windows)]
        fs::create_dir(&dir)?;
        #[cfg(unix)]
        fs::DirBuilder::new().mode(0o700).create(&dir)?;
    }
    #[cfg(unix)]
    owned(&dir)?;
    if cmd == "webui" {
        return webui(&dir).await;
    }
    #[cfg(windows)]
    let absent = || mygo_host::pipe::client().is_err_and(|e| e.kind() == io::ErrorKind::NotFound);
    #[cfg(unix)]
    let absent = || !dir.join("mygo.sock").exists();
    if cmd == "daemon" {
        return daemon(&dir, a.get(1).is_some_and(|x| x == "--allow-rollback")).await;
    }
    let result = if cmd == "doctor"
        && (a.get(1).is_some_and(|x| x == "--offline") || a.len() == 1 && absent())
    {
        let errors =
            mygo_state::offline(&dir.join("mygo.db")).map_err(|e| format!("ledger: {e:?}"))?;
        json!({"errors":errors+routes::mismatch()})
    } else {
        remote(&dir, &a).await?
    };
    println!("{result}");
    if cmd == "doctor" && result["errors"] != 0 {
        return Err("inconsistencies detected".into());
    }
    Ok(())
}
