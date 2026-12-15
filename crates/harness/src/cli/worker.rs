use super::{Cli, CliArgs};
use mygo_trust::{
    acl::{CapPrimitives, RemoteAccess},
    crypto::{generate_random_32, is_valid_node_id},
    identity::PeerInfo,
};
use std::{
    collections::{HashMap, HashSet},
    ffi::OsString,
    io::{self, Read},
    net::SocketAddr,
    process::ExitCode,
};

pub(crate) struct Options {
    bind: SocketAddr,
    callers: HashSet<String>,
    caps: CapPrimitives,
    stdio: HashMap<String, mygo_tools::StdioConfig>,
    key_stdin: bool,
}
pub(crate) fn target(value: &str) -> Result<PeerInfo, String> {
    let (id, addr) = value.split_once('@').ok_or("expected Worker ID@IP:PORT")?;
    let addr: SocketAddr = addr.parse().map_err(|_| "invalid Worker address")?;
    if !is_valid_node_id(id) || addr.port() == 0 || addr.ip().is_unspecified() {
        return Err("invalid Worker endpoint".into());
    }
    Ok(PeerInfo {
        node_id: id.into(),
        worker_addr: Some(Box::new(addr)),
        access: Default::default(),
        name: format!("worker-{}", &id[..10]),
        description: String::new(),
        domain: String::new(),
        os: String::new(),
        arch: String::new(),
        meta_seq: 0,
        addrs: Vec::new(),
        addrs_ts: 0,
        last_seen_at: 0,
    })
}
pub(crate) fn parse(args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut args = CliArgs::new(args);
    let mut options = Options {
        bind: "127.0.0.1:26948".parse().unwrap(),
        callers: HashSet::new(),
        caps: CapPrimitives::none(),
        stdio: HashMap::new(),
        key_stdin: false,
    };
    while let Some((flag, inline)) = args.next_flag()? {
        match flag.as_str() {
            "-h" | "--help" => {
                println!(
                    "mygo worker [--bind IP:PORT] [--caller ID] [--allow fs,proc,http,mcp] [--stdio NAME=PROGRAM] [--key-stdin]"
                );
                println!(
                    "Foreground only. Defaults to 127.0.0.1:26948 with no callers or capabilities. Repeat --caller and --stdio as needed. Stdio requires mcp and proc. Use --key-stdin to supply a stable 32-byte binary seed through a pipe, otherwise the Worker generates an ephemeral key."
                );
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            "--key-stdin" if inline.is_none() => options.key_stdin = true,
            "--bind" => {
                options.bind = args
                    .take_str(inline, &flag)?
                    .parse()
                    .map_err(|_| "invalid Worker address")?
            }
            "--caller" => {
                let id = args.take_str(inline, &flag)?;
                if !is_valid_node_id(&id) || options.callers.len() >= 256 {
                    return Err("invalid Worker caller or caller limit exceeded".into());
                }
                options.callers.insert(id);
            }
            "--allow" => {
                let access = RemoteAccess::parse(&args.take_str(inline, &flag)?)
                    .map_err(|e| e.to_string())?;
                if access.run_ai || access.relay || access.caps.mygo_api {
                    return Err("Worker only supports fs,proc,http,mcp".into());
                }
                options.caps = access.caps;
            }
            "--stdio" => {
                let value = args.take_str(inline, &flag)?;
                let (name, program) = value.split_once('=').ok_or("expected NAME=PROGRAM")?;
                if name.is_empty() || program.is_empty() || options.stdio.len() >= 64 {
                    return Err("invalid Worker MCP server".into());
                }
                options.stdio.insert(
                    name.into(),
                    mygo_tools::StdioConfig {
                        command: program.into(),
                        args: Vec::new(),
                        env: Default::default(),
                        cwd: None,
                    },
                );
            }
            _ => return Err("unknown Worker option".into()),
        }
    }
    Ok(Cli::Worker(options))
}
pub(crate) fn run(opts: Options) -> io::Result<()> {
    let mut seed = generate_random_32().map_err(io::Error::other)?;
    if opts.key_stdin {
        use std::io::IsTerminal;
        let mut input = io::stdin().lock();
        if input.is_terminal() {
            return Err(io::Error::other("use a pipe for --key-stdin"));
        }
        input.read_exact(seed.as_mut_slice())?;
        if input.read(&mut [0])? != 0 {
            return Err(io::Error::other("expected 32 bytes"));
        }
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        let client = reqwest::Client::builder()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(io::Error::other)?;
        let runtime = mygo_mesh::worker::Runtime {
            native: mygo_host::Environment::new(client),
            caps: opts.caps,
            stdio: opts.stdio,
        };
        mygo_mesh::worker::serve(
            runtime,
            opts.callers,
            &seed,
            opts.bind,
            crate::daemon::shutdown_signal()?,
        )
        .await
    })
}
