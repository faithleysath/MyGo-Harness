use super::{Cli, CliArgs};
use mygo_trust::{
    acl::CapPrimitives,
    crypto::{generate_random_32, is_valid_node_id},
    identity::WorkerTarget,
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
    owner: Option<mygo_trust::crypto::TaggedPubKey>,
    caps: CapPrimitives,
    stdio: HashMap<String, mygo_tools::StdioConfig>,
    key_stdin: bool,
}
pub(crate) fn target(value: &str) -> Result<WorkerTarget, String> {
    let (id, addr) = value.split_once('@').ok_or("expected Worker ID@IP:PORT")?;
    let addr: SocketAddr = addr.parse().map_err(|_| "invalid Worker address")?;
    if !is_valid_node_id(id) || addr.port() == 0 || addr.ip().is_unspecified() {
        return Err("invalid Worker endpoint".into());
    }
    Ok(WorkerTarget {
        node_id: id.into(),
        addrs: vec![addr],
        name: format!("worker-{}", &id[..10]),
    })
}
pub(crate) fn parse(args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut args = CliArgs::new(args);
    let mut options = Options {
        bind: "127.0.0.1:26948".parse().unwrap(),
        callers: HashSet::new(),
        owner: None,
        caps: CapPrimitives::none(),
        stdio: HashMap::new(),
        key_stdin: false,
    };
    while let Some((flag, inline)) = args.next_flag()? {
        match flag.as_str() {
            "-h" | "--help" => {
                println!(
                    "mygo worker [--bind IP:PORT] [--owner OWNER_PUBKEY | --caller ID] [--allow fs,proc,http,mcp] [--stdio NAME=PROGRAM] [--key-stdin]"
                );
                println!(
                    "Foreground only. Defaults to 127.0.0.1:26948 with no callers or capabilities. Use --owner for a signed cluster roster or repeat --caller for standalone access. Repeat --stdio as needed. Stdio requires mcp and proc. Use --key-stdin to supply a stable 32-byte binary seed through a pipe, otherwise the Worker generates an ephemeral key."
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
            "--owner" => {
                let id = args.take_str(inline, &flag)?;
                options.owner = Some(mygo_trust::crypto::TaggedPubKey::new(
                    mygo_trust::crypto::node_key(&id).map_err(|e| e.to_string())?,
                ));
            }
            "--caller" => {
                let id = args.take_str(inline, &flag)?;
                if !is_valid_node_id(&id) || options.callers.len() >= 256 {
                    return Err("invalid Worker caller or caller limit exceeded".into());
                }
                options.callers.insert(id);
            }
            "--allow" => {
                let access = CapPrimitives::parse(&args.take_str(inline, &flag)?)
                    .map_err(|e| e.to_string())?;
                options.caps = access;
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
    if options.owner.is_some() && !options.callers.is_empty() {
        return Err("--owner and --caller are mutually exclusive".into());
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
            opts.owner,
            &seed,
            opts.bind,
            crate::daemon::shutdown_signal()?,
        )
        .await
    })
}
