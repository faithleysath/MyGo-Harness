use std::{
    ffi::OsString,
    io::{self, BufRead, IsTerminal, Read, Write},
    process::ExitCode,
    time::Duration,
};
#[cfg(unix)]
use std::path::PathBuf;

use serde::Deserialize;
use serde_json::{Value, json};
use zeroize::Zeroizing;

use crate::{
    Cli,
    cluster::gov::{AclPreset, CapPrimitives, DataScopes, ExecScopes, NodeAcl, NodeSelector},
    exec_cli::{ConnectArgs, Endpoint},
    style::Style,
};

pub struct Options {
    connect: ConnectArgs,
    json: bool,
    command: Command,
}

#[derive(Clone, Default)]
struct AclOverrides {
    role: Option<AclPreset>,
    tools: Option<CapPrimitives>,
    data: Option<DataScopes>,
    exec: Option<ExecScopes>,
    invoke: Option<CapPrimitives>,
    relay: Option<bool>,
}

impl AclOverrides {
    fn has_non_tool_overrides(&self) -> bool {
        self.data.is_some()
            || self.exec.is_some()
            || self.invoke.is_some()
            || self.relay.is_some()
    }

    fn build(&self, base_preset: AclPreset, base_acl: Option<NodeAcl>) -> (AclPreset, NodeAcl) {
        let mut preset = self.role.unwrap_or(base_preset);
        let mut acl = if let Some(role) = self.role {
            if role == AclPreset::Custom {
                base_acl.unwrap_or_else(|| base_preset.default_acl())
            } else {
                role.default_acl()
            }
        } else {
            base_acl.unwrap_or_else(|| base_preset.default_acl())
        };
        if let Some(ref tools) = self.tools {
            let any = tools.fs || tools.http || tools.proc || tools.mcp || tools.mygo_api || tools.ext;
            acl.cap.provide_primitives = tools.clone();
            acl.cap.provide_callers = if any {
                NodeSelector::any()
            } else {
                NodeSelector::none()
            };
        }
        if let Some(ref data) = self.data {
            acl.data = data.clone();
        }
        if let Some(ref exec) = self.exec {
            acl.exec = exec.clone();
        }
        if let Some(ref invoke) = self.invoke {
            let any = invoke.fs || invoke.http || invoke.proc || invoke.mcp || invoke.mygo_api || invoke.ext;
            acl.cap.invoke_primitives = invoke.clone();
            acl.cap.invoke_targets = if any {
                NodeSelector::any()
            } else {
                NodeSelector::none()
            };
        }
        if let Some(relay) = self.relay {
            acl.allow_relay = relay;
        }
        if self.has_non_tool_overrides() && preset != AclPreset::Custom {
            preset = AclPreset::Custom;
        }
        (preset, acl)
    }
}

#[derive(Clone)]
enum ExpirySpec {
    Keep,
    Never,
    Secs(i64),
}

enum Command {
    Status,
    SelfMeta {
        name: Option<String>,
        description: Option<String>,
        domain: Option<String>,
    },
    Identity,
    Init {
        label: Option<String>,
        passphrase_stdin: bool,
    },
    Join {
        token: Option<String>,
        force: bool,
    },
    Leave {
        yes: bool,
    },
    Sync {
        session_id: Option<String>,
    },
    Ticket {
        acl: AclOverrides,
        node_expires_secs: Option<i64>,
        ticket_ttl_secs: Option<i64>,
        passphrase_stdin: bool,
    },
    Grant {
        target_identity: Option<String>,
        acl: AclOverrides,
        node_expires_secs: Option<i64>,
        passphrase_stdin: bool,
    },
    Acl {
        target: String,
        acl: AclOverrides,
        expires: ExpirySpec,
        passphrase_stdin: bool,
    },
    Revoke {
        target: String,
        reason: String,
        yes: bool,
        passphrase_stdin: bool,
    },
    AdminList,
    AdminPrepare {
        label: Option<String>,
        cluster_id: Option<String>,
        passphrase_stdin: bool,
    },
    RootGrantAdmin {
        request: Option<String>,
        expires_secs: Option<i64>,
        mnemonic_stdin: bool,
    },
    RootRevokeAdmin {
        target: String,
        valid_through_seq: Option<u64>,
        all: bool,
        keep_node: bool,
        reason: String,
        yes: bool,
        mnemonic_stdin: bool,
    },
    RootOverride {
        target: String,
        revoke: bool,
        acl: AclOverrides,
        expires: ExpirySpec,
        reason: String,
        yes: bool,
        mnemonic_stdin: bool,
    },
}

fn help() {
    let s = Style::stdout();
    s.usage("mygo cluster <COMMAND> [OPTIONS]");
    println!("Manage the local node's post-quantum cluster membership, roles, and governance.");
    s.section("Commands:");
    s.row("status", "Show cluster mode, node info, devices, and admins");
    s.row("self", "Update this node's name, description, or DDNS domain");
    s.row("identity", "Print this node's public identity code (mygo-identity-v1:...)");
    s.row("init", "Create a new private cluster and display the 24-word recovery phrase");
    s.row("join [TOKEN|-]", "Join a cluster using an invite ticket or offline grant");
    s.row("leave", "Leave the current cluster and return to standalone mode");
    s.row("sync", "Trigger an immediate cluster sync");
    s.row("ticket", "Issue a single-use online enrollment ticket (Admin)");
    s.row("grant [ID|-]", "Issue an offline grant for a node's public identity (Admin)");
    s.row("acl <NODE>", "Update a device's role, permissions, or expiry (Admin)");
    s.row("revoke <NODE>", "Permanently remove a non-admin device (Admin)");
    s.row("admin <list|prepare>", "List admins or prepare an admin key request on this device");
    s.row("root <SUBCMD>", "Root recovery operations: grant-admin, revoke-admin, override");
    s.section("Connection Options (accepted anywhere):");
    s.row("--json", "Print raw JSON response to stdout");
    s.row("--url <URL>", "Daemon base URL (or env MYGO_URL)");
    s.row("--token <TOKEN>", "Bearer token for --url (or env MYGO_TOKEN)");
    #[cfg(unix)]
    s.row("--unix-socket <PATH>", "Connect via local Unix socket (alias: --socket)");
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    s.row("--system", "Connect to the system-wide service instead of the user service");
    s.help_option();
    println!(
        "\n{}",
        s.dim("Run 'mygo cluster <command> --help' for subcommand options.")
    );
}

fn subcommand_help(cmd: &str) {
    let s = Style::stdout();
    match cmd {
        "status" => {
            s.usage("mygo cluster status [--json]");
            println!("Show current cluster status, this node, peers, and admin count.");
        }
        "self" => {
            s.usage("mygo cluster self [--name <NAME>] [--desc <TEXT>] [--domain <HOST>]");
            println!("Update this node's name, description, or optional DDNS domain.");
            s.section("Options:");
            s.row("--name <NAME>", "Set display name for this device");
            s.row("--desc <TEXT>", "Set short description (alias: --description)");
            s.row("--domain <HOST>", "Set DDNS hostname (pass \"\" to clear)");
        }
        "identity" => {
            s.usage("mygo cluster identity [--json]");
            println!("Print this device's public mygo-identity-v1:... string for offline grants.");
        }
        "init" => {
            s.usage("mygo cluster init [--label <LABEL>] [--passphrase-stdin] [--json]");
            println!("Initialize a new post-quantum cluster (prompts for a local admin password).");
            s.section("Options:");
            s.row("--label <LABEL>", "Optional label for this admin device");
            s.row("--passphrase-stdin", "Read admin password from stdin instead of TTY prompt");
        }
        "join" => {
            s.usage("mygo cluster join [TOKEN|-] [--force] [--json]");
            println!("Join a cluster with an online ticket (mygo-ticket-v1:...) or offline grant.");
            s.section("Options:");
            s.row("--force", "Switch clusters if this node already belongs to another cluster");
        }
        "leave" => {
            s.usage("mygo cluster leave [--yes] [--json]");
            println!("Leave the current cluster and return to standalone mode (keeps local data).");
            s.section("Options:");
            s.row("-y, --yes", "Skip interactive confirmation prompt");
        }
        "sync" => {
            s.usage("mygo cluster sync [--session <SID>] [--json]");
            println!("Trigger an immediate sync with online peers.");
            s.section("Options:");
            s.row("-s, --session <SID>", "Also force-sync a specific session ID");
        }
        "ticket" => {
            s.usage("mygo cluster ticket [OPTIONS]");
            println!("Issue a single-use enrollment ticket (outputs pure ticket string to stdout).");
            print_acl_options(&s);
            s.row("--expires <DUR>", "Device expiry (e.g. 1h, 24h, 7d, 30d; default: never)");
            s.row("--ttl <DUR>", "Ticket lifetime (30s..1h; default: 10m)");
            s.row("--passphrase-stdin", "Read admin password from stdin instead of TTY prompt");
        }
        "grant" => {
            s.usage("mygo cluster grant [IDENTITY|-] [OPTIONS]");
            println!("Issue an offline grant for a node's mygo-identity-v1:... string.");
            print_acl_options(&s);
            s.row("--expires <DUR>", "Device expiry (e.g. 1h, 24h, 7d, 30d; default: never)");
            s.row("--passphrase-stdin", "Read admin password from stdin instead of TTY prompt");
        }
        "acl" => {
            s.usage("mygo cluster acl <NODE> [OPTIONS]");
            println!("Update an existing device's role, capabilities, or expiry.");
            println!("NODE may be an exact node_id, unique node_id prefix, or device name.");
            print_acl_options(&s);
            s.row("--expires <DUR|never>", "Set new expiry (e.g. 24h, 7d) or 'never' (default: keep current)");
            s.row("--passphrase-stdin", "Read admin password from stdin instead of TTY prompt");
        }
        "revoke" => {
            s.usage("mygo cluster revoke <NODE> [--reason <TEXT>] [--yes] [--passphrase-stdin]");
            println!("Permanently revoke a non-admin device across the cluster.");
            s.section("Options:");
            s.row("--reason <TEXT>", "Optional revocation reason");
            s.row("-y, --yes", "Skip interactive confirmation prompt");
            s.row("--passphrase-stdin", "Read admin password from stdin instead of TTY prompt");
        }
        "admin" => {
            s.usage("mygo cluster admin <list|prepare> [OPTIONS]");
            println!("Inspect cluster admins or prepare a new admin key on this device.");
            s.section("Subcommands:");
            s.row("list", "List all active and revoked admin keys");
            s.row("prepare [--label <L>] [--cluster-id <ID>]", "Generate a local admin vault and output mygo-admin-req-v1:...");
        }
        "root" => {
            s.usage("mygo cluster root <grant-admin|revoke-admin|override> [OPTIONS]");
            println!("Perform Root governance operations using your 24-word recovery phrase.");
            s.section("Subcommands:");
            s.row("grant-admin [REQ|-] [--expires <DUR>]", "Approve an admin request code");
            s.row("revoke-admin <ADMIN> [--all] [--keep-node] [--reason <T>]", "Disable an admin key");
            s.row("override <NODE> (--revoke | --role <R> ...) [--reason <T>]", "Force-revoke or reset any node");
            s.section("Options:");
            s.row("--mnemonic-stdin", "Read 24-word recovery phrase from stdin instead of TTY prompt");
            s.row("-y, --yes", "Skip confirmation prompt on destructive operations");
        }
        _ => help(),
    }
}

fn print_acl_options(s: &Style) {
    s.section("Role & Permission Options:");
    s.row("--role <ROLE>", "worker (default), member, observer, or custom");
    s.row("--tools <LIST>", "Tools others can call on target: fs,proc,http,mcp,mygo_api,ext | all | none");
    s.row("--data <LIST>", "Data scopes: catalog_r,catalog_w,secrets_r,secrets_w,sessions_r,sessions_w | all | none");
    s.row("--exec <LIST>", "Session execution scopes: control,run | all | none");
    s.row("--invoke <LIST>", "Tools target may call on other devices: fs,proc,http,mcp,mygo_api,ext | all | none");
    s.row("--relay / --no-relay", "Allow or disallow 1-hop encrypted peer relay");
}

fn parse_role(raw: &str) -> Result<AclPreset, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "admin" => Err(
            "role 'admin' cannot be assigned via --role; run 'mygo cluster admin prepare' on that device and approve it with 'mygo cluster root grant-admin'"
                .into(),
        ),
        "member" => Ok(AclPreset::Member),
        "worker" => Ok(AclPreset::Worker),
        "observer" => Ok(AclPreset::Observer),
        "custom" => Ok(AclPreset::Custom),
        other => Err(format!(
            "invalid role {other:?} (expected worker, member, observer, or custom)"
        )),
    }
}

fn parse_primitives_list(raw: &str, flag: &str) -> Result<CapPrimitives, String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() || trimmed == "none" {
        return Ok(CapPrimitives::none());
    }
    if trimmed == "all" {
        return Ok(CapPrimitives::all());
    }
    let mut out = CapPrimitives::none();
    for item in trimmed.split(',') {
        let tok = item.trim();
        if tok.is_empty() {
            continue;
        }
        match tok {
            "fs" | "files" => out.fs = true,
            "http" | "net" => out.http = true,
            "proc" | "exec" | "shell" => out.proc = true,
            "mcp" => out.mcp = true,
            "mygo_api" | "mygo" | "api" => out.mygo_api = true,
            "ext" | "extensions" => out.ext = true,
            other => {
                return Err(format!(
                    "unknown tool {other:?} in {flag} (expected fs,proc,http,mcp,mygo_api,ext, all, or none)"
                ));
            }
        }
    }
    Ok(out)
}

fn parse_data_scopes(raw: &str) -> Result<DataScopes, String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() || trimmed == "none" {
        return Ok(DataScopes::none());
    }
    if trimmed == "all" {
        return Ok(DataScopes::full());
    }
    let mut out = DataScopes::none();
    for item in trimmed.split(',') {
        let tok = item.trim();
        if tok.is_empty() {
            continue;
        }
        match tok {
            "catalog_r" | "catalog_read" => out.catalog_read = true,
            "catalog_w" | "catalog_write" => out.catalog_write = true,
            "catalog" => {
                out.catalog_read = true;
                out.catalog_write = true;
            }
            "secrets_r" | "secrets_read" => out.secrets_read = true,
            "secrets_w" | "secrets_write" => out.secrets_write = true,
            "secrets" => {
                out.secrets_read = true;
                out.secrets_write = true;
            }
            "sessions_r" | "sessions_read" => out.sessions_read = true,
            "sessions_w" | "sessions_write" => out.sessions_write = true,
            "sessions" => {
                out.sessions_read = true;
                out.sessions_write = true;
            }
            other => {
                return Err(format!(
                    "unknown data scope {other:?} in --data (expected catalog_r,catalog_w,secrets_r,secrets_w,sessions_r,sessions_w, all, or none)"
                ));
            }
        }
    }
    Ok(out)
}

fn parse_exec_scopes(raw: &str) -> Result<ExecScopes, String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() || trimmed == "none" {
        return Ok(ExecScopes::default());
    }
    if trimmed == "all" {
        return Ok(ExecScopes {
            control: true,
            run: true,
        });
    }
    let mut out = ExecScopes::default();
    for item in trimmed.split(',') {
        let tok = item.trim();
        if tok.is_empty() {
            continue;
        }
        match tok {
            "control" => out.control = true,
            "run" => out.run = true,
            other => {
                return Err(format!(
                    "unknown exec scope {other:?} in --exec (expected control, run, all, or none)"
                ));
            }
        }
    }
    Ok(out)
}

fn parse_duration_secs(raw: &str, flag: &str) -> Result<i64, String> {
    let s = raw.trim().to_ascii_lowercase();
    if s.is_empty() {
        return Err(format!("{flag} requires a positive duration (e.g. 10m, 1h, 24h, 7d)"));
    }
    let (num_part, mult): (&str, i64) = if let Some(n) = s.strip_suffix('s') {
        (n, 1)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3600)
    } else if let Some(n) = s.strip_suffix('d') {
        (n, 86_400)
    } else {
        (s.as_str(), 1)
    };
    let val: i64 = num_part
        .parse()
        .map_err(|_| format!("invalid duration {raw:?} for {flag} (examples: 10m, 1h, 24h, 7d)"))?;
    if val <= 0 {
        return Err(format!("{flag} must be positive"));
    }
    val.checked_mul(mult)
        .ok_or_else(|| format!("duration {raw:?} for {flag} is too large"))
}

fn parse_expiry_spec(raw: &str, flag: &str) -> Result<ExpirySpec, String> {
    let s = raw.trim().to_ascii_lowercase();
    if matches!(s.as_str(), "never" | "none" | "forever") {
        return Ok(ExpirySpec::Never);
    }
    Ok(ExpirySpec::Secs(parse_duration_secs(&s, flag)?))
}

fn split_flag_eq(s: &str) -> (&str, Option<String>) {
    match s.split_once('=') {
        Some((k, v)) => (k, Some(v.to_owned())),
        None => (s, None),
    }
}

fn take_val(
    iter: &mut std::vec::IntoIter<String>,
    flag: &str,
    inline: Option<String>,
) -> Result<String, String> {
    match inline {
        Some(v) => Ok(v),
        None => iter
            .next()
            .ok_or_else(|| format!("a value is required for '{flag}' but none was supplied")),
    }
}

fn try_parse_common_flag(
    flag: &str,
    inline: Option<String>,
    iter: &mut std::vec::IntoIter<String>,
    connect: &mut ConnectArgs,
    json_out: &mut bool,
) -> Result<bool, String> {
    match flag {
        "--json" if inline.is_none() => {
            *json_out = true;
            Ok(true)
        }
        "--url" => {
            if connect.url.is_some() {
                return Err("duplicate option '--url'".into());
            }
            let v = take_val(iter, flag, inline)?;
            if v.trim().is_empty() {
                return Err("--url requires a base URL".into());
            }
            connect.url = Some(v);
            Ok(true)
        }
        "--token" => {
            if connect.token.is_some() {
                return Err("duplicate option '--token'".into());
            }
            connect.token = Some(take_val(iter, flag, inline)?);
            Ok(true)
        }
        #[cfg(unix)]
        "--unix-socket" | "--socket" => {
            if connect.socket.is_some() {
                return Err(format!("duplicate option '{flag}'"));
            }
            let v = take_val(iter, flag, inline)?;
            if v.is_empty() {
                return Err(format!("{flag} requires a socket path"));
            }
            connect.socket = Some(PathBuf::from(v));
            Ok(true)
        }
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        "--system" if inline.is_none() => {
            connect.system = true;
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn try_parse_acl_flag(
    flag: &str,
    inline: Option<String>,
    iter: &mut std::vec::IntoIter<String>,
    acl: &mut AclOverrides,
) -> Result<bool, String> {
    match flag {
        "--role" | "--preset" => {
            let v = take_val(iter, flag, inline)?;
            acl.role = Some(parse_role(&v)?);
            Ok(true)
        }
        "--tools" => {
            let v = take_val(iter, flag, inline)?;
            acl.tools = Some(parse_primitives_list(&v, "--tools")?);
            Ok(true)
        }
        "--data" => {
            let v = take_val(iter, flag, inline)?;
            acl.data = Some(parse_data_scopes(&v)?);
            Ok(true)
        }
        "--exec" => {
            let v = take_val(iter, flag, inline)?;
            acl.exec = Some(parse_exec_scopes(&v)?);
            Ok(true)
        }
        "--invoke" => {
            let v = take_val(iter, flag, inline)?;
            acl.invoke = Some(parse_primitives_list(&v, "--invoke")?);
            Ok(true)
        }
        "--relay" if inline.is_none() => {
            acl.relay = Some(true);
            Ok(true)
        }
        "--no-relay" if inline.is_none() => {
            acl.relay = Some(false);
            Ok(true)
        }
        _ => Ok(false),
    }
}

pub fn parse(args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let raw: Vec<String> = args
        .map(|a| {
            a.into_string()
                .map_err(|_| "unexpected non-UTF-8 argument".to_owned())
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut connect = ConnectArgs::default();
    let mut json_out = false;
    let mut rest = Vec::new();
    let mut subcmd: Option<String> = None;

    let mut iter = raw.into_iter();
    while let Some(arg) = iter.next() {
        if subcmd.is_none() {
            if arg == "-h" || arg == "--help" {
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            if arg.starts_with('-') {
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline, &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                return Err(format!("unexpected option {flag:?} before cluster subcommand"));
            }
            subcmd = Some(arg);
        } else {
            rest.push(arg);
        }
    }

    let Some(cmd_name) = subcmd else {
        help();
        return Ok(Cli::Exit(ExitCode::SUCCESS));
    };

    if rest.iter().any(|a| a == "-h" || a == "--help") {
        subcommand_help(&cmd_name);
        return Ok(Cli::Exit(ExitCode::SUCCESS));
    }

    let mut iter = rest.into_iter();
    let command = match cmd_name.as_str() {
        "status" => {
            while let Some(arg) = iter.next() {
                let (flag, inline) = split_flag_eq(&arg);
                if !try_parse_common_flag(flag, inline, &mut iter, &mut connect, &mut json_out)? {
                    return Err(format!("unexpected argument {arg:?} for 'cluster status'"));
                }
            }
            Command::Status
        }
        "self" => {
            let mut name = None;
            let mut description = None;
            let mut domain = None;
            while let Some(arg) = iter.next() {
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline.clone(), &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                match flag {
                    "--name" => name = Some(take_val(&mut iter, flag, inline)?),
                    "--desc" | "--description" => {
                        description = Some(take_val(&mut iter, flag, inline)?)
                    }
                    "--domain" => domain = Some(take_val(&mut iter, flag, inline)?),
                    _ => return Err(format!("unexpected argument {arg:?} for 'cluster self'")),
                }
            }
            if name.is_none() && description.is_none() && domain.is_none() {
                return Err("cluster self requires at least one of --name, --desc, or --domain".into());
            }
            Command::SelfMeta {
                name,
                description,
                domain,
            }
        }
        "identity" => {
            while let Some(arg) = iter.next() {
                let (flag, inline) = split_flag_eq(&arg);
                if !try_parse_common_flag(flag, inline, &mut iter, &mut connect, &mut json_out)? {
                    return Err(format!("unexpected argument {arg:?} for 'cluster identity'"));
                }
            }
            Command::Identity
        }
        "init" => {
            let mut label = None;
            let mut passphrase_stdin = false;
            while let Some(arg) = iter.next() {
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline.clone(), &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                match flag {
                    "--label" => label = Some(take_val(&mut iter, flag, inline)?),
                    "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                    _ => return Err(format!("unexpected argument {arg:?} for 'cluster init'")),
                }
            }
            Command::Init {
                label,
                passphrase_stdin,
            }
        }
        "join" => {
            let mut token = None;
            let mut force = false;
            while let Some(arg) = iter.next() {
                if arg == "-" || !arg.starts_with('-') {
                    if token.is_some() {
                        return Err(format!("unexpected extra argument {arg:?} for 'cluster join'"));
                    }
                    token = Some(arg);
                    continue;
                }
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline.clone(), &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                match flag {
                    "--force" if inline.is_none() => force = true,
                    _ => return Err(format!("unexpected option {arg:?} for 'cluster join'")),
                }
            }
            Command::Join { token, force }
        }
        "leave" => {
            let mut yes = false;
            while let Some(arg) = iter.next() {
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline.clone(), &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                match flag {
                    "-y" | "--yes" if inline.is_none() => yes = true,
                    _ => return Err(format!("unexpected argument {arg:?} for 'cluster leave'")),
                }
            }
            Command::Leave { yes }
        }
        "sync" => {
            let mut session_id = None;
            while let Some(arg) = iter.next() {
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline.clone(), &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                match flag {
                    "-s" | "--session" => session_id = Some(take_val(&mut iter, flag, inline)?),
                    _ => return Err(format!("unexpected argument {arg:?} for 'cluster sync'")),
                }
            }
            Command::Sync { session_id }
        }
        "ticket" => {
            let mut acl = AclOverrides::default();
            let mut node_expires_secs = None;
            let mut ticket_ttl_secs = None;
            let mut passphrase_stdin = false;
            while let Some(arg) = iter.next() {
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline.clone(), &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                if try_parse_acl_flag(flag, inline.clone(), &mut iter, &mut acl)? {
                    continue;
                }
                match flag {
                    "--expires" => {
                        let v = take_val(&mut iter, flag, inline)?;
                        match parse_expiry_spec(&v, "--expires")? {
                            ExpirySpec::Never => node_expires_secs = None,
                            ExpirySpec::Secs(s) => node_expires_secs = Some(s),
                            ExpirySpec::Keep => {}
                        }
                    }
                    "--ttl" => {
                        let v = take_val(&mut iter, flag, inline)?;
                        ticket_ttl_secs = Some(parse_duration_secs(&v, "--ttl")?);
                    }
                    "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                    _ => return Err(format!("unexpected argument {arg:?} for 'cluster ticket'")),
                }
            }
            Command::Ticket {
                acl,
                node_expires_secs,
                ticket_ttl_secs,
                passphrase_stdin,
            }
        }
        "grant" => {
            let mut target_identity = None;
            let mut acl = AclOverrides::default();
            let mut node_expires_secs = None;
            let mut passphrase_stdin = false;
            while let Some(arg) = iter.next() {
                if arg == "-" || !arg.starts_with('-') {
                    if target_identity.is_some() {
                        return Err(format!("unexpected extra argument {arg:?} for 'cluster grant'"));
                    }
                    target_identity = Some(arg);
                    continue;
                }
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline.clone(), &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                if try_parse_acl_flag(flag, inline.clone(), &mut iter, &mut acl)? {
                    continue;
                }
                match flag {
                    "--expires" => {
                        let v = take_val(&mut iter, flag, inline)?;
                        match parse_expiry_spec(&v, "--expires")? {
                            ExpirySpec::Never => node_expires_secs = None,
                            ExpirySpec::Secs(s) => node_expires_secs = Some(s),
                            ExpirySpec::Keep => {}
                        }
                    }
                    "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                    _ => return Err(format!("unexpected option {arg:?} for 'cluster grant'")),
                }
            }
            if passphrase_stdin && target_identity.as_deref().is_none_or(|t| t == "-") {
                return Err(
                    "cannot read both target identity and passphrase from stdin; pass the identity as an argument"
                        .into(),
                );
            }
            Command::Grant {
                target_identity,
                acl,
                node_expires_secs,
                passphrase_stdin,
            }
        }
        "acl" => {
            let mut target = None;
            let mut acl = AclOverrides::default();
            let mut expires = ExpirySpec::Keep;
            let mut passphrase_stdin = false;
            while let Some(arg) = iter.next() {
                if !arg.starts_with('-') {
                    if target.is_some() {
                        return Err(format!("unexpected extra argument {arg:?} for 'cluster acl'"));
                    }
                    target = Some(arg);
                    continue;
                }
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline.clone(), &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                if try_parse_acl_flag(flag, inline.clone(), &mut iter, &mut acl)? {
                    continue;
                }
                match flag {
                    "--expires" => {
                        let v = take_val(&mut iter, flag, inline)?;
                        expires = parse_expiry_spec(&v, "--expires")?;
                    }
                    "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                    _ => return Err(format!("unexpected option {arg:?} for 'cluster acl'")),
                }
            }
            let target = target.ok_or_else(|| "cluster acl requires a target <NODE>".to_owned())?;
            if acl.role.is_none()
                && acl.tools.is_none()
                && !acl.has_non_tool_overrides()
                && matches!(expires, ExpirySpec::Keep)
            {
                return Err(
                    "cluster acl requires at least one of --role, --tools, --data, --exec, --invoke, --relay/--no-relay, or --expires"
                        .into(),
                );
            }
            Command::Acl {
                target,
                acl,
                expires,
                passphrase_stdin,
            }
        }
        "revoke" => {
            let mut target = None;
            let mut reason = String::new();
            let mut yes = false;
            let mut passphrase_stdin = false;
            while let Some(arg) = iter.next() {
                if !arg.starts_with('-') {
                    if target.is_some() {
                        return Err(format!("unexpected extra argument {arg:?} for 'cluster revoke'"));
                    }
                    target = Some(arg);
                    continue;
                }
                let (flag, inline) = split_flag_eq(&arg);
                if try_parse_common_flag(flag, inline.clone(), &mut iter, &mut connect, &mut json_out)? {
                    continue;
                }
                match flag {
                    "--reason" => reason = take_val(&mut iter, flag, inline)?,
                    "-y" | "--yes" if inline.is_none() => yes = true,
                    "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                    _ => return Err(format!("unexpected option {arg:?} for 'cluster revoke'")),
                }
            }
            let target =
                target.ok_or_else(|| "cluster revoke requires a target <NODE>".to_owned())?;
            Command::Revoke {
                target,
                reason,
                yes,
                passphrase_stdin,
            }
        }
        "admin" => {
            let sub = iter
                .next()
                .ok_or_else(|| "cluster admin requires a subcommand: 'list' or 'prepare'".to_owned())?;
            match sub.as_str() {
                "list" => {
                    while let Some(arg) = iter.next() {
                        let (flag, inline) = split_flag_eq(&arg);
                        if !try_parse_common_flag(
                            flag,
                            inline,
                            &mut iter,
                            &mut connect,
                            &mut json_out,
                        )? {
                            return Err(format!(
                                "unexpected argument {arg:?} for 'cluster admin list'"
                            ));
                        }
                    }
                    Command::AdminList
                }
                "prepare" => {
                    let mut label = None;
                    let mut cluster_id = None;
                    let mut passphrase_stdin = false;
                    while let Some(arg) = iter.next() {
                        let (flag, inline) = split_flag_eq(&arg);
                        if try_parse_common_flag(
                            flag,
                            inline.clone(),
                            &mut iter,
                            &mut connect,
                            &mut json_out,
                        )? {
                            continue;
                        }
                        match flag {
                            "--label" => label = Some(take_val(&mut iter, flag, inline)?),
                            "--cluster-id" => cluster_id = Some(take_val(&mut iter, flag, inline)?),
                            "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                            _ => {
                                return Err(format!(
                                    "unexpected argument {arg:?} for 'cluster admin prepare'"
                                ));
                            }
                        }
                    }
                    Command::AdminPrepare {
                        label,
                        cluster_id,
                        passphrase_stdin,
                    }
                }
                other => {
                    return Err(format!(
                        "unknown 'cluster admin' subcommand {other:?} (expected 'list' or 'prepare')"
                    ));
                }
            }
        }
        "root" => {
            let sub = iter.next().ok_or_else(|| {
                "cluster root requires a subcommand: 'grant-admin', 'revoke-admin', or 'override'"
                    .to_owned()
            })?;
            match sub.as_str() {
                "grant-admin" => {
                    let mut request = None;
                    let mut expires_secs = None;
                    let mut mnemonic_stdin = false;
                    while let Some(arg) = iter.next() {
                        if arg == "-" || !arg.starts_with('-') {
                            if request.is_some() {
                                return Err(format!(
                                    "unexpected extra argument {arg:?} for 'cluster root grant-admin'"
                                ));
                            }
                            request = Some(arg);
                            continue;
                        }
                        let (flag, inline) = split_flag_eq(&arg);
                        if try_parse_common_flag(
                            flag,
                            inline.clone(),
                            &mut iter,
                            &mut connect,
                            &mut json_out,
                        )? {
                            continue;
                        }
                        match flag {
                            "--expires" => {
                                let v = take_val(&mut iter, flag, inline)?;
                                match parse_expiry_spec(&v, "--expires")? {
                                    ExpirySpec::Never => expires_secs = None,
                                    ExpirySpec::Secs(s) => expires_secs = Some(s),
                                    ExpirySpec::Keep => {}
                                }
                            }
                            "--mnemonic-stdin" if inline.is_none() => mnemonic_stdin = true,
                            _ => {
                                return Err(format!(
                                    "unexpected option {arg:?} for 'cluster root grant-admin'"
                                ));
                            }
                        }
                    }
                    if mnemonic_stdin && request.as_deref().is_none_or(|r| r == "-") {
                        return Err(
                            "cannot read both admin request and mnemonic from stdin; pass the request code as an argument"
                                .into(),
                        );
                    }
                    Command::RootGrantAdmin {
                        request,
                        expires_secs,
                        mnemonic_stdin,
                    }
                }
                "revoke-admin" => {
                    let mut target = None;
                    let mut valid_through_seq = None;
                    let mut all = false;
                    let mut keep_node = false;
                    let mut reason = String::new();
                    let mut yes = false;
                    let mut mnemonic_stdin = false;
                    while let Some(arg) = iter.next() {
                        if !arg.starts_with('-') {
                            if target.is_some() {
                                return Err(format!(
                                    "unexpected extra argument {arg:?} for 'cluster root revoke-admin'"
                                ));
                            }
                            target = Some(arg);
                            continue;
                        }
                        let (flag, inline) = split_flag_eq(&arg);
                        if try_parse_common_flag(
                            flag,
                            inline.clone(),
                            &mut iter,
                            &mut connect,
                            &mut json_out,
                        )? {
                            continue;
                        }
                        match flag {
                            "--all" if inline.is_none() => all = true,
                            "--valid-through" => {
                                let v = take_val(&mut iter, flag, inline)?;
                                let seq: u64 = v.parse().map_err(|_| {
                                    format!("invalid --valid-through value {v:?}")
                                })?;
                                valid_through_seq = Some(seq);
                            }
                            "--keep-node" if inline.is_none() => keep_node = true,
                            "--reason" => reason = take_val(&mut iter, flag, inline)?,
                            "-y" | "--yes" if inline.is_none() => yes = true,
                            "--mnemonic-stdin" if inline.is_none() => mnemonic_stdin = true,
                            _ => {
                                return Err(format!(
                                    "unexpected option {arg:?} for 'cluster root revoke-admin'"
                                ));
                            }
                        }
                    }
                    let target = target.ok_or_else(|| {
                        "cluster root revoke-admin requires <ADMIN> (label or admin_key_id)"
                            .to_owned()
                    })?;
                    Command::RootRevokeAdmin {
                        target,
                        valid_through_seq,
                        all,
                        keep_node,
                        reason,
                        yes,
                        mnemonic_stdin,
                    }
                }
                "override" => {
                    let mut target = None;
                    let mut revoke = false;
                    let mut acl = AclOverrides::default();
                    let mut expires = ExpirySpec::Keep;
                    let mut reason = String::new();
                    let mut yes = false;
                    let mut mnemonic_stdin = false;
                    while let Some(arg) = iter.next() {
                        if !arg.starts_with('-') {
                            if target.is_some() {
                                return Err(format!(
                                    "unexpected extra argument {arg:?} for 'cluster root override'"
                                ));
                            }
                            target = Some(arg);
                            continue;
                        }
                        let (flag, inline) = split_flag_eq(&arg);
                        if try_parse_common_flag(
                            flag,
                            inline.clone(),
                            &mut iter,
                            &mut connect,
                            &mut json_out,
                        )? {
                            continue;
                        }
                        if try_parse_acl_flag(flag, inline.clone(), &mut iter, &mut acl)? {
                            continue;
                        }
                        match flag {
                            "--revoke" if inline.is_none() => revoke = true,
                            "--expires" => {
                                let v = take_val(&mut iter, flag, inline)?;
                                expires = parse_expiry_spec(&v, "--expires")?;
                            }
                            "--reason" => reason = take_val(&mut iter, flag, inline)?,
                            "-y" | "--yes" if inline.is_none() => yes = true,
                            "--mnemonic-stdin" if inline.is_none() => mnemonic_stdin = true,
                            _ => {
                                return Err(format!(
                                    "unexpected option {arg:?} for 'cluster root override'"
                                ));
                            }
                        }
                    }
                    let target = target.ok_or_else(|| {
                        "cluster root override requires a target <NODE>".to_owned()
                    })?;
                    if revoke && (acl.role.is_some() || acl.tools.is_some() || acl.has_non_tool_overrides()) {
                        return Err("--revoke cannot be combined with --role or ACL flags".into());
                    }
                    if !revoke && acl.role.is_none() {
                        return Err(
                            "cluster root override requires either --revoke or --role <ROLE>"
                                .into(),
                        );
                    }
                    Command::RootOverride {
                        target,
                        revoke,
                        acl,
                        expires,
                        reason,
                        yes,
                        mnemonic_stdin,
                    }
                }
                other => {
                    return Err(format!(
                        "unknown 'cluster root' subcommand {other:?} (expected grant-admin, revoke-admin, or override)"
                    ));
                }
            }
        }
        other => {
            return Err(format!(
                "unknown cluster command {other:?}\nRun 'mygo cluster --help' to see available commands."
            ));
        }
    };

    connect.validate()?;
    Ok(Cli::Cluster(Options {
        connect,
        json: json_out,
        command,
    }))
}

// --- Terminal secret & confirmation helpers (zero new crates) ---

#[cfg(unix)]
fn read_hidden_tty_line(prompt: &str) -> Result<Zeroizing<String>, String> {
    use rustix::termios::{LocalModes, OptionalActions, tcgetattr, tcsetattr};

    struct EchoGuard<'a> {
        stdin: &'a io::Stdin,
        orig: rustix::termios::Termios,
    }
    impl Drop for EchoGuard<'_> {
        fn drop(&mut self) {
            let _ = tcsetattr(self.stdin, OptionalActions::Now, &self.orig);
        }
    }

    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return Err("stdin is not a TTY; pass --passphrase-stdin / --mnemonic-stdin to read from stdin".into());
    }
    let orig = tcgetattr(&stdin).map_err(|e| format!("failed to read terminal attributes: {e}"))?;
    let mut noecho = orig.clone();
    noecho.local_modes.remove(LocalModes::ECHO);

    let mut stderr = io::stderr();
    write!(stderr, "{prompt}").map_err(|e| e.to_string())?;
    stderr.flush().map_err(|e| e.to_string())?;

    tcsetattr(&stdin, OptionalActions::Now, &noecho)
        .map_err(|e| format!("failed to disable terminal echo: {e}"))?;
    let _guard = EchoGuard {
        stdin: &stdin,
        orig,
    };

    let mut line = Zeroizing::new(String::new());
    let read_res = stdin.lock().read_line(&mut line);
    let _ = writeln!(stderr);
    let _ = stderr.flush();
    read_res.map_err(|e| format!("failed to read input: {e}"))?;

    while line.ends_with(['\r', '\n']) {
        line.pop();
    }
    Ok(line)
}

#[cfg(windows)]
fn read_hidden_tty_line(prompt: &str) -> Result<Zeroizing<String>, String> {
    use windows_sys::Win32::Foundation::{HANDLE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Console::{
        ENABLE_ECHO_INPUT, GetConsoleMode, GetStdHandle, STD_INPUT_HANDLE, SetConsoleMode,
    };

    struct EchoGuard {
        handle: HANDLE,
        orig: u32,
    }
    impl Drop for EchoGuard {
        fn drop(&mut self) {
            unsafe {
                let _ = SetConsoleMode(self.handle, self.orig);
            }
        }
    }

    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return Err("stdin is not a TTY; pass --passphrase-stdin / --mnemonic-stdin to read from stdin".into());
    }
    let handle = unsafe { GetStdHandle(STD_INPUT_HANDLE) };
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Err("failed to obtain Windows console input handle".into());
    }
    let mut orig: u32 = 0;
    if unsafe { GetConsoleMode(handle, &mut orig) } == 0 {
        return Err("failed to read Windows console mode".into());
    }
    let mut stderr = io::stderr();
    write!(stderr, "{prompt}").map_err(|e| e.to_string())?;
    stderr.flush().map_err(|e| e.to_string())?;

    if unsafe { SetConsoleMode(handle, orig & !ENABLE_ECHO_INPUT) } == 0 {
        return Err("failed to disable console echo".into());
    }
    let _guard = EchoGuard { handle, orig };

    let mut line = Zeroizing::new(String::new());
    let read_res = stdin.lock().read_line(&mut line);
    let _ = writeln!(stderr);
    let _ = stderr.flush();
    read_res.map_err(|e| format!("failed to read input: {e}"))?;

    while line.ends_with(['\r', '\n']) {
        line.pop();
    }
    Ok(line)
}

#[cfg(not(any(unix, windows)))]
fn read_hidden_tty_line(_prompt: &str) -> Result<Zeroizing<String>, String> {
    Err("hidden terminal input is not supported on this platform; use --passphrase-stdin / --mnemonic-stdin".into())
}

fn read_secret_from_stdin() -> Result<Zeroizing<String>, String> {
    let mut raw = Zeroizing::new(String::new());
    io::stdin()
        .read_to_string(&mut raw)
        .map_err(|e| format!("failed to read from stdin: {e}"))?;
    let trimmed = raw.trim().to_owned();
    if trimmed.is_empty() {
        return Err("received empty input from stdin".into());
    }
    Ok(Zeroizing::new(trimmed))
}

fn obtain_passphrase(prompt: &str, confirm: bool, from_stdin: bool) -> Result<Zeroizing<String>, String> {
    if from_stdin {
        let p = read_secret_from_stdin()?;
        if confirm && p.len() < 8 {
            return Err("admin password must be at least 8 characters".into());
        }
        return Ok(p);
    }
    let p1 = read_hidden_tty_line(prompt)?;
    if p1.is_empty() {
        return Err("admin password cannot be empty".into());
    }
    if confirm {
        if p1.len() < 8 {
            return Err("admin password must be at least 8 characters".into());
        }
        let p2 = read_hidden_tty_line("Confirm admin password: ")?;
        if *p1 != *p2 {
            return Err("passwords do not match".into());
        }
    }
    Ok(p1)
}

fn obtain_mnemonic(from_stdin: bool) -> Result<Zeroizing<String>, String> {
    if from_stdin {
        return read_secret_from_stdin();
    }
    let m = read_hidden_tty_line("24-word recovery phrase: ")?;
    let trimmed = m.trim().to_owned();
    if trimmed.is_empty() {
        return Err("recovery phrase cannot be empty".into());
    }
    Ok(Zeroizing::new(trimmed))
}

fn obtain_public_token(arg: Option<String>, prompt: &str) -> Result<String, String> {
    if let Some(val) = arg {
        if val != "-" {
            let trimmed = val.trim().to_owned();
            if trimmed.is_empty() {
                return Err("token cannot be empty".into());
            }
            return Ok(trimmed);
        }
        let mut buf = String::new();
        io::stdin()
            .read_to_string(&mut buf)
            .map_err(|e| format!("failed to read token from stdin: {e}"))?;
        let trimmed = buf.trim().to_owned();
        if trimmed.is_empty() {
            return Err("empty token from stdin".into());
        }
        return Ok(trimmed);
    }
    let stdin = io::stdin();
    if !stdin.is_terminal() {
        let mut buf = String::new();
        stdin
            .lock()
            .read_to_string(&mut buf)
            .map_err(|e| format!("failed to read token from stdin: {e}"))?;
        let trimmed = buf.trim().to_owned();
        if trimmed.is_empty() {
            return Err("empty token from stdin".into());
        }
        return Ok(trimmed);
    }
    let mut stderr = io::stderr();
    write!(stderr, "{prompt}").map_err(|e| e.to_string())?;
    stderr.flush().map_err(|e| e.to_string())?;
    let mut line = String::new();
    stdin
        .lock()
        .read_line(&mut line)
        .map_err(|e| format!("failed to read input: {e}"))?;
    let trimmed = line.trim().to_owned();
    if trimmed.is_empty() {
        return Err("aborted: empty input".into());
    }
    Ok(trimmed)
}

fn confirm_action(prompt: &str, yes: bool) -> Result<(), String> {
    if yes {
        return Ok(());
    }
    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return Err("pass --yes to confirm in non-interactive mode".into());
    }
    let mut stderr = io::stderr();
    write!(stderr, "{prompt} [y/N]: ").map_err(|e| e.to_string())?;
    stderr.flush().map_err(|e| e.to_string())?;
    let mut line = String::new();
    stdin
        .lock()
        .read_line(&mut line)
        .map_err(|e| format!("failed to read confirmation: {e}"))?;
    if matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
        Ok(())
    } else {
        Err("cancelled".into())
    }
}

// --- Thin HTTP Client ---

struct Client {
    http: reqwest::Client,
    base_url: String,
    token: Option<String>,
}

#[derive(Deserialize)]
struct ErrBody {
    error: String,
}

impl Client {
    fn new(ep: Endpoint) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| format!("init HTTP client: {e}"))?;
        Ok(Self {
            http,
            base_url: ep.base_url,
            token: ep.token,
        })
    }

    fn req(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut r = self.http.request(method, format!("{}{path}", self.base_url));
        if let Some(tok) = &self.token {
            r = r.bearer_auth(tok);
        }
        r
    }

    async fn read_err(res: reqwest::Response) -> String {
        let status = res.status();
        let text = res.text().await.unwrap_or_default();
        if let Ok(parsed) = serde_json::from_str::<ErrBody>(&text)
            && !parsed.error.trim().is_empty()
        {
            return format!("HTTP {}: {}", status.as_u16(), parsed.error);
        }
        let t = text.trim();
        if t.is_empty() {
            format!("HTTP {status}")
        } else {
            format!("HTTP {}: {t}", status.as_u16())
        }
    }

    async fn get_value(&self, path: &str) -> Result<Value, String> {
        let res = self
            .req(reqwest::Method::GET, path)
            .send()
            .await
            .map_err(|e| format!("GET {path} failed: {e}"))?;
        if !res.status().is_success() {
            return Err(Self::read_err(res).await);
        }
        let bytes = res
            .bytes()
            .await
            .map_err(|e| format!("read GET {path}: {e}"))?;
        serde_json::from_slice::<Value>(&bytes)
            .map_err(|e| format!("decode GET {path}: {e}"))
    }

    async fn send_value(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Option<Value>, String> {
        let mut req = self.req(method.clone(), path);
        if let Some(b) = body {
            let encoded = serde_json::to_vec(b).map_err(|e| format!("encode request: {e}"))?;
            req = req
                .header("Content-Type", "application/json")
                .body(encoded);
        }
        let res = req
            .send()
            .await
            .map_err(|e| format!("{method} {path} failed: {e}"))?;
        if !res.status().is_success() {
            return Err(Self::read_err(res).await);
        }
        let bytes = res
            .bytes()
            .await
            .map_err(|e| format!("read {method} {path}: {e}"))?;
        if bytes.is_empty() {
            return Ok(None);
        }
        let v = serde_json::from_slice::<Value>(&bytes)
            .map_err(|e| format!("decode {method} {path}: {e}"))?;
        Ok(Some(v))
    }
}

#[derive(Deserialize)]
struct ClusterStatusView {
    mode: String,
    cluster_id: String,
    gov_rev: i64,
    active_ticket_count: usize,
    #[serde(rename = "self")]
    self_node: SelfNodeView,
    peers: Vec<PeerView>,
    admins: Vec<AdminView>,
}

#[derive(Deserialize)]
struct SelfNodeView {
    node_id: String,
    name: String,
    description: String,
    domain: String,
    os: String,
    arch: String,
    p2p_port: Option<u16>,
    default_p2p_port: u16,
    public_addrs: Vec<String>,
    local_only: bool,
    preset: AclPreset,
    revoked: bool,
    is_active_admin: bool,
    cap_ceiling: CeilingView,
}

#[derive(Deserialize)]
struct CeilingView {
    worker_mode: bool,
}

#[derive(Deserialize)]
struct PeerView {
    node_id: String,
    name: String,
    os: String,
    arch: String,
    online: bool,
    preset: AclPreset,
    acl: NodeAcl,
    expires_at: Option<i64>,
    revoked: bool,
    expired: bool,
    is_admin: bool,
    connection: Option<ConnView>,
}

#[derive(Deserialize)]
struct ConnView {
    path_type: String,
    rtt_ms: Option<f64>,
}

#[derive(Deserialize)]
struct AdminView {
    admin_key_id: String,
    bound_node_id: String,
    label: String,
    revoked: bool,
    granted_root_seq: u64,
}

fn resolve_peer<'a>(status: &'a ClusterStatusView, query: &str) -> Result<&'a PeerView, String> {
    let q = query.trim();
    if let Some(p) = status.peers.iter().find(|p| p.node_id == q) {
        return Ok(p);
    }
    let name_hits: Vec<&PeerView> = status.peers.iter().filter(|p| p.name == q).collect();
    if name_hits.len() == 1 {
        return Ok(name_hits[0]);
    }
    if name_hits.len() > 1 {
        let choices: Vec<String> = name_hits
            .iter()
            .map(|p| format!("{} ({})", p.name, p.node_id))
            .collect();
        return Err(format!(
            "ambiguous device name {q:?}; specify full node_id: {}",
            choices.join(", ")
        ));
    }
    let prefix_hits: Vec<&PeerView> = status
        .peers
        .iter()
        .filter(|p| p.node_id.starts_with(q))
        .collect();
    if prefix_hits.len() == 1 {
        return Ok(prefix_hits[0]);
    }
    if prefix_hits.len() > 1 {
        return Err(format!(
            "ambiguous node_id prefix {q:?}; provide more characters"
        ));
    }
    Err(format!("device {q:?} not found in cluster"))
}

fn resolve_admin<'a>(status: &'a ClusterStatusView, query: &str) -> Result<&'a AdminView, String> {
    let q = query.trim();
    if let Some(a) = status.admins.iter().find(|a| a.admin_key_id == q) {
        return Ok(a);
    }
    let label_hits: Vec<&AdminView> = status
        .admins
        .iter()
        .filter(|a| !a.revoked && a.label == q)
        .collect();
    if label_hits.len() == 1 {
        return Ok(label_hits[0]);
    }
    if label_hits.len() > 1 {
        let choices: Vec<String> = label_hits
            .iter()
            .map(|a| format!("{} ({})", a.label, a.admin_key_id))
            .collect();
        return Err(format!(
            "ambiguous admin label {q:?}; specify admin_key_id: {}",
            choices.join(", ")
        ));
    }
    let prefix_hits: Vec<&AdminView> = status
        .admins
        .iter()
        .filter(|a| a.admin_key_id.starts_with(q))
        .collect();
    if prefix_hits.len() == 1 {
        return Ok(prefix_hits[0]);
    }
    if prefix_hits.len() > 1 {
        return Err(format!(
            "ambiguous admin_key_id prefix {q:?}; provide more characters"
        ));
    }
    Err(format!("admin {q:?} not found in cluster"))
}

fn short_id(id: &str) -> String {
    if id.len() > 14 {
        format!("{}…", &id[..14])
    } else {
        id.to_owned()
    }
}

fn print_json(v: &Value) {
    println!(
        "{}",
        serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string())
    );
}

fn print_status(st: &ClusterStatusView) {
    let s = Style::stdout();
    let role_str = if st.mode != "cluster" {
        "standalone".to_owned()
    } else if st.self_node.revoked {
        "revoked".to_owned()
    } else if st.self_node.is_active_admin {
        "admin".to_owned()
    } else {
        st.self_node.preset.as_str().to_owned()
    };
    println!(
        "{} {} {}",
        s.heading(&st.self_node.name),
        s.dim(&format!("[{role_str}]")),
        s.dim(&format!("({}/{})", st.self_node.os, st.self_node.arch))
    );
    println!("  Node ID:    {}", st.self_node.node_id);
    if st.mode == "cluster" {
        println!(
            "  Cluster ID: {} {}",
            st.cluster_id,
            s.dim(&format!("(gov rev #{})", st.gov_rev))
        );
    } else {
        println!("  Mode:       standalone");
    }
    let p2p = match st.self_node.p2p_port {
        Some(port) => format!("UDP :{port}"),
        None => format!("standby (default UDP :{})", st.self_node.default_p2p_port),
    };
    let mut net_flags = Vec::new();
    if st.self_node.local_only {
        net_flags.push("local-only");
    }
    if st.self_node.cap_ceiling.worker_mode {
        net_flags.push("worker-mode");
    }
    if net_flags.is_empty() {
        println!("  P2P:        {p2p}");
    } else {
        println!("  P2P:        {p2p} [{}]", net_flags.join(", "));
    }
    if !st.self_node.domain.is_empty() {
        println!("  Domain:     {}", st.self_node.domain);
    }
    if !st.self_node.public_addrs.is_empty() {
        println!("  Public:     {}", st.self_node.public_addrs.join(", "));
    }
    if !st.self_node.description.is_empty() {
        println!("  Desc:       {}", st.self_node.description);
    }
    if st.mode != "cluster" {
        return;
    }
    let active_admins = st.admins.iter().filter(|a| !a.revoked).count();
    let active_peers: Vec<&PeerView> = st.peers.iter().filter(|p| !p.revoked).collect();
    let revoked_count = st.peers.len() - active_peers.len();
    let online_peers = active_peers
        .iter()
        .filter(|p| p.online && !p.expired)
        .count();
    println!(
        "  Summary:    {}/{} devices online, {} active admin(s){}",
        online_peers + 1,
        active_peers.len() + 1,
        active_admins,
        if st.active_ticket_count > 0 {
            format!(", {} pending ticket(s)", st.active_ticket_count)
        } else {
            String::new()
        }
    );

    if active_peers.is_empty() {
        println!("\n{}", s.dim("No other devices in this cluster yet."));
    } else {
        s.section("Devices:");
        for p in active_peers {
            let dot = if p.online && !p.expired { "●" } else { "○" };
            let state = if p.expired {
                "expired".to_owned()
            } else if p.online {
                match &p.connection {
                    Some(c) => match c.rtt_ms {
                        Some(ms) => format!("online {} {:.0}ms", c.path_type, ms),
                        None => format!("online {}", c.path_type),
                    },
                    None => "online".to_owned(),
                }
            } else {
                "offline".to_owned()
            };
            let role = if p.is_admin {
                "admin"
            } else {
                p.preset.as_str()
            };
            let os = if p.os.is_empty() {
                String::new()
            } else {
                format!(" {}/{}", p.os, p.arch)
            };
            println!(
                "  {dot} {:<18} {:<9} {:<20} {}{}",
                p.name,
                role,
                state,
                s.dim(&short_id(&p.node_id)),
                s.dim(&os)
            );
        }
    }
    if revoked_count > 0 {
        println!(
            "\n{}",
            s.dim(&format!("({revoked_count} revoked device(s) hidden; use --json to view all)"))
        );
    }
}

fn print_admins(st: &ClusterStatusView) {
    let s = Style::stdout();
    if st.admins.is_empty() {
        println!("{}", s.dim("No admin keys recorded."));
        return;
    }
    s.section("Cluster Admins:");
    for a in &st.admins {
        let state = if a.revoked { "revoked" } else { "active" };
        let self_tag = if a.bound_node_id == st.self_node.node_id {
            " (this device)"
        } else {
            ""
        };
        println!(
            "  {:<18} {:<8} root#{:<3} {} -> {}{}",
            a.label,
            state,
            a.granted_root_seq,
            short_id(&a.admin_key_id),
            short_id(&a.bound_node_id),
            s.dim(self_tag)
        );
    }
}

fn print_mnemonic_grid(phrase: &str) {
    let words: Vec<&str> = phrase.split_whitespace().collect();
    for row in 0..6 {
        let mut cols = Vec::with_capacity(4);
        for col in 0..4 {
            let idx = row * 4 + col;
            if let Some(w) = words.get(idx) {
                cols.push(format!("{:>2}. {:<12}", idx + 1, w));
            }
        }
        println!("  {}", cols.join(" "));
    }
}

impl Options {
    pub fn run(self) -> ExitCode {
        let endpoint = match self.connect.resolve_endpoint() {
            Ok(ep) => ep,
            Err(e) => {
                eprintln!("{} {e}", Style::stderr().error("error:"));
                return ExitCode::FAILURE;
            }
        };
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(e) => {
                eprintln!(
                    "{} failed to start runtime: {e}",
                    Style::stderr().error("error:")
                );
                return ExitCode::FAILURE;
            }
        };
        let res = runtime.block_on(run_async(self, endpoint));
        runtime.shutdown_timeout(Duration::from_secs(1));
        match res {
            Ok(()) => ExitCode::SUCCESS,
            Err(msg) => {
                eprintln!("{} {msg}", Style::stderr().error("error:"));
                ExitCode::FAILURE
            }
        }
    }
}

async fn run_async(opts: Options, ep: Endpoint) -> Result<(), String> {
    let client = Client::new(ep)?;
    let json_out = opts.json;
    let se = Style::stderr();

    match opts.command {
        Command::Status => {
            let val = client.get_value("/cluster").await?;
            if json_out {
                print_json(&val);
                return Ok(());
            }
            let st: ClusterStatusView =
                serde_json::from_value(val).map_err(|e| format!("parse status: {e}"))?;
            print_status(&st);
            Ok(())
        }
        Command::SelfMeta {
            name,
            description,
            domain,
        } => {
            let mut body = serde_json::Map::new();
            if let Some(v) = name {
                body.insert("name".into(), json!(v));
            }
            if let Some(v) = description {
                body.insert("description".into(), json!(v));
            }
            if let Some(v) = domain {
                body.insert("domain".into(), json!(v));
            }
            let resp = client
                .send_value(reqwest::Method::PATCH, "/cluster/self", Some(&Value::Object(body)))
                .await?
                .ok_or_else(|| "empty response from /cluster/self".to_owned())?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let name = resp["name"].as_str().unwrap_or("");
            let domain = resp["domain"].as_str().unwrap_or("");
            println!(
                "Updated this node: name={name}{}",
                if domain.is_empty() {
                    String::new()
                } else {
                    format!(", domain={domain}")
                }
            );
            Ok(())
        }
        Command::Identity => {
            let val = client.get_value("/cluster/identity").await?;
            if json_out {
                print_json(&val);
                return Ok(());
            }
            let id_str = val["identity"]
                .as_str()
                .ok_or_else(|| "missing identity in response".to_owned())?;
            println!("{id_str}");
            Ok(())
        }
        Command::Init {
            label,
            passphrase_stdin,
        } => {
            let pass = obtain_passphrase("Set local admin password (min 8 chars): ", true, passphrase_stdin)?;
            let body = json!({
                "admin_passphrase": &*pass,
                "label": label,
            });
            drop(pass);
            let resp = client
                .send_value(reqwest::Method::POST, "/cluster/init", Some(&body))
                .await?
                .ok_or_else(|| "empty response from /cluster/init".to_owned())?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let so = Style::stdout();
            let cid = resp["cluster_id"].as_str().unwrap_or("");
            let aid = resp["admin_key_id"].as_str().unwrap_or("");
            let mnemonic = resp["mnemonic"].as_str().unwrap_or("");
            println!("Cluster created.");
            println!("  Cluster ID:   {cid}");
            println!("  Admin Key ID: {aid}");
            println!();
            println!(
                "{}",
                so.heading("24-Word Root Recovery Phrase (shown ONCE — never stored on disk):")
            );
            print_mnemonic_grid(mnemonic);
            println!(
                "\n{}",
                so.dim("Save these 24 words offline in a password manager before closing this terminal.")
            );
            Ok(())
        }
        Command::Join { token, force } => {
            let tok = obtain_public_token(token, "Paste invite ticket or offline grant: ")?;
            let body = if force {
                json!({ "token": tok, "force": true })
            } else {
                json!({ "token": tok })
            };
            let resp = client
                .send_value(reqwest::Method::POST, "/cluster/join", Some(&body))
                .await?
                .ok_or_else(|| "empty response from /cluster/join".to_owned())?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let cid = resp["cluster_id"].as_str().unwrap_or("");
            let preset = resp["preset"].as_str().unwrap_or("custom");
            let peer_name = resp["peer"]["name"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| resp["peer"]["node_id"].as_str())
                .unwrap_or("peer");
            println!("Joined cluster {cid} via {peer_name} (role: {preset}).");
            if let Some(node_ren) = resp["renamed"]["node"].as_object()
                && let (Some(from), Some(to)) =
                    (node_ren.get("from").and_then(Value::as_str), node_ren.get("to").and_then(Value::as_str))
            {
                println!("  Auto-renamed node: {from} -> {to}");
            }
            Ok(())
        }
        Command::Leave { yes } => {
            confirm_action(
                "Leave the current cluster and return to standalone mode? (local data is kept)",
                yes,
            )?;
            let resp = client
                .send_value(reqwest::Method::POST, "/cluster/leave", None)
                .await?
                .ok_or_else(|| "empty response from /cluster/leave".to_owned())?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!("Left cluster and returned to standalone mode.");
            Ok(())
        }
        Command::Sync { session_id } => {
            let body = match session_id {
                Some(sid) => json!({ "session_id": sid }),
                None => json!({}),
            };
            let resp = client
                .send_value(reqwest::Method::POST, "/cluster/sync", Some(&body))
                .await?
                .ok_or_else(|| "empty response from /cluster/sync".to_owned())?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!(
                "Synced: {} peer(s) queried, {} catalog row(s) updated, {} session(s) updated.",
                resp["peers_queried"].as_u64().unwrap_or(0),
                resp["catalog_rows_updated"].as_u64().unwrap_or(0),
                resp["sessions_updated"].as_u64().unwrap_or(0)
            );
            Ok(())
        }
        Command::Ticket {
            acl: acl_ov,
            node_expires_secs,
            ticket_ttl_secs,
            passphrase_stdin,
        } => {
            let (preset, acl) = acl_ov.build(AclPreset::Worker, None);
            let pass = obtain_passphrase("Local admin password: ", false, passphrase_stdin)?;
            let body = json!({
                "admin_passphrase": &*pass,
                "preset": preset,
                "acl": acl,
                "node_expires_in_secs": node_expires_secs,
                "ticket_ttl_secs": ticket_ttl_secs,
            });
            drop(pass);
            let resp = client
                .send_value(reqwest::Method::POST, "/cluster/tickets", Some(&body))
                .await?
                .ok_or_else(|| "empty response from /cluster/tickets".to_owned())?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let ticket = resp["ticket"]
                .as_str()
                .ok_or_else(|| "missing ticket in response".to_owned())?;
            let ttl_min = ticket_ttl_secs.unwrap_or(600) / 60;
            eprintln!(
                "{}",
                se.dim(&format!(
                    "Single-use ticket issued (role: {}, valid for {}m). Paste with 'mygo cluster join':",
                    preset.as_str(),
                    ttl_min.max(1)
                ))
            );
            println!("{ticket}");
            Ok(())
        }
        Command::Grant {
            target_identity,
            acl: acl_ov,
            node_expires_secs,
            passphrase_stdin,
        } => {
            let target_id = obtain_public_token(
                target_identity,
                "Paste target device identity (mygo-identity-v1:...): ",
            )?;
            let (preset, acl) = acl_ov.build(AclPreset::Worker, None);
            let pass = obtain_passphrase("Local admin password: ", false, passphrase_stdin)?;
            let body = json!({
                "admin_passphrase": &*pass,
                "target_identity": target_id,
                "preset": preset,
                "acl": acl,
                "node_expires_in_secs": node_expires_secs,
            });
            drop(pass);
            let resp = client
                .send_value(reqwest::Method::POST, "/cluster/grants", Some(&body))
                .await?
                .ok_or_else(|| "empty response from /cluster/grants".to_owned())?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let grant = resp["grant"]
                .as_str()
                .ok_or_else(|| "missing grant in response".to_owned())?;
            let nid = resp["target_node_id"].as_str().unwrap_or("");
            eprintln!(
                "{}",
                se.dim(&format!(
                    "Offline grant issued for {} (role: {}). Paste with 'mygo cluster join':",
                    short_id(nid),
                    preset.as_str()
                ))
            );
            println!("{grant}");
            Ok(())
        }
        Command::Acl {
            target,
            acl: acl_ov,
            expires,
            passphrase_stdin,
        } => {
            let st: ClusterStatusView = serde_json::from_value(client.get_value("/cluster").await?)
                .map_err(|e| format!("parse status: {e}"))?;
            let peer = resolve_peer(&st, &target)?;
            let (preset, acl) = acl_ov.build(peer.preset, Some(peer.acl.clone()));
            let pass = obtain_passphrase("Local admin password: ", false, passphrase_stdin)?;
            let mut body = serde_json::Map::new();
            body.insert("admin_passphrase".into(), json!(&*pass));
            body.insert("preset".into(), json!(preset));
            body.insert("acl".into(), json!(acl));
            match expires {
                ExpirySpec::Keep => {
                    body.insert("expires_at".into(), json!(peer.expires_at));
                }
                ExpirySpec::Never => {
                    body.insert("expires_at".into(), Value::Null);
                }
                ExpirySpec::Secs(s) => {
                    body.insert("expires_in_secs".into(), json!(s));
                }
            }
            drop(pass);
            let path = format!("/cluster/nodes/{}/acl", peer.node_id);
            let resp = client
                .send_value(reqwest::Method::PATCH, &path, Some(&Value::Object(body)))
                .await?
                .unwrap_or_else(|| json!({ "ok": true }));
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!(
                "Updated permissions for {} ({}) -> role: {}.",
                peer.name,
                short_id(&peer.node_id),
                preset.as_str()
            );
            Ok(())
        }
        Command::Revoke {
            target,
            reason,
            yes,
            passphrase_stdin,
        } => {
            let st: ClusterStatusView = serde_json::from_value(client.get_value("/cluster").await?)
                .map_err(|e| format!("parse status: {e}"))?;
            let peer = resolve_peer(&st, &target)?;
            confirm_action(
                &format!("Permanently revoke device '{}' ({})?", peer.name, short_id(&peer.node_id)),
                yes,
            )?;
            let pass = obtain_passphrase("Local admin password: ", false, passphrase_stdin)?;
            let body = json!({
                "admin_passphrase": &*pass,
                "reason": reason,
            });
            drop(pass);
            let path = format!("/cluster/nodes/{}", peer.node_id);
            let _ = client
                .send_value(reqwest::Method::DELETE, &path, Some(&body))
                .await?;
            if json_out {
                print_json(&json!({ "revoked": true, "node_id": peer.node_id }));
                return Ok(());
            }
            println!("Revoked device {} ({}).", peer.name, short_id(&peer.node_id));
            Ok(())
        }
        Command::AdminList => {
            let val = client.get_value("/cluster").await?;
            if json_out {
                print_json(&val["admins"]);
                return Ok(());
            }
            let st: ClusterStatusView =
                serde_json::from_value(val).map_err(|e| format!("parse status: {e}"))?;
            print_admins(&st);
            Ok(())
        }
        Command::AdminPrepare {
            label,
            cluster_id,
            passphrase_stdin,
        } => {
            let pass = obtain_passphrase(
                "Set local admin password for this device (min 8 chars): ",
                true,
                passphrase_stdin,
            )?;
            let body = json!({
                "admin_passphrase": &*pass,
                "cluster_id": cluster_id,
                "label": label,
            });
            drop(pass);
            let resp = client
                .send_value(reqwest::Method::POST, "/cluster/admin/prepare", Some(&body))
                .await?
                .ok_or_else(|| "empty response from /cluster/admin/prepare".to_owned())?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let req_str = resp["admin_request"]
                .as_str()
                .ok_or_else(|| "missing admin_request in response".to_owned())?;
            let aid = resp["admin_key_id"].as_str().unwrap_or("");
            eprintln!(
                "{}",
                se.dim(&format!(
                    "Prepared admin key {}. Approve on any cluster node with 'mygo cluster root grant-admin' or WebUI:",
                    short_id(aid)
                ))
            );
            println!("{req_str}");
            Ok(())
        }
        Command::RootGrantAdmin {
            request,
            expires_secs,
            mnemonic_stdin,
        } => {
            let req_str =
                obtain_public_token(request, "Paste admin request code (mygo-admin-req-v1:...): ")?;
            let mnemonic = obtain_mnemonic(mnemonic_stdin)?;
            let body = json!({
                "mnemonic": &*mnemonic,
                "admin_request": req_str,
                "expires_in_secs": expires_secs,
            });
            drop(mnemonic);
            let resp = client
                .send_value(reqwest::Method::POST, "/cluster/root/grant-admin", Some(&body))
                .await?
                .ok_or_else(|| "empty response from /cluster/root/grant-admin".to_owned())?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!(
                "Approved admin {} for node {}.",
                short_id(resp["admin_key_id"].as_str().unwrap_or("")),
                short_id(resp["bound_node_id"].as_str().unwrap_or(""))
            );
            Ok(())
        }
        Command::RootRevokeAdmin {
            target,
            valid_through_seq,
            all,
            keep_node,
            reason,
            yes,
            mnemonic_stdin,
        } => {
            let st: ClusterStatusView = serde_json::from_value(client.get_value("/cluster").await?)
                .map_err(|e| format!("parse status: {e}"))?;
            let admin = resolve_admin(&st, &target)?;
            let also_revoke_node = !keep_node;
            confirm_action(
                &format!(
                    "Disable admin '{}' ({}){}{}?",
                    admin.label,
                    short_id(&admin.admin_key_id),
                    if all { " and invalidate ALL past actions" } else { "" },
                    if also_revoke_node { " and remove its bound device" } else { "" }
                ),
                yes,
            )?;
            let mnemonic = obtain_mnemonic(mnemonic_stdin)?;
            let vts = if all { Some(0u64) } else { valid_through_seq };
            let body = json!({
                "mnemonic": &*mnemonic,
                "admin_key_id": admin.admin_key_id,
                "valid_through_seq": vts,
                "reason": reason,
                "also_revoke_node": also_revoke_node,
            });
            drop(mnemonic);
            let resp = client
                .send_value(reqwest::Method::POST, "/cluster/root/revoke-admin", Some(&body))
                .await?
                .unwrap_or_else(|| json!({ "ok": true }));
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!(
                "Disabled admin {} ({}).",
                admin.label,
                short_id(&admin.admin_key_id)
            );
            Ok(())
        }
        Command::RootOverride {
            target,
            revoke,
            acl: acl_ov,
            expires,
            reason,
            yes,
            mnemonic_stdin,
        } => {
            let st: ClusterStatusView = serde_json::from_value(client.get_value("/cluster").await?)
                .map_err(|e| format!("parse status: {e}"))?;
            let peer = resolve_peer(&st, &target)?;
            confirm_action(
                &format!(
                    "Apply Root override ({}) to device '{}' ({})?",
                    if revoke { "force revoke" } else { "reset ACL" },
                    peer.name,
                    short_id(&peer.node_id)
                ),
                yes,
            )?;
            let mnemonic = obtain_mnemonic(mnemonic_stdin)?;
            let mut body = serde_json::Map::new();
            body.insert("mnemonic".into(), json!(&*mnemonic));
            body.insert("node_id".into(), json!(peer.node_id));
            if revoke {
                body.insert("action".into(), json!("revoke"));
                body.insert("reason".into(), json!(reason));
            } else {
                let (preset, acl) = acl_ov.build(peer.preset, Some(peer.acl.clone()));
                body.insert("action".into(), json!("set_acl"));
                body.insert("preset".into(), json!(preset));
                body.insert("acl".into(), json!(acl));
                match expires {
                    ExpirySpec::Keep => {
                        body.insert("expires_at".into(), json!(peer.expires_at));
                    }
                    ExpirySpec::Never => {
                        body.insert("expires_at".into(), Value::Null);
                    }
                    ExpirySpec::Secs(s) => {
                        body.insert("expires_in_secs".into(), json!(s));
                    }
                }
            }
            drop(mnemonic);
            let resp = client
                .send_value(
                    reqwest::Method::POST,
                    "/cluster/root/override-node",
                    Some(&Value::Object(body)),
                )
                .await?
                .unwrap_or_else(|| json!({ "ok": true }));
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!(
                "Applied Root override to {} ({}).",
                peer.name,
                short_id(&peer.node_id)
            );
            Ok(())
        }
    }
}
