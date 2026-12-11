use std::{
    ffi::OsString,
    io::{self, BufRead, IsTerminal, Read, Write},
    process::ExitCode,
    time::Duration,
};

use serde_json::{Value, json};
use zeroize::Zeroizing;

use crate::{
    Cli, CliArgs,
    cluster::gov::{AclPreset, CapPrimitives, DataScopes, ExecScopes, NodeAcl, NodeSelector},
    daemon_client::{ApiClient, ConnectArgs, Endpoint, run_cli_async},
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

fn selector_for_primitives(p: &CapPrimitives) -> NodeSelector {
    if p.fs || p.http || p.proc || p.mcp || p.mygo_api || p.ext {
        NodeSelector::any()
    } else {
        NodeSelector::none()
    }
}

impl AclOverrides {
    fn has_non_tool_overrides(&self) -> bool {
        self.data.is_some() || self.exec.is_some() || self.invoke.is_some() || self.relay.is_some()
    }

    fn build(&self, base_preset: AclPreset, base_acl: Option<NodeAcl>) -> (AclPreset, NodeAcl) {
        let mut preset = self.role.unwrap_or(base_preset);
        let mut acl = match self.role {
            Some(role) if role != AclPreset::Custom => role.default_acl(),
            _ => base_acl.unwrap_or_else(|| base_preset.default_acl()),
        };
        if let Some(ref tools) = self.tools {
            acl.cap.provide_primitives = tools.clone();
            acl.cap.provide_callers = selector_for_primitives(tools);
        }
        if let Some(ref data) = self.data {
            acl.data = data.clone();
        }
        if let Some(ref exec) = self.exec {
            acl.exec = exec.clone();
        }
        if let Some(ref invoke) = self.invoke {
            acl.cap.invoke_primitives = invoke.clone();
            acl.cap.invoke_targets = selector_for_primitives(invoke);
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
        eager_seed: Option<bool>,
    },
    Identity,
    Init {
        label: Option<String>,
        passphrase_stdin: bool,
    },
    Join {
        token: Option<String>,
        force: bool,
        import_existing: bool,
    },
    Leave {
        yes: bool,
    },
    Sync {
        branch_id: Option<String>,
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
        force: bool,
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
    s.row(
        "status",
        "Show cluster mode, node info, devices, and admins",
    );
    s.row(
        "self",
        "Update this node's metadata or automatic blob downloads",
    );
    s.row(
        "identity",
        "Print this node's public identity code (mygo-identity-v1:...)",
    );
    s.row(
        "init",
        "Create a new private cluster and display the 24-word recovery phrase",
    );
    s.row(
        "join [TOKEN|-]",
        "Join a cluster using an invite ticket or offline grant",
    );
    s.row(
        "leave",
        "Leave the current cluster and return to standalone mode",
    );
    s.row("sync", "Trigger an immediate cluster sync");
    s.row(
        "ticket",
        "Issue a single-use online enrollment ticket (Admin)",
    );
    s.row(
        "grant [ID|-]",
        "Issue an offline grant for a node's public identity (Admin)",
    );
    s.row(
        "acl <NODE>",
        "Update a device's role, permissions, or expiry (Admin)",
    );
    s.row(
        "revoke <NODE>",
        "Permanently remove a non-admin device (Admin)",
    );
    s.row(
        "admin <list|prepare>",
        "List admins or prepare an admin key request on this device",
    );
    s.row(
        "root <SUBCMD>",
        "Root recovery operations: grant-admin, revoke-admin, override",
    );
    s.section("Connection Options (accepted anywhere):");
    s.row("--json", "Print raw JSON response to stdout");
    s.row("--url <URL>", "Daemon base URL (or env MYGO_URL)");
    s.row(
        "--token <TOKEN>",
        "Bearer token for --url (or env MYGO_TOKEN)",
    );
    #[cfg(unix)]
    s.row(
        "--unix-socket <PATH>",
        "Connect via local Unix socket (alias: --socket)",
    );
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    s.row(
        "--system",
        "Connect to the system-wide service instead of the user service",
    );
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
            s.usage("mygo cluster self [--name <NAME>] [--desc <TEXT>] [--domain <HOST>] [--eager-seed <on|off>]");
            println!("Update this node's metadata or automatic blob downloads.");
            s.section("Options:");
            s.row("--name <NAME>", "Set display name for this device");
            s.row(
                "--desc <TEXT>",
                "Set short description (alias: --description)",
            );
            s.row("--domain <HOST>", "Set DDNS hostname (pass \"\" to clear)");
            s.row(
                "--eager-seed <on|off>",
                "Automatically fetch missing authorized blob contents",
            );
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
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "join" => {
            s.usage("mygo cluster join [TOKEN|-] [--force] [--import-existing] [--json]");
            s.row(
                "--import-existing",
                "Publish existing local records in authorized write scopes",
            );
            println!("Join a cluster with an online ticket (mygo-ticket-v1:...) or offline grant.");
            s.section("Options:");
            s.row(
                "--force",
                "Switch clusters if this node already belongs to another cluster",
            );
        }
        "leave" => {
            s.usage("mygo cluster leave [--yes] [--json]");
            println!("Leave the current cluster and return to standalone mode (keeps local data).");
            s.section("Options:");
            s.row("-y, --yes", "Skip interactive confirmation prompt");
        }
        "sync" => {
            s.usage("mygo cluster sync [--branch <BID>] [--json]");
            println!("Trigger an immediate sync with online peers.");
            s.section("Options:");
            s.row(
                "-b, --branch <BID>",
                "Also ensure attachments for a specific branch ID",
            );
        }
        "ticket" => {
            s.usage("mygo cluster ticket [OPTIONS]");
            println!(
                "Issue a single-use enrollment ticket (outputs pure ticket string to stdout)."
            );
            print_acl_options(&s);
            s.row(
                "--expires <DUR>",
                "Device expiry (e.g. 1h, 24h, 7d, 30d; default: never)",
            );
            s.row("--ttl <DUR>", "Ticket lifetime (30s..1h; default: 10m)");
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "grant" => {
            s.usage("mygo cluster grant [IDENTITY|-] [OPTIONS]");
            println!("Issue an offline grant for a node's mygo-identity-v1:... string.");
            print_acl_options(&s);
            s.row(
                "--expires <DUR>",
                "Device expiry (e.g. 1h, 24h, 7d, 30d; default: never)",
            );
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "acl" => {
            s.usage("mygo cluster acl <NODE> [OPTIONS]");
            println!("Update an existing device's role, capabilities, or expiry.");
            println!("NODE may be an exact node_id, unique node_id prefix, or device name.");
            print_acl_options(&s);
            s.row(
                "--expires <DUR|never>",
                "Set new expiry (e.g. 24h, 7d) or 'never' (default: keep current)",
            );
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "revoke" => {
            s.usage("mygo cluster revoke <NODE> [--reason <TEXT>] [--yes] [--passphrase-stdin]");
            println!("Permanently revoke a non-admin device across the cluster.");
            s.section("Options:");
            s.row("--reason <TEXT>", "Optional revocation reason");
            s.row("-y, --yes", "Skip interactive confirmation prompt");
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "admin" => {
            s.usage("mygo cluster admin <list|prepare> [OPTIONS]");
            println!("Inspect cluster admins or prepare a new admin key on this device.");
            s.section("Subcommands:");
            s.row("list", "List all active and revoked admin keys");
            s.row(
                "prepare [--label <L>] [--cluster-id <ID>] [--force]",
                "Generate a local admin vault (--force replaces the existing key) and output mygo-admin-req-v1:...",
            );
        }
        "root" => {
            s.usage("mygo cluster root <grant-admin|revoke-admin|override> [OPTIONS]");
            println!("Perform Root governance operations using your 24-word recovery phrase.");
            s.section("Subcommands:");
            s.row(
                "grant-admin [REQ|-] [--expires <DUR>]",
                "Approve an admin request code",
            );
            s.row(
                "revoke-admin <ADMIN> [--all] [--keep-node] [--reason <T>]",
                "Disable an admin key",
            );
            s.row(
                "override <NODE> (--revoke | --role <R> ...) [--reason <T>]",
                "Force-revoke or reset any node",
            );
            s.section("Options:");
            s.row(
                "--mnemonic-stdin",
                "Read 24-word recovery phrase from stdin instead of TTY prompt",
            );
            s.row(
                "-y, --yes",
                "Skip confirmation prompt on destructive operations",
            );
        }
        _ => help(),
    }
}

fn print_acl_options(s: &Style) {
    s.section("Role & Permission Options:");
    s.row(
        "--role <ROLE>",
        "worker (default), member, observer, or custom",
    );
    s.row(
        "--tools <LIST>",
        "Tools others can call on target: fs,proc,http,mcp,mygo_api,ext | all | none",
    );
    s.row(
        "--data <LIST>",
        "Data scopes: catalog_r,catalog_w,secrets_r,secrets_w,sessions_r,sessions_w | all | none",
    );
    s.row(
        "--exec <LIST>",
        "Session execution scopes: control,run | all | none",
    );
    s.row(
        "--invoke <LIST>",
        "Tools target may call on other devices: fs,proc,http,mcp,mygo_api,ext | all | none",
    );
    s.row(
        "--relay / --no-relay",
        "Allow or disallow 1-hop encrypted peer relay",
    );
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
        return Err(format!(
            "{flag} requires a positive duration (e.g. 10m, 1h, 24h, 7d)"
        ));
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

type ClusterArgs = CliArgs<std::vec::IntoIter<OsString>>;

fn try_parse_common_flag(
    flag: &str,
    inline: Option<OsString>,
    iter: &mut ClusterArgs,
    connect: &mut ConnectArgs,
    json_out: &mut bool,
) -> Result<bool, String> {
    if flag == "--json" && inline.is_none() {
        *json_out = true;
        return Ok(true);
    }
    connect.try_parse_flag(flag, inline, iter)
}

fn set_single_pos(slot: &mut Option<String>, arg: String, cmd: &str) -> Result<(), String> {
    if slot.is_some() {
        return Err(format!("unexpected extra argument {arg:?} for '{cmd}'"));
    }
    *slot = Some(arg);
    Ok(())
}

fn parse_optional_expires(
    iter: &mut ClusterArgs,
    flag: &str,
    inline: Option<OsString>,
    slot: &mut Option<i64>,
) -> Result<(), String> {
    let v = iter.take_str(inline, flag)?;
    match parse_expiry_spec(&v, "--expires")? {
        ExpirySpec::Never => *slot = None,
        ExpirySpec::Secs(s) => *slot = Some(s),
        ExpirySpec::Keep => {}
    }
    Ok(())
}

enum PosMode<'a> {
    None,
    Arg(&'a mut Option<String>, bool),
}

enum CommandParseError {
    Help,
    Invalid(String),
}
impl From<String> for CommandParseError {
    fn from(error: String) -> Self {
        Self::Invalid(error)
    }
}
impl From<&str> for CommandParseError {
    fn from(error: &str) -> Self {
        Self::Invalid(error.to_owned())
    }
}
fn scan_args(
    iter: &mut ClusterArgs,
    connect: &mut ConnectArgs,
    json_out: &mut bool,
    mut acl: Option<&mut AclOverrides>,
    mut pos: PosMode<'_>,
    mut on_flag: impl FnMut(&str, Option<OsString>, &mut ClusterArgs) -> Result<bool, String>,
    cmd: &str,
) -> Result<(), CommandParseError> {
    while let Some(arg) = iter.next_raw() {
        if let PosMode::Arg(ref mut slot, allow_dash) = pos
            && (!arg.as_encoded_bytes().starts_with(b"-") || (allow_dash && arg == "-"))
        {
            set_single_pos(
                slot,
                arg.into_string()
                    .map_err(|_| "unexpected non-UTF-8 argument")?,
                cmd,
            )?;
            continue;
        }
        let (flag, inline) = iter.flag(arg)?;
        let flag = flag.as_str();
        if matches!(flag, "--help" | "-h") && inline.is_none() {
            return Err(CommandParseError::Help);
        }
        if try_parse_common_flag(flag, inline.clone(), iter, connect, json_out)? {
            continue;
        }
        if let Some(ref mut a) = acl
            && try_parse_acl_flag(flag, inline.clone(), iter, a)?
        {
            continue;
        }
        if !on_flag(flag, inline, iter)? {
            let kind = if matches!(pos, PosMode::None) {
                "argument"
            } else {
                "option"
            };
            return Err(format!("unexpected {kind} {flag:?} for '{cmd}'").into());
        }
    }
    Ok(())
}

fn parse_no_args(
    iter: &mut ClusterArgs,
    connect: &mut ConnectArgs,
    json_out: &mut bool,
    cmd: &str,
) -> Result<(), CommandParseError> {
    scan_args(
        iter,
        connect,
        json_out,
        None,
        PosMode::None,
        |_, _, _| Ok(false),
        cmd,
    )
}

fn try_parse_acl_flag(
    flag: &str,
    inline: Option<OsString>,
    iter: &mut ClusterArgs,
    acl: &mut AclOverrides,
) -> Result<bool, String> {
    match flag {
        "--role" | "--preset" => {
            let v = iter.take_str(inline, flag)?;
            acl.role = Some(parse_role(&v)?);
            Ok(true)
        }
        "--tools" => {
            let v = iter.take_str(inline, flag)?;
            acl.tools = Some(parse_primitives_list(&v, "--tools")?);
            Ok(true)
        }
        "--data" => {
            let v = iter.take_str(inline, flag)?;
            acl.data = Some(parse_data_scopes(&v)?);
            Ok(true)
        }
        "--exec" => {
            let v = iter.take_str(inline, flag)?;
            acl.exec = Some(parse_exec_scopes(&v)?);
            Ok(true)
        }
        "--invoke" => {
            let v = iter.take_str(inline, flag)?;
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
    let mut iter = CliArgs::new(args.collect::<Vec<_>>().into_iter());
    let mut connect = ConnectArgs::default();
    let mut json_out = false;
    let cmd_name = loop {
        let Some(arg) = iter.next_raw() else {
            help();
            return Ok(Cli::Exit(ExitCode::SUCCESS));
        };
        if arg == "-h" || arg == "--help" {
            help();
            return Ok(Cli::Exit(ExitCode::SUCCESS));
        }
        if !arg.as_encoded_bytes().starts_with(b"-") {
            break arg
                .into_string()
                .map_err(|_| "unexpected non-UTF-8 argument")?;
        }
        let (flag, inline) = iter.flag(arg)?;
        if !try_parse_common_flag(&flag, inline, &mut iter, &mut connect, &mut json_out)? {
            return Err(format!(
                "unexpected option {flag:?} before cluster subcommand"
            ));
        }
    };
    let command = match parse_command(&cmd_name, &mut iter, &mut connect, &mut json_out) {
        Ok(command) => command,
        Err(CommandParseError::Invalid(reason)) => return Err(reason),
        Err(CommandParseError::Help) => {
            subcommand_help(&cmd_name);
            return Ok(Cli::Exit(ExitCode::SUCCESS));
        }
    };
    connect.validate()?;
    Ok(Cli::Cluster(Options {
        connect,
        json: json_out,
        command,
    }))
}
fn parse_command(
    cmd_name: &str,
    iter: &mut ClusterArgs,
    connect: &mut ConnectArgs,
    json_out: &mut bool,
) -> Result<Command, CommandParseError> {
    let command = match cmd_name {
        "status" => {
            parse_no_args(iter, connect, json_out, "cluster status")?;
            Command::Status
        }
        "self" => {
            let (mut name, mut description, mut domain) = (None, None, None);
            let mut eager_seed = None;
            scan_args(
                iter,
                connect,
                json_out,
                None,
                PosMode::None,
                |flag, inline, it| {
                    match flag {
                        "--name" => name = Some(it.take_str(inline, flag)?),
                        "--desc" | "--description" => {
                            description = Some(it.take_str(inline, flag)?)
                        }
                        "--domain" => domain = Some(it.take_str(inline, flag)?),
                        "--eager-seed" => {
                            eager_seed = Some(match it.take_str(inline, flag)?.as_str() {
                                "on" | "true" => true,
                                "off" | "false" => false,
                                _ => return Err("--eager-seed expects on or off".into()),
                            });
                        }
                        _ => return Ok(false),
                    }
                    Ok(true)
                },
                "cluster self",
            )?;
            if name.is_none() && description.is_none() && domain.is_none() && eager_seed.is_none() {
                return Err(
                    "cluster self requires --name, --desc, --domain, or --eager-seed".into(),
                );
            }
            Command::SelfMeta {
                name,
                description,
                domain,
                eager_seed,
            }
        }
        "identity" => {
            parse_no_args(iter, connect, json_out, "cluster identity")?;
            Command::Identity
        }
        "init" => {
            let (mut label, mut passphrase_stdin) = (None, false);
            scan_args(
                iter,
                connect,
                json_out,
                None,
                PosMode::None,
                |flag, inline, it| {
                    match flag {
                        "--label" => label = Some(it.take_str(inline, flag)?),
                        "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                        _ => return Ok(false),
                    }
                    Ok(true)
                },
                "cluster init",
            )?;
            Command::Init {
                label,
                passphrase_stdin,
            }
        }
        "join" => {
            let (mut token, mut force, mut import_existing) = (None, false, false);
            scan_args(
                iter,
                connect,
                json_out,
                None,
                PosMode::Arg(&mut token, true),
                |flag, inline, _| {
                    if flag == "--import-existing" && inline.is_none() {
                        import_existing = true;
                        return Ok(true);
                    }
                    if flag == "--force" && inline.is_none() {
                        force = true;
                        return Ok(true);
                    }
                    Ok(false)
                },
                "cluster join",
            )?;
            Command::Join {
                token,
                force,
                import_existing,
            }
        }
        "leave" => {
            let mut yes = false;
            scan_args(
                iter,
                connect,
                json_out,
                None,
                PosMode::None,
                |flag, inline, _| {
                    if matches!(flag, "-y" | "--yes") && inline.is_none() {
                        yes = true;
                        return Ok(true);
                    }
                    Ok(false)
                },
                "cluster leave",
            )?;
            Command::Leave { yes }
        }
        "sync" => {
            let mut branch_id = None;
            scan_args(
                iter,
                connect,
                json_out,
                None,
                PosMode::None,
                |flag, inline, it| {
                    if matches!(flag, "-b" | "--branch") {
                        branch_id = Some(it.take_str(inline, flag)?);
                        return Ok(true);
                    }
                    Ok(false)
                },
                "cluster sync",
            )?;
            Command::Sync { branch_id }
        }
        "ticket" => {
            let mut acl = AclOverrides::default();
            let (mut node_expires_secs, mut ticket_ttl_secs, mut passphrase_stdin) =
                (None, None, false);
            scan_args(
                iter,
                connect,
                json_out,
                Some(&mut acl),
                PosMode::None,
                |flag, inline, it| {
                    match flag {
                        "--expires" => {
                            parse_optional_expires(it, flag, inline, &mut node_expires_secs)?
                        }
                        "--ttl" => {
                            ticket_ttl_secs =
                                Some(parse_duration_secs(&it.take_str(inline, flag)?, "--ttl")?)
                        }
                        "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                        _ => return Ok(false),
                    }
                    Ok(true)
                },
                "cluster ticket",
            )?;
            Command::Ticket {
                acl,
                node_expires_secs,
                ticket_ttl_secs,
                passphrase_stdin,
            }
        }
        "grant" => {
            let mut acl = AclOverrides::default();
            let (mut target_identity, mut node_expires_secs, mut passphrase_stdin) =
                (None, None, false);
            scan_args(
                iter,
                connect,
                json_out,
                Some(&mut acl),
                PosMode::Arg(&mut target_identity, true),
                |flag, inline, it| {
                    match flag {
                        "--expires" => {
                            parse_optional_expires(it, flag, inline, &mut node_expires_secs)?
                        }
                        "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                        _ => return Ok(false),
                    }
                    Ok(true)
                },
                "cluster grant",
            )?;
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
            let (mut target, mut acl, mut expires, mut passphrase_stdin) =
                (None, AclOverrides::default(), ExpirySpec::Keep, false);
            scan_args(
                iter,
                connect,
                json_out,
                Some(&mut acl),
                PosMode::Arg(&mut target, false),
                |flag, inline, it| {
                    match flag {
                        "--expires" => {
                            expires = parse_expiry_spec(&it.take_str(inline, flag)?, "--expires")?
                        }
                        "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                        _ => return Ok(false),
                    }
                    Ok(true)
                },
                "cluster acl",
            )?;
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
            let (mut target, mut reason, mut yes, mut passphrase_stdin) =
                (None, String::new(), false, false);
            scan_args(
                iter,
                connect,
                json_out,
                None,
                PosMode::Arg(&mut target, false),
                |flag, inline, it| {
                    match flag {
                        "--reason" => reason = it.take_str(inline, flag)?,
                        "-y" | "--yes" if inline.is_none() => yes = true,
                        "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                        _ => return Ok(false),
                    }
                    Ok(true)
                },
                "cluster revoke",
            )?;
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
                .next_raw()
                .map(|s| s.into_string().map_err(|_| "unexpected non-UTF-8 argument"))
                .transpose()?
                .ok_or_else(|| {
                    "cluster admin requires a subcommand: 'list' or 'prepare'".to_owned()
                })?;
            match sub.as_str() {
                "--help" | "-h" => return Err(CommandParseError::Help),
                "list" => {
                    parse_no_args(iter, connect, json_out, "cluster admin list")?;
                    Command::AdminList
                }
                "prepare" => {
                    let mut force = false;
                    let (mut label, mut cluster_id, mut passphrase_stdin) = (None, None, false);
                    scan_args(
                        iter,
                        connect,
                        json_out,
                        None,
                        PosMode::None,
                        |flag, inline, it| {
                            match flag {
                                "--label" => label = Some(it.take_str(inline, flag)?),
                                "--force" if inline.is_none() => force = true,
                                "--cluster-id" => cluster_id = Some(it.take_str(inline, flag)?),
                                "--passphrase-stdin" if inline.is_none() => passphrase_stdin = true,
                                _ => return Ok(false),
                            }
                            Ok(true)
                        },
                        "cluster admin prepare",
                    )?;
                    Command::AdminPrepare {
                        force,
                        label,
                        cluster_id,
                        passphrase_stdin,
                    }
                }
                other => {
                    return Err(format!(
                        "unknown 'cluster admin' subcommand {other:?} (expected 'list' or 'prepare')"
                    ).into());
                }
            }
        }
        "root" => {
            let sub = iter.next_raw().map(|s|s.into_string().map_err(|_|"unexpected non-UTF-8 argument")).transpose()?.ok_or_else(|| {
                "cluster root requires a subcommand: 'grant-admin', 'revoke-admin', or 'override'"
                    .to_owned()
            })?;
            match sub.as_str() {
                "--help" | "-h" => return Err(CommandParseError::Help),
                "grant-admin" => {
                    let (mut request, mut expires_secs, mut mnemonic_stdin) = (None, None, false);
                    scan_args(
                        iter,
                        connect,
                        json_out,
                        None,
                        PosMode::Arg(&mut request, true),
                        |flag, inline, it| {
                            match flag {
                                "--expires" => {
                                    parse_optional_expires(it, flag, inline, &mut expires_secs)?
                                }
                                "--mnemonic-stdin" if inline.is_none() => mnemonic_stdin = true,
                                _ => return Ok(false),
                            }
                            Ok(true)
                        },
                        "cluster root grant-admin",
                    )?;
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
                    let (mut target, mut valid_through_seq, mut reason) =
                        (None, None, String::new());
                    let (mut all, mut keep_node, mut yes, mut mnemonic_stdin) =
                        (false, false, false, false);
                    scan_args(
                        iter,
                        connect,
                        json_out,
                        None,
                        PosMode::Arg(&mut target, false),
                        |flag, inline, it| {
                            match flag {
                                "--all" if inline.is_none() => all = true,
                                "--valid-through" => {
                                    let v = it.take_str(inline, flag)?;
                                    valid_through_seq = Some(v.parse().map_err(|_| {
                                        format!("invalid --valid-through value {v:?}")
                                    })?);
                                }
                                "--keep-node" if inline.is_none() => keep_node = true,
                                "--reason" => reason = it.take_str(inline, flag)?,
                                "-y" | "--yes" if inline.is_none() => yes = true,
                                "--mnemonic-stdin" if inline.is_none() => mnemonic_stdin = true,
                                _ => return Ok(false),
                            }
                            Ok(true)
                        },
                        "cluster root revoke-admin",
                    )?;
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
                    let (mut target, mut acl, mut expires, mut reason) = (
                        None,
                        AclOverrides::default(),
                        ExpirySpec::Keep,
                        String::new(),
                    );
                    let (mut revoke, mut yes, mut mnemonic_stdin) = (false, false, false);
                    scan_args(
                        iter,
                        connect,
                        json_out,
                        Some(&mut acl),
                        PosMode::Arg(&mut target, false),
                        |flag, inline, it| {
                            match flag {
                                "--revoke" if inline.is_none() => revoke = true,
                                "--expires" => {
                                    expires =
                                        parse_expiry_spec(&it.take_str(inline, flag)?, "--expires")?
                                }
                                "--reason" => reason = it.take_str(inline, flag)?,
                                "-y" | "--yes" if inline.is_none() => yes = true,
                                "--mnemonic-stdin" if inline.is_none() => mnemonic_stdin = true,
                                _ => return Ok(false),
                            }
                            Ok(true)
                        },
                        "cluster root override",
                    )?;
                    let target = target.ok_or_else(|| {
                        "cluster root override requires a target <NODE>".to_owned()
                    })?;
                    if revoke
                        && (acl.role.is_some()
                            || acl.tools.is_some()
                            || acl.has_non_tool_overrides())
                    {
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
                    ).into());
                }
            }
        }
        other => {
            return Err(format!(
                "unknown cluster command {other:?}\nRun 'mygo cluster --help' to see available commands."
            ).into());
        }
    };

    Ok(command)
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
        return Err(
            "stdin is not a TTY; pass --passphrase-stdin / --mnemonic-stdin to read from stdin"
                .into(),
        );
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
            // SAFETY: `self.handle` is the valid console input handle obtained from `GetStdHandle` before constructing `EchoGuard`.
            unsafe {
                let _ = SetConsoleMode(self.handle, self.orig);
            }
        }
    }

    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return Err(
            "stdin is not a TTY; pass --passphrase-stdin / --mnemonic-stdin to read from stdin"
                .into(),
        );
    }
    // SAFETY: `GetStdHandle(STD_INPUT_HANDLE)` returns the process's standard input handle without allocating.
    let handle = unsafe { GetStdHandle(STD_INPUT_HANDLE) };
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Err("failed to obtain Windows console input handle".into());
    }
    let mut orig: u32 = 0;
    // SAFETY: `handle` is checked valid and `&mut orig` is a valid writable `u32`.
    if unsafe { GetConsoleMode(handle, &mut orig) } == 0 {
        return Err("failed to read Windows console mode".into());
    }
    let mut stderr = io::stderr();
    write!(stderr, "{prompt}").map_err(|e| e.to_string())?;
    stderr.flush().map_err(|e| e.to_string())?;

    // SAFETY: `handle` is the validated console input handle and `orig` was returned by `GetConsoleMode`.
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

fn obtain_passphrase(
    prompt: &str,
    confirm: bool,
    from_stdin: bool,
) -> Result<Zeroizing<String>, String> {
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

fn read_token_from_stdin() -> Result<String, String> {
    let mut buf = String::new();
    io::stdin()
        .read_to_string(&mut buf)
        .map_err(|e| format!("failed to read token from stdin: {e}"))?;
    let trimmed = buf.trim().to_owned();
    if trimmed.is_empty() {
        return Err("empty token from stdin".into());
    }
    Ok(trimmed)
}

fn obtain_public_token(arg: Option<String>, prompt: &str) -> Result<String, String> {
    if let Some(val) = arg {
        if val == "-" {
            return read_token_from_stdin();
        }
        let trimmed = val.trim().to_owned();
        if trimmed.is_empty() {
            return Err("token cannot be empty".into());
        }
        return Ok(trimmed);
    }
    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return read_token_from_stdin();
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

// --- Thin HTTP & Value Helpers (shared with exec_cli::ApiClient) ---

async fn send_required(
    client: &ApiClient,
    method: reqwest::Method,
    path: &str,
    body: Option<&Value>,
) -> Result<Value, String> {
    client
        .send_opt_value(method, path, body)
        .await?
        .ok_or_else(|| format!("empty response from {path}"))
}

async fn send_or_ok(
    client: &ApiClient,
    method: reqwest::Method,
    path: &str,
    body: Option<&Value>,
) -> Result<Value, String> {
    Ok(client
        .send_opt_value(method, path, body)
        .await?
        .unwrap_or_else(|| json!({ "ok": true })))
}

fn insert_expiry_field(
    body: &mut serde_json::Map<String, Value>,
    expires: ExpirySpec,
    current_expires_at: Option<i64>,
) {
    match expires {
        ExpirySpec::Keep => {
            body.insert("expires_at".into(), json!(current_expires_at));
        }
        ExpirySpec::Never => {
            body.insert("expires_at".into(), Value::Null);
        }
        ExpirySpec::Secs(s) => {
            body.insert("expires_in_secs".into(), json!(s));
        }
    }
}

fn v_str<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or("")
}

fn v_bool(v: &Value, key: &str) -> bool {
    v.get(key).and_then(Value::as_bool).unwrap_or(false)
}

fn v_arr<'a>(v: &'a Value, key: &str) -> &'a [Value] {
    v.get(key)
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn resolve_by_query<'a>(
    items: &'a [Value],
    query: &str,
    id_key: &str,
    name_of: impl Fn(&'a Value) -> Option<&'a str>,
    noun: &str,
    name_kind: &str,
    id_kind: &str,
) -> Result<&'a Value, String> {
    let q = query.trim();
    if let Some(hit) = items.iter().find(|item| v_str(item, id_key) == q) {
        return Ok(hit);
    }
    let name_hits: Vec<&Value> = items
        .iter()
        .filter(|item| name_of(item) == Some(q))
        .collect();
    if name_hits.len() == 1 {
        return Ok(name_hits[0]);
    }
    if name_hits.len() > 1 {
        let choices: Vec<String> = name_hits
            .iter()
            .map(|item| format!("{} ({})", name_of(item).unwrap_or(""), v_str(item, id_key)))
            .collect();
        return Err(format!(
            "ambiguous {name_kind} {q:?}; specify {id_kind}: {}",
            choices.join(", ")
        ));
    }
    let prefix_hits: Vec<&Value> = items
        .iter()
        .filter(|item| v_str(item, id_key).starts_with(q))
        .collect();
    if prefix_hits.len() == 1 {
        return Ok(prefix_hits[0]);
    }
    if prefix_hits.len() > 1 {
        return Err(format!(
            "ambiguous {id_kind} prefix {q:?}; provide more characters"
        ));
    }
    Err(format!("{noun} {q:?} not found in cluster"))
}

fn resolve_peer<'a>(status: &'a Value, query: &str) -> Result<&'a Value, String> {
    resolve_by_query(
        v_arr(status, "peers"),
        query,
        "node_id",
        |p| Some(v_str(p, "name")),
        "device",
        "device name",
        "node_id",
    )
}

fn resolve_admin<'a>(status: &'a Value, query: &str) -> Result<&'a Value, String> {
    resolve_by_query(
        v_arr(status, "admins"),
        query,
        "admin_key_id",
        |a| (!v_bool(a, "revoked")).then_some(v_str(a, "label")),
        "admin",
        "admin label",
        "admin_key_id",
    )
}

fn parse_peer_acl(peer: &Value) -> Result<(AclPreset, NodeAcl), String> {
    let preset: AclPreset = serde_json::from_value(peer["preset"].clone())
        .map_err(|e| format!("parse peer preset: {e}"))?;
    let acl: NodeAcl =
        serde_json::from_value(peer["acl"].clone()).map_err(|e| format!("parse peer acl: {e}"))?;
    Ok((preset, acl))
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

fn print_status(st: &Value) {
    let s = Style::stdout();
    let mode = v_str(st, "mode");
    let me = &st["self"];
    let role_str = if mode != "cluster" {
        "standalone"
    } else if v_bool(me, "revoked") {
        "revoked"
    } else if v_bool(me, "is_active_admin") {
        "admin"
    } else {
        v_str(me, "preset")
    };
    println!(
        "{} {} {}",
        s.heading(v_str(me, "name")),
        s.dim(&format!("[{role_str}]")),
        s.dim(&format!("({}/{})", v_str(me, "os"), v_str(me, "arch")))
    );
    println!("  Node ID:    {}", v_str(me, "node_id"));
    if mode == "cluster" {
        println!(
            "  Cluster ID: {} {}",
            v_str(st, "cluster_id"),
            s.dim(&format!(
                "(gov rev #{})",
                st["gov_rev"].as_i64().unwrap_or(0)
            ))
        );
    } else {
        println!("  Mode:       standalone");
    }
    let p2p = match me["p2p_port"].as_u64() {
        Some(port) => format!("UDP :{port}"),
        None => format!(
            "standby (default UDP :{})",
            me["default_p2p_port"].as_u64().unwrap_or(0)
        ),
    };
    let mut net_flags = Vec::new();
    if v_bool(me, "local_only") {
        net_flags.push("local-only");
    }
    if v_bool(&me["cap_ceiling"], "worker_mode") {
        net_flags.push("worker-mode");
    }
    if net_flags.is_empty() {
        println!("  P2P:        {p2p}");
    } else {
        println!("  P2P:        {p2p} [{}]", net_flags.join(", "));
    }
    println!(
        "  Eager seed: {} ({} missing blobs, {} bytes)",
        if v_bool(me, "eager_seed") {
            "on"
        } else {
            "off"
        },
        me["missing_blobs"].as_u64().unwrap_or(0),
        me["missing_bytes"].as_u64().unwrap_or(0),
    );
    let domain = v_str(me, "domain");
    if !domain.is_empty() {
        println!("  Domain:     {domain}");
    }
    let pub_addrs: Vec<&str> = v_arr(me, "public_addrs")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    if !pub_addrs.is_empty() {
        println!("  Public:     {}", pub_addrs.join(", "));
    }
    if let Some(pm) = me["net"]["port_map"].as_object() {
        let proto = pm.get("protocol").and_then(Value::as_str).unwrap_or("?");
        let ext = pm.get("external_v4").and_then(Value::as_str);
        let global = pm
            .get("v4_is_global")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let v6_pin = pm
            .get("ipv6_pinhole")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let w_ports = pm
            .get("witness_ports_mapped")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let mut parts = Vec::new();
        if let Some(addr) = ext {
            if global {
                parts.push(addr.to_owned());
            } else {
                parts.push(format!("{addr} (cgnat)"));
            }
        }
        if w_ports {
            parts.push("+witness-ports".to_owned());
        }
        if v6_pin {
            parts.push("ipv6-pinhole".to_owned());
        }
        if !parts.is_empty() {
            println!("  PortMap:    {proto} {}", parts.join(", "));
        }
    }
    if let Some(nat4) = me["net"]["nat4_profile"].as_str().filter(|v| !v.is_empty()) {
        println!("  NAT4:       {nat4}");
    }
    let nat_filter = me["net"]["nat_filter"].as_str().filter(|v| !v.is_empty());
    let witness_ok = me["net"]["witness_capable"].as_bool().unwrap_or(false);
    if nat_filter.is_some() || witness_ok {
        let mut tags = Vec::new();
        if let Some(f) = nat_filter {
            tags.push(f);
        }
        if witness_ok {
            tags.push("witness-ready");
        }
        println!("  NATFilter:  {}", tags.join(", "));
    }
    let desc = v_str(me, "description");
    if !desc.is_empty() {
        println!("  Desc:       {desc}");
    }
    if mode != "cluster" {
        return;
    }
    let admins = v_arr(st, "admins");
    let peers = v_arr(st, "peers");
    let active_admins = admins.iter().filter(|a| !v_bool(a, "revoked")).count();
    let active_peers: Vec<&Value> = peers.iter().filter(|p| !v_bool(p, "revoked")).collect();
    let revoked_count = peers.len() - active_peers.len();
    let online_peers = active_peers
        .iter()
        .filter(|p| v_bool(p, "online") && !v_bool(p, "expired"))
        .count();
    let ticket_cnt = st["active_ticket_count"].as_u64().unwrap_or(0);
    println!(
        "  Summary:    {}/{} devices online, {} active admin(s){}",
        online_peers + 1,
        active_peers.len() + 1,
        active_admins,
        if ticket_cnt > 0 {
            format!(", {ticket_cnt} pending ticket(s)")
        } else {
            String::new()
        }
    );

    if active_peers.is_empty() {
        println!("\n{}", s.dim("No other devices in this cluster yet."));
    } else {
        s.section("Devices:");
        for p in active_peers {
            let online = v_bool(p, "online");
            let expired = v_bool(p, "expired");
            let dot = if online && !expired { "●" } else { "○" };
            let state = if expired {
                "expired".to_owned()
            } else if online {
                if let Some(c) = p["connection"].as_object() {
                    let pt = c.get("path_type").and_then(Value::as_str).unwrap_or("");
                    let strat = c
                        .get("nat4_strategy")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty());
                    let label = match strat {
                        Some(st) if pt == "direct_nat4" => format!("{pt}({st})"),
                        _ => pt.to_owned(),
                    };
                    match c.get("rtt_ms").and_then(Value::as_f64) {
                        Some(ms) => format!("online {label} {ms:.0}ms"),
                        None => format!("online {label}"),
                    }
                } else {
                    "online".to_owned()
                }
            } else {
                "offline".to_owned()
            };
            let role = if v_bool(p, "is_admin") {
                "admin"
            } else {
                v_str(p, "preset")
            };
            let p_os = v_str(p, "os");
            let os = if p_os.is_empty() {
                String::new()
            } else {
                format!(" {p_os}/{}", v_str(p, "arch"))
            };
            println!(
                "  {dot} {:<18} {:<9} {:<20} {}{}",
                v_str(p, "name"),
                role,
                state,
                s.dim(&short_id(v_str(p, "node_id"))),
                s.dim(&os)
            );
            let sync = &p["sync"];
            if let Some(at) = sync["last_sync_at"].as_i64() {
                println!(
                    "    Last reconciliation {} ({} ms), {}",
                    crate::utc::format_rfc3339_ms(at),
                    sync["last_sync_duration_ms"].as_u64().unwrap_or(0),
                    sync["last_sync_error"].as_str().unwrap_or("OK"),
                );
            }
        }
    }
    if revoked_count > 0 {
        println!(
            "\n{}",
            s.dim(&format!(
                "({revoked_count} revoked device(s) hidden; use --json to view all)"
            ))
        );
    }
}

fn print_admins(st: &Value) {
    let s = Style::stdout();
    let admins = v_arr(st, "admins");
    if admins.is_empty() {
        println!("{}", s.dim("No admin keys recorded."));
        return;
    }
    let self_id = v_str(&st["self"], "node_id");
    s.section("Cluster Admins:");
    for a in admins {
        let state = if v_bool(a, "revoked") {
            "revoked"
        } else {
            "active"
        };
        let bound = v_str(a, "bound_node_id");
        let self_tag = if bound == self_id {
            " (this device)"
        } else {
            ""
        };
        println!(
            "  {:<18} {:<8} root#{:<3} {} -> {}{}",
            v_str(a, "label"),
            state,
            a["granted_root_seq"].as_u64().unwrap_or(0),
            short_id(v_str(a, "admin_key_id")),
            short_id(bound),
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
        let res = match run_cli_async(run_async(self, endpoint)) {
            Ok(r) => r,
            Err(msg) => Err(msg),
        };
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
    let client = ApiClient::new(ep, Some(Duration::from_secs(60)))?;
    let json_out = opts.json;
    let se = Style::stderr();

    match opts.command {
        Command::Status => {
            let val = client.get_value("/cluster").await?;
            if json_out {
                print_json(&val);
            } else {
                print_status(&val);
            }
            Ok(())
        }
        Command::SelfMeta {
            name,
            description,
            domain,
            eager_seed,
        } => {
            let mut body = serde_json::Map::new();
            if let Some(enabled) = eager_seed {
                body.insert("eager_seed".into(), json!(enabled));
            }
            for (k, v) in [
                ("name", name),
                ("description", description),
                ("domain", domain),
            ] {
                if let Some(v) = v {
                    body.insert(k.into(), json!(v));
                }
            }
            let resp = send_required(
                &client,
                reqwest::Method::PATCH,
                "/cluster/self",
                Some(&Value::Object(body)),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let domain = v_str(&resp, "domain");
            println!(
                "Updated this node: name={}{}, eager_seed={}",
                v_str(&resp, "name"),
                if domain.is_empty() {
                    String::new()
                } else {
                    format!(", domain={domain}")
                },
                v_bool(&resp, "eager_seed")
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
            let pass = obtain_passphrase(
                "Set local admin password (min 8 chars): ",
                true,
                passphrase_stdin,
            )?;
            let body = json!({ "admin_passphrase": &*pass, "label": label });
            drop(pass);
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/init", Some(&body)).await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let so = Style::stdout();
            println!("Cluster created.");
            println!("  Cluster ID:   {}", v_str(&resp, "cluster_id"));
            println!("  Admin Key ID: {}", v_str(&resp, "admin_key_id"));
            println!();
            println!(
                "{}",
                so.heading("24-Word Root Recovery Phrase (shown ONCE — never stored on disk):")
            );
            print_mnemonic_grid(v_str(&resp, "mnemonic"));
            println!("\n{}", so.dim("Save these 24 words offline in a password manager before closing this terminal."));
            Ok(())
        }
        Command::Join {
            token,
            force,
            import_existing,
        } => {
            let tok = obtain_public_token(token, "Paste invite ticket or offline grant: ")?;
            let body = json!({"token":tok,"force":force,"import_existing":import_existing});
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/join", Some(&body)).await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let peer_name = resp["peer"]["name"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| resp["peer"]["node_id"].as_str())
                .unwrap_or("peer");
            println!(
                "Joined cluster {} via {peer_name} (role: {}).",
                v_str(&resp, "cluster_id"),
                resp["preset"].as_str().unwrap_or("custom")
            );
            if let Some(node_ren) = resp["renamed"]["node"].as_object()
                && let (Some(from), Some(to)) = (
                    node_ren.get("from").and_then(Value::as_str),
                    node_ren.get("to").and_then(Value::as_str),
                )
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
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/leave", None).await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!("Left cluster and returned to standalone mode.");
            Ok(())
        }
        Command::Sync { branch_id } => {
            let body = branch_id.map_or_else(|| json!({}), |bid| json!({ "branch_id": bid }));
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/sync", Some(&body)).await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!(
                "Synced: {} peer(s) queried, {} catalog row(s) updated, graph updated: {}.",
                resp["peers_queried"].as_u64().unwrap_or(0),
                resp["catalog_rows_updated"].as_u64().unwrap_or(0),
                resp["graph_updated"].as_bool().unwrap_or(false)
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
            let resp = send_required(
                &client,
                reqwest::Method::POST,
                "/cluster/tickets",
                Some(&body),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let ticket = resp["ticket"]
                .as_str()
                .ok_or_else(|| "missing ticket in response".to_owned())?;
            let ttl_min = (ticket_ttl_secs.unwrap_or(600) / 60).max(1);
            eprintln!("{}", se.dim(&format!(
                "Single-use ticket issued (role: {}, valid for {ttl_min}m). Paste with 'mygo cluster join':",
                preset.as_str()
            )));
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
            let resp = send_required(
                &client,
                reqwest::Method::POST,
                "/cluster/grants",
                Some(&body),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let grant = resp["grant"]
                .as_str()
                .ok_or_else(|| "missing grant in response".to_owned())?;
            eprintln!(
                "{}",
                se.dim(&format!(
                    "Offline grant issued for {} (role: {}). Paste with 'mygo cluster join':",
                    short_id(v_str(&resp, "target_node_id")),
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
            let st = client.get_value("/cluster").await?;
            let peer = resolve_peer(&st, &target)?;
            let (cur_preset, cur_acl) = parse_peer_acl(peer)?;
            let (preset, acl) = acl_ov.build(cur_preset, Some(cur_acl));
            let pass = obtain_passphrase("Local admin password: ", false, passphrase_stdin)?;
            let mut body = serde_json::Map::new();
            body.insert("admin_passphrase".into(), json!(&*pass));
            body.insert("preset".into(), json!(preset));
            body.insert("acl".into(), json!(acl));
            insert_expiry_field(&mut body, expires, peer["expires_at"].as_i64());
            drop(pass);
            let nid = v_str(peer, "node_id");
            let resp = send_or_ok(
                &client,
                reqwest::Method::PATCH,
                &format!("/cluster/nodes/{nid}/acl"),
                Some(&Value::Object(body)),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!(
                "Updated permissions for {} ({}) -> role: {}.",
                v_str(peer, "name"),
                short_id(nid),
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
            let st = client.get_value("/cluster").await?;
            let peer = resolve_peer(&st, &target)?;
            let (nid, name) = (v_str(peer, "node_id"), v_str(peer, "name"));
            confirm_action(
                &format!("Permanently revoke device '{name}' ({})?", short_id(nid)),
                yes,
            )?;
            let pass = obtain_passphrase("Local admin password: ", false, passphrase_stdin)?;
            let body = json!({ "admin_passphrase": &*pass, "reason": reason });
            drop(pass);
            let _ = client
                .send_opt_value(
                    reqwest::Method::DELETE,
                    &format!("/cluster/nodes/{nid}"),
                    Some(&body),
                )
                .await?;
            if json_out {
                print_json(&json!({ "revoked": true, "node_id": nid }));
                return Ok(());
            }
            println!("Revoked device {name} ({}).", short_id(nid));
            Ok(())
        }
        Command::AdminList => {
            let val = client.get_value("/cluster").await?;
            if json_out {
                print_json(&val["admins"]);
            } else {
                print_admins(&val);
            }
            Ok(())
        }
        Command::AdminPrepare {
            force,
            label,
            cluster_id,
            passphrase_stdin,
        } => {
            let pass = obtain_passphrase(
                "Set local admin password for this device (min 8 chars): ",
                true,
                passphrase_stdin,
            )?;
            let body = json!({ "admin_passphrase": &*pass, "cluster_id": cluster_id, "label": label, "force": force });
            drop(pass);
            let resp = send_required(
                &client,
                reqwest::Method::POST,
                "/cluster/admin/prepare",
                Some(&body),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let req_str = resp["admin_request"]
                .as_str()
                .ok_or_else(|| "missing admin_request in response".to_owned())?;
            eprintln!("{}", se.dim(&format!(
                "Prepared admin key {}. Approve on any cluster node with 'mygo cluster root grant-admin' or WebUI:",
                short_id(v_str(&resp, "admin_key_id"))
            )));
            println!("{req_str}");
            Ok(())
        }
        Command::RootGrantAdmin {
            request,
            expires_secs,
            mnemonic_stdin,
        } => {
            let req_str = obtain_public_token(
                request,
                "Paste admin request code (mygo-admin-req-v1:...): ",
            )?;
            let mnemonic = obtain_mnemonic(mnemonic_stdin)?;
            let body = json!({ "mnemonic": &*mnemonic, "admin_request": req_str, "expires_in_secs": expires_secs });
            drop(mnemonic);
            let resp = send_required(
                &client,
                reqwest::Method::POST,
                "/cluster/root/grant-admin",
                Some(&body),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!(
                "Approved admin {} for node {}.",
                short_id(v_str(&resp, "admin_key_id")),
                short_id(v_str(&resp, "bound_node_id"))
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
            let st = client.get_value("/cluster").await?;
            let admin = resolve_admin(&st, &target)?;
            let (aid, label) = (v_str(admin, "admin_key_id"), v_str(admin, "label"));
            let also_revoke_node = !keep_node;
            confirm_action(
                &format!(
                    "Disable admin '{label}' ({}){}{}?",
                    short_id(aid),
                    if all {
                        " and invalidate ALL past actions"
                    } else {
                        ""
                    },
                    if also_revoke_node {
                        " and remove its bound device"
                    } else {
                        ""
                    }
                ),
                yes,
            )?;
            let mnemonic = obtain_mnemonic(mnemonic_stdin)?;
            let body = json!({
                "mnemonic": &*mnemonic,
                "admin_key_id": aid,
                "valid_through_seq": if all { Some(0u64) } else { valid_through_seq },
                "reason": reason,
                "also_revoke_node": also_revoke_node,
            });
            drop(mnemonic);
            let resp = send_or_ok(
                &client,
                reqwest::Method::POST,
                "/cluster/root/revoke-admin",
                Some(&body),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!("Disabled admin {label} ({}).", short_id(aid));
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
            let st = client.get_value("/cluster").await?;
            let peer = resolve_peer(&st, &target)?;
            let (nid, name) = (v_str(peer, "node_id"), v_str(peer, "name"));
            confirm_action(
                &format!(
                    "Apply Root override ({}) to device '{name}' ({})?",
                    if revoke { "force revoke" } else { "reset ACL" },
                    short_id(nid)
                ),
                yes,
            )?;
            let mnemonic = obtain_mnemonic(mnemonic_stdin)?;
            let mut body = serde_json::Map::new();
            body.insert("mnemonic".into(), json!(&*mnemonic));
            body.insert("node_id".into(), json!(nid));
            if revoke {
                body.insert("action".into(), json!("revoke"));
                body.insert("reason".into(), json!(reason));
            } else {
                let (cur_preset, cur_acl) = parse_peer_acl(peer)?;
                let (preset, acl) = acl_ov.build(cur_preset, Some(cur_acl));
                body.insert("action".into(), json!("set_acl"));
                body.insert("preset".into(), json!(preset));
                body.insert("acl".into(), json!(acl));
                insert_expiry_field(&mut body, expires, peer["expires_at"].as_i64());
            }
            drop(mnemonic);
            let resp = send_or_ok(
                &client,
                reqwest::Method::POST,
                "/cluster/root/override-node",
                Some(&Value::Object(body)),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!("Applied Root override to {name} ({}).", short_id(nid));
            Ok(())
        }
    }
}
