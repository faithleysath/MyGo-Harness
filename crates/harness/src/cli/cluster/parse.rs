use super::help::{help, subcommand_help};
use super::{AclOverrides, Command, ExpirySpec, Options};
use crate::cli::{Cli, CliArgs, daemon_client::ConnectArgs};
use mygo_trust::acl::{AclPreset, CapPrimitives, DataScopes, ExecScopes};
use std::{ffi::OsString, process::ExitCode};

fn parse_role(raw: &str) -> Result<AclPreset, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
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
            parse_no_args(iter, connect, json_out, "cluster init")?;
            Command::Init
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
            let mut target_identity = None;
            let mut acl = AclOverrides::default();
            let (mut node_expires_secs, mut ticket_ttl_secs, mut owner_key_stdin) =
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
                        "--ttl" => {
                            ticket_ttl_secs =
                                Some(parse_duration_secs(&it.take_str(inline, flag)?, "--ttl")?)
                        }
                        "--owner-key-stdin" if inline.is_none() => owner_key_stdin = true,
                        _ => return Ok(false),
                    }
                    Ok(true)
                },
                "cluster ticket",
            )?;
            let target_identity = target_identity.ok_or("cluster ticket requires <IDENTITY>")?;
            if owner_key_stdin && target_identity == "-" {
                return Err(
                    "pass the identity as an argument when reading the Owner key from stdin".into(),
                );
            }
            Command::Ticket {
                target_identity,
                acl,
                node_expires_secs,
                ticket_ttl_secs,
                owner_key_stdin,
            }
        }
        "grant" => {
            let mut acl = AclOverrides::default();
            let (mut target_identity, mut node_expires_secs, mut owner_key_stdin) =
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
                        "--owner-key-stdin" if inline.is_none() => owner_key_stdin = true,
                        _ => return Ok(false),
                    }
                    Ok(true)
                },
                "cluster grant",
            )?;
            if owner_key_stdin && target_identity.as_deref().is_none_or(|t| t == "-") {
                return Err(
                    "cannot read both target identity and Owner key from stdin; pass the identity as an argument"
                        .into(),
                );
            }
            Command::Grant {
                target_identity,
                acl,
                node_expires_secs,
                owner_key_stdin,
            }
        }
        "acl" => {
            let (mut target, mut acl, mut expires, mut owner_key_stdin) =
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
                        "--owner-key-stdin" if inline.is_none() => owner_key_stdin = true,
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
                owner_key_stdin,
            }
        }
        "revoke" => {
            let (mut target, mut yes, mut owner_key_stdin) = (None, false, false);
            scan_args(
                iter,
                connect,
                json_out,
                None,
                PosMode::Arg(&mut target, false),
                |flag, inline, _| {
                    match flag {
                        "-y" | "--yes" if inline.is_none() => yes = true,
                        "--owner-key-stdin" if inline.is_none() => owner_key_stdin = true,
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
                yes,
                owner_key_stdin,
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
