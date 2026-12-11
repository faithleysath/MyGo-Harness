use super::help::{help, subcommand_help};
use super::{AclOverrides, Command, ExpirySpec, Options};
use crate::{
    Cli, CliArgs,
    cluster::gov::{AclPreset, CapPrimitives, DataScopes, ExecScopes},
    daemon_client::ConnectArgs,
};
use std::{ffi::OsString, process::ExitCode};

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
