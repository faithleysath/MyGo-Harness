use super::help::{help, subcommand_help};
use super::{Command, Options};
use crate::cli::{Cli, CliArgs, daemon_client::ConnectArgs};
use std::{ffi::OsString, process::ExitCode};

type ClusterArgs = CliArgs<std::vec::IntoIter<OsString>>;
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
        PosMode::None,
        |_, _, _| Ok(false),
        cmd,
    )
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
        "resolve" => {
            let mut owner_key_stdin = false;
            scan_args(
                iter,
                connect,
                json_out,
                PosMode::None,
                |flag, inline, _| {
                    if flag == "--owner-key-stdin" && inline.is_none() {
                        owner_key_stdin = true;
                        Ok(true)
                    } else {
                        Ok(false)
                    }
                },
                "cluster resolve",
            )?;
            Command::Resolve { owner_key_stdin }
        }
        "join" => {
            let (mut token, mut force) = (None, false);
            scan_args(
                iter,
                connect,
                json_out,
                PosMode::Arg(&mut token, true),
                |flag, inline, _| {
                    if flag == "--force" && inline.is_none() {
                        force = true;
                        return Ok(true);
                    }
                    Ok(false)
                },
                "cluster join",
            )?;
            Command::Join { token, force }
        }
        "leave" => {
            let mut yes = false;
            scan_args(
                iter,
                connect,
                json_out,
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
            let (mut ticket_ttl_secs, mut owner_key_stdin) = (None, false);
            scan_args(
                iter,
                connect,
                json_out,
                PosMode::Arg(&mut target_identity, true),
                |flag, inline, it| {
                    match flag {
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
                ticket_ttl_secs,
                owner_key_stdin,
            }
        }
        "grant" => {
            let (mut target_identity, mut owner_key_stdin) = (None, false);
            scan_args(
                iter,
                connect,
                json_out,
                PosMode::Arg(&mut target_identity, true),
                |flag, inline, _| {
                    match flag {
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
                owner_key_stdin,
            }
        }
        "revoke" => {
            let (mut target, mut yes, mut owner_key_stdin) = (None, false, false);
            scan_args(
                iter,
                connect,
                json_out,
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
