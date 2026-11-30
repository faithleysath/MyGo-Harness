#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
pub use unix::*;
#[cfg(windows)]
pub use windows::*;

use crate::{Cli, install::Scope};
use std::{ffi::OsString, num::NonZeroUsize, process::ExitCode};

pub enum Action {
    InstallBinary,
    Install,
    Start,
    Stop,
    Status,
    Restart,
    Logs { lines: NonZeroUsize, follow: bool },
    Uninstall { remove_binary: bool },
}

const SERVICE_HELP: &str = "Usage: mygo service [--system] <ACTION> [OPTIONS]

  install    Register automatic startup
  start      Start the service
  stop       Stop the service
  status     Show service state, paths, TCP address, and Bearer token
  restart    Reload the definition and restart
  logs       Show recent log lines
  uninstall  Remove the service definition

  --system   Manage the system service (default: current user)
  -h, --help Print help";

pub fn parse(name: &str, args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut args = args.peekable();
    let mut scope = Scope::User;
    let service_action = if name == "service" {
        if args.next_if(|arg| arg == "--system").is_some() {
            scope = Scope::System;
        }
        match args.next() {
            None => {
                println!("{SERVICE_HELP}");
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            Some(arg) if arg == "-h" || arg == "--help" => {
                println!("{SERVICE_HELP}");
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            Some(arg) => Some(
                arg.into_string()
                    .map_err(|_| "unexpected non-UTF-8 service action")?,
            ),
        }
    } else {
        None
    };
    let usage = service_action.as_ref().map_or_else(
        || format!("mygo {name}"),
        |action| format!("mygo service {action}"),
    );
    let logs = service_action.as_deref() == Some("logs");
    let mut lines = None;
    let mut follow = false;
    let mut help = false;
    while let Some(arg) = args.next() {
        let arg = arg.to_str().ok_or("unexpected non-UTF-8 argument")?;
        let (flag, inline) = arg
            .split_once('=')
            .map_or((arg, None), |(k, v)| (k, Some(OsString::from(v))));
        match flag {
            "--system" if inline.is_none() => {
                if scope == Scope::System {
                    return Err("duplicate --system".into());
                }
                scope = Scope::System;
            }
            "-h" | "--help" if inline.is_none() => help = true,
            "-f" | "--follow" if logs && inline.is_none() && !follow => follow = true,
            "-n" | "--lines" if logs && lines.is_none() => {
                let value = crate::take_str_value(inline, &mut args, flag)?;
                lines = Some(
                    value
                        .parse()
                        .map_err(|_| "--lines requires a positive integer")?,
                );
            }
            _ => return Err(format!("unexpected argument {arg:?} for {usage}")),
        }
    }
    let action = match service_action.as_deref() {
        None if name == "install" => Action::InstallBinary,
        None => Action::Uninstall {
            remove_binary: true,
        },
        Some("install") => Action::Install,
        Some("start") => Action::Start,
        Some("stop") => Action::Stop,
        Some("status") => Action::Status,
        Some("restart") => Action::Restart,
        Some("uninstall") => Action::Uninstall {
            remove_binary: false,
        },
        Some("logs") => Action::Logs {
            lines: lines.unwrap_or(NonZeroUsize::new(50).unwrap()),
            follow,
        },
        Some(other) => return Err(format!("unknown service action {other:?}")),
    };
    if help {
        if logs {
            println!(
                "Usage: {usage} [--system] [-f|--follow] [-n|--lines <COUNT>]\n\nShow the last COUNT lines (default: 50). Use --follow to stream new entries."
            );
        } else if name == "uninstall" {
            println!(
                "Usage: {usage} [--system]\n\nStop and unregister the service, then remove the executable. Data and logs are kept.\nDefaults to the current user. Pass --system for system scope."
            );
        } else {
            println!(
                "Usage: {usage} [--system]\n\nDefaults to the current user. Pass --system for system scope."
            );
        }
        return Ok(Cli::Exit(ExitCode::SUCCESS));
    }
    Ok(Cli::Manage(scope, action))
}
