#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
pub use unix::*;
#[cfg(windows)]
pub use windows::*;

use super::install::Scope;
use crate::cli::{Cli, style::Style};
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

const ACTIONS: &[(&str, &str)] = &[
    ("install", "Register the service for automatic startup"),
    ("start", "Start the registered service"),
    ("stop", "Stop the background service"),
    ("status", "Show service state, paths and connection details"),
    ("restart", "Reload the definition and restart the service"),
    ("logs", "Show recent service logs"),
    ("uninstall", "Stop the service and remove its definition"),
];

fn service_help() {
    let s = Style::stdout();
    #[cfg(unix)]
    s.usage("mygo service [--system] <ACTION> [OPTIONS]");
    #[cfg(windows)]
    s.usage("mygo service <ACTION> [OPTIONS]");
    println!("Manage the background service for the current user.");
    s.section("Actions:");
    for &(name, description) in ACTIONS {
        s.row(name, description);
    }
    s.section("Options:");
    s.scope_option();
    s.help_option();
}

pub fn parse(name: &str, args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut args = crate::cli::CliArgs::new(args);
    #[cfg(unix)]
    let mut scope = Scope::User;
    #[cfg(windows)]
    let scope = Scope::User;
    let service_action = if name == "service" {
        #[cfg(unix)]
        if args.next_if(|arg| arg == "--system").is_some() {
            scope = Scope::System;
        }
        match args.next_raw() {
            None => {
                service_help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            Some(arg) if arg == "-h" || arg == "--help" => {
                service_help();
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
    while let Some((flag, inline)) = args.next_flag()? {
        match flag.as_str() {
            #[cfg(unix)]
            "--system" if inline.is_none() => {
                if scope == Scope::System {
                    return Err("duplicate --system".into());
                }
                scope = Scope::System;
            }
            "-h" | "--help" if inline.is_none() => help = true,
            "-f" | "--follow" if logs && inline.is_none() && !follow => follow = true,
            "-n" | "--lines" if logs && lines.is_none() => {
                let value = args.take_str(inline, &flag)?;
                lines = Some(
                    value
                        .parse()
                        .map_err(|_| "--lines requires a positive integer")?,
                );
            }
            _ => return Err(format!("unexpected argument {flag:?} for {usage}")),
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
        Some(other) => {
            return Err(format!(
                "unknown service action {other:?}\nRun 'mygo service --help' to see available actions."
            ));
        }
    };
    if help {
        let s = Style::stdout();
        s.usage(&format!("{usage} [OPTIONS]"));
        let description = match &action {
            Action::InstallBinary => cfg_select! {
                windows => { "Install the executable and launcher shortcuts for the current user." }
                _ => { "Install the executable for the current user or system-wide." }
            },
            Action::Uninstall {
                remove_binary: true,
            } => {
                "Stop and unregister the service, then remove the executable. Data and logs are kept."
            }
            _ => {
                ACTIONS
                    .iter()
                    .find(|(name, _)| Some(*name) == service_action.as_deref())
                    .unwrap()
                    .1
            }
        };
        println!("{description}");
        s.section("Options:");
        s.scope_option();
        if logs {
            s.row(
                "-n, --lines <COUNT>",
                "Number of recent lines to show (default: 50)",
            );
            s.row("-f, --follow", "Stream new log entries as they arrive");
        }
        s.help_option();
        return Ok(Cli::Exit(ExitCode::SUCCESS));
    }
    Ok(Cli::Manage(scope, action))
}
