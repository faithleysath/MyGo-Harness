#![recursion_limit = "256"]

mod agent;
mod api;
mod blobs;
mod calls;
mod catalog;
mod cluster;
mod cluster_cli;
mod codemode;
mod daemon;
mod delegation;
mod docs;
mod exec_cli;

mod graph;
mod heap;
mod native_ops;

#[cfg(target_os = "macos")]
#[global_allocator]
static ALLOC: heap::Direct = heap::Direct;
mod branches;
mod cli;
mod daemon_client;
mod daemon_log;
mod dialogue;
mod host_files;
mod http;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[cfg_attr(windows, path = "install/windows.rs")]
mod install;
mod ipc;
#[cfg(windows)]
mod launcher;
#[cfg(target_os = "macos")]
mod macos;
mod mcp;
mod media;
mod mime_types;
mod model;
mod observability;
mod plans;
mod pricing;
mod principal;
mod resources;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
mod service;
#[cfg(unix)]
mod socket;
mod store;
mod style;
mod system;
mod tools;
mod update;
mod vfs;
mod webui;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
mod webui_cli;
use axum::http::StatusCode;
use cli::{Cli, CliArgs, DaemonOptions};
use daemon::App;
use http::{ErrorBody, Json, Query, is_json_content_type};
use mygo_base::{decompress_asset, decompress_asset_str, utc};
use mygo_events as events;
use mygo_host::{outbound, proc_cage, redact};
use mygo_types::id;
use std::{io, process::ExitCode};
use store::{Error, Result};
use style::Style;
pub const BIN_NAME: &str = "mygo";
pub const VERSION: &str = env!("MYGO_VERSION");
const DEFAULT_PORT: u16 = 26946;
const DEFAULT_PORT_ATTEMPTS: u16 = 100;

fn cli_error(err: io::Error) -> ExitCode {
    eprintln!("{} {err}", Style::stderr().error("error:"));
    ExitCode::FAILURE
}

fn main() -> ExitCode {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let command = cli::parse();
    #[cfg(windows)]
    if !matches!(command, Ok(Cli::Launcher)) {
        install::cleanup_old();
    }
    let options = match command {
        Ok(Cli::Run(options)) => options,
        Ok(Cli::Exec(options)) => return options.run(),
        Ok(Cli::Cluster(options)) => return options.run(),
        Ok(Cli::Exit(code)) => return code,
        #[cfg(windows)]
        Ok(Cli::Launcher) => return launcher::run().map_or_else(cli_error, |()| ExitCode::SUCCESS),
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        Ok(Cli::Update(scope, channel, source)) => {
            return update::run(scope, channel, source)
                .map_or_else(cli_error, |_| ExitCode::SUCCESS);
        }
        #[cfg(target_os = "macos")]
        Ok(Cli::Permissions(action)) => {
            return macos::cli::run(action).unwrap_or_else(cli_error);
        }
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        Ok(Cli::Webui(options)) => {
            return options.run().map_or_else(cli_error, |()| ExitCode::SUCCESS);
        }
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        Ok(Cli::Manage(scope, action)) => {
            #[cfg(unix)]
            let system_query = scope == install::Scope::System
                && matches!(
                    action,
                    service::Action::Status | service::Action::Logs { .. }
                );
            return service::run(scope, action).unwrap_or_else(|err| {
                #[cfg(unix)]
                let denied = err.kind() == io::ErrorKind::PermissionDenied;
                let code = cli_error(err);
                #[cfg(unix)]
                if system_query && denied {
                    eprintln!("{} try this query with sudo", Style::stderr().dim("note:"));
                }
                code
            });
        }
        Err(reason) => {
            eprintln!("{} {reason}", Style::stderr().error("error:"));
            return ExitCode::from(2);
        }
    };
    daemon::run_command(options)
}
