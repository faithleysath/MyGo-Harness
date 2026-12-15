#![recursion_limit = "256"]

mod api;
mod cli;
mod daemon;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
mod platform;
mod update;

use cli::{Cli, style::Style};
use mygo_state::store::{Error, Result};
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
use platform::{install, service};
use std::{io, process::ExitCode};

#[cfg(target_os = "macos")]
#[global_allocator]
static ALLOC: daemon::heap::Direct = daemon::heap::Direct;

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
        Ok(Cli::Worker(options)) => {
            return cli::worker::run(options).map_or_else(cli_error, |_| ExitCode::SUCCESS);
        }
        Ok(Cli::Exec(options)) => return options.run(),
        Ok(Cli::Cluster(options)) => return options.run(),
        Ok(Cli::Exit(code)) => return code,
        #[cfg(windows)]
        Ok(Cli::Launcher) => {
            return platform::launcher::run().map_or_else(cli_error, |()| ExitCode::SUCCESS);
        }
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        Ok(Cli::Update(scope, channel, source)) => {
            return update::run(scope, channel, source)
                .map_or_else(cli_error, |_| ExitCode::SUCCESS);
        }
        #[cfg(target_os = "macos")]
        Ok(Cli::Permissions(action)) => {
            return platform::macos::cli::run(action).unwrap_or_else(cli_error);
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
