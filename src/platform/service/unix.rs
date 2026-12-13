#[cfg(target_os = "macos")]
#[path = "launchd.rs"]
mod launchd;
#[cfg(target_os = "linux")]
#[path = "systemd.rs"]
mod systemd;

use super::Action;
use crate::{
    VERSION,
    platform::install::{self, Scope},
};
use rustix::fs::RenameFlags;
use std::{
    env, fs, io,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

pub fn is_running(scope: Scope) -> io::Result<bool> {
    let service = Service::new(scope)?;
    Ok(service.config.try_exists()? && service.running()?)
}

pub(crate) fn detect_running_scope() -> Option<Scope> {
    let pid = std::process::id();
    let scopes: &[Scope] = if rustix::process::geteuid().is_root() {
        &[Scope::System, Scope::User]
    } else {
        &[Scope::User]
    };
    for &scope in scopes {
        let Ok(svc) = Service::new(scope) else {
            continue;
        };
        if svc.config.try_exists().unwrap_or(false) && svc.running_pid().ok().flatten() == Some(pid)
        {
            return Some(scope);
        }
    }
    None
}

pub(crate) fn trigger_self_restart(scope: Scope) -> io::Result<()> {
    Service::new(scope)?.trigger_self_restart()
}

pub(crate) fn query_release_settings(
    scope: Scope,
) -> io::Result<Option<mygo_state::store::ReleaseSettings>> {
    let service = Service::new(scope)?;
    if service.config.try_exists()?
        && let Some(pid) = service.running_pid()?
    {
        let path = service.socket_path();
        if query_service_runtime(&path, pid)?.is_some() {
            return crate::daemon::socket::query_json(&path, "/settings/release");
        }
    }
    Ok(None)
}

pub fn wait_ready(scope: Scope) -> io::Result<()> {
    let service = Service::new(scope)?;
    let socket = service.socket_path();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if let Some(pid) = service.running_pid()?
            && crate::daemon::socket::query_runtime(&socket)
                .is_ok_and(|info| info.is_some_and(|i| i.pid == pid))
        {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "restarted service did not become ready; check service logs",
            ));
        }
        std::thread::sleep(std::time::Duration::from_millis(150));
    }
}

pub fn data_dir(scope: Scope) -> io::Result<PathBuf> {
    Ok(Service::new(scope)?.data)
}

#[cfg(target_os = "macos")]
pub(crate) fn active_user_socket() -> io::Result<Option<PathBuf>> {
    let svc = Service::new(Scope::User)?;
    if svc.config.try_exists()?
        && let Some(pid) = svc.running_pid()?
    {
        let sock = svc.socket_path();
        if query_service_runtime(&sock, pid)?.is_some() {
            return Ok(Some(sock));
        }
    }
    let default = crate::daemon::socket::default_path()?;
    if crate::daemon::socket::query_runtime(&default).is_ok_and(|info| info.is_some()) {
        return Ok(Some(default));
    }
    Ok(None)
}

struct Service {
    scope: Scope,
    binary: PathBuf,
    config: PathBuf,
    data: PathBuf,
    #[cfg(target_os = "macos")]
    log: PathBuf,
}

pub fn is_installed(scope: Scope) -> io::Result<bool> {
    Service::config(scope)?.try_exists()
}

fn path_text(path: &Path) -> io::Result<&str> {
    path.to_str()
        .ok_or_else(|| io::Error::other(format!("service path must be UTF-8: {}", path.display())))
}

fn checked(command: &mut Command) -> io::Result<()> {
    let result = command
        .output()
        .map_err(|e| io::Error::new(e.kind(), format!("{command:?}: {e}")))?;
    if !result.status.success() {
        return Err(io::Error::other(format!(
            "{command:?} ({}): {}",
            result.status,
            String::from_utf8_lossy(&result.stderr).trim()
        )));
    }
    Ok(())
}

fn query_service_runtime(
    path: &Path,
    pid: u32,
) -> io::Result<Option<crate::daemon::ipc::RuntimeInfo>> {
    for attempt in 0..10 {
        match crate::daemon::socket::query_runtime(path) {
            Ok(info) => return Ok(info.filter(|info| info.pid == pid)),
            Err(err)
                if attempt < 9
                    && matches!(
                        err.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) =>
            {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            Err(err) => return Err(err),
        }
    }
    Ok(None)
}

pub(crate) fn webui_runtime(scope: Scope) -> io::Result<crate::daemon::ipc::RuntimeInfo> {
    let service = Service::new(scope)?;
    let installed = service.config.try_exists()?;
    if installed && let Some(pid) = service.running_pid()? {
        let path = service.socket_path();
        let info = query_service_runtime(&path, pid).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "query running service at {}: {e}. Check '{}'",
                    path.display(),
                    scope.command("service status")
                ),
            )
        })?;
        return info.ok_or_else(|| {
            io::Error::other(format!(
                "running service did not return matching runtime information. Check '{}'",
                scope.command("service status")
            ))
        });
    }
    if scope == Scope::User {
        match crate::daemon::socket::query_runtime(&crate::daemon::socket::default_path()?) {
            Ok(Some(info)) => return Ok(info),
            Ok(None) => {
                return Err(io::Error::other(
                    "daemon did not provide runtime information",
                ));
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                ) => {}
            Err(e) => return Err(e),
        }
    }
    let start = scope.command("service start");
    let message = if installed {
        format!("service is stopped. Run '{start}'")
    } else {
        let standalone = if scope == Scope::User {
            " or 'mygo daemon'"
        } else {
            ""
        };
        format!(
            "service is not installed. Run '{} && {start}'{standalone}",
            scope.command("service install")
        )
    };
    Err(io::Error::new(io::ErrorKind::NotFound, message))
}

fn terminal(command: &mut Command) -> io::Result<ExitCode> {
    let status = command
        .status()
        .map_err(|e| io::Error::new(e.kind(), format!("{command:?}: {e}")))?;
    Ok(ExitCode::from(status.code().unwrap_or(1) as u8))
}

impl Service {
    fn remove_definition(&self) -> io::Result<bool> {
        match fs::remove_file(&self.config) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn ensure_binary(&self) -> io::Result<()> {
        let entry = match fs::symlink_metadata(&self.binary) {
            Ok(entry) => entry,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                match install::copy_binary(self.scope, RenameFlags::NOREPLACE) {
                    // Inspect whatever appeared during the copy just like an existing entry.
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                        fs::symlink_metadata(&self.binary)?
                    }
                    result => return result,
                }
            }
            Err(e) => return Err(e),
        };
        let path = self.binary.display();
        let reinstall = self.scope.command("install");
        if entry.is_symlink() && !self.binary.try_exists()? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{path} is a dangling symlink. Run `{reinstall}` to replace it"),
            ));
        }
        if install::same_file(&env::current_exe()?, &self.binary)? {
            return Ok(());
        }
        let reason = match Command::new(&self.binary).arg("--version").output() {
            Ok(output) if output.status.success() => {
                let installed = String::from_utf8_lossy(&output.stdout);
                if installed.trim() == format!("mygo {VERSION}") {
                    return Ok(());
                }
                format!(
                    "reported {:?}, current build is mygo {VERSION}",
                    installed.trim()
                )
            }
            Ok(output) => format!("--version returned {}", output.status),
            Err(e) => format!("could not run --version: {e}"),
        };
        eprintln!(
            "{} keeping installed executable {path} ({reason}). To replace it, run `{reinstall}`",
            crate::cli::style::Style::stderr().warning("warning:")
        );
        Ok(())
    }
}

pub fn run(scope: Scope, action: Action) -> io::Result<ExitCode> {
    match action {
        Action::InstallBinary => return install::install(scope).map(|()| ExitCode::SUCCESS),
        Action::Status | Action::Logs { .. } => (),
        _ => scope.check()?,
    }
    let svc = Service::new(scope)?;
    match action {
        Action::Install => {
            #[cfg(target_os = "linux")]
            svc.check_manager()?;
            svc.ensure_binary()?;
            install::private_dir(&svc.data)?;
            svc.register()?;
            println!("installed service definition at {}", svc.config.display());
            if svc.running()? {
                println!(
                    "run `{}` to apply the new definition",
                    scope.command("service restart")
                );
            }
        }
        Action::Start | Action::Restart => {
            if !svc.config.try_exists()? {
                return Err(io::Error::other(format!(
                    "service is not installed; run `{}`",
                    scope.command("service install")
                )));
            }
            install::private_dir(&svc.data)?;
            if matches!(action, Action::Start) {
                svc.start()?;
            } else {
                svc.restart()?;
            }
        }
        Action::Status if !svc.config.try_exists()? => {
            println!(
                "service is not installed ({})\nSocket: {}",
                svc.config.display(),
                svc.socket_path().display()
            );
            return Ok(ExitCode::from(3));
        }
        Action::Status => {
            println!(
                "Config: {}\nExecutable: {}\nData: {}\nSocket: {}\nLogs: {}",
                svc.config.display(),
                svc.binary.display(),
                svc.data.display(),
                svc.socket_path().display(),
                svc.log_source()
            );
            if let Ok(Some(pid)) = svc.running_pid() {
                match query_service_runtime(&svc.socket_path(), pid) {
                    Ok(Some(info)) => {
                        use std::io::IsTerminal;
                        let token = if io::stdout().is_terminal() {
                            &info.token
                        } else {
                            "[hidden]"
                        };
                        println!("Listen: http://{}\nToken: {token}", info.listen);
                        match info.p2p_port {
                            Some(port) => println!("P2P: udp :{port}"),
                            None => {
                                println!("P2P: standby (default udp :{})", info.p2p_default_port)
                            }
                        }
                    }
                    Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {
                        println!("Listen: permission denied (try with sudo)");
                    }
                    _ => (),
                }
            }
            return svc.status();
        }
        Action::Logs { lines, follow } => return svc.logs(lines, follow),
        Action::Stop => svc.stop()?,
        Action::Uninstall { remove_binary } => {
            // A standalone executable can be installed on Linux without a systemd manager.
            #[cfg(target_os = "linux")]
            if remove_binary && !svc.config.try_exists()? && svc.check_manager().is_err() {
                install::remove_binary(&svc.binary)?;
                return Ok(ExitCode::SUCCESS);
            }
            if svc.unregister()? {
                println!("uninstalled service definition at {}", svc.config.display());
            } else if !remove_binary {
                println!("service is not installed ({})", svc.config.display());
            }
            if remove_binary {
                #[cfg(target_os = "macos")]
                install::remove_installed(scope)?;
                #[cfg(not(target_os = "macos"))]
                install::remove_binary(&svc.binary)?;
            }
        }
        Action::InstallBinary => unreachable!(),
    }
    Ok(ExitCode::SUCCESS)
}
