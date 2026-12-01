pub mod config;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
mod release;

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
use crate::{Cli, install::Scope, service};
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
use config::{ReleaseSettings, release_sources};
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
use rusqlite::{Connection, OpenFlags};
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
use std::{
    env,
    ffi::OsString,
    fs, io,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    time::Duration,
};

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
fn help() {
    let s = crate::style::Style::stdout();
    s.usage("mygo update [OPTIONS]");
    println!("Verify the latest release, replace the executable and restart a running service.");
    s.section("Options:");
    s.scope_option();
    s.row("--channel <CHANNEL>", "Select stable or prerelease builds");
    s.row(
        "--source <URL_OR_REPO>",
        "Set the release source or comma-separated fallback sources",
    );
    s.help_option();
    println!(
        "\n{}",
        s.dim("Options override MYGO_RELEASE_CHANNEL, MYGO_RELEASE_SOURCE and local settings.")
    );
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
pub fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut scope = Scope::User;
    let mut channel = None;
    let mut source = None;
    while let Some(arg) = args.next() {
        let arg = arg.to_str().ok_or("unexpected non-UTF-8 argument")?;
        let (flag, inline) = arg
            .split_once('=')
            .map_or((arg, None), |(k, v)| (k, Some(v.into())));
        match flag {
            "-h" | "--help" if inline.is_none() => {
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            "--system" if inline.is_none() && scope == Scope::User => scope = Scope::System,
            "--source" if source.is_none() => {
                source = Some(crate::take_str_value(inline, &mut args, flag)?)
            }
            "--channel" if channel.is_none() => {
                let value = crate::take_str_value(inline, &mut args, flag)?;
                check_channel(&value).map_err(|e| e.to_string())?;
                channel = Some(value);
            }
            _ => {
                return Err(format!(
                    "unexpected or duplicate option {flag:?} for update"
                ));
            }
        }
    }
    Ok(Cli::Update(scope, channel, source))
}

fn check_channel(channel: &str) -> io::Result<()> {
    if matches!(channel, "stable" | "prerelease") {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "channel must be stable or prerelease",
        ))
    }
}

fn override_value(cli: Option<String>, name: &str) -> io::Result<Option<String>> {
    if cli.is_some() {
        return Ok(cli);
    }
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} must be UTF-8"),
        )),
    }
}

async fn live_settings(
    client: reqwest::ClientBuilder,
    origin: String,
    token: Option<String>,
) -> io::Result<ReleaseSettings> {
    let client = client
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(3))
        .build()
        .map_err(io::Error::other)?;
    let mut request = client.get(format!("{origin}/settings/release"));
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let mut response = request
        .send()
        .await
        .and_then(|r| r.error_for_status())
        .map_err(io::Error::other)?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(io::Error::other)? {
        if chunk.len() > 16384 - body.len() {
            return Err(io::Error::other("invalid local release settings response"));
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(io::Error::other)
}

fn settings(
    runtime: &tokio::runtime::Runtime,
    scope: Scope,
    managed: bool,
) -> io::Result<ReleaseSettings> {
    let service_db = service::data_dir(scope)?.join("mygo.sqlite3");
    let from_service = managed || scope == Scope::System || service_db.try_exists()?;
    let path = if from_service {
        service_db
    } else {
        PathBuf::from("mygo.sqlite3")
    };
    #[cfg(unix)]
    {
        let socket = if from_service {
            service::socket_path(scope)?
        } else {
            crate::socket::default_path()?
        };
        let online = if managed {
            service::is_running(scope)?
        } else {
            socket.try_exists()?
        };
        if online {
            let result = runtime.block_on(live_settings(
                reqwest::Client::builder().unix_socket(socket),
                "http://localhost".into(),
                None,
            ));
            // An unmanaged daemon can leave its socket behind after a crash.
            let stale = !managed
                && result.as_ref().is_err_and(|err| {
                    err.get_ref()
                        .and_then(|e| e.downcast_ref::<reqwest::Error>())
                        .is_some_and(reqwest::Error::is_connect)
                });
            if !stale {
                return result;
            }
        }
    }
    #[cfg(windows)]
    if managed && service::is_running(scope)? {
        let info = service::runtime(scope)?;
        return runtime.block_on(live_settings(
            reqwest::Client::builder(),
            format!("http://{}", info.listen),
            Some(info.token),
        ));
    }
    if !path.try_exists()? {
        return Ok(ReleaseSettings {
            release_channel: "stable".into(),
            release_source: String::new(),
        });
    }
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(io::Error::other)?;
    ReleaseSettings::read(&db)
        .map_err(|e| io::Error::other(format!("read local release settings: {e}")))
}

fn update_lock(dir: &Path) -> io::Result<fs::File> {
    #[cfg(unix)]
    {
        let lock = fs::File::open(dir)?;
        lock.try_lock()
            .map_err(|e| io::Error::other(format!("lock update directory: {e}")))?;
        Ok(lock)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_DELETE_ON_CLOSE;
        fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .share_mode(0)
            .custom_flags(FILE_FLAG_DELETE_ON_CLOSE)
            .open(dir.join(".mygo-update.lock"))
    }
}

fn installed_version(path: &Path) -> io::Result<String> {
    let mut command = Command::new(path);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
    }
    let output = command.arg("--version").output()?;
    if !output.status.success() {
        return Err(io::Error::other(
            "installed executable failed to report its version",
        ));
    }
    std::str::from_utf8(&output.stdout)
        .ok()
        .and_then(|s| s.trim().strip_prefix("mygo "))
        .map(str::to_owned)
        .ok_or_else(|| io::Error::other("invalid installed version"))
}

#[cfg(target_os = "macos")]
fn extract_dmg_binary(dmg: &Path, dir: &Path) -> io::Result<tempfile::NamedTempFile> {
    struct DetachGuard(PathBuf);
    impl Drop for DetachGuard {
        fn drop(&mut self) {
            let _ = Command::new("hdiutil")
                .args(["detach", "-quiet", "-force"])
                .arg(&self.0)
                .status();
        }
    }

    let mount = tempfile::Builder::new()
        .prefix(".mygo-dmg-")
        .tempdir_in(dir)?;
    let status = Command::new("hdiutil")
        .args([
            "attach",
            "-nobrowse",
            "-readonly",
            "-noverify",
            "-noautoopen",
            "-quiet",
            "-mountpoint",
        ])
        .arg(mount.path())
        .arg(dmg)
        .status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "failed to mount macOS release image ({status})"
        )));
    }
    let _detach = DetachGuard(mount.path().to_path_buf());
    let mut src = fs::File::open(mount.path().join("mygo"))?;
    let mut dst = tempfile::Builder::new()
        .prefix(".mygo-update-")
        .tempfile_in(dir)?;
    io::copy(&mut src, dst.as_file_mut())?;
    Ok(dst)
}

pub fn run(scope: Scope, channel: Option<String>, source: Option<String>) -> io::Result<bool> {
    scope.check()?;
    let target = env!("MYGO_TARGET");
    if !matches!(
        target,
        "x86_64-unknown-linux-gnu"
            | "aarch64-unknown-linux-gnu"
            | "x86_64-apple-darwin"
            | "aarch64-apple-darwin"
            | "x86_64-pc-windows-msvc"
            | "aarch64-pc-windows-msvc"
    ) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("no release asset for {target}"),
        ));
    }
    let asset = if cfg!(target_os = "macos") {
        format!("mygo-{target}.dmg")
    } else {
        format!("mygo-{target}{}", env::consts::EXE_SUFFIX)
    };
    let installed = scope.binary()?;
    let dest = if installed.try_exists()? {
        installed
    } else if scope == Scope::System {
        return Err(io::Error::other("system executable is not installed"));
    } else {
        env::current_exe()?
    };
    let dest = fs::canonicalize(dest)?;
    let dir = dest
        .parent()
        .ok_or_else(|| io::Error::other("executable has no parent directory"))?;
    let _lock = update_lock(dir)?;
    let managed = service::is_installed(scope)?;
    let current = installed_version(&dest)?;
    let channel = override_value(channel, "MYGO_RELEASE_CHANNEL")?;
    let source = override_value(source, "MYGO_RELEASE_SOURCE")?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (channel, source) = match (channel, source) {
        (Some(channel), Some(source)) => (channel, source),
        (channel, source) => {
            let config = settings(&runtime, scope, managed)?;
            (
                channel.unwrap_or(config.release_channel),
                source.unwrap_or(config.release_source),
            )
        }
    };
    check_channel(&channel)?;
    let sources = release_sources(&source)?;
    let downloaded = runtime.block_on(release::download(
        &sources,
        &channel,
        &current,
        &asset,
        dir,
    ))?;
    let Some((version, file)) = downloaded else {
        println!("mygo {current} {}", crate::Style::stdout().good("is up to date"));
        return Ok(false);
    };
    if installed_version(&dest)? != current {
        return Err(io::Error::other(
            "installed version changed during download; retry update",
        ));
    }
    let restart = service::is_installed(scope)? && service::is_running(scope)?;
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::fs::PermissionsExt;
        let extracted = extract_dmg_binary(file.path(), dir)?;
        extracted
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o755))?;
        extracted.as_file().sync_all()?;
        extracted.persist(&dest).map_err(|e| e.error)?;
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        use std::os::unix::fs::PermissionsExt;
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o755))?;
        file.as_file().sync_all()?;
        file.persist(&dest).map_err(|e| e.error)?;
    }
    #[cfg(windows)]
    {
        file.as_file().sync_all()?;
        let temp = file.into_temp_path();
        crate::install::replace_binary(&temp, &dest)?;
        crate::launcher::notify_updated();
    }
    println!("{} mygo {current} to {version} at {}", crate::Style::stdout().good("updated"), dest.display());
    if restart {
        service::run(scope, service::Action::Restart)
            .and_then(|code| {
                if code == ExitCode::SUCCESS {
                    #[cfg(unix)]
                    {
                        service::wait_ready(scope)
                    }
                    #[cfg(windows)]
                    {
                        Ok(())
                    }
                } else {
                    Err(io::Error::other("restart failed"))
                }
            })
            .map_err(|e| {
                io::Error::other(format!(
                    "mygo {version} installed, service restart failed: {e}"
                ))
            })?;
        println!("{}", crate::Style::stdout().good("restarted service"));
    }
    Ok(true)
}
