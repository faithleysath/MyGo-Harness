pub mod config;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
pub(crate) mod release;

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
pub fn parse(args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut args = crate::CliArgs::new(args);
    let mut scope = Scope::User;
    let mut channel = None;
    let mut source = None;
    while let Some((flag, inline)) = args.next_flag()? {
        match flag.as_str() {
            "-h" | "--help" if inline.is_none() => {
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            #[cfg(unix)]
            "--system" if inline.is_none() && scope == Scope::User => scope = Scope::System,
            "--source" if source.is_none() => source = Some(args.take_str(inline, &flag)?),
            "--channel" if channel.is_none() => {
                let value = args.take_str(inline, &flag)?;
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

fn is_sqlite_locked(err: &rusqlite::Error) -> bool {
    matches!(
        err.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    )
}

fn read_settings_sqlite(path: &Path) -> Result<ReleaseSettings, rusqlite::Error> {
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    // The rusqlite busy_timeout helper requires a newer SQLite than macOS ships.
    let _ = db.execute_batch("PRAGMA busy_timeout = 1000");
    ReleaseSettings::read(&db)
}

fn settings(scope: Scope, managed: bool) -> io::Result<ReleaseSettings> {
    let service_db = service::data_dir(scope)?.join("mygo.sqlite3");
    #[cfg(unix)]
    let is_system = scope == Scope::System;
    #[cfg(not(unix))]
    let is_system = false;
    let use_service_db = managed || is_system || service_db.try_exists()?;
    if use_service_db && let Ok(Some(live)) = service::query_release_settings(scope) {
        return Ok(live);
    }
    let path = if use_service_db {
        service_db
    } else {
        PathBuf::from("mygo.sqlite3")
    };
    if !path.try_exists()? {
        return Ok(ReleaseSettings {
            release_channel: "stable".into(),
            release_source: String::new(),
        });
    }
    match read_settings_sqlite(&path) {
        Ok(cfg) => Ok(cfg),
        Err(err) if is_sqlite_locked(&err) => {
            #[cfg(unix)]
            if !use_service_db
                && scope == Scope::User
                && let Ok(sock) = crate::socket::default_path()
                && let Ok(Some(live)) = crate::socket::query_json(&sock, "/settings/release")
            {
                return Ok(live);
            }
            if use_service_db && let Ok(Some(live)) = service::query_release_settings(scope) {
                return Ok(live);
            }
            Err(io::Error::other(
                "read local release settings: database is locked by a running daemon (pass --channel and --source, or update from WebUI)",
            ))
        }
        Err(err) => Err(io::Error::other(format!(
            "read local release settings: {err}"
        ))),
    }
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

#[cfg(target_os = "linux")]
fn extract_tar_gz_binary(archive: &Path, dir: &Path) -> io::Result<tempfile::NamedTempFile> {
    let archive_name = archive
        .file_name()
        .ok_or_else(|| io::Error::other("downloaded archive has no file name"))?;
    let extract = tempfile::Builder::new()
        .prefix(".mygo-tar-")
        .tempdir_in(dir)?;
    let extract_name = extract
        .path()
        .file_name()
        .ok_or_else(|| io::Error::other("extract directory has no file name"))?;
    let status = Command::new("tar")
        .current_dir(dir)
        .args(["-xzf"])
        .arg(archive_name)
        .arg("-C")
        .arg(extract_name)
        .arg("mygo")
        .status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "failed to extract Linux release archive ({status})"
        )));
    }
    let path = extract.path().join("mygo");
    if !fs::symlink_metadata(&path)?.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "release archive did not contain a regular mygo binary",
        ));
    }
    let mut src = fs::File::open(&path)?;
    let mut dst = tempfile::Builder::new()
        .prefix(".mygo-update-")
        .tempfile_in(dir)?;
    io::copy(&mut src, dst.as_file_mut())?;
    Ok(dst)
}

#[cfg(windows)]
fn extract_zip_binary(archive: &Path, dir: &Path) -> io::Result<tempfile::NamedTempFile> {
    use std::os::windows::process::CommandExt;
    let archive_name = archive
        .file_name()
        .ok_or_else(|| io::Error::other("downloaded archive has no file name"))?;
    let sys_root = env::var_os("SystemRoot")
        .or_else(|| env::var_os("WINDIR"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(r"C:\Windows"));
    let tar = sys_root.join("System32").join("tar.exe");
    let extract = tempfile::Builder::new()
        .prefix(".mygo-zip-")
        .tempdir_in(dir)?;
    let extract_name = extract
        .path()
        .file_name()
        .ok_or_else(|| io::Error::other("extract directory has no file name"))?;
    let mut command = Command::new(&tar);
    command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
    let status = command
        .current_dir(dir)
        .args(["-xf"])
        .arg(archive_name)
        .arg("-C")
        .arg(extract_name)
        .arg("mygo.exe")
        .status()
        .map_err(|err| {
            if err.kind() == io::ErrorKind::NotFound {
                io::Error::other(
                    "Windows System32\\tar.exe is required to extract release .zip archives",
                )
            } else {
                err
            }
        })?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "failed to extract Windows release archive ({status})"
        )));
    }
    let path = extract.path().join("mygo.exe");
    if !fs::symlink_metadata(&path)?.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "release archive did not contain a regular mygo.exe binary",
        ));
    }
    let mut src = fs::File::open(&path)?;
    let mut dst = tempfile::Builder::new()
        .prefix(".mygo-update-")
        .tempfile_in(dir)?;
    io::copy(&mut src, dst.as_file_mut())?;
    Ok(dst)
}

pub(crate) fn work_dir(dest: &Path) -> io::Result<PathBuf> {
    #[cfg(target_os = "macos")]
    if let Some(bundle) = crate::macos::bundle::app_bundle_from_executable(dest) {
        return bundle
            .parent()
            .map(Path::to_path_buf)
            .ok_or_else(|| io::Error::other("app bundle has no parent directory"));
    }
    dest.parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| io::Error::other("executable has no parent directory"))
}

fn install_extracted_binary(
    dest: &Path,
    dir: &Path,
    version: &str,
    file: tempfile::NamedTempFile,
) -> io::Result<()> {
    let archive = file.into_temp_path();
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::fs::PermissionsExt;
        let extracted = extract_dmg_binary(&archive, dir)?;
        extracted
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o755))?;
        extracted.as_file().sync_all()?;
        if let Some(bundle) = crate::macos::bundle::app_bundle_from_executable(dest) {
            let scope = if crate::macos::bundle::app_bundle_path(Scope::System)
                .is_ok_and(|p| p == bundle)
            {
                Scope::System
            } else {
                Scope::User
            };
            crate::macos::bundle::install_bundle_from_binary(
                scope,
                extracted.path(),
                version,
                crate::macos::bundle::BundleSignPolicy::UpdatePreserve,
            )?;
        } else {
            extracted.persist(dest).map_err(|e| e.error)?;
        }
    }
    #[cfg(target_os = "linux")]
    {
        let _ = version;
        use std::os::unix::fs::PermissionsExt;
        let extracted = extract_tar_gz_binary(&archive, dir)?;
        extracted
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o755))?;
        extracted.as_file().sync_all()?;
        extracted.persist(dest).map_err(|e| e.error)?;
    }
    #[cfg(windows)]
    {
        let _ = version;
        let extracted = extract_zip_binary(&archive, dir)?;
        extracted.as_file().sync_all()?;
        let temp = extracted.into_temp_path();
        crate::install::replace_binary(&temp, dest)?;
        crate::launcher::notify_updated();
    }
    Ok(())
}

pub(crate) fn platform_asset() -> io::Result<String> {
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
    if cfg!(target_os = "macos") {
        Ok(format!("mygo-{target}.dmg"))
    } else if cfg!(target_os = "linux") {
        Ok(format!("mygo-{target}.tar.gz"))
    } else {
        Ok(format!("mygo-{target}.zip"))
    }
}

pub(crate) fn resolve_target_binary(scope: Option<Scope>) -> io::Result<PathBuf> {
    let dest = if let Some(scope) = scope {
        let installed = scope.binary()?;
        #[cfg(unix)]
        let is_system = scope == Scope::System;
        #[cfg(not(unix))]
        let is_system = false;
        if installed.try_exists()? {
            installed
        } else if is_system {
            return Err(io::Error::other("system executable is not installed"));
        } else {
            env::current_exe()?
        }
    } else {
        let installed = Scope::User.binary().ok();
        let current = env::current_exe()?;
        #[cfg(unix)]
        {
            if let Some(installed) = installed
                && installed.try_exists().unwrap_or(false)
                && crate::install::same_file(&current, &installed).unwrap_or(false)
            {
                installed
            } else {
                current
            }
        }
        #[cfg(not(unix))]
        {
            let _ = installed;
            current
        }
    };
    fs::canonicalize(dest)
}

pub(crate) fn effective_release_config(
    saved: ReleaseSettings,
) -> io::Result<(String, String)> {
    let channel = override_value(None, "MYGO_RELEASE_CHANNEL")?.unwrap_or(saved.release_channel);
    let source = override_value(None, "MYGO_RELEASE_SOURCE")?.unwrap_or(saved.release_source);
    check_channel(&channel)?;
    Ok((channel, source))
}

pub(crate) fn install_downloaded_binary(
    dest: &Path,
    expected_current: &str,
    new_version: &str,
    file: tempfile::NamedTempFile,
) -> io::Result<()> {
    let dir = work_dir(dest)?;
    let _lock = update_lock(&dir)?;
    if installed_version(dest)? != expected_current {
        return Err(io::Error::other(
            "installed version changed during download; retry update",
        ));
    }
    install_extracted_binary(dest, &dir, new_version, file)?;
    Ok(())
}

pub(crate) fn probe_installed_version(dest: &Path) -> io::Result<String> {
    installed_version(dest)
}

pub fn run(scope: Scope, channel: Option<String>, source: Option<String>) -> io::Result<bool> {
    scope.check()?;
    let asset = platform_asset()?;
    let dest = resolve_target_binary(Some(scope))?;
    let dir = work_dir(&dest)?;
    let _lock = update_lock(&dir)?;
    let managed = service::is_installed(scope)?;
    let current = installed_version(&dest)?;
    let channel = override_value(channel, "MYGO_RELEASE_CHANNEL")?;
    let source = override_value(source, "MYGO_RELEASE_SOURCE")?;
    let (channel, source) = match (channel, source) {
        (Some(channel), Some(source)) => (channel, source),
        (channel, source) => {
            let config = settings(scope, managed)?;
            (
                channel.unwrap_or(config.release_channel),
                source.unwrap_or(config.release_source),
            )
        }
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    check_channel(&channel)?;
    let sources = release_sources(&source)?;
    let downloaded = runtime.block_on(release::download(
        &sources,
        &channel,
        &current,
        &asset,
        &dir,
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
    install_extracted_binary(&dest, &dir, &version, file)?;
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
