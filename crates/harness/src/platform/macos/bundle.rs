use crate::BIN_NAME;
use crate::platform::{
    install::{Scope, home},
    macos::{
        APP_NAME, BUNDLE_ID, DEFAULT_SIGNING_IDENTITY,
        signing::{self, SigningInfo},
    },
};
use rustix::fs::{CWD, RenameFlags, renameat_with};
use serde::Serialize;
use std::{
    env,
    fs::{self, File, Permissions},
    io::{self, Write},
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

const APP_ICON_ICNS: &[u8] = include_bytes!("../../../assets/mygo.icns");

#[derive(Clone, Debug, Serialize)]
pub struct BundleInfo {
    pub installed_as_app: bool,
    pub bundle_path: Option<String>,
    pub expected_bundle_path: Option<String>,
    pub bundle_id: &'static str,
    pub executable_path: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BundleSignPolicy {
    /// Used by `mygo install`: auto-create/trust local self-signing on User scope,
    /// falling back cleanly to ad-hoc with a warning if desktop confirmation is unavailable.
    InstallEnsureLocal,
    /// Used by `mygo update`: strictly preserve any existing certificate signature
    /// (aborting on signing failure instead of silently downgrading to ad-hoc).
    UpdatePreserve,
    /// Explicit signing with a required identity (used by `setup-signing`).
    RequireLocalSigning,
}

#[derive(Debug)]
pub struct BundleInstallOutcome {
    pub bundle: PathBuf,
    pub symlink: PathBuf,
    pub signing: SigningInfo,
    pub signing_warning: Option<String>,
}

pub fn apps_dir(scope: Scope) -> io::Result<PathBuf> {
    Ok(match scope {
        Scope::User => home()?.join("Applications"),
        Scope::System => PathBuf::from("/Applications"),
    })
}

pub fn app_bundle_path(scope: Scope) -> io::Result<PathBuf> {
    Ok(apps_dir(scope)?.join(APP_NAME))
}

pub fn bundle_executable_path(scope: Scope) -> io::Result<PathBuf> {
    Ok(app_bundle_path(scope)?
        .join("Contents/MacOS")
        .join(BIN_NAME))
}

pub fn cli_symlink_path(scope: Scope) -> io::Result<PathBuf> {
    Ok(match scope {
        Scope::User => home()?.join(".local/bin"),
        Scope::System => PathBuf::from("/usr/local/bin"),
    }
    .join(BIN_NAME))
}

/// Detect the `.app` root if `exe` lives at `<Something>.app/Contents/MacOS/<bin>`.
pub fn app_bundle_from_executable(exe: &Path) -> Option<PathBuf> {
    let macos_dir = exe.parent()?;
    if macos_dir.file_name()? != "MacOS" {
        return None;
    }
    let contents_dir = macos_dir.parent()?;
    if contents_dir.file_name()? != "Contents" {
        return None;
    }
    let bundle = contents_dir.parent()?;
    let name = bundle.file_name()?.to_str()?;
    name.ends_with(".app").then(|| bundle.to_path_buf())
}

pub fn current_bundle_info(scope: Option<Scope>) -> BundleInfo {
    let exe = env::current_exe()
        .and_then(fs::canonicalize)
        .or_else(|_| env::current_exe())
        .unwrap_or_default();
    let bundle = app_bundle_from_executable(&exe);
    let expected = app_bundle_path(scope.unwrap_or(Scope::User))
        .ok()
        .map(|p| p.display().to_string());
    BundleInfo {
        installed_as_app: bundle.is_some(),
        bundle_path: bundle.map(|p| p.display().to_string()),
        expected_bundle_path: expected,
        bundle_id: BUNDLE_ID,
        executable_path: exe.display().to_string(),
    }
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn short_version(version: &str) -> &str {
    version
        .split_once('+')
        .map_or(version, |(v, _)| v)
        .split_once('-')
        .map_or_else(
            || version.split_once('+').map_or(version, |(v, _)| v),
            |(v, _)| v,
        )
}

pub fn info_plist_xml(version: &str) -> String {
    let short = xml_escape(short_version(version));
    let full = xml_escape(version);
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key>
  <string>en</string>
  <key>CFBundleDisplayName</key>
  <string>MyGo Harness</string>
  <key>CFBundleExecutable</key>
  <string>{BIN_NAME}</string>
  <key>CFBundleIconFile</key>
  <string>AppIcon</string>
  <key>CFBundleIdentifier</key>
  <string>{BUNDLE_ID}</string>
  <key>CFBundleInfoDictionaryVersion</key>
  <string>6.0</string>
  <key>CFBundleName</key>
  <string>MyGo Harness</string>
  <key>CFBundlePackageType</key>
  <string>APPL</string>
  <key>CFBundleShortVersionString</key>
  <string>{short}</string>
  <key>CFBundleVersion</key>
  <string>{full}</string>
  <key>LSMinimumSystemVersion</key>
  <string>13.0</string>
  <key>LSUIElement</key>
  <true/>
  <key>NSAppleEventsUsageDescription</key>
  <string>MyGo Harness uses Automation to control apps on your Mac when running agent tasks.</string>
  <key>NSLocalNetworkUsageDescription</key>
  <string>MyGo Harness uses the local network to connect directly with peer nodes and local services.</string>
  <key>NSDesktopFolderUsageDescription</key>
  <string>MyGo Harness accesses the Desktop folder when agent tasks read or write files there.</string>
  <key>NSDocumentsFolderUsageDescription</key>
  <string>MyGo Harness accesses the Documents folder when agent tasks read or write files there.</string>
  <key>NSDownloadsFolderUsageDescription</key>
  <string>MyGo Harness accesses the Downloads folder when agent tasks read or write files there.</string>
  <key>NSNetworkVolumesUsageDescription</key>
  <string>MyGo Harness accesses mounted network volumes when agent tasks work with files there.</string>
  <key>NSRemovableVolumesUsageDescription</key>
  <string>MyGo Harness accesses removable volumes when agent tasks work with files there.</string>
</dict>
</plist>
"#
    )
}

fn ensure_cli_symlink(link: &Path, target: &Path) -> io::Result<()> {
    let parent = link
        .parent()
        .ok_or_else(|| io::Error::other("CLI symlink path has no parent directory"))?;
    if !parent.try_exists()? {
        fs::create_dir_all(parent)?;
        fs::set_permissions(parent, Permissions::from_mode(0o755))?;
    }
    let mut attempt = 0u32;
    let tmp = loop {
        let candidate = parent.join(format!(".mygo.link.{}.{attempt}.tmp", std::process::id()));
        match symlink(target, &candidate) {
            Ok(()) => break candidate,
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => attempt += 1,
            Err(err) => return Err(err),
        }
    };
    if let Err(err) = fs::rename(&tmp, link) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

fn atomic_swap_bundle(staged: &Path, dest: &Path, keep_prev: Option<&Path>) -> io::Result<()> {
    if dest.try_exists()? {
        renameat_with(CWD, staged, CWD, dest, RenameFlags::EXCHANGE)?;
        // `staged` now points to the previous bundle directory.
        if let Some(prev) = keep_prev {
            let _ = fs::remove_dir_all(prev);
            fs::rename(staged, prev)?;
        } else {
            let _ = fs::remove_dir_all(staged);
        }
    } else {
        fs::rename(staged, dest)?;
    }
    Ok(())
}

/// Atomically swap a previously saved `.app` bundle backup back into place.
pub fn restore_bundle_backup(bundle: &Path, prev: &Path) -> io::Result<()> {
    if !prev.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("previous app bundle backup missing at {}", prev.display()),
        ));
    }
    if bundle.try_exists()? {
        renameat_with(CWD, prev, CWD, bundle, RenameFlags::EXCHANGE)?;
        let _ = fs::remove_dir_all(prev);
    } else {
        fs::rename(prev, bundle)?;
    }
    let _ = Command::new("/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister")
        .arg("-f")
        .arg(bundle)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    Ok(())
}

/// Build, sign, verify, and atomically install `MyGo.app` + `~/.local/bin/mygo` symlink.
pub fn install_bundle_from_binary(
    scope: Scope,
    src_binary: &Path,
    version: &str,
    policy: BundleSignPolicy,
) -> io::Result<BundleInstallOutcome> {
    install_bundle_from_binary_with_options(scope, src_binary, version, policy, None, None)
}

pub type StagedVerifier<'a> = &'a dyn Fn(&Path) -> io::Result<()>;

/// Variant for self-updates that verifies the signed staged executable before swap and optionally
/// preserves the previous `.app` bundle at `keep_prev` for automatic rollback.
pub fn install_bundle_from_binary_with_options(
    scope: Scope,
    src_binary: &Path,
    version: &str,
    policy: BundleSignPolicy,
    keep_prev: Option<&Path>,
    verify_staged: Option<StagedVerifier<'_>>,
) -> io::Result<BundleInstallOutcome> {
    let apps = apps_dir(scope)?;
    if !apps.try_exists()? {
        fs::create_dir_all(&apps)?;
        fs::set_permissions(&apps, Permissions::from_mode(0o755))?;
    }
    let dest = app_bundle_path(scope)?;
    let link = cli_symlink_path(scope)?;

    let mut signing_warning = None;
    let identity: Option<String> = match (scope, policy) {
        (Scope::System, BundleSignPolicy::InstallEnsureLocal) => {
            if let Ok(id) = env::var("MYGO_CODESIGN_IDENTITY")
                && !id.trim().is_empty()
            {
                Some(id.trim().to_owned())
            } else {
                None
            }
        }
        (Scope::User, BundleSignPolicy::InstallEnsureLocal) => {
            if let Ok(explicit) = env::var("MYGO_CODESIGN_IDENTITY")
                && !explicit.trim().is_empty()
            {
                let trimmed = explicit.trim();
                signing::find_identity(trimmed)
                    .valid_sha1
                    .ok_or_else(|| {
                        io::Error::other(format!(
                            "MYGO_CODESIGN_IDENTITY={trimmed:?} was not found or is not trusted"
                        ))
                    })?
                    .into()
            } else if dest.try_exists().unwrap_or(false)
                && let info = signing::inspect_signing(&dest)
                && matches!(info.mode, "self_signed" | "developer_id")
                && let Some(auth) = info.authority
                && let Some(sha1) = signing::find_identity(&auth).valid_sha1
            {
                Some(sha1)
            } else {
                match signing::ensure_local_signing_identity(DEFAULT_SIGNING_IDENTITY) {
                    Ok(sha1) => Some(sha1),
                    Err(err) => {
                        signing_warning = Some(format!(
                            "local self-signing skipped ({err}); installed with ad-hoc signature. Run 'mygo permissions' or enable signing in WebUI later so permissions persist across updates."
                        ));
                        None
                    }
                }
            }
        }
        (_, BundleSignPolicy::UpdatePreserve) => signing::resolve_update_identity(&dest)?,
        (Scope::User, BundleSignPolicy::RequireLocalSigning) => Some(
            signing::ensure_local_signing_identity(DEFAULT_SIGNING_IDENTITY)?,
        ),
        (Scope::System, BundleSignPolicy::RequireLocalSigning) => {
            return Err(io::Error::other(
                "local self-signing is only supported for user-scope services (LaunchAgent)",
            ));
        }
    };

    let stage_parent = tempfile::Builder::new()
        .prefix(".MyGo-stage-")
        .tempdir_in(&apps)?;
    let staged_app = stage_parent.path().join(APP_NAME);
    let contents = staged_app.join("Contents");
    let macos_dir = contents.join("MacOS");
    let resources_dir = contents.join("Resources");
    fs::create_dir_all(&macos_dir)?;
    fs::create_dir_all(&resources_dir)?;

    let staged_bin = macos_dir.join(BIN_NAME);
    {
        let mut src = File::open(src_binary)?;
        let mut dst = File::create(&staged_bin)?;
        io::copy(&mut src, &mut dst)?;
        dst.set_permissions(Permissions::from_mode(0o755))?;
        dst.sync_all()?;
    }

    let icon_path = resources_dir.join("AppIcon.icns");
    {
        let mut icon = File::create(&icon_path)?;
        icon.write_all(APP_ICON_ICNS)?;
        icon.set_permissions(Permissions::from_mode(0o644))?;
        icon.sync_all()?;
    }

    let plist_path = contents.join("Info.plist");
    {
        let mut plist = File::create(&plist_path)?;
        plist.write_all(info_plist_xml(version).as_bytes())?;
        plist.set_permissions(Permissions::from_mode(0o644))?;
        plist.sync_all()?;
    }

    if let Err(err) = signing::sign_bundle(&staged_app, identity.as_deref()) {
        if matches!(policy, BundleSignPolicy::InstallEnsureLocal) && identity.is_some() {
            signing_warning = Some(format!(
                "local self-signing could not sign {APP_NAME} ({err}); falling back to ad-hoc signature. Run 'mygo permissions' or enable signing in WebUI later."
            ));
            signing::sign_bundle(&staged_app, None)?;
        } else {
            return Err(err);
        }
    }

    if let Some(verify) = verify_staged {
        verify(&staged_bin)?;
    }

    // Move staged bundle alongside `dest` in `apps` so `renameat_with(EXCHANGE)` stays atomic.
    let sibling_stage = apps.join(format!(".MyGo-Harness.app.{}.tmp", std::process::id()));
    let _ = fs::remove_dir_all(&sibling_stage);
    fs::rename(&staged_app, &sibling_stage)?;
    if let Err(err) = atomic_swap_bundle(&sibling_stage, &dest, keep_prev) {
        let _ = fs::remove_dir_all(&sibling_stage);
        return Err(err);
    }

    let executable = dest.join("Contents/MacOS").join(BIN_NAME);
    ensure_cli_symlink(&link, &executable)?;
    let _ = Command::new("/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister")
        .arg("-f")
        .arg(&dest)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let signing = signing::inspect_signing(&dest);

    Ok(BundleInstallOutcome {
        bundle: dest,
        symlink: link,
        signing,
        signing_warning,
    })
}

pub fn remove_bundle_and_symlink(scope: Scope) -> io::Result<()> {
    let link = cli_symlink_path(scope)?;
    let bundle = app_bundle_path(scope)?;
    let mut removed_any = false;
    match fs::remove_file(&link) {
        Ok(()) => {
            println!("removed {}", link.display());
            removed_any = true;
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => (),
        Err(err) => return Err(err),
    }
    match fs::remove_dir_all(&bundle) {
        Ok(()) => {
            println!("removed {}", bundle.display());
            removed_any = true;
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => (),
        Err(err) => return Err(err),
    }
    if !removed_any {
        println!("mygo is not installed at {}", bundle.display());
    }
    Ok(())
}

pub fn reveal_in_finder(path: &Path) -> io::Result<()> {
    let status = Command::new("/usr/bin/open")
        .arg("-R")
        .arg(path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "open -R {} exited with {status}",
            path.display()
        )));
    }
    Ok(())
}
