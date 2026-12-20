use super::{BUNDLE_ID, Temp, home, signing};
use rustix::fs::{CWD, RenameFlags, renameat_with};
use std::{
    fs::{self, Permissions},
    io,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
};
const BIN_NAME: &str = "mygo";
pub fn install() -> io::Result<()> {
    let home = home()?;
    let apps = home.join("Applications");
    fs::create_dir_all(&apps)?;
    let temp = Temp::new(&apps)?;
    let dest = apps.join("MyGo Harness.app");
    let staged = temp.0.join("MyGo Harness.app");
    let contents = staged.join("Contents");
    fs::create_dir_all(contents.join("MacOS"))?;
    fs::create_dir_all(contents.join("Resources"))?;
    fs::write(
        contents.join("Info.plist"),
        info_plist_xml(env!("CARGO_PKG_VERSION")),
    )?;
    fs::write(
        contents.join("Resources/AppIcon.icns"),
        include_bytes!("../../assets/mygo.icns"),
    )?;
    fs::copy(std::env::current_exe()?, contents.join("MacOS/mygo"))?;
    let identity = signing::ensure_local_signing_identity("MyGo Local Signing")?;
    signing::sign_bundle(&staged, &identity)?;
    if dest.try_exists()? {
        if dest.is_symlink() || !dest.join("Contents/MacOS/mygo").is_file() {
            return Err(io::Error::other("unexpected bundle"));
        }
        signing::verify_identity(&dest, &identity)?;
        renameat_with(CWD, &staged, CWD, &dest, RenameFlags::EXCHANGE)?;
    } else {
        fs::rename(&staged, &dest)?
    }
    ensure_cli_symlink(
        &home.join(".local/bin/mygo"),
        &dest.join("Contents/MacOS/mygo"),
    )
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
