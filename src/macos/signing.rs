use crate::{
    install::home,
    macos::{BUNDLE_ID, DEFAULT_SIGNING_IDENTITY},
};
use serde::Serialize;
use std::{
    env,
    fs::{self, OpenOptions},
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

const INTERACTIVE_TIMEOUT: Duration = Duration::from_secs(120);
const QUERY_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Debug, Serialize)]
pub struct SigningInfo {
    pub mode: &'static str,
    pub authority: Option<String>,
    pub persists_across_updates: bool,
    pub designated_requirement: Option<String>,
    pub identity_present: bool,
    pub identity_trusted: bool,
}

#[derive(Clone, Debug, Default)]
pub struct IdentityLookup {
    pub valid_sha1: Option<String>,
    pub any_sha1: Option<String>,
}

struct ZeroizeFile(PathBuf);

impl Drop for ZeroizeFile {
    fn drop(&mut self) {
        if let Ok(meta) = fs::metadata(&self.0)
            && meta.is_file()
            && let Ok(mut file) = OpenOptions::new().write(true).open(&self.0)
        {
            let zeros = vec![0u8; (meta.len() as usize).min(65_536)];
            let _ = file.write_all(&zeros);
            let _ = file.sync_all();
        }
        let _ = fs::remove_file(&self.0);
    }
}

pub fn login_keychain_path() -> io::Result<PathBuf> {
    Ok(home()?.join("Library/Keychains/login.keychain-db"))
}

pub(crate) fn run_with_timeout(mut command: Command, timeout: Duration) -> io::Result<Output> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let deadline = Instant::now() + timeout;
    loop {
        if child.try_wait()?.is_some() {
            return child.wait_with_output();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "timed out waiting for macOS security confirmation on the desktop",
            ));
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn parse_identity_line(line: &str, expected_name: &str) -> Option<String> {
    let trimmed = line.trim();
    let (_, rest) = trimmed.split_once(") ")?;
    let (sha1, rest) = rest.split_once(' ')?;
    if sha1.len() != 40 || !sha1.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let rest = rest.strip_prefix('"')?;
    let (name, _) = rest.split_once('"')?;
    (name == expected_name).then(|| sha1.to_ascii_uppercase())
}

/// Look up a code-signing certificate by Common Name in the user's keychain search list.
pub fn find_identity(name: &str) -> IdentityLookup {
    let mut cmd = Command::new("/usr/bin/security");
    cmd.args(["find-identity", "-p", "codesigning"]);
    let Ok(output) = run_with_timeout(cmd, QUERY_TIMEOUT) else {
        return IdentityLookup::default();
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut lookup = IdentityLookup::default();
    let mut in_valid_section = false;
    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("Valid identities only") {
            in_valid_section = true;
            continue;
        }
        if let Some(sha1) = parse_identity_line(trimmed, name) {
            if in_valid_section && lookup.valid_sha1.is_none() {
                lookup.valid_sha1 = Some(sha1.clone());
            }
            if lookup.any_sha1.is_none() {
                lookup.any_sha1 = Some(sha1);
            }
        }
    }
    lookup
}

pub fn inspect_signing(path: &Path) -> SigningInfo {
    let mut dv = Command::new("/usr/bin/codesign");
    dv.args(["-dvvv"]).arg(path);
    let dv_out = run_with_timeout(dv, QUERY_TIMEOUT).ok();

    let mut dr = Command::new("/usr/bin/codesign");
    dr.args(["-d", "-r-"]).arg(path);
    let dr_out = run_with_timeout(dr, QUERY_TIMEOUT).ok();

    let mut authority: Option<String> = None;
    let mut is_adhoc = false;
    let mut has_signature = false;
    let mut team_id: Option<String> = None;

    if let Some(out) = dv_out
        && out.status.success()
    {
        has_signature = true;
        let text = String::from_utf8_lossy(&out.stderr);
        for line in text.lines() {
            if let Some(val) = line.strip_prefix("Authority=") {
                if authority.is_none() && !val.is_empty() {
                    authority = Some(val.to_owned());
                }
            } else if line == "Signature=adhoc" {
                is_adhoc = true;
            } else if let Some(val) = line.strip_prefix("TeamIdentifier=")
                && val != "not set"
                && !val.is_empty()
            {
                team_id = Some(val.to_owned());
            }
        }
    }

    let designated_requirement = dr_out
        .filter(|o| o.status.success())
        .and_then(|o| {
            let combined = format!(
                "{}\n{}",
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            );
            combined.lines().find_map(|line| {
                line.trim()
                    .strip_prefix("designated => ")
                    .map(str::to_owned)
            })
        });

    let mode = if !has_signature {
        "unsigned"
    } else if is_adhoc || authority.is_none() {
        "adhoc"
    } else if team_id.is_some()
        || authority
            .as_deref()
            .is_some_and(|a| a.starts_with("Developer ID") || a.starts_with("Apple Development"))
    {
        "developer_id"
    } else {
        "self_signed"
    };

    let persists_across_updates = matches!(mode, "self_signed" | "developer_id")
        && designated_requirement
            .as_deref()
            .is_some_and(|req| !req.contains("cdhash"));

    let check_name = authority
        .as_deref()
        .unwrap_or(DEFAULT_SIGNING_IDENTITY);
    let lookup = find_identity(check_name);

    SigningInfo {
        mode,
        authority,
        persists_across_updates,
        designated_requirement,
        identity_present: lookup.any_sha1.is_some(),
        identity_trusted: lookup.valid_sha1.is_some(),
    }
}

fn trust_certificate(cert_pem: &Path, keychain: &Path) -> io::Result<()> {
    let mut cmd = Command::new("/usr/bin/security");
    cmd.args(["add-trusted-cert", "-r", "trustRoot", "-p", "codeSign", "-k"])
        .arg(keychain)
        .arg(cert_pem);
    let output = run_with_timeout(cmd, INTERACTIVE_TIMEOUT)?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        return Err(io::Error::other(if stderr.is_empty() {
            format!("trust local code-signing certificate failed ({})", output.status)
        } else {
            format!("trust local code-signing certificate failed: {stderr}")
        }));
    }
    Ok(())
}

fn export_existing_certificate(name: &str, keychain: &Path, dest: &Path) -> io::Result<()> {
    let mut cmd = Command::new("/usr/bin/security");
    cmd.args(["find-certificate", "-c", name, "-p"]).arg(keychain);
    let output = run_with_timeout(cmd, QUERY_TIMEOUT)?;
    if !output.status.success() || output.stdout.is_empty() {
        return Err(io::Error::other(format!(
            "certificate {name:?} not found in login keychain"
        )));
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(dest)?;
    file.write_all(&output.stdout)?;
    file.sync_all()?;
    Ok(())
}

fn random_hex_passphrase() -> io::Result<String> {
    let mut bytes = [0u8; 24];
    getrandom::fill(&mut bytes).map_err(|e| io::Error::other(format!("random passphrase: {e}")))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// Ensure a local self-signed Code Signing certificate exists and is trusted in `login.keychain-db`.
/// Idempotent: reuses any existing valid identity so TCC grants are never rotated unnecessarily.
pub fn ensure_local_signing_identity(name: &str) -> io::Result<String> {
    if name.is_empty() || name.chars().any(|c| c.is_control() || matches!(c, '\n' | '\r' | '=' | '"')) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid signing identity name",
        ));
    }

    let lookup = find_identity(name);
    if let Some(sha1) = lookup.valid_sha1 {
        return Ok(sha1);
    }

    let keychain = login_keychain_path()?;
    if !keychain.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("login keychain not found at {}", keychain.display()),
        ));
    }

    let tmp_dir = tempfile::Builder::new().prefix(".mygo-sign-").tempdir()?;
    fs::set_permissions(tmp_dir.path(), fs::Permissions::from_mode(0o700))?;

    if lookup.any_sha1.is_some() {
        let cert_path = tmp_dir.path().join("existing.crt.pem");
        let _guard = ZeroizeFile(cert_path.clone());
        export_existing_certificate(name, &keychain, &cert_path)?;
        trust_certificate(&cert_path, &keychain)?;
        return find_identity(name).valid_sha1.ok_or_else(|| {
            io::Error::other(format!(
                "certificate {name:?} is still not trusted for Code Signing"
            ))
        });
    }

    let cnf_path = tmp_dir.path().join("cert.cnf");
    let key_path = tmp_dir.path().join("key.pem");
    let crt_path = tmp_dir.path().join("crt.pem");
    let p12_path = tmp_dir.path().join("identity.p12");

    let _cnf_guard = ZeroizeFile(cnf_path.clone());
    let _key_guard = ZeroizeFile(key_path.clone());
    let _crt_guard = ZeroizeFile(crt_path.clone());
    let _p12_guard = ZeroizeFile(p12_path.clone());

    let cnf = format!(
        "[req]\n\
distinguished_name = dn\n\
x509_extensions = v3_ext\n\
prompt = no\n\
\n\
[dn]\n\
CN = {name}\n\
\n\
[v3_ext]\n\
basicConstraints = critical, CA:false\n\
keyUsage = critical, digitalSignature\n\
extendedKeyUsage = codeSigning\n"
    );
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&cnf_path)?;
        f.write_all(cnf.as_bytes())?;
    }

    // Create 0600 placeholder files before openssl writes secrets.
    let _ = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&key_path)?;
    let _ = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&p12_path)?;

    let mut req = Command::new("/usr/bin/openssl");
    req.args([
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "3650",
        "-config",
    ])
    .arg(&cnf_path)
    .arg("-keyout")
    .arg(&key_path)
    .arg("-out")
    .arg(&crt_path);
    let out = run_with_timeout(req, QUERY_TIMEOUT)?;
    if !out.status.success() {
        return Err(io::Error::other(format!(
            "openssl certificate generation failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }

    let pass = random_hex_passphrase()?;
    let mut p12 = Command::new("/usr/bin/openssl");
    p12.args(["pkcs12", "-export", "-inkey"])
        .arg(&key_path)
        .arg("-in")
        .arg(&crt_path)
        .arg("-out")
        .arg(&p12_path)
        .args(["-name", name, "-passout", "env:MYGO_P12_PASS"])
        .env("MYGO_P12_PASS", &pass);
    let out = run_with_timeout(p12, QUERY_TIMEOUT)?;
    if !out.status.success() {
        return Err(io::Error::other(format!(
            "openssl pkcs12 export failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }

    let mut import = Command::new("/usr/bin/security");
    import
        .arg("import")
        .arg(&p12_path)
        .arg("-k")
        .arg(&keychain)
        .arg("-P")
        .arg(&pass)
        .args([
            "-f",
            "pkcs12",
            "-T",
            "/usr/bin/codesign",
            "-T",
            "/usr/bin/security",
        ]);
    let out = run_with_timeout(import, INTERACTIVE_TIMEOUT)?;
    if !out.status.success() {
        return Err(io::Error::other(format!(
            "import signing certificate into login keychain failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }

    trust_certificate(&crt_path, &keychain)?;

    find_identity(name).valid_sha1.ok_or_else(|| {
        io::Error::other(format!(
            "local signing certificate {name:?} was created but is not trusted for Code Signing"
        ))
    })
}

/// Sign `bundle_path` with `identity` (SHA-1 or Common Name), or ad-hoc when `None`.
pub fn sign_bundle(bundle_path: &Path, identity: Option<&str>) -> io::Result<()> {
    let target_identity = identity.unwrap_or("-");
    let mut cmd = Command::new("/usr/bin/codesign");
    cmd.args([
        "--force",
        "--deep",
        "--sign",
        target_identity,
        "--identifier",
        BUNDLE_ID,
    ])
    .arg(bundle_path);
    let out = run_with_timeout(cmd, INTERACTIVE_TIMEOUT)?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        return Err(io::Error::other(if stderr.is_empty() {
            format!("codesign failed ({})", out.status)
        } else {
            format!("codesign failed: {stderr}")
        }));
    }

    let mut verify = Command::new("/usr/bin/codesign");
    verify.args(["--verify", "--strict"]).arg(bundle_path);
    let out = run_with_timeout(verify, QUERY_TIMEOUT)?;
    if !out.status.success() {
        return Err(io::Error::other(format!(
            "codesign verification failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(())
}

/// Resolve which signing identity should be used during `mygo update`.
/// Never silently downgrades a previously certificate-signed bundle back to ad-hoc.
pub fn resolve_update_identity(existing_bundle: &Path) -> io::Result<Option<String>> {
    if let Ok(explicit) = env::var("MYGO_CODESIGN_IDENTITY") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            let lookup = find_identity(trimmed);
            return lookup
                .valid_sha1
                .map(Some)
                .ok_or_else(|| {
                    io::Error::other(format!(
                        "MYGO_CODESIGN_IDENTITY={trimmed:?} was not found or is not trusted in keychain"
                    ))
                });
        }
    }
    if existing_bundle.try_exists().unwrap_or(false) {
        let info = inspect_signing(existing_bundle);
        if matches!(info.mode, "self_signed" | "developer_id") {
            let authority = info.authority.ok_or_else(|| {
                io::Error::other("installed MyGo Harness.app is signed but has no Authority name")
            })?;
            let lookup = find_identity(&authority);
            return lookup.valid_sha1.map(Some).ok_or_else(|| {
                io::Error::other(format!(
                    "cannot preserve macOS permissions: signing certificate {authority:?} is missing, locked, or untrusted in login keychain. Unlock keychain or run 'mygo permissions' locally."
                ))
            });
        }
    }
    Ok(find_identity(DEFAULT_SIGNING_IDENTITY).valid_sha1)
}
