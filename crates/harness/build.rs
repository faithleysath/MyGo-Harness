use mygo_build_tools::{minify_json, write_lz4};
use std::{env, path::Path, process::Command};

const PACKAGE_ROOT: &str = env!("CARGO_MANIFEST_DIR");

fn repo_root() -> &'static Path {
    Path::new(PACKAGE_ROOT)
        .ancestors()
        .nth(2)
        .expect("crates/harness")
}

fn git(args: &[&str]) -> Option<String> {
    let result = Command::new("git")
        .current_dir(repo_root())
        .arg("--no-optional-locks")
        .args(args)
        .output()
        .ok()?;
    result
        .status
        .success()
        .then(|| String::from_utf8(result.stdout).ok())?
}

fn watch_git_path(name: &str) {
    if let Some(path) = git(&["rev-parse", "--path-format=absolute", "--git-path", name]) {
        let path = Path::new(path.trim_end());
        if path.exists() {
            println!("cargo::rerun-if-changed={}", path.display());
        } else if name.starts_with("refs/") {
            // A packed branch becomes a loose ref on the next commit.
            if let Some(parent) = path.ancestors().find(|p| p.is_dir()) {
                println!("cargo::rerun-if-changed={}", parent.display());
            }
        }
    }
}

fn utc_date(seconds: i64) -> String {
    // Howard Hinnant's civil_from_days, with March as the first month of a year.
    let days = seconds.div_euclid(86400) + 719468;
    let era = days.div_euclid(146097);
    let day = days.rem_euclid(146097);
    let year = (day - day / 1460 + day / 36524 - day / 146096) / 365;
    let doy = day - (365 * year + year / 4 - year / 100);
    let month = (5 * doy + 2) / 153;
    let dom = doy - (153 * month + 2) / 5 + 1;
    let year = era * 400 + year + i64::from(month >= 10);
    let month = (month + 2) % 12 + 1;
    format!("{year:04}{month:02}{dom:02}")
}

fn git_build() -> Option<String> {
    if git(&["rev-parse", "--is-inside-work-tree"])?.trim() != "true" {
        return None;
    }
    for name in ["HEAD", "index", "packed-refs"] {
        watch_git_path(name);
    }
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watch_git_path(branch.trim_end());
    }
    println!("cargo::rerun-if-changed=src");
    // Include edits to tracked scripts and docs in the dirty flag too.
    let package = Path::new(PACKAGE_ROOT);
    let src = package.join("src");
    let build = package.join("build.rs");
    for path in git(&["ls-files", "-z"])?.split_terminator('\0') {
        let path = repo_root().join(path);
        if !path.starts_with(&src) && path != build && path.exists() {
            println!("cargo::rerun-if-changed={}", path.display());
        }
    }
    let commit = git(&["show", "-s", "--abbrev=7", "--format=%ct %h", "HEAD"])?;
    let (seconds, sha) = commit.trim().split_once(' ')?;
    let date = utc_date(seconds.parse().ok()?);
    let dirty = git(&["status", "--porcelain", "--untracked-files=no"])?;
    // A file moved back into place can retain an old mtime. While a tracked file
    // is missing, keep Cargo checking via a deliberately absent path in OUT_DIR.
    if dirty
        .lines()
        .any(|line| line.as_bytes().get(1) == Some(&b'D'))
    {
        let out = env::var_os("OUT_DIR").expect("Cargo OUT_DIR");
        let missing = Path::new(&out).join("missing-tracked-file");
        println!("cargo::rerun-if-changed={}", missing.display());
    }
    Some(format!(
        "{date}.{}{}",
        sha.get(..7)?,
        if dirty.is_empty() { "" } else { ".dirty" }
    ))
}

fn ensure_webui() {
    println!("cargo::rerun-if-env-changed=MYGO_WEBUI_PREBUILT");
    let outputs = [
        Path::new("src/webui/index.html"),
        Path::new("src/webui/app.js.gz"),
        Path::new("src/webui/app.css.gz"),
    ];
    let all_present = outputs.iter().all(|p| p.is_file());
    if env::var("MYGO_WEBUI_PREBUILT").as_deref() == Ok("1") {
        assert!(
            all_present,
            "MYGO_WEBUI_PREBUILT=1 is set but crates/harness/src/webui/ artifacts are missing"
        );
        for p in outputs {
            println!("cargo::rerun-if-changed={}", p.display());
        }
        return;
    }

    let web = repo_root().join("web");
    let mut latest_src = None;
    for file in ["build.mjs", "package.json", "tsconfig.json"] {
        let path = web.join(file);
        println!("cargo::rerun-if-changed={}", path.display());
        if let Ok(mtime) = std::fs::metadata(path).and_then(|m| m.modified()) {
            latest_src = Some(latest_src.map_or(mtime, |cur| std::cmp::max(cur, mtime)));
        }
    }
    let mut stack = vec![web.join("src")];
    while let Some(dir) = stack.pop() {
        println!("cargo::rerun-if-changed={}", dir.display());
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else {
                    println!("cargo::rerun-if-changed={}", path.display());
                    if let Ok(mtime) = entry.metadata().and_then(|m| m.modified()) {
                        latest_src =
                            Some(latest_src.map_or(mtime, |cur| std::cmp::max(cur, mtime)));
                    }
                }
            }
        }
    }

    let oldest_out = outputs
        .iter()
        .filter_map(|p| std::fs::metadata(p).and_then(|m| m.modified()).ok())
        .min();
    let needs_build =
        !all_present || matches!((latest_src, oldest_out), (Some(src), Some(out)) if src > out);
    if !needs_build {
        return;
    }

    if !web.join("node_modules").is_dir() {
        let install = Command::new("bun")
            .args(["install", "--frozen-lockfile"])
            .current_dir(&web)
            .status();
        match install {
            Ok(status) if status.success() => {}
            Ok(status) => panic!("bun install failed in web/: {status}"),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                panic!(
                    "WebUI assets are missing or outdated in crates/harness/src/webui/. Install Bun and run 'cd web && bun install && bun run build' from the repository root"
                );
            }
            Err(err) => panic!("starting bun install: {err}"),
        }
    }

    let build = Command::new("bun")
        .args(["run", "build"])
        .current_dir(&web)
        .status();
    match build {
        Ok(status) if status.success() => {}
        Ok(status) => panic!("bun run build failed in web/: {status}"),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            panic!(
                "WebUI assets are missing or outdated in crates/harness/src/webui/. Install Bun and run 'cd web && bun install && bun run build' from the repository root"
            );
        }
        Err(err) => panic!("starting bun run build: {err}"),
    }
}

fn embed_static_text() {
    let out = env::var_os("OUT_DIR").expect("Cargo OUT_DIR");
    let out_dir = Path::new(&out);

    println!("cargo::rerun-if-changed=src/openapi.json");
    let openapi = std::fs::read_to_string("src/openapi.json").expect("read src/openapi.json");
    write_lz4(
        &out_dir.join("openapi.json.lz4"),
        minify_json(&openapi).as_bytes(),
    );

    let changelog = repo_root().join("CHANGELOG.md");
    println!("cargo::rerun-if-changed={}", changelog.display());
    let changelog = std::fs::read(changelog).expect("read CHANGELOG.md");
    write_lz4(&out_dir.join("CHANGELOG.md.lz4"), &changelog);
}

fn main() {
    ensure_webui();
    embed_static_text();
    println!("cargo::rerun-if-env-changed=MYGO_RELEASE_SOURCE");
    let source = env::var("MYGO_RELEASE_SOURCE")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| {
            "https://mygo.isok.dev/releases/releases.json,faithleysath/MyGo-Harness".into()
        });
    assert!(
        !source
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '\\'),
        "invalid MYGO_RELEASE_SOURCE"
    );
    println!("cargo::rustc-env=MYGO_DEFAULT_RELEASE_SOURCE={source}");
    println!(
        "cargo::rustc-env=MYGO_TARGET={}",
        env::var("TARGET").unwrap()
    );
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-env-changed=MYGO_BUILD");
    println!("cargo::rerun-if-env-changed=MYGO_RELEASE_VERSION");
    let mut version = match env::var("MYGO_RELEASE_VERSION") {
        Ok(tag) => {
            let parsed = semver::Version::parse(tag.strip_prefix('v').unwrap_or(&tag))
                .expect("MYGO_RELEASE_VERSION must be a semantic release version");
            assert!(parsed.build.is_empty(), "use MYGO_BUILD for build metadata");
            parsed.to_string()
        }
        Err(env::VarError::NotPresent) => env::var("CARGO_PKG_VERSION").unwrap(),
        Err(e) => panic!("invalid MYGO_RELEASE_VERSION: {e}"),
    };
    let build =
        env::var_os("MYGO_BUILD").map_or_else(git_build, |value| {
            let value = value.to_str().expect("MYGO_BUILD must be UTF-8").trim();
            if value.is_empty() {
                return None;
            }
            assert!(
                value.split('.').all(|id| !id.is_empty()
                    && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')),
                "MYGO_BUILD must be valid SemVer build metadata"
            );
            Some(value.to_owned())
        });
    if let Some(build) = build {
        version.push('+');
        version.push_str(&build);
    }
    println!("cargo::rustc-env=MYGO_VERSION={version}");
    if env::var_os("CARGO_CFG_WINDOWS").is_some() {
        embed_windows_icon();
    }
}

#[cfg(windows)]
fn windows_sdk_rc() -> Option<std::ffi::OsString> {
    // The compiler runs on the build host, even when its target is another architecture.
    [env::consts::ARCH, "x86_64", "x86"]
        .into_iter()
        .filter_map(find_msvc_tools::find_windows_sdk)
        .flat_map(|sdk| {
            sdk.path()
                .map(|path| path.join("rc.exe"))
                .collect::<Vec<_>>()
        })
        .find(|path| path.is_file())
        .map(std::path::PathBuf::into_os_string)
}

#[cfg(not(windows))]
fn windows_sdk_rc() -> Option<std::ffi::OsString> {
    None
}

fn embed_windows_icon() {
    println!("cargo::rerun-if-changed=assets/mygo.rc");
    println!("cargo::rerun-if-changed=assets/mygo.ico");
    let target = env::var("TARGET").expect("Cargo TARGET");
    let keys = [
        format!("RC_{target}"),
        format!("RC_{}", target.replace('-', "_")),
        "TARGET_RC".into(),
        "RC".into(),
    ];
    for key in &keys {
        println!("cargo::rerun-if-env-changed={key}");
    }
    let msvc = env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc");
    let compiler = keys.iter().find_map(env::var_os).unwrap_or_else(|| {
        if msvc {
            windows_sdk_rc().unwrap_or_else(|| {
                if cfg!(windows) {
                    "rc.exe".into()
                } else {
                    "llvm-rc".into()
                }
            })
        } else {
            format!("{}-w64-mingw32-windres", target.split('-').next().unwrap()).into()
        }
    });
    let output = Path::new(&env::var_os("OUT_DIR").expect("Cargo OUT_DIR")).join(if msvc {
        "mygo-icon.res"
    } else {
        "mygo-icon.o"
    });
    let mut command = Command::new(&compiler);
    if msvc {
        command.arg("/fo").arg(&output).arg("assets/mygo.rc");
    } else {
        let arch = env::var("CARGO_CFG_TARGET_ARCH").expect("Cargo target architecture");
        let format = match arch.as_str() {
            "x86_64" => "pe-x86-64",
            "x86" => "pe-i386",
            "aarch64" => "aarch64-w64-mingw32",
            _ => panic!("unsupported Windows resource target: {arch}"),
        };
        command
            .args([
                "--target",
                format,
                "-i",
                "assets/mygo.rc",
                "-O",
                "coff",
                "-o",
            ])
            .arg(&output);
    }
    let status = command.status().unwrap_or_else(|err| {
        panic!("could not start Windows resource compiler {compiler:?}: {err}")
    });
    assert!(
        status.success(),
        "Windows resource compiler {compiler:?} failed: {status}"
    );
    println!("cargo::rustc-link-arg-bin=mygo={}", output.display());
}
