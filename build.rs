use std::{env, path::Path, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let result = Command::new("git")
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
    if let Some(path) = git(&["rev-parse", "--git-path", name]) {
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
    for path in git(&["ls-files", "-z"])?.split_terminator('\0') {
        if !path.starts_with("src/") && path != "build.rs" && Path::new(path).exists() {
            println!("cargo::rerun-if-changed={path}");
        }
    }
    let commit = git(&["show", "-s", "--abbrev=7", "--format=%ct %h", "HEAD"])?;
    let (seconds, sha) = commit.trim().split_once(' ')?;
    let date = utc_date(seconds.parse().ok()?);
    let dirty = git(&["status", "--porcelain", "--untracked-files=no"])?;
    Some(format!(
        "{date}.{}{}",
        sha.get(..7)?,
        if dirty.is_empty() { "" } else { ".dirty" }
    ))
}

fn embed_codemode() {
    let out = env::var_os("OUT_DIR").expect("Cargo OUT_DIR");
    let out_dir = Path::new(&out);
    let files = ["bootstrap.js", "decoder.js", "webapi.js"];
    println!("cargo::rerun-if-env-changed=MYGO_CODEMODE_DIR");
    if let Some(prebuilt) = env::var_os("MYGO_CODEMODE_DIR") {
        let dir = Path::new(&prebuilt);
        for file in files {
            let src = dir.join(file);
            println!("cargo::rerun-if-changed={}", src.display());
            let bytes = std::fs::read(&src).unwrap_or_else(|err| {
                panic!("read prebuilt codemode script {}: {err}", src.display())
            });
            write_lz4(&out_dir.join(format!("{file}.lz4")), &bytes);
        }
        return;
    }
    for file in files {
        println!("cargo::rerun-if-changed=src/codemode/{file}");
    }
    println!("cargo::rerun-if-changed=scripts/minify-codemode.mjs");
    let mut minified = false;
    if env::var("PROFILE").as_deref() == Ok("release") {
        match Command::new("bun")
            .arg("scripts/minify-codemode.mjs")
            .arg(&out)
            .status()
        {
            Ok(status) if status.success() => minified = true,
            Ok(status) => panic!("Bun could not minify codemode scripts: {status}"),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                println!("cargo::warning=Bun unavailable; embedding original codemode scripts");
            }
            Err(err) => panic!("starting Bun: {err}"),
        }
    }
    for file in files {
        let raw_path = if minified {
            out_dir.join(file)
        } else {
            Path::new("src/codemode").join(file)
        };
        let bytes = std::fs::read(&raw_path)
            .unwrap_or_else(|err| panic!("read codemode script {}: {err}", raw_path.display()));
        write_lz4(&out_dir.join(format!("{file}.lz4")), &bytes);
    }
}

fn ensure_webui() {
    println!("cargo::rerun-if-env-changed=MYGO_WEBUI_PREBUILT");
    let outputs = [
        Path::new("src/webui/index.html"),
        Path::new("src/webui/app.js.gz"),
        Path::new("src/webui/app.css.gz"),
        Path::new("src/webui/ext-sdk-preact.mjs.gz"),
        Path::new("src/webui/ext-sdk-sdk.mjs.gz"),
    ];
    let all_present = outputs.iter().all(|p| p.is_file());
    if env::var("MYGO_WEBUI_PREBUILT").as_deref() == Ok("1") {
        assert!(
            all_present,
            "MYGO_WEBUI_PREBUILT=1 is set but src/webui/ artifacts are missing"
        );
        for p in outputs {
            println!("cargo::rerun-if-changed={}", p.display());
        }
        return;
    }

    let mut latest_src = None;
    for path in [
        Path::new("web/build.mjs"),
        Path::new("web/package.json"),
        Path::new("web/tsconfig.json"),
    ] {
        println!("cargo::rerun-if-changed={}", path.display());
        if let Ok(mtime) = std::fs::metadata(path).and_then(|m| m.modified()) {
            latest_src = Some(latest_src.map_or(mtime, |cur| std::cmp::max(cur, mtime)));
        }
    }
    let mut stack = vec![Path::new("web/src").to_path_buf()];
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

    if !Path::new("web/node_modules").is_dir() {
        let install = Command::new("bun")
            .args(["install", "--frozen-lockfile"])
            .current_dir("web")
            .status();
        match install {
            Ok(status) if status.success() => {}
            Ok(status) => panic!("bun install failed in web/: {status}"),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                panic!(
                    "WebUI assets are missing or outdated in src/webui/; install Bun and run 'cd web && bun install && bun run build'"
                );
            }
            Err(err) => panic!("starting bun install: {err}"),
        }
    }

    let build = Command::new("bun")
        .args(["run", "build"])
        .current_dir("web")
        .status();
    match build {
        Ok(status) if status.success() => {}
        Ok(status) => panic!("bun run build failed in web/: {status}"),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            panic!(
                "WebUI assets are missing or outdated in src/webui/; install Bun and run 'cd web && bun install && bun run build'"
            );
        }
        Err(err) => panic!("starting bun run build: {err}"),
    }
}

fn minify_json(input: &str) -> String {
    let mut out = String::with_capacity(input.len() / 2);
    let mut in_string = false;
    let mut escaped = false;
    for ch in input.chars() {
        if in_string {
            out.push(ch);
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
        } else if ch == '"' {
            in_string = true;
            out.push(ch);
        } else if !ch.is_ascii_whitespace() {
            out.push(ch);
        }
    }
    assert!(!in_string, "unterminated JSON string in src/openapi.json");
    out
}

fn minify_sql(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut in_string = false;
    for line in input.lines() {
        let mut clean = String::new();
        let bytes = line.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if in_string {
                let ch = line[i..].chars().next().unwrap();
                clean.push(ch);
                i += ch.len_utf8();
                if ch == '\'' {
                    if i < bytes.len() && bytes[i] == b'\'' {
                        clean.push('\'');
                        i += 1;
                    } else {
                        in_string = false;
                    }
                }
            } else if bytes[i] == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
                break;
            } else {
                let ch = line[i..].chars().next().unwrap();
                if ch == '\'' {
                    in_string = true;
                }
                clean.push(ch);
                i += ch.len_utf8();
            }
        }
        let trimmed = if in_string {
            clean.as_str()
        } else {
            clean.trim()
        };
        if !trimmed.is_empty() || in_string {
            out.push_str(trimmed);
            out.push('\n');
        }
    }
    assert!(!in_string, "unterminated SQL string literal in schema.sql");
    out
}

fn lz4_compress(src: &[u8]) -> Vec<u8> {
    const HASH_BITS: usize = 16;
    const HASH_SIZE: usize = 1 << HASH_BITS;
    const MAX_PROBES: usize = 64;
    let hash4 = |b: &[u8]| -> usize {
        let v = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
        (v.wrapping_mul(2_654_435_761) >> (32 - HASH_BITS)) as usize
    };
    let n = src.len();
    let mut out = Vec::with_capacity(n / 2 + 16);
    out.extend_from_slice(&u32::try_from(n).expect("asset <= 4 GiB").to_le_bytes());
    if n == 0 {
        return out;
    }
    let mut head = vec![u32::MAX; HASH_SIZE];
    let mut prev = vec![u32::MAX; n];
    let insert = |pos: usize, head: &mut [u32], prev: &mut [u32]| {
        if pos + 4 <= n {
            let h = hash4(&src[pos..pos + 4]);
            prev[pos] = head[h];
            head[h] = pos as u32;
        }
    };
    let find_best = |pos: usize, head: &[u32], prev: &[u32]| -> (usize, usize) {
        if pos + 4 > n {
            return (0, 0);
        }
        let mut cur = head[hash4(&src[pos..pos + 4])];
        let (mut best_len, mut best_off) = (0usize, 0usize);
        let max_ml = n - pos;
        let mut probes = 0usize;
        while cur != u32::MAX && probes < MAX_PROBES {
            let p = cur as usize;
            let off = pos - p;
            if off > 65535 {
                break;
            }
            if src[p..p + 4] == src[pos..pos + 4] {
                let mut ml = 4;
                while ml < max_ml && src[p + ml] == src[pos + ml] {
                    ml += 1;
                }
                if ml > best_len {
                    best_len = ml;
                    best_off = off;
                    if ml >= 270 {
                        break;
                    }
                }
            }
            cur = prev[p];
            probes += 1;
        }
        (best_len, best_off)
    };
    let push_ext = |out: &mut Vec<u8>, mut rem: usize| {
        while rem >= 255 {
            out.push(255);
            rem -= 255;
        }
        out.push(rem as u8);
    };

    let mut i = 0usize;
    let mut anchor = 0usize;
    while i + 4 <= n {
        let (mut best_len, mut best_off) = find_best(i, &head, &prev);
        insert(i, &mut head, &mut prev);
        if best_len >= 4 {
            // 1-step lazy match: if i+1 finds a strictly longer match, defer emitting by 1 byte.
            if i + 5 <= n {
                let (next_len, next_off) = find_best(i + 1, &head, &prev);
                if next_len > best_len + 1 {
                    i += 1;
                    insert(i, &mut head, &mut prev);
                    best_len = next_len;
                    best_off = next_off;
                }
            }
            let lit_len = i - anchor;
            let ml_code = best_len - 4;
            out.push(((lit_len.min(15) as u8) << 4) | (ml_code.min(15) as u8));
            if lit_len >= 15 {
                push_ext(&mut out, lit_len - 15);
            }
            out.extend_from_slice(&src[anchor..i]);
            out.extend_from_slice(&(best_off as u16).to_le_bytes());
            if ml_code >= 15 {
                push_ext(&mut out, ml_code - 15);
            }
            for j in (i + 1)..(i + best_len).min(n.saturating_sub(3)) {
                insert(j, &mut head, &mut prev);
            }
            i += best_len;
            anchor = i;
        } else {
            i += 1;
        }
    }
    let lit_len = n - anchor;
    out.push((lit_len.min(15) as u8) << 4);
    if lit_len >= 15 {
        push_ext(&mut out, lit_len - 15);
    }
    out.extend_from_slice(&src[anchor..n]);
    out
}

fn lz4_decompress(src: &[u8]) -> Vec<u8> {
    let raw_len = u32::from_le_bytes(src[..4].try_into().unwrap()) as usize;
    let mut out = Vec::with_capacity(raw_len);
    let mut i = 4usize;
    while i < src.len() {
        let token = src[i];
        i += 1;
        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                let b = src[i] as usize;
                i += 1;
                lit_len += b;
                if b != 255 {
                    break;
                }
            }
        }
        out.extend_from_slice(&src[i..i + lit_len]);
        i += lit_len;
        if i >= src.len() {
            break;
        }
        let offset = u16::from_le_bytes([src[i], src[i + 1]]) as usize;
        i += 2;
        let mut match_len = (token & 0x0f) as usize + 4;
        if (token & 0x0f) == 15 {
            loop {
                let b = src[i] as usize;
                i += 1;
                match_len += b;
                if b != 255 {
                    break;
                }
            }
        }
        let start = out.len() - offset;
        for j in 0..match_len {
            let b = out[start + j];
            out.push(b);
        }
    }
    assert_eq!(out.len(), raw_len, "LZ4 length mismatch");
    out
}

fn write_lz4(path: &Path, raw: &[u8]) {
    let compressed = lz4_compress(raw);
    assert_eq!(
        lz4_decompress(&compressed),
        raw,
        "LZ4 round-trip failed for {}",
        path.display()
    );
    std::fs::write(path, compressed)
        .unwrap_or_else(|err| panic!("write {}: {err}", path.display()));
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

    println!("cargo::rerun-if-changed=schema.sql");
    let schema = std::fs::read_to_string("schema.sql").expect("read schema.sql");
    write_lz4(
        &out_dir.join("schema.sql.lz4"),
        minify_sql(&schema).as_bytes(),
    );

    println!("cargo::rerun-if-changed=CHANGELOG.md");
    let changelog = std::fs::read("CHANGELOG.md").expect("read CHANGELOG.md");
    write_lz4(&out_dir.join("CHANGELOG.md.lz4"), &changelog);

    println!("cargo::rerun-if-changed=src/cluster/bip39_english.txt");
    let bip39 =
        std::fs::read("src/cluster/bip39_english.txt").expect("read src/cluster/bip39_english.txt");
    write_lz4(&out_dir.join("bip39_english.txt.lz4"), &bip39);

    // Pack all built-in extension files into a single compressed blob for cross-file compression.
    const BUILTINS: &[(&str, &[&str])] = &[
        ("compaction", &["lib.js", "tools.js", "hooks.js"]),
        ("node-awareness", &["hooks.js"]),
        (
            "graceful-migration",
            &["tools.js", "hooks.js", "routes.js", "ui/index.html"],
        ),
        ("creator-mode", &["tools.js"]),
        ("github-nodes", &["nodes.js", "tools.js", "ui/card.html"]),
    ];
    let mut pack = Vec::new();
    let mut code = String::from("pub const BUILTIN_EXTENSIONS: &[BuiltinExtension] = &[\n");
    for &(id, files) in BUILTINS {
        let mpath = format!("extensions/{id}/manifest.json");
        println!("cargo::rerun-if-changed={mpath}");
        let mbytes = std::fs::read(&mpath).unwrap_or_else(|e| panic!("read {mpath}: {e}"));
        let mstart = pack.len();
        pack.extend_from_slice(&mbytes);
        let mend = pack.len();
        code.push_str(&format!(
            "    BuiltinExtension {{ id: {id:?}, manifest_range: ({mstart}, {mend}), files: &[\n"
        ));
        for &fpath in files {
            let full = format!("extensions/{id}/{fpath}");
            println!("cargo::rerun-if-changed={full}");
            let fbytes = std::fs::read(&full).unwrap_or_else(|e| panic!("read {full}: {e}"));
            let fstart = pack.len();
            pack.extend_from_slice(&fbytes);
            let fend = pack.len();
            code.push_str(&format!(
                "        BuiltinExtFile {{ path: {fpath:?}, range: ({fstart}, {fend}) }},\n"
            ));
        }
        code.push_str("    ] },\n");
    }
    code.push_str("];\n");
    write_lz4(&out_dir.join("builtin_extensions.lz4"), &pack);
    std::fs::write(out_dir.join("builtin_extensions.rs"), code)
        .expect("write builtin_extensions.rs");
}

fn main() {
    ensure_webui();
    embed_codemode();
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
    println!("cargo::rerun-if-changed=CHANGELOG.md");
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
        // WinSQLite uses stdcall on x86. rusqlite needs the standard C ABI there.
        let library = if env::var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("x86") {
            "sqlite3"
        } else {
            "winsqlite3"
        };
        println!("cargo::rustc-link-lib=dylib={library}");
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
