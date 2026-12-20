#!/usr/bin/env python3
"""Offline workspace checks. Cross C headers are for compilation only, not linking."""

import argparse
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "crates/harness"
TARGETS = (
    "aarch64-apple-darwin", "x86_64-apple-darwin",
    "aarch64-unknown-linux-gnu", "x86_64-unknown-linux-gnu",
    "aarch64-pc-windows-msvc", "x86_64-pc-windows-msvc", "x86_64-pc-windows-gnu",
)
ENV = dict(os.environ, MISE_AUTO_INSTALL="0", MISE_OFFLINE="1", RUSTUP_AUTO_INSTALL="0",
           HOMEBREW_NO_AUTO_UPDATE="1", CARGO_NET_OFFLINE="true")


def probe(*args, env=ENV, cwd=ROOT, source=""):
    result = subprocess.run(args, cwd=cwd, env=env, input=source, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if result.returncode:
        raise RuntimeError(f"{args[0]} failed: {result.stdout.strip()[:1200]}")
    return result.stdout.strip()


@lru_cache(None)
def zig():
    candidates = [shutil.which("zig")]
    if shutil.which("mise"):
        try:
            installs = json.loads(probe("mise", "ls", "--installed", "--json", "zig"))
            candidates.extend(shutil.which("zig", path=item["install_path"])
                              for item in reversed(installs))
        except (RuntimeError, ValueError, KeyError):
            pass
    for tool in filter(None, candidates):
        try:
            print(f"Zig {probe(tool, 'version')} ({tool})", flush=True)
            return tool
        except (OSError, RuntimeError):
            continue
    raise RuntimeError("Install Zig with its libc headers on PATH or via mise")


@lru_cache(None)
def headers(triple):
    # Query Zig for its own ordered libc directories (including x86 vs x86_64).
    # cc-rs passes LLVM --target=... or -target ... straight to Clang. Never
    # forward those to Zig or add a second target via CFLAGS.
    clean = {k: v for k, v in ENV.items() if k not in ("CPATH", "C_INCLUDE_PATH", "SDKROOT", "INCLUDE")}
    output = probe(zig(), "cc", "-target", triple, "-E", "-v", "-x", "c", "-", env=clean)
    paths = [Path(line.strip()) for line in output.splitlines() if line.startswith(" ")]
    dirs = [p for p in paths if p.parent.parts[-2:] == ("libc", "include") and p.is_dir()]
    if not dirs:
        raise RuntimeError(f"No bundled libc headers for {triple}. Check `zig cc -target {triple} -E -v -x c -`")
    return dirs


@lru_cache(None)
def llvm_dirs():
    dirs = []
    if shutil.which("brew"):
        try:
            dirs.append(Path(probe("brew", "--prefix", "llvm")) / "bin")
        except RuntimeError:
            pass
    for name in ("llvm-ar", "clang-cl", "clang"):
        if tool := shutil.which(name):
            dirs.append(Path(tool).parent)
    ndks = [Path(ENV[k]) for k in ("ANDROID_NDK_HOME", "ANDROID_NDK_ROOT") if ENV.get(k)]
    for key in ("ANDROID_HOME", "ANDROID_SDK_ROOT"):
        if ENV.get(key):
            ndks.extend(sorted((Path(ENV[key]) / "ndk").glob("*"), reverse=True))
    for ndk in ndks:
        dirs.extend(ndk.glob("toolchains/llvm/prebuilt/*/bin"))
    return list(dict.fromkeys(dirs))


def smoke_test(target, env, cc, ar, rc, flags, tmp):
    msvc = target.endswith("msvc")
    obj, lib = tmp / "probe.obj", tmp / "probe.lib"
    arm = target.startswith("aarch64")
    arch = "defined(__aarch64__) || defined(_M_ARM64)" if arm else "defined(__x86_64__) || defined(_M_X64)"
    system = "windows.h" if rc else "unistd.h"
    source = f"#include <stdlib.h>\n#include <{system}>\n"
    if msvc:
        source += "#include <setjmp.h>\n#include <intrin.h>\n"
    source += f"#if !({arch})\n#error wrong architecture\n#endif\nint probe(void) {{return 0;}}\n"
    # Simulate the single target argument supplied by cc-rs for Clang.
    args = [f"--target={target}"] if "clang" in Path(cc).name else []
    if msvc:
        probe(cc, *args, *flags, "/TC", "/c", f"/Fo{obj}", "-", env=env, source=source)
        probe(ar, f"/out:{lib}", obj, env=env)
    else:
        probe(cc, *args, *flags, "-x", "c", "-c", "-", "-o", obj, env=env, source=source)
        probe(ar, "crs", lib, obj, env=env)
    if rc:
        output = tmp / ("icon.res" if msvc else "icon.o")
        args = ["/fo", output, "assets/mygo.rc"] if msvc else [
            "--target", "pe-x86-64", "-i", "assets/mygo.rc", "-O", "coff", "-o", output]
        probe(rc, *args, env=env, cwd=HARNESS)
        if not output.stat().st_size:
            raise RuntimeError(f"{rc} produced an empty resource")
    if not lib.stat().st_size:
        raise RuntimeError(f"{ar} produced an empty archive")


def prepare(host, target):
    libdir = Path(probe("rustc", "--print", "target-libdir", "--target", target))
    if not any(libdir.glob("libstd-*.rlib")):
        raise RuntimeError(f"Missing rust-std. Run `rustup target add {target}`")
    env = ENV.copy()
    suffix = target.replace("-", "_")
    # cc-rs accumulates flags from all scopes, including both target spellings.
    for key in ("CC", "AR", "RC", "CFLAGS", "ARFLAGS", "CPPFLAGS"):
        for name in (key, f"TARGET_{key}", f"{key}_{target}", f"{key}_{suffix}"):
            env.pop(name, None)
    for key in ("CPATH", "C_INCLUDE_PATH", "CPLUS_INCLUDE_PATH", "SDKROOT", "CL", "_CL_"):
        env.pop(key, None)

    flags = []
    if target.endswith("darwin"):
        if not shutil.which("xcrun"):
            raise RuntimeError("Darwin requires macOS and Xcode Command Line Tools (xcode-select --install)")
        env["SDKROOT"] = probe("xcrun", "--sdk", "macosx", "--show-sdk-path")
        tools = [probe("xcrun", "--sdk", "macosx", "--find", name) for name in ("clang", "ar")]
        candidates = [(*tools, None)]
        hint = "Check xcode-select and the macOS SDK"
    elif host == target and target.endswith("linux-gnu"):
        candidates = [("cc", "ar", None)]
        hint = "Install a native C toolchain with glibc headers"
    else:
        windows = "windows" in target
        msvc = target.endswith("msvc")
        names = ("clang-cl", "llvm-lib", "llvm-rc") if msvc else (
            "clang", "llvm-ar", "llvm-windres" if windows else None)
        candidates = [tuple(shutil.which(n, path=str(d)) if n else None for n in names)
                      for d in llvm_dirs()]
        candidates = [c for c in candidates if c[0] and c[1] and (not windows or c[2])]
        hint = f"Install LLVM ({', '.join(filter(None, names))}) on PATH, via Homebrew or Android NDK"
        if not candidates:
            raise RuntimeError(hint)
        if not (msvc and host.endswith("msvc") and env.get("INCLUDE")):
            env.pop("INCLUDE", None)
            # MSVC keeps its ABI and clang-cl driver. Zig supplies MinGW C
            # declarations only, never Windows SDK libraries or linker flags.
            triple = target.split("-")[0] + ("-windows-gnu" if windows else "-linux-gnu")
            includes = headers(triple)
            if msvc:
                # Prefer MinGW intrin.h over Clang's MSVC header and select
                # the matching C inline/rotate definitions in AWS-LC.
                flags = ["/clang:-nostdlibinc", "/clang:-fno-ms-compatibility", "/U_MSC_VER",
                         "/clang:-fgnuc-version=4.2.1", "/D__MINGW32__", "/D__MINGW64__",
                         "/D_WIN32_WINNT=0x0a00", *(f"/clang:-isystem{p}" for p in includes)]
            else:
                flags = ["-nostdlibinc", *(f"-isystem{p}" for p in includes)]

    errors = []
    for cc, ar, rc in candidates:
        try:
            with tempfile.TemporaryDirectory(prefix="check-cross-") as tmp:
                smoke_test(target, env, cc, ar, rc, flags, Path(tmp))
        except (OSError, RuntimeError) as error:
            errors.append(str(error))
            continue
        env[f"CC_{suffix}"] = cc
        env[f"AR_{suffix}"] = ar
        if rc:
            env[f"RC_{suffix}"] = rc
        if flags:
            env["CC_SHELL_ESCAPED_FLAGS"] = "1"
            env[f"CFLAGS_{suffix}"] = shlex.join(flags)
        print(f"{target}: ready ({', '.join(filter(None, (cc, ar, rc)))})", flush=True)
        return env
    raise RuntimeError("\n".join([*errors, hint]))


def main():
    parser = argparse.ArgumentParser(
        description="Offline cargo check and Clippy (-D warnings) for the locked workspace. No target linking.",
        epilog="Prepare Rust targets, Clippy, cargo fetch --locked and built WebUI assets first. "
               "Cross checks use local LLVM and Zig headers. Darwin requires Xcode.",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--doctor", action="store_true", help="probe Rust, C compilation, archives and Windows resources for all targets")
    mode.add_argument("--target", choices=TARGETS, help="check one target")
    mode.add_argument("--all", action="store_true", help="check all seven targets, continuing after failures")
    args = parser.parse_args()
    try:
        rust = probe("rustc", "-vV")
        host = next(line.split()[1] for line in rust.splitlines() if line.startswith("host: "))
        print(rust.splitlines()[0], host, probe("cargo", "--version"), probe("cargo", "clippy", "--version"), flush=True)
    except (OSError, RuntimeError, StopIteration) as error:
        sys.exit(f"{error}\nCheck rustc, cargo and `rustup component add clippy`")
    assets = HARNESS / "src/webui"
    if not all((assets / name).is_file() and (assets / name).stat().st_size for name in ("index.html", "app.js.gz", "app.css.gz")):
        sys.exit("Missing WebUI assets. Run `cd web && bun install --frozen-lockfile && bun run build` first")
    print("Using prebuilt WebUI. For missing Cargo sources run `cargo fetch --locked`.", flush=True)
    failed = []
    for target in [args.target] if args.target else TARGETS:
        try:
            env = prepare(host, target)
            if args.doctor:
                continue
            env["MYGO_WEBUI_PREBUILT"] = "1"
            for action in ("check", "clippy"):
                cmd = ["cargo", action, "--workspace", "--locked", "--offline", "--target", target]
                if action == "clippy":
                    cmd.extend(["--", "-D", "warnings"])
                print("+", *cmd, flush=True)
                subprocess.run(cmd, cwd=ROOT, env=env, check=True)
            print(f"{target}: check + Clippy passed", flush=True)
        except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
            print(f"{target}: {error}", file=sys.stderr)
            failed.append(target)
    if failed:
        sys.exit("Failed: " + ", ".join(failed))


if __name__ == "__main__":
    main()
