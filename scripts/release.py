"""Build MyGo Harness and pack release artifacts for the requested Rust target."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def append_rustflags(env, target, flags):
    target_var = f"CARGO_TARGET_{target.upper().replace('-', '_')}_RUSTFLAGS"
    if "CARGO_ENCODED_RUSTFLAGS" in env:
        items = [x for x in env["CARGO_ENCODED_RUSTFLAGS"].split("\x1f") if x]
        for pair in flags:
            joined = "".join(pair)
            if joined not in items and pair[1] not in items:
                items.extend(pair)
        env["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join(items)
        return
    key = target_var if target_var in env else ("RUSTFLAGS" if "RUSTFLAGS" in env else target_var)
    cur = env.get(key, "")
    for pair in flags:
        token = f"{pair[0]} {pair[1]}"
        prefix = pair[1].split("=", 1)[0] + "="
        if prefix not in cur and token not in cur:
            cur = f"{cur} {token}".strip()
    if cur:
        env[key] = cur


def is_nightly_rustc():
    version = subprocess.check_output(["rustc", "-vV"], text=True)
    return "nightly" in version.splitlines()[0]


def build(target, build_std=None):
    nightly = is_nightly_rustc()
    use_build_std = nightly if build_std is None else build_std
    if use_build_std and not nightly:
        raise SystemExit(
            "--build-std requires a nightly rustc with the rust-src component "
            "(for example: RUSTUP_TOOLCHAIN=nightly python3 scripts/release.py --build-std)"
        )
    env = os.environ.copy()
    flags = []
    if target.endswith("-apple-darwin") or "-linux-" in target:
        flags.append(("-C", "force-unwind-tables=no"))
    if use_build_std:
        flags.append(("-Z", "location-detail=none"))
    if flags:
        append_rustflags(env, target, flags)
    command = [
        "cargo", "build", "--locked", "--release", "--bin", "mygo",
        "--target", target, "--message-format=json-render-diagnostics",
    ]
    if use_build_std:
        command.extend([
            "-Z", "build-std=std,panic_abort",
            "-Z", "panic-immediate-abort",
            "--config", 'profile.release.panic="immediate-abort"',
        ])
    output = subprocess.check_output(command, text=True, encoding="utf-8", env=env)
    for line in output.splitlines():
        event = json.loads(line)
        if event["reason"] != "compiler-artifact" or not event["executable"]:
            continue
        if event["target"]["name"] == "mygo":
            return Path(event["executable"])
    raise SystemExit("Cargo did not report the mygo executable")


def release(target, host, use_upx=True, build_std=None):
    mac = target.endswith("-apple-darwin")
    if not (mac or "-linux-" in target or "-windows-" in target):
        raise SystemExit(f"Unsupported release target: {target}")
    if mac and sys.platform != "darwin":
        raise SystemExit("Build macOS disk images on a Mac with hdiutil")
    if not mac and use_upx and not shutil.which("upx"):
        raise SystemExit("Install UPX 5.3 or later on PATH to package a release (or pass --no-upx)")

    executable = build(target, build_std=build_std)
    dist = executable.parent / "dist"
    dist.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".pack-", dir=dist) as tmp:
        stage = Path(tmp)
        name = f"mygo-{target}"
        raw_name = name + executable.suffix
        if mac:
            # macOS ships as an ULMO (LZMA-compressed) DMG directly without UPX.
            volume = stage / "volume"
            volume.mkdir()
            runnable = volume / "mygo"
            shutil.copy2(executable, runnable)
            image = stage / (name + ".dmg")
            subprocess.run([
                "hdiutil", "create", "-quiet", "-fs", "HFS+", "-format", "ULMO",
                "-volname", "MyGo Harness", "-srcfolder", volume, image,
            ], check=True)
            artifacts = [image]
        elif use_upx:
            packed = stage / raw_name
            subprocess.run(["upx", "--best", "-o", packed, executable], check=True)
            subprocess.run(["upx", "-t", packed], check=True)
            runnable = packed
            artifacts = [packed]
        else:
            bare = stage / raw_name
            shutil.copy2(executable, bare)
            runnable = bare
            artifacts = [bare]

        if target == host:
            subprocess.run([runnable, "--version"], check=True, timeout=15)
        for artifact in artifacts:
            destination = dist / artifact.name
            artifact.replace(destination)
            print(f"{destination} ({destination.stat().st_size:,} bytes)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", help="Rust target triple (defaults to CARGO_BUILD_TARGET or the host)")
    parser.add_argument("--no-upx", action="store_true", help="Skip UPX compression (Linux/Windows)")
    std_group = parser.add_mutually_exclusive_group()
    std_group.add_argument(
        "--build-std",
        dest="build_std",
        action="store_true",
        default=None,
        help="Rebuild std with panic=immediate-abort and location-detail=none (requires nightly + rust-src)",
    )
    std_group.add_argument(
        "--no-build-std",
        dest="build_std",
        action="store_false",
        help="Use prebuilt std even when running on nightly",
    )
    args = parser.parse_args()
    version = subprocess.check_output(["rustc", "-vV"], text=True)
    host = next(line.split()[1] for line in version.splitlines() if line.startswith("host: "))
    release(
        args.target or os.environ.get("CARGO_BUILD_TARGET") or host,
        host,
        use_upx=not args.no_upx,
        build_std=args.build_std,
    )
