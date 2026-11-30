"""Build MyGo Harness and pack release artifacts for the requested Rust target."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def build(target):
    env = os.environ.copy()
    if target.endswith("-apple-darwin") or "-linux-" in target:
        flag = "-C force-unwind-tables=no"
        target_var = f"CARGO_TARGET_{target.upper().replace('-', '_')}_RUSTFLAGS"
        if "CARGO_ENCODED_RUSTFLAGS" in env:
            items = [x for x in env["CARGO_ENCODED_RUSTFLAGS"].split("\x1f") if x]
            if "-Cforce-unwind-tables=no" not in items and "force-unwind-tables=no" not in items:
                items.extend(["-C", "force-unwind-tables=no"])
            env["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join(items)
        elif target_var in env:
            if "force-unwind-tables=" not in env[target_var]:
                env[target_var] = f"{env[target_var]} {flag}".strip()
        elif "RUSTFLAGS" in env:
            if "force-unwind-tables=" not in env["RUSTFLAGS"]:
                env["RUSTFLAGS"] = f"{env['RUSTFLAGS']} {flag}".strip()
        else:
            env[target_var] = flag
    command = [
        "cargo", "build", "--locked", "--release", "--bin", "mygo",
        "--target", target, "--message-format=json-render-diagnostics",
    ]
    output = subprocess.check_output(command, text=True, encoding="utf-8", env=env)
    for line in output.splitlines():
        event = json.loads(line)
        if event["reason"] != "compiler-artifact" or not event["executable"]:
            continue
        if event["target"]["name"] == "mygo":
            return Path(event["executable"])
    raise SystemExit("Cargo did not report the mygo executable")


def release(target, host, use_upx=True):
    mac = target.endswith("-apple-darwin")
    if not (mac or "-linux-" in target or "-windows-" in target):
        raise SystemExit(f"Unsupported release target: {target}")
    if mac and sys.platform != "darwin":
        raise SystemExit("Build macOS disk images on a Mac with hdiutil")
    if not mac and use_upx and not shutil.which("upx"):
        raise SystemExit("Install UPX 5.3 or later on PATH to package a release (or pass --no-upx)")

    executable = build(target)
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
    args = parser.parse_args()
    version = subprocess.check_output(["rustc", "-vV"], text=True)
    host = next(line.split()[1] for line in version.splitlines() if line.startswith("host: "))
    release(args.target or os.environ.get("CARGO_BUILD_TARGET") or host, host, use_upx=not args.no_upx)
