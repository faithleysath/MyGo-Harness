"""Build MyGo Harness and pack release archives for the requested Rust target."""

import argparse
import gzip
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile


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


def pack_tar_gz(executable: Path, archive: Path, verify_dir: Path) -> Path:
    """Create a deterministic .tar.gz containing the native `mygo` binary."""
    with archive.open("wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", compresslevel=9, mtime=0, fileobj=raw) as gz:
            with tarfile.open(fileobj=gz, mode="w", format=tarfile.USTAR_FORMAT) as tf:
                info = tf.gettarinfo(executable, arcname="mygo")
                info.uid = 0
                info.gid = 0
                info.uname = ""
                info.gname = ""
                info.mtime = 0
                info.mode = 0o755
                with executable.open("rb") as src:
                    tf.addfile(info, src)
    with tarfile.open(archive, "r:gz") as tf:
        members = tf.getmembers()
        if [m.name for m in members] != ["mygo"] or not members[0].isreg():
            raise SystemExit(f"Invalid Linux release archive layout: {[m.name for m in members]}")
        extracted = verify_dir / "mygo"
        with tf.extractfile(members[0]) as src, extracted.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        extracted.chmod(0o755)
    return extracted


def pack_zip(executable: Path, archive: Path, verify_dir: Path) -> Path:
    """Create a deterministic .zip containing the native `mygo.exe` binary."""
    data = executable.read_bytes()
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        info = zipfile.ZipInfo("mygo.exe", date_time=(1980, 1, 1, 0, 0, 0))
        info.compress_type = zipfile.ZIP_DEFLATED
        info.external_attr = 0o755 << 16
        zf.writestr(info, data)
    with zipfile.ZipFile(archive, "r") as zf:
        bad = zf.testzip()
        if bad is not None:
            raise SystemExit(f"Corrupt Windows release archive entry: {bad}")
        names = zf.namelist()
        if names != ["mygo.exe"]:
            raise SystemExit(f"Invalid Windows release archive layout: {names}")
        extracted = verify_dir / "mygo.exe"
        extracted.write_bytes(zf.read("mygo.exe"))
    return extracted


def release(target, host, build_std=None):
    mac = target.endswith("-apple-darwin")
    linux = "-linux-" in target
    windows = "-windows-" in target
    if not (mac or linux or windows):
        raise SystemExit(f"Unsupported release target: {target}")
    if mac and sys.platform != "darwin":
        raise SystemExit("Build macOS disk images on a Mac with hdiutil")

    executable = build(target, build_std=build_std)
    dist = executable.parent / "dist"
    dist.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".pack-", dir=dist) as tmp:
        stage = Path(tmp)
        verify_dir = stage / "verify"
        verify_dir.mkdir()
        name = f"mygo-{target}"
        if mac:
            # macOS ships as an ULMO (LZMA-compressed) DMG wrapping the native binary.
            volume = stage / "volume"
            volume.mkdir()
            runnable = volume / "mygo"
            shutil.copy2(executable, runnable)
            artifact = stage / f"{name}.dmg"
            subprocess.run([
                "hdiutil", "create", "-quiet", "-fs", "HFS+", "-format", "ULMO",
                "-volname", "MyGo Harness", "-srcfolder", volume, artifact,
            ], check=True)
        elif linux:
            # Linux ships a deterministic .tar.gz wrapping the native binary (no UPX).
            artifact = stage / f"{name}.tar.gz"
            runnable = pack_tar_gz(executable, artifact, verify_dir)
        else:
            # Windows ships a deterministic .zip wrapping the native mygo.exe (no UPX).
            artifact = stage / f"{name}.zip"
            runnable = pack_zip(executable, artifact, verify_dir)

        if target == host:
            subprocess.run([runnable, "--version"], check=True, timeout=15)
        destination = dist / artifact.name
        artifact.replace(destination)
        print(f"{destination} ({destination.stat().st_size:,} bytes)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", help="Rust target triple (defaults to CARGO_BUILD_TARGET or the host)")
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
        build_std=args.build_std,
    )
