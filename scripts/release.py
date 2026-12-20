"""Build MyGo Harness and pack release archives for the requested Rust target."""

import argparse
import gzip
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
import zipfile


def has_rustflag(existing, pair):
    flag, value = pair
    if value.startswith("target-feature="):
        feature = value.split("=", 1)[1].lstrip("+-")
        return feature in existing
    prefix = value.split("=", 1)[0] + "="
    return prefix in existing or f"{flag} {value}" in existing or f"{flag}{value}" in existing


def append_rustflags(env, target, flags):
    target_var = f"CARGO_TARGET_{target.upper().replace('-', '_')}_RUSTFLAGS"
    if "CARGO_ENCODED_RUSTFLAGS" in env:
        items = [x for x in env["CARGO_ENCODED_RUSTFLAGS"].split("\x1f") if x]
        existing = " ".join(items)
        for pair in flags:
            if not has_rustflag(existing, pair):
                items.extend(pair)
                existing = f"{existing} {pair[0]} {pair[1]}".strip()
        env["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join(items)
        return
    key = target_var if target_var in env else ("RUSTFLAGS" if "RUSTFLAGS" in env else target_var)
    cur = env.get(key, "")
    for pair in flags:
        if not has_rustflag(cur, pair):
            cur = f"{cur} {pair[0]} {pair[1]}".strip()
    if cur:
        env[key] = cur


def has_crt_static_opt_out(env, target):
    target_var = f"CARGO_TARGET_{target.upper().replace('-', '_')}_RUSTFLAGS"
    for key in ("CARGO_ENCODED_RUSTFLAGS", target_var, "RUSTFLAGS"):
        if "-crt-static" in env.get(key, ""):
            return True
    return False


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
    elif target.endswith("-pc-windows-msvc"):
        flags.append(("-C", "target-feature=+crt-static"))
    if use_build_std:
        flags.append(("-Z", "location-detail=none"))
    if flags:
        append_rustflags(env, target, flags)
    command = [
        "cargo", "build", "--locked", "--release", "--package", "mygo-harness", "--bin", "mygo",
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


def pe_imported_dlls(data: bytes) -> list[str]:
    """Return all imported and delay-loaded DLL names from a Windows PE32/PE32+ image."""
    if len(data) < 0x40 or data[:2] != b"MZ":
        raise SystemExit("Windows executable is missing DOS MZ header")
    pe_off = struct.unpack_from("<I", data, 0x3C)[0]
    if pe_off + 24 > len(data) or data[pe_off : pe_off + 4] != b"PE\0\0":
        raise SystemExit("Windows executable is missing PE signature")
    num_sections = struct.unpack_from("<H", data, pe_off + 6)[0]
    opt_size = struct.unpack_from("<H", data, pe_off + 20)[0]
    opt_off = pe_off + 24
    sec_off = opt_off + opt_size
    if sec_off + num_sections * 40 > len(data):
        raise SystemExit("Windows executable has truncated PE headers")

    if opt_size < 2 or opt_off + 2 > len(data):
        raise SystemExit("Windows executable has truncated PE optional header")
    magic = struct.unpack_from("<H", data, opt_off)[0]
    if magic == 0x10B:  # PE32
        rva_count_off, dd_off = opt_off + 92, opt_off + 96
    elif magic == 0x20B:  # PE32+
        rva_count_off, dd_off = opt_off + 108, opt_off + 112
    else:
        raise SystemExit(f"Unsupported PE optional header magic: 0x{magic:x}")
    if rva_count_off + 4 > sec_off:
        raise SystemExit("Windows executable has truncated PE data directory table")
    rva_count = min(
        struct.unpack_from("<I", data, rva_count_off)[0],
        max(0, (sec_off - dd_off) // 8),
    )

    sections = []
    for i in range(num_sections):
        off = sec_off + i * 40
        vsize, vaddr, raw_size, raw_ptr = struct.unpack_from("<IIII", data, off + 8)
        sections.append((vaddr, vsize, raw_ptr, raw_size))

    def rva_to_off(rva: int) -> int | None:
        for vaddr, _vsize, raw_ptr, raw_size in sections:
            if vaddr <= rva < vaddr + raw_size:
                off = raw_ptr + (rva - vaddr)
                if off < len(data):
                    return off
        return None

    def read_cstr(rva: int) -> str | None:
        off = rva_to_off(rva)
        if off is None:
            return None
        end = data.find(b"\0", off)
        if end < 0:
            return None
        return data[off:end].decode("ascii", errors="replace")

    dlls: list[str] = []
    # DataDirectory[1]: IMAGE_DIRECTORY_ENTRY_IMPORT
    if rva_count > 1:
        imp_rva, _imp_size = struct.unpack_from("<II", data, dd_off + 8)
        if imp_rva:
            off = rva_to_off(imp_rva)
            if off is None:
                raise SystemExit("Windows executable has invalid PE import directory RVA")
            while off + 20 <= len(data):
                desc = data[off : off + 20]
                if desc == b"\0" * 20:
                    break
                name_rva = struct.unpack_from("<I", desc, 12)[0]
                if name_rva:
                    name = read_cstr(name_rva)
                    if name:
                        dlls.append(name)
                off += 20

    # DataDirectory[13]: IMAGE_DIRECTORY_ENTRY_DELAY_IMPORT
    if rva_count > 13:
        delay_rva, _delay_size = struct.unpack_from("<II", data, dd_off + 13 * 8)
        if delay_rva:
            off = rva_to_off(delay_rva)
            if off is not None:
                while off + 32 <= len(data):
                    desc = data[off : off + 32]
                    if desc == b"\0" * 32:
                        break
                    attrs, name_rva = struct.unpack_from("<II", desc, 0)
                    if (attrs & 1) != 0 and name_rva:
                        name = read_cstr(name_rva)
                        if name:
                            dlls.append(name)
                    off += 32

    return dlls


def verify_windows_no_vcruntime(executable: Path) -> None:
    """Ensure a Windows MSVC release binary does not depend on external VC redistributable DLLs."""
    dlls = pe_imported_dlls(executable.read_bytes())
    if not dlls:
        raise SystemExit(f"Failed to read PE import table from {executable}")
    forbidden = ("vcruntime", "msvcp", "msvcr", "concrt", "vccorlib")
    bad = sorted({dll for dll in dlls if dll.lower().startswith(forbidden)})
    if bad:
        raise SystemExit(
            f"Windows release binary unexpectedly imports MSVC runtime DLL(s): {', '.join(bad)} "
            "(expected static CRT via -C target-feature=+crt-static)"
        )


def release(target, host, build_std=None):
    mac = target.endswith("-apple-darwin")
    linux = "-linux-" in target
    windows = "-windows-" in target
    if not (mac or linux or windows):
        raise SystemExit(f"Unsupported release target: {target}")
    if mac and sys.platform != "darwin":
        raise SystemExit("Build macOS disk images on a Mac with hdiutil")

    executable = build(target, build_std=build_std)
    if target.endswith("-pc-windows-msvc") and not has_crt_static_opt_out(os.environ, target):
        verify_windows_no_vcruntime(executable)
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
            version = subprocess.check_output([runnable, "--version"], text=True, timeout=15)
            if not version.startswith("mygo "):
                raise SystemExit("Invalid packaged CLI version response")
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
