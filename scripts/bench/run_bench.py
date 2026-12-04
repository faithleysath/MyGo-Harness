#!/usr/bin/env python3
"""Run isolated MyGo end-to-end black-box benchmarks (50 metrics + RSS/binary footprint).

Intended strictly for on-demand performance analysis or pre-release regression checks.
Always writes temporary state to the system temp directory and requires --out to point
outside the repository (e.g. /tmp/mygo-bench.json).
"""

import sys

sys.dont_write_bytecode = True
import os
import sqlite3

if (
    sys.platform == "darwin"
    and sqlite3.sqlite_version_info < (3, 35, 0)
    and not os.environ.get("MYGO_BENCH_SYSTEM_PYTHON")
    and os.path.exists("/usr/bin/python3")
):
    os.execve(
        "/usr/bin/python3",
        ["/usr/bin/python3", os.path.abspath(__file__), *sys.argv[1:]],
        dict(os.environ, MYGO_BENCH_SYSTEM_PYTHON="1"),
    )

import argparse
import atexit
import datetime
import json
import platform
import resource
import signal
import subprocess
import tempfile
from pathlib import Path

from common import ROOT, Env, STARTED, LIVE, clock, ms, clean_all, check, sha
from mock_llm import Mock

REPO_ROOT = ROOT.parent.parent

GROUPS = {
    "startup_recovery": "api_cases",
    "messages_with_withdrawals": "api_cases",
    "calls_api_and_summary": "api_cases",
    "pruned_append_and_branch_switch": "api_cases",
    "sessions_runtime_diagnostics_history": "api_cases",
    "sse_fanout_64": "api_cases",
    "agent_tool_loop_long_session": "agent_cases",
    "codemode_workloads": "agent_cases",
    "cluster_two_node_sync": "cluster_case",
    "footprint": "api_cases",
}
CODE_IDS = [
    "codemode_short_burst",
    "codemode_encode_into",
    "codemode_large_preview",
    "codemode_mygo_request",
    "codemode_local_fs_256peers",
    "codemode_emit_queue",
]
SUITE_FILES = [
    "run_bench.py",
    "common.py",
    "api_cases.py",
    "agent_cases.py",
    "mock_llm.py",
    "cluster_case.py",
    "sql_profile.rs",
]


def main():
    import importlib

    check(
        sys.platform != "win32",
        "scripts/bench currently supports macOS and Linux (Unix socket + SQLite phase observer)",
    )
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True, help="Path to the compiled mygo binary")
    p.add_argument(
        "--out",
        type=Path,
        required=True,
        help="Output JSON report path (must be outside the repository, e.g. /tmp/bench.json)",
    )
    p.add_argument(
        "--only",
        help="Comma-separated scenario IDs or individual codemode workload IDs to run",
    )
    args = p.parse_args()
    binary = args.binary.resolve()
    out = args.out.resolve()
    check(binary.is_file(), f"binary not found: {binary}")
    check(
        out != REPO_ROOT and REPO_ROOT not in out.parents,
        f"output must be outside the repository ({REPO_ROOT}), e.g. under /tmp",
    )
    check(out != binary, "output must differ from binary")
    check(out.suffix == ".json", "--out must name a .json file")
    check(sqlite3.sqlite_version_info >= (3, 35, 0), "SQLite 3.35+ is required for RETURNING")

    selected = set(x.strip() for x in args.only.split(",")) if args.only is not None else set(GROUPS)
    unknown = selected - set(GROUPS) - set(CODE_IDS)
    if unknown:
        p.error("unknown scenario IDs: " + ", ".join(sorted(unknown)))
    code_ids = set(CODE_IDS) if "codemode_workloads" in selected else selected & set(CODE_IDS)
    if code_ids:
        selected.add("codemode_workloads")

    atexit.register(clean_all)

    def interrupted(number, frame):
        raise KeyboardInterrupt("benchmark interrupted by signal " + str(number))

    signal.signal(signal.SIGTERM, interrupted)
    old_soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if old_soft < 512:
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(512, hard) if hard >= 0 else 512, hard))

    start = clock()
    utc = lambda: datetime.datetime.now(datetime.timezone.utc).isoformat()
    # Prefer /tmp when available to keep Unix domain socket paths well under macOS's 104-byte limit.
    temp_base = "/tmp" if Path("/tmp").is_dir() else None

    with tempfile.TemporaryDirectory(prefix="mygo-bench-", dir=temp_base) as tmp, Mock() as mock:
        info = dict(
            binary=str(binary),
            binary_bytes=binary.stat().st_size,
            binary_sha256=sha(binary.read_bytes()),
            binary_version=subprocess.check_output([str(binary), "--version"], cwd=tmp, text=True).strip(),
            platform=platform.platform(),
            arch=platform.machine(),
            logical_cpus=os.cpu_count(),
            python=sys.version,
            python_executable=sys.executable,
            sqlite_version=sqlite3.sqlite_version,
            sqlite_binding="fixture and independent verification",
            started_at=utc(),
            seed_pragmas=dict(journal_mode="wal", synchronous="FULL", fullfsync=1),
            daemon_flags=[
                "--foreground",
                "--cluster-local",
                "--cluster-bind 127.0.0.1:0",
                "--listen 127.0.0.1:0",
                "--unix-socket <private>",
            ],
        )
        report = dict(
            format_version=1,
            environment=info,
            methodology=dict(
                warmup="first sample excluded for each workload",
                percentile="nearest-rank p95, median midpoint",
                throughput="total verified units / sum of timed intervals",
                timers="monotonic perf_counter_ns; HTTP GET timings include complete response body, JSON verification afterwards",
                persistence="production daemon configuration (WAL + EXCLUSIVE; live pragmas recorded in environment.live_daemon_sqlite). Offline fixtures use WAL/FULL/fullfsync.",
            ),
            scenarios={},
        )
        try:
            os.environ["SQLITE_TMPDIR"] = tmp
            os.environ["TMPDIR"] = tmp
            env = Env(binary, Path(tmp), mock)
            env.code_ids = code_ids
            info["live_daemon_sqlite"] = env.sqlite_live
            for name, module in GROUPS.items():
                if name not in selected:
                    continue
                print("Running", name, flush=True)
                t = clock()
                result = getattr(importlib.import_module(module), name)(env)
                check(result and not LIVE, f"{name} returned no measurements or leaked a running daemon")
                report["scenarios"][name] = dict(
                    status="passed", elapsed_s=round(ms(t) / 1000, 3), metrics=result
                )
                print(f"{name} passed ({ms(t) / 1000:.2f}s)", flush=True)
        finally:
            clean_all()

    check(not LIVE, "owned daemon still alive")
    for pid in STARTED:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            continue
        raise RuntimeError(f"owned PID {pid} still exists")

    info["suite_files_sha256"] = {f: sha((ROOT / f).read_bytes()) for f in SUITE_FILES}
    info.update(
        finished_at=utc(),
        elapsed_s=round(ms(start) / 1000, 3),
        daemon_processes_reaped=len(STARTED),
        owned_processes_remaining=0,
    )
    report["status"] = "passed"
    report["summary_rows"] = [
        dict(
            scenario=group,
            metric_id=name,
            n=row["n"],
            median_ms=row["median_ms"],
            p95_ms=row["p95_ms"],
            throughput_per_s=row["throughput_per_s"],
            throughput_unit=row["throughput_unit"],
        )
        for group, scenario in report["scenarios"].items()
        for name, row in scenario["metrics"].items()
    ]
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", dir=out.parent, delete=False, encoding="utf8") as f:
        partial = Path(f.name)
        try:
            json.dump(report, f, ensure_ascii=False, indent=2, allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            partial.unlink(missing_ok=True)
            raise
    os.replace(partial, out)
    print(f"Passed in {info['elapsed_s']}s. {out}", flush=True)


if __name__ == "__main__":
    main()
