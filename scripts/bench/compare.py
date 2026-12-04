#!/usr/bin/env python3
"""Compare two MyGo benchmark JSON reports produced by run_bench.py.

Reports binary size, RSS footprint, live SQLite pragmas, geometric-mean & median
speedup across all shared metrics, top improvements, and any regressions.
"""

import sys

sys.dont_write_bytecode = True

import argparse
import json
import math
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO_ROOT = ROOT.parent.parent
MIB = 1024**2
KIB = 1024


def load_report(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if "summary_rows" not in data or "environment" not in data:
        raise ValueError(f"{path} is not a valid run_bench.py report")
    return data


def fmt_mib(num: int | float) -> str:
    return f"{num / MIB:.2f} MiB"


def fmt_delta_bytes(base: int, cand: int) -> str:
    diff = cand - base
    pct = (diff / base * 100.0) if base else 0.0
    sign = "+" if diff >= 0 else ""
    return f"{sign}{diff / KIB:.1f} KiB ({sign}{pct:.1f}%)"


def fmt_ms(val: float) -> str:
    if val >= 100:
        return f"{val:.1f} ms"
    if val >= 10:
        return f"{val:.2f} ms"
    return f"{val:.3f} ms"


def footprint_of(report: dict) -> dict:
    fp = report.get("scenarios", {}).get("footprint", {}).get("metrics", {})
    row = fp.get("upload_download_16MiB", {})
    return {
        "binary_bytes": report["environment"].get("binary_bytes"),
        "idle_rss_bytes": row.get("idle_rss_bytes"),
        "after_transfer_rss_bytes": row.get("after_transfer_rss_bytes"),
        "released_2s_rss_bytes": row.get("released_2s_rss_bytes"),
    }


def compare_reports(base: dict, cand: dict, threshold_pct: float) -> dict:
    base_rows = {(r["scenario"], r["metric_id"]): r for r in base["summary_rows"]}
    cand_rows = {(r["scenario"], r["metric_id"]): r for r in cand["summary_rows"]}
    common_keys = [k for k in base_rows if k in cand_rows]
    if not common_keys:
        raise ValueError("no overlapping metrics between baseline and candidate reports")

    rows = []
    for scenario, metric_id in common_keys:
        b = base_rows[(scenario, metric_id)]
        c = cand_rows[(scenario, metric_id)]
        b_med, c_med = float(b["median_ms"]), float(c["median_ms"])
        speedup = b_med / c_med if c_med > 0 else float("inf")
        delta_pct = ((c_med - b_med) / b_med * 100.0) if b_med > 0 else 0.0
        rows.append(
            dict(
                scenario=scenario,
                metric_id=metric_id,
                baseline_median_ms=b_med,
                candidate_median_ms=c_med,
                baseline_p95_ms=float(b["p95_ms"]),
                candidate_p95_ms=float(c["p95_ms"]),
                speedup=round(speedup, 4),
                delta_pct=round(delta_pct, 2),
            )
        )

    speedups = [r["speedup"] for r in rows]
    geomean = math.exp(sum(math.log(s) for s in speedups) / len(speedups))
    median_speedup = statistics.median(speedups)
    improved = [r for r in rows if r["delta_pct"] <= -threshold_pct]
    regressed = [r for r in rows if r["delta_pct"] >= threshold_pct]
    unchanged = [r for r in rows if -threshold_pct < r["delta_pct"] < threshold_pct]

    return dict(
        baseline=dict(
            version=base["environment"].get("binary_version"),
            sqlite=base["environment"].get("live_daemon_sqlite"),
            footprint=footprint_of(base),
        ),
        candidate=dict(
            version=cand["environment"].get("binary_version"),
            sqlite=cand["environment"].get("live_daemon_sqlite"),
            footprint=footprint_of(cand),
        ),
        summary=dict(
            common_metrics=len(rows),
            threshold_pct=threshold_pct,
            geomean_speedup=round(geomean, 4),
            median_speedup=round(median_speedup, 4),
            improved_count=len(improved),
            regressed_count=len(regressed),
            unchanged_count=len(unchanged),
            missing_in_candidate=[f"{s}.{m}" for s, m in base_rows if (s, m) not in cand_rows],
            added_in_candidate=[f"{s}.{m}" for s, m in cand_rows if (s, m) not in base_rows],
        ),
        rows=rows,
    )


def print_table(title: str, items: list[dict]) -> None:
    if not items:
        return
    print(f"\n{title} ({len(items)}):")
    print(f"  {'metric':42s} {'baseline':>11s} {'candidate':>11s} {'speedup':>8s} {'delta':>8s}")
    for r in items:
        name = f"{r['metric_id']}"
        print(
            f"  {name:42s} {fmt_ms(r['baseline_median_ms']):>11s} "
            f"{fmt_ms(r['candidate_median_ms']):>11s} {r['speedup']:>7.2f}x {r['delta_pct']:>+7.1f}%"
        )


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("baseline", type=Path, help="Baseline JSON report from run_bench.py")
    p.add_argument("candidate", type=Path, help="Candidate JSON report from run_bench.py")
    p.add_argument(
        "--threshold",
        type=float,
        default=5.0,
        help="Minimum median percent delta to classify as improved/regressed (default: 5.0)",
    )
    p.add_argument("--top", type=int, default=10, help="Number of top improvements to show (default: 10)")
    p.add_argument("--all", action="store_true", help="Print all shared metrics instead of only top/regressions")
    p.add_argument("--json", type=Path, help="Optional path (outside the repository) to write comparison JSON")
    args = p.parse_args()

    if args.json is not None:
        out = args.json.resolve()
        if out == REPO_ROOT or REPO_ROOT in out.parents:
            p.error(f"--json output must be outside the repository ({REPO_ROOT}), e.g. under /tmp")

    result = compare_reports(load_report(args.baseline), load_report(args.candidate), args.threshold)
    b, c, s = result["baseline"], result["candidate"], result["summary"]

    print(f"Baseline : {args.baseline} ({b['version']})")
    print(f"Candidate: {args.candidate} ({c['version']})")
    if b["sqlite"] or c["sqlite"]:
        print(f"SQLite   : {b['sqlite']} -> {c['sqlite']}")

    print("\nFootprint:")
    for key, label in [
        ("binary_bytes", "Binary size"),
        ("idle_rss_bytes", "Idle RSS"),
        ("after_transfer_rss_bytes", "After 16 MiB RSS"),
        ("released_2s_rss_bytes", "+2s Release RSS"),
    ]:
        bv, cv = b["footprint"].get(key), c["footprint"].get(key)
        if bv is not None and cv is not None:
            print(f"  {label:18s}: {fmt_mib(bv):>10s} -> {fmt_mib(cv):>10s}  [{fmt_delta_bytes(bv, cv)}]")

    print(
        f"\nSummary ({s['common_metrics']} metrics, threshold +/-{s['threshold_pct']:.1f}%): "
        f"geomean {s['geomean_speedup']:.2f}x | median {s['median_speedup']:.2f}x | "
        f"improved {s['improved_count']} | regressed {s['regressed_count']} | unchanged {s['unchanged_count']}"
    )

    rows = result["rows"]
    if args.all:
        print_table("All metrics", rows)
    else:
        top_gains = sorted(
            [r for r in rows if r["delta_pct"] <= -args.threshold],
            key=lambda r: r["speedup"],
            reverse=True,
        )[: args.top]
        regressions = sorted(
            [r for r in rows if r["delta_pct"] >= args.threshold],
            key=lambda r: r["delta_pct"],
            reverse=True,
        )
        print_table("Top improvements", top_gains)
        print_table("Regressions", regressions)

    if args.json is not None:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(f"\nWrote comparison JSON: {args.json}")


if __name__ == "__main__":
    main()
