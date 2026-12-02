#!/usr/bin/env python3
"""Print a per-metric summary table for one or more metrics JSONL files.

Run from the repository root:

    uv run python scripts/report_metrics.py benchmark_out
    uv run python scripts/report_metrics.py metrics_client_alice.jsonl
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from metrics import summarize  # noqa: E402


def parse_args() -> argparse.Namespace:
    """Parse the report command line arguments."""
    parser = argparse.ArgumentParser(description="Summarize metrics JSONL files.")
    parser.add_argument(
        "paths",
        nargs="+",
        help="Metrics JSONL files, or directories containing metrics_*.jsonl files.",
    )
    return parser.parse_args()


def collect_files(paths: list[str]) -> list[Path]:
    """Expand the given paths into a sorted list of metrics JSONL files."""
    files: list[Path] = []
    for raw in paths:
        path = Path(raw)
        if path.is_dir():
            files.extend(sorted(path.glob("metrics_*.jsonl")))
        else:
            files.append(path)
    return files


def main() -> int:
    """Print a summary table for every metrics file."""
    args = parse_args()
    files = collect_files(args.paths)
    if not files:
        print("no metrics files found", file=sys.stderr)
        return 1

    for path in files:
        print()
        print(path.name)
        summary = summarize(path)
        if not summary:
            print("  (no samples)")
            continue
        for metric, stats in summary.items():
            unit = "msg/s" if metric == "THROUGHPUT" else "ms"
            print(
                f"  {metric:<18} n={int(stats['count']):<5} "
                f"mean={stats['mean']:<10} p50={stats['p50']:<10} "
                f"p95={stats['p95']:<10} p99={stats['p99']:<10} "
                f"max={stats['max']:<10} ({unit})"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
