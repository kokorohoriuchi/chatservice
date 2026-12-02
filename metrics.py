# metrics.py

from __future__ import annotations

import json
import time
from enum import Enum
from itertools import count
from pathlib import Path
from time import localtime, perf_counter, strftime
from typing import Any


class MetricType(Enum):
    """Metrics measured for this group chat application.

    Every latency is measured between two points inside a single process, so no
    two machines' clocks are ever compared. This keeps the numbers valid without
    NTP.
    """

    SUBMIT_RTT = "SUBMIT_RTT"  # Client submits message - client receives SEND_MESSAGE_REPLY
    JOIN_LATENCY = "JOIN_LATENCY"  # Client connects - history rebuild complete
    COMMIT_LATENCY = "COMMIT_LATENCY"  # Leader appends entry - entry committed
    BROADCAST_LATENCY = "BROADCAST_LATENCY"  # Entry committed - pushed to local chat server
    E2E_SELF_LATENCY = "E2E_SELF_LATENCY"  # Client sends - own message returns via broadcast
    THROUGHPUT = "THROUGHPUT"  # Committed messages per second at the leader
    
         

class MetricsCollector:
    """Collect and persist application performance metrics. Metrics measured in milliseconds. """

    def __init__(self, output_file: str | Path) -> None:
        self.output_file = Path(output_file)
        self._next_id = count(1)
        self._active: dict[int, tuple[MetricType, float]] = {}

    def start_measure(self, metric_type: MetricType) -> int:
        """Start a measurement and return the identifier used to stop it."""
        measurement_id = next(self._next_id)

        self._active[measurement_id] = (
            metric_type,
            perf_counter(),
        )

        return measurement_id
  

    def stop_and_record(self, measurement_id: int, remarks: str = "") -> float | None:
        """
        Stop a measurement and persist the result.

        Returns:
            Duration in milliseconds,
            or None if the measurement does not exist.
        """

        measurement = self._active.pop(measurement_id, None)

        if measurement is None:
            return None

        metric_type, start_time = measurement

        duration_ms = (perf_counter() - start_time) * 1000

        self.record_duration(metric_type, duration_ms, remarks)

        return duration_ms
    
    
    def cancel_measure(self, measurement_id: int) -> None:
        """Remove a measurement without recording it."""
        self._active.pop(measurement_id, None)

    def record_duration(
        self, metric_type: MetricType, duration_ms: float, remarks: str = ""
    ) -> None:
        """Persist a latency measured between two points in this process."""
        self._write(
            {
                "timestamp": strftime("%Y-%m-%d %H:%M:%S", localtime(time.time())),
                "metric": metric_type.value,
                "duration_ms": round(duration_ms, 5),
                "remarks": remarks,
            }
        )

    def record_throughput(
        self, count: int, window_seconds: float, remarks: str = ""
    ) -> None:
        """Persist a throughput sample measured over a window in this process."""
        throughput = count / window_seconds if window_seconds > 0 else 0.0
        self._write(
            {
                "timestamp": strftime("%Y-%m-%d %H:%M:%S", localtime(time.time())),
                "metric": MetricType.THROUGHPUT.value,
                "throughput_per_sec": round(throughput, 5),
                "count": count,
                "window_seconds": round(window_seconds, 5),
                "remarks": remarks,
            }
        )

    def _write(self, event: dict[str, Any]) -> None:
        """Append one event as a JSON line to the output file."""
        with self.output_file.open("a", encoding="utf-8") as file:
            json.dump(event, file)
            file.write("\n")


def _percentile(ordered: list[float], fraction: float) -> float:
    """Return the nearest-rank percentile of a sorted list of samples."""
    index = min(len(ordered) - 1, int(fraction * len(ordered)))
    return ordered[index]


def _stats(values: list[float]) -> dict[str, float]:
    """Return count, mean, p50, p95, p99 and max for a list of samples."""
    ordered = sorted(values)
    return {
        "count": float(len(ordered)),
        "mean": round(sum(ordered) / len(ordered), 5),
        "p50": round(_percentile(ordered, 0.50), 5),
        "p95": round(_percentile(ordered, 0.95), 5),
        "p99": round(_percentile(ordered, 0.99), 5),
        "max": round(ordered[-1], 5),
    }


def summarize(path: str | Path) -> dict[str, dict[str, float]]:
    """Read a metrics JSONL file and return per-metric summary statistics.

    Latency metrics report count, mean, p50, p95, p99 and max in milliseconds.
    THROUGHPUT reports the same statistics in messages per second.
    """
    metrics_path = Path(path)
    if not metrics_path.exists():
        return {}

    samples: dict[str, list[float]] = {}
    with metrics_path.open("r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if not line:
                continue
            event = json.loads(line)
            metric = event["metric"]
            if metric == MetricType.THROUGHPUT.value:
                samples.setdefault(metric, []).append(event["throughput_per_sec"])
            else:
                samples.setdefault(metric, []).append(event["duration_ms"])

    return {metric: _stats(values) for metric, values in samples.items()}

    