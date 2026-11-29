# metrics.py

from __future__ import annotations

import json
import time
from enum import Enum
from itertools import count
from pathlib import Path
from time import localtime, perf_counter, strftime, time_ns
from typing import Any


class MetricType(Enum):
    """
    Metrics measured for this group chat application.
    
    """
    END_END_LATENCY = "END_END_LATENCY" # Client B receives message - client A sends message
    SUBMIT_RTT = "SUBMIT_RTT" # Client submits message  - client ACK receive 
    JOIN_LATENCY = "JOIN_LATENCY" # History rebuild complete  - Client joins group chat 

    RAFT_COMMIT_LATENCY = "raft_commit_latency"
    REJOIN_LATENCY = "rejoin_latency"
    
         

class MetricsCollector:
    """Collect and persist application performance metrics. Metrics measured in milliseconds. """

    def __init__(self, output_file: str | Path) -> None:
        self.output_file = Path(output_file)
        self._next_id = count(1)
        self._active: dict[int, tuple[MetricType, float]] = {}

    def start_measure(self, metric_type: MetricType) -> int:
        """
        Start a measurement. Use record_end_to_end_latency() instead for measuring end to end 
        latency.

        Returns:
            Measurement identifier used when stopping.
        """
        if metric_type == MetricType.END_END_LATENCY:
            raise ValueError(
                "END_TO_END_LATENCY cannot be measured with start_measure() and stop_and_record()."
                " Use record_end_to_end_latency() instead."
            )
        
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

        event = {
            "timestamp": strftime('%Y-%m-%d %H:%M:%S', localtime(time.time())),
            "metric": metric_type.value,
            "duration_ms": round(duration_ms, 5),
            "remarks": remarks
        }

        with self.output_file.open("a", encoding="utf-8") as file:
            json.dump(event, file)
            file.write("\n")

        return duration_ms
    
    
    def cancel_measure(self, measurement_id: int) -> None:
            """
            Remove a measurement without recording it.
            """
    
            self._active.pop(measurement_id, None)
            
            
    def create_e2e_timestamp(self) -> int:
        """
        Create a timestamp that can be embedded into a message and used to measure end-to-end 
        latency by another process. Assumes that if clients run on different machines, the
        machines' clocks are automatically synchronized over Network Time Protocol.

        Returns:
            Unix timestamp in nanoseconds.
        """
        return time_ns()
    
            
    def record_e2e_latency(self, sent_timestamp_ns: int, remarks: Any) -> float:
        """
        Records the end-to-end latency of a message sent from another client to the client that 
        calls this function. Assumes that if clients run on different machines, the machines' 
        clocks are automatically synchronized over Network Time Protocol.

        """
        latency_ms = (time.time_ns() - sent_timestamp_ns) / 1_000_000

        event = {
            "timestamp": strftime('%Y-%m-%d %H:%M:%S', localtime(time.time())),
            "metric": MetricType.END_END_LATENCY.value,
            "latency_ms": round(latency_ms, 5),
            "remarks": remarks
        }

        with self.output_file.open("a", encoding="utf-8") as file:
            json.dump(event, file)
            file.write("\n")

        return latency_ms

    