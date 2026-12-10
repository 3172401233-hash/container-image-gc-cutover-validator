from __future__ import annotations

import math
from collections import defaultdict
from typing import Dict, List, Optional


def percentile(samples: List[float], percent: float) -> float:
    if not samples:
        return 0.0
    if percent <= 0:
        return min(samples)
    if percent >= 100:
        return max(samples)
    ordered = sorted(samples)
    position = (len(ordered) - 1) * (percent / 100.0)
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return float(ordered[lower])
    weight = position - lower
    return float(ordered[lower] * (1.0 - weight) + ordered[upper] * weight)


class Metrics:
    def __init__(self) -> None:
        self.pull_attempts = 0
        self.pull_successes = 0
        self.pull_failures = 0
        self.pull_latency_ms: List[float] = []
        self.phase_latency_ms: Dict[str, List[float]] = defaultdict(list)
        self.container_starts = 0
        self.container_start_failures = 0
        self.container_stops = 0
        self.tag_updates = 0
        self.gc_runs_completed = 0
        self.gc_runs_interrupted = 0
        self.gc_layers_deleted = 0
        self.gc_bytes_freed = 0
        self.gc_protected_skips = 0
        self.gc_reconciled_deleted = 0
        self.staging_artifacts_cleaned = 0
        self.staging_bytes_cleaned = 0
        self.staging_cleanup_latency_ms: List[float] = []
        self.counters: Dict[str, int] = defaultdict(int)

    def record_pull(self, success: bool, latency_ms: Optional[float], phase: str = "") -> None:
        self.pull_attempts += 1
        if success:
            self.pull_successes += 1
        else:
            self.pull_failures += 1
        if latency_ms is not None:
            value = float(latency_ms)
            self.pull_latency_ms.append(value)
            if phase:
                self.phase_latency_ms[phase].append(value)

    def record_staging_cleanup(self, latency_ms: float, bytes_cleaned: int) -> None:
        self.staging_artifacts_cleaned += 1
        self.staging_bytes_cleaned += int(bytes_cleaned)
        self.staging_cleanup_latency_ms.append(float(latency_ms))

    def success_rate(self) -> float:
        if not self.pull_attempts:
            return 1.0
        return self.pull_successes / self.pull_attempts

    def p95(self, phase: str = "") -> float:
        samples = self.phase_latency_ms.get(phase, []) if phase else self.pull_latency_ms
        return percentile(samples, 95)

    def max_staging_cleanup_latency(self) -> float:
        return max(self.staging_cleanup_latency_ms, default=0.0)

    def to_dict(self) -> dict:
        return {
            "pull_attempts": self.pull_attempts,
            "pull_successes": self.pull_successes,
            "pull_failures": self.pull_failures,
            "pull_success_rate": round(self.success_rate(), 6),
            "pull_p95_overall_ms": round(self.p95(), 3),
            "baseline_p95_ms": round(self.p95("baseline"), 3),
            "cutover_p95_ms": round(self.p95("cutover"), 3),
            "container_starts": self.container_starts,
            "container_start_failures": self.container_start_failures,
            "container_stops": self.container_stops,
            "tag_updates": self.tag_updates,
            "gc_runs_completed": self.gc_runs_completed,
            "gc_runs_interrupted": self.gc_runs_interrupted,
            "gc_layers_deleted": self.gc_layers_deleted,
            "gc_bytes_freed": self.gc_bytes_freed,
            "gc_protected_skips": self.gc_protected_skips,
            "gc_reconciled_deleted": self.gc_reconciled_deleted,
            "staging_artifacts_cleaned": self.staging_artifacts_cleaned,
            "staging_bytes_cleaned": self.staging_bytes_cleaned,
            "max_staging_cleanup_latency_ms": round(
                self.max_staging_cleanup_latency(), 3
            ),
            "counters": dict(self.counters),
        }
