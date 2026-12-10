from __future__ import annotations

import random
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .models import Manifest
    from .engine import ImageGCCutover


class DeterministicLatencyModel:
    """Deterministic network/storage latency model for cutover SLO validation."""

    def __init__(
        self,
        seed: int,
        base_ms: float = 15.0,
        per_layer_ms: float = 2.1,
        per_mib_ms: float = 0.045,
        jitter_ms: float = 3.2,
        gc_overhead_min: float = 0.015,
        gc_overhead_max: float = 0.085,
    ):
        self.rng = random.Random(seed)
        self.base_ms = base_ms
        self.per_layer_ms = per_layer_ms
        self.per_mib_ms = per_mib_ms
        self.jitter_ms = jitter_ms
        self.gc_overhead_min = gc_overhead_min
        self.gc_overhead_max = gc_overhead_max

    def sample(self, manifest: "Manifest", engine: "ImageGCCutover", gc_active: bool) -> float:
        total_bytes = 0
        for digest in manifest.layer_digests:
            layer = engine.layers.get(digest)
            if layer is not None:
                total_bytes += layer.size_bytes
        mib = total_bytes / (1024.0 * 1024.0)
        value = (
            self.base_ms
            + len(manifest.layer_digests) * self.per_layer_ms
            + mib * self.per_mib_ms
            + self.rng.uniform(0.0, self.jitter_ms)
        )
        if gc_active:
            overhead = self.rng.uniform(self.gc_overhead_min, self.gc_overhead_max)
            value *= 1.0 + overhead
        return round(value, 3)
