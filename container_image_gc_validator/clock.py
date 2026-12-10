from __future__ import annotations

import time


class Clock:
    """Monotonic time source used by deterministic simulations and real runs."""

    def now_ms(self) -> int:
        raise NotImplementedError

    def perf_ms(self) -> float:
        return time.perf_counter() * 1000.0


class SystemClock(Clock):
    def now_ms(self) -> int:
        return time.monotonic_ns() // 1_000_000


class VirtualClock(Clock):
    def __init__(self, start_ms: int = 0):
        self._now_ms = int(start_ms)

    def now_ms(self) -> int:
        return self._now_ms

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("virtual clock cannot move backwards")
        self._now_ms += int(delta_ms)
        return self._now_ms
