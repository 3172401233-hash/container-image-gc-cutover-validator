from __future__ import annotations

from collections import deque
from typing import Any, Deque, Generic, Optional, Tuple, TypeVar

from .errors import MemoryBudgetExceededError

T = TypeVar("T")


class MemoryBudget:
    def __init__(self, name: str, limit_bytes: int):
        if limit_bytes <= 0:
            raise ValueError("memory budget must be positive")
        self.name = name
        self.limit_bytes = int(limit_bytes)
        self.used_bytes = 0
        self.peak_bytes = 0

    def reserve(self, bytes_needed: int) -> None:
        bytes_needed = int(bytes_needed)
        if bytes_needed < 0:
            raise ValueError("cannot reserve negative memory")
        if self.used_bytes + bytes_needed > self.limit_bytes:
            raise MemoryBudgetExceededError(
                self.name, self.used_bytes, self.limit_bytes, bytes_needed
            )
        self.used_bytes += bytes_needed
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)

    def release(self, bytes_released: int) -> None:
        self.used_bytes = max(0, self.used_bytes - int(bytes_released))

    def usage(self) -> int:
        return self.used_bytes

    def snapshot(self) -> dict:
        return {
            "name": self.name,
            "used_bytes": self.used_bytes,
            "peak_bytes": self.peak_bytes,
            "limit_bytes": self.limit_bytes,
            "within_budget": self.used_bytes <= self.limit_bytes,
        }


class BoundedByteLog(Generic[T]):
    """A ring buffer bounded by both record count and estimated byte footprint."""

    def __init__(self, max_entries: int, max_bytes: int):
        if max_entries <= 0 or max_bytes <= 0:
            raise ValueError("bounded log limits must be positive")
        self.max_entries = int(max_entries)
        self.max_bytes = int(max_bytes)
        self.items: Deque[T] = deque()
        self.bytes_used = 0
        self.peak_bytes = 0
        self.evicted_entries = 0

    def add(self, item: T, estimated_bytes: int) -> T:
        size = max(1, int(estimated_bytes))
        self.items.append(item)
        self.bytes_used += size
        self.peak_bytes = max(self.peak_bytes, self.bytes_used)
        while (
            len(self.items) > self.max_entries
            or self.bytes_used > self.max_bytes
        ):
            oldest = self.items.popleft()
            self.bytes_used -= self._item_size(oldest)
            self.evicted_entries += 1
        return item

    def _item_size(self, item: T) -> int:
        size = getattr(item, "estimated_bytes", None)
        if callable(size):
            return max(1, int(size()))
        if isinstance(size, int):
            return max(1, size)
        return 128

    def __len__(self) -> int:
        return len(self.items)

    def snapshot(self) -> dict:
        return {
            "entries": len(self.items),
            "used_bytes": self.bytes_used,
            "peak_bytes": self.peak_bytes,
            "max_entries": self.max_entries,
            "max_bytes": self.max_bytes,
            "evicted_entries": self.evicted_entries,
            "within_budget": self.bytes_used <= self.max_bytes
            and len(self.items) <= self.max_entries,
        }
