from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Tuple

from .errors import DigestError

DIGEST_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")


def digest_for_seed(seed: str) -> str:
    return "sha256:" + hashlib.sha256(seed.encode("utf-8")).hexdigest()


def validate_digest(digest: str) -> str:
    if not isinstance(digest, str) or not DIGEST_PATTERN.match(digest):
        raise DigestError(f"invalid canonical sha256 digest: {digest!r}")
    return digest


def manifest_digest(layer_digests: Tuple[str, ...]) -> str:
    payload = json.dumps(
        {"schemaVersion": 2, "layers": list(layer_digests)},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(payload).hexdigest()


class LayerState(str, Enum):
    PRESENT = "present"
    STAGING = "staging"
    DELETING = "deleting"
    DELETED = "deleted"


class PullState(str, Enum):
    DOWNLOADING = "downloading"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class StagingState(str, Enum):
    WRITING = "writing"
    PARTIAL = "partial"
    CLEANED = "cleaned"


class ContainerState(str, Enum):
    RUNNING = "running"
    STOPPED = "stopped"


class RootKind(str, Enum):
    PULL = "pull"
    CONTAINER = "container"
    TAG = "tag"


class GCRunStatus(str, Enum):
    PLANNED = "planned"
    RUNNING = "running"
    COMPLETED = "completed"
    INTERRUPTED = "interrupted"
    WINDOW_EXCEEDED = "window_exceeded"
    FAILED = "failed"


@dataclass
class ValidatorConfig:
    maintenance_window_ms: int = 30_000
    gc_batch_size: int = 64
    gc_delete_cost_ms_per_layer: float = 2.0
    gc_max_history_runs: int = 16
    reference_memory_budget_bytes: int = 8 * 1024 * 1024
    gc_task_memory_budget_bytes: int = 4 * 1024 * 1024
    tag_history_memory_budget_bytes: int = 2 * 1024 * 1024
    tag_history_max_entries: int = 64
    failed_pull_grace_ms: int = 5_000
    staging_reap_batch_size: int = 32
    staging_cleanup_bound_ms: int = 7_000
    pull_success_target: float = 0.99
    p95_overhead_limit: float = 0.15
    recovery_target: float = 0.95

    def validate(self) -> None:
        positive = {
            "maintenance_window_ms": self.maintenance_window_ms,
            "gc_batch_size": self.gc_batch_size,
            "gc_max_history_runs": self.gc_max_history_runs,
            "reference_memory_budget_bytes": self.reference_memory_budget_bytes,
            "gc_task_memory_budget_bytes": self.gc_task_memory_budget_bytes,
            "tag_history_memory_budget_bytes": self.tag_history_memory_budget_bytes,
            "tag_history_max_entries": self.tag_history_max_entries,
            "failed_pull_grace_ms": self.failed_pull_grace_ms,
            "staging_reap_batch_size": self.staging_reap_batch_size,
            "staging_cleanup_bound_ms": self.staging_cleanup_bound_ms,
        }
        for name, value in positive.items():
            if value <= 0:
                raise ValueError(f"config.{name} must be positive")
        if not 0.0 < self.pull_success_target <= 1.0:
            raise ValueError("pull_success_target must be in (0, 1]")
        if self.p95_overhead_limit < 0:
            raise ValueError("p95_overhead_limit must be non-negative")
        if not 0.0 < self.recovery_target <= 1.0:
            raise ValueError("recovery_target must be in (0, 1]")


@dataclass
class Layer:
    digest: str
    size_bytes: int
    parent_digest: Optional[str] = None
    state: LayerState = LayerState.PRESENT
    created_at_ms: int = 0
    deleted_at_ms: Optional[int] = None
    delete_calls: int = 0
    deletion_run_id: Optional[str] = None

    def estimated_bytes(self) -> int:
        return 96 + len(self.digest) + len(self.parent_digest or "") + 8


@dataclass
class Tombstone:
    digest: str
    size_bytes: int
    run_id: str
    deleted_at_ms: int
    reason: str = "gc-deleted"

    def estimated_bytes(self) -> int:
        return 128 + len(self.digest) + len(self.run_id) + len(self.reason)


@dataclass
class Manifest:
    digest: str
    layer_digests: Tuple[str, ...]
    created_at_ms: int = 0
    name: str = ""

    def total_size_bytes(self, layers: Dict[str, Layer]) -> int:
        return sum(layers[d].size_bytes for d in self.layer_digests if d in layers)


@dataclass
class Tag:
    repository: str
    name: str
    manifest_digest: str
    retained: bool = True
    version: int = 1
    updated_at_ms: int = 0

    @property
    def key(self) -> Tuple[str, str]:
        return self.repository, self.name

    @property
    def reference(self) -> str:
        return f"{self.repository}:{self.name}"

    def estimated_bytes(self) -> int:
        return 128 + len(self.repository) + len(self.name) + len(self.manifest_digest)


@dataclass
class TagHistoryEntry:
    seq: int
    repository: str
    tag: str
    old_manifest_digest: Optional[str]
    new_manifest_digest: str
    at_ms: int
    reason: str

    def estimated_bytes(self) -> int:
        return (
            160
            + len(self.repository)
            + len(self.tag)
            + len(self.old_manifest_digest or "")
            + len(self.new_manifest_digest)
            + len(self.reason)
        )

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "repository": self.repository,
            "tag": self.tag,
            "old_manifest_digest": self.old_manifest_digest,
            "new_manifest_digest": self.new_manifest_digest,
            "at_ms": self.at_ms,
            "reason": self.reason,
        }


@dataclass
class RootRef:
    root_id: str
    kind: RootKind
    display_name: str
    manifest_digest: str
    layer_digests: Tuple[str, ...]
    created_at_ms: int

    def estimated_bytes(self) -> int:
        return (
            160
            + len(self.root_id)
            + len(self.display_name)
            + len(self.manifest_digest)
            + sum(len(digest) for digest in self.layer_digests)
        )


@dataclass
class Container:
    container_id: str
    repository: str
    tag: str
    manifest_digest: str
    state: ContainerState
    started_at_ms: int
    stopped_at_ms: Optional[int] = None

    def estimated_bytes(self) -> int:
        return 128 + len(self.container_id) + len(self.repository) + len(self.tag) + len(
            self.manifest_digest
        )


@dataclass
class PullAttempt:
    pull_id: str
    repository: Optional[str]
    reference: str
    manifest_digest: str
    layer_digests: Tuple[str, ...]
    state: PullState
    started_at_ms: int
    phase: str = ""
    finished_at_ms: Optional[int] = None
    failure_at_ms: Optional[int] = None
    latency_ms: Optional[float] = None
    error: Optional[str] = None
    started_perf_ns: int = 0
    committed_layers: List[str] = field(default_factory=list)

    def estimated_bytes(self) -> int:
        return (
            180
            + len(self.pull_id)
            + len(self.repository or "")
            + len(self.reference)
            + len(self.manifest_digest)
            + sum(len(d) for d in self.layer_digests)
            + len(self.error or "")
        )


@dataclass
class StagingArtifact:
    artifact_id: str
    pull_id: str
    layer_digest: str
    relative_path: str
    size_bytes: int
    bytes_written: int
    state: StagingState
    created_at_ms: int
    failed_at_ms: Optional[int] = None
    expires_at_ms: Optional[int] = None
    cleaned_at_ms: Optional[int] = None

    def estimated_bytes(self) -> int:
        return (
            128
            + len(self.artifact_id)
            + len(self.pull_id)
            + len(self.layer_digest)
            + len(self.relative_path)
        )


@dataclass
class GCItem:
    digest: str
    size_bytes: int
    status: str
    at_ms: int
    run_id: str

    def estimated_bytes(self) -> int:
        return 96 + len(self.digest) + len(self.status) + len(self.run_id)

    def to_dict(self) -> dict:
        return {
            "digest": self.digest,
            "size_bytes": self.size_bytes,
            "status": self.status,
            "at_ms": self.at_ms,
            "run_id": self.run_id,
        }


@dataclass
class GCRun:
    run_id: str
    status: GCRunStatus
    started_at_ms: int
    deadline_ms: int
    window_ms: int
    candidate_count: int = 0
    deleted_count: int = 0
    skipped_referenced: int = 0
    reconciled_deleted: int = 0
    bytes_freed: int = 0
    elapsed_ms: float = 0.0
    completed_at_ms: Optional[int] = None
    interruption_reason: Optional[str] = None
    recent_items: List[GCItem] = field(default_factory=list)

    def estimated_bytes(self) -> int:
        recent = sum(item.estimated_bytes() for item in self.recent_items[-128:])
        return 256 + len(self.run_id) + len(self.interruption_reason or "") + recent

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "status": self.status.value,
            "started_at_ms": self.started_at_ms,
            "deadline_ms": self.deadline_ms,
            "window_ms": self.window_ms,
            "candidate_count": self.candidate_count,
            "deleted_count": self.deleted_count,
            "skipped_referenced": self.skipped_referenced,
            "reconciled_deleted": self.reconciled_deleted,
            "bytes_freed": self.bytes_freed,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "completed_at_ms": self.completed_at_ms,
            "interruption_reason": self.interruption_reason,
            "recent_items": [item.to_dict() for item in self.recent_items[-32:]],
        }


@dataclass
class GCPlan:
    run: GCRun
    candidates: List[str]
    cursor: int = 0


@dataclass
class GCProcessResult:
    processed: int = 0
    deleted: int = 0
    skipped_referenced: int = 0
    items: List[GCItem] = field(default_factory=list)
    window_exceeded: bool = False


@dataclass
class CleanupReport:
    processed: int
    bytes_cleaned: int
    remaining_due: int
    max_latency_ms: float
    at_ms: int
    items: List[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "processed": self.processed,
            "bytes_cleaned": self.bytes_cleaned,
            "remaining_due": self.remaining_due,
            "max_latency_ms": round(self.max_latency_ms, 3),
            "at_ms": self.at_ms,
            "items": self.items,
        }


@dataclass
class MemoryReport:
    references: dict
    gc_tasks: dict
    tag_history: dict
    total_used_bytes: int
    total_budget_bytes: int
    within_budget: bool
