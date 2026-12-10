from __future__ import annotations


class GCValidatorError(Exception):
    """Base class for all coordinator and validator errors."""


class DigestError(GCValidatorError):
    """A layer or manifest digest is not canonical."""


class ManifestNotFoundError(GCValidatorError):
    """A manifest digest is not registered in the catalog."""


class TagNotFoundError(GCValidatorError):
    """A repository tag does not exist."""


class LayerNotFoundError(GCValidatorError):
    """A referenced layer is absent from the local catalog."""


class LayerChainIncompleteError(GCValidatorError):
    """A manifest chain cannot be started because one or more layers are unavailable."""

    def __init__(self, manifest_digest: str, missing: list[str]):
        self.manifest_digest = manifest_digest
        self.missing = tuple(missing)
        super().__init__(
            f"manifest {manifest_digest} has incomplete chain: {', '.join(missing)}"
        )


class TombstonedLayerError(GCValidatorError):
    """A GC-deleted layer cannot be published as a valid layer again."""

    def __init__(self, digest: str, run_id: str):
        self.digest = digest
        self.run_id = run_id
        super().__init__(f"layer {digest} was deleted by GC run {run_id} and is tombstoned")


class MemoryBudgetExceededError(GCValidatorError):
    """A bounded metadata structure exceeded its configured memory budget."""

    def __init__(self, name: str, used: int, limit: int, requested: int = 0):
        self.name = name
        self.used = used
        self.limit = limit
        self.requested = requested
        super().__init__(
            f"{name} memory budget exceeded: used={used} bytes, "
            f"limit={limit} bytes, requested={requested} bytes"
        )


class GCInterruptedError(GCValidatorError):
    """A GC worker was interrupted after durable progress."""

    def __init__(self, run_id: str, deleted_count: int):
        self.run_id = run_id
        self.deleted_count = deleted_count
        super().__init__(f"GC run {run_id} interrupted after {deleted_count} deletions")


class MaintenanceWindowExceededError(GCValidatorError):
    """A GC run cannot finish its remaining batch inside the maintenance window."""

    def __init__(self, run_id: str, elapsed_ms: float, window_ms: int, remaining: int):
        self.run_id = run_id
        self.elapsed_ms = elapsed_ms
        self.window_ms = window_ms
        self.remaining = remaining
        super().__init__(
            f"GC run {run_id} exceeded window: elapsed={elapsed_ms:.1f}ms, "
            f"window={window_ms}ms, remaining={remaining}"
        )


class PullStateError(GCValidatorError):
    """A pull transition is invalid for its current state."""
