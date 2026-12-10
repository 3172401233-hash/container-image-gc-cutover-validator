from __future__ import annotations

import itertools
import threading
import time
from typing import Iterable, List, Optional, Sequence, Tuple

from .budget import BoundedByteLog
from .clock import Clock, SystemClock
from .errors import (
    LayerChainIncompleteError,
    ManifestNotFoundError,
    PullStateError,
    TagNotFoundError,
    TombstonedLayerError,
)
from .gc import GarbageCollector
from .journal import GCJournal
from .metrics import Metrics
from .models import (
    CleanupReport,
    Container,
    ContainerState,
    GCRun,
    Layer,
    LayerState,
    Manifest,
    MemoryReport,
    PullAttempt,
    PullState,
    RootKind,
    RootRef,
    StagingArtifact,
    StagingState,
    Tag,
    TagHistoryEntry,
    Tombstone,
    ValidatorConfig,
    validate_digest,
)
from .references import ReferenceManager


class ImageGCCutover:
    """Thread-safe in-process coordinator for image pull/start/tag/GC cutover.

    All public state transitions take the same re-entrant lock. Production
    deployments can replace the in-memory tables and lock with SQLite
    ``BEGIN IMMEDIATE`` transactions while preserving the same claim,
    reference-check, tombstone, and resume protocol.
    """

    def __init__(
        self,
        config: Optional[ValidatorConfig] = None,
        clock: Optional[Clock] = None,
        journal_path: Optional[str] = None,
    ):
        self.config = config or ValidatorConfig()
        self.config.validate()
        self.clock = clock or SystemClock()
        self.lock = threading.RLock()
        self.gc_serial_lock = threading.Lock()
        self.metrics = Metrics()
        self.journal = GCJournal(journal_path)
        self.references = ReferenceManager(self.config.reference_memory_budget_bytes)

        self.layers: dict[str, Layer] = {}
        self.manifests: dict[str, Manifest] = {}
        self.tags: dict[Tuple[str, str], Tag] = {}
        self.tag_history = BoundedByteLog[TagHistoryEntry](
            max_entries=self.config.tag_history_max_entries,
            max_bytes=self.config.tag_history_memory_budget_bytes,
        )
        self.containers: dict[str, Container] = {}
        self.pulls: dict[str, PullAttempt] = {}
        self.staging: dict[str, StagingArtifact] = {}
        self.tombstones: dict[str, Tombstone] = {}

        self._sequence = itertools.count(1)
        self._tag_history_seq = 0
        self.gc = GarbageCollector(self, self.journal)

    @property
    def refs(self) -> ReferenceManager:
        return self.references

    def next_sequence(self, _prefix: str = "") -> int:
        return next(self._sequence)

    # ------------------------------------------------------------------
    # Catalog and tag mutations
    # ------------------------------------------------------------------

    def add_layer(
        self,
        digest: str,
        size_bytes: int = 0,
        parent_digest: Optional[str] = None,
        state: LayerState = LayerState.PRESENT,
        created_at_ms: Optional[int] = None,
    ) -> Layer:
        validate_digest(digest)
        with self.lock:
            tombstone = self.tombstones.get(digest)
            if tombstone is not None:
                raise TombstonedLayerError(digest, tombstone.run_id)
            existing = self.layers.get(digest)
            if existing is not None:
                return existing
            layer = Layer(
                digest=digest,
                size_bytes=max(0, int(size_bytes)),
                parent_digest=parent_digest,
                state=state,
                created_at_ms=self.clock.now_ms() if created_at_ms is None else created_at_ms,
            )
            self.layers[digest] = layer
            return layer

    def publish_layer(
        self,
        digest: str,
        size_bytes: int = 0,
        parent_digest: Optional[str] = None,
    ) -> Layer:
        return self.add_layer(digest, size_bytes, parent_digest, LayerState.PRESENT)

    def add_manifest(
        self,
        layer_digests: Sequence[str],
        digest: Optional[str] = None,
        name: str = "",
    ) -> Manifest:
        digests = tuple(validate_digest(value) for value in layer_digests)
        with self.lock:
            for layer_digest in digests:
                if layer_digest not in self.layers:
                    raise ManifestNotFoundError(f"layer {layer_digest} is not registered")
            manifest_digest = digest or self._manifest_digest(digests)
            validate_digest(manifest_digest)
            existing = self.manifests.get(manifest_digest)
            if existing is not None:
                return existing
            manifest = Manifest(
                digest=manifest_digest,
                layer_digests=digests,
                created_at_ms=self.clock.now_ms(),
                name=name,
            )
            self.manifests[manifest_digest] = manifest
            return manifest

    @staticmethod
    def _manifest_digest(layer_digests: Tuple[str, ...]) -> str:
        import hashlib
        import json

        payload = json.dumps(
            {"schemaVersion": 2, "layers": list(layer_digests)},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return "sha256:" + hashlib.sha256(payload).hexdigest()

    def _tag_root(self, tag: Tag) -> RootRef:
        manifest = self.manifests[tag.manifest_digest]
        return RootRef(
            root_id=f"tag:{tag.repository}:{tag.name}",
            kind=RootKind.TAG,
            display_name=tag.reference,
            manifest_digest=tag.manifest_digest,
            layer_digests=manifest.layer_digests,
            created_at_ms=tag.updated_at_ms,
        )

    def put_tag(
        self,
        repository: str,
        name: str,
        manifest_digest: str,
        retained: bool = True,
        reason: str = "tag_put",
    ) -> Tag:
        with self.lock:
            return self._upsert_tag(repository, name, manifest_digest, retained, reason)

    def update_tag(
        self,
        repository: str,
        name: str,
        manifest_digest: str,
        reason: str = "tag_update",
    ) -> Tag:
        with self.lock:
            return self._upsert_tag(repository, name, manifest_digest, True, reason)

    def update_tags(
        self,
        updates: Sequence[Tuple[str, str, str]],
        reason: str = "cross_repository_tag_update",
    ) -> List[Tag]:
        with self.lock:
            for repository, name, manifest_digest in updates:
                if manifest_digest not in self.manifests:
                    raise ManifestNotFoundError(manifest_digest)
            return [
                self._upsert_tag(repository, name, manifest_digest, True, reason)
                for repository, name, manifest_digest in updates
            ]

    def _upsert_tag(
        self,
        repository: str,
        name: str,
        manifest_digest: str,
        retained: bool,
        reason: str,
    ) -> Tag:
        if manifest_digest not in self.manifests:
            raise ManifestNotFoundError(manifest_digest)
        key = (repository, name)
        old = self.tags.get(key)
        now = self.clock.now_ms()
        tag = Tag(
            repository=repository,
            name=name,
            manifest_digest=manifest_digest,
            retained=retained,
            version=(old.version + 1 if old else 1),
            updated_at_ms=now,
        )
        root = self._tag_root(tag)
        self.references.replace(root)
        self.tags[key] = tag
        self._tag_history_seq += 1
        entry = TagHistoryEntry(
            seq=self._tag_history_seq,
            repository=repository,
            tag=name,
            old_manifest_digest=old.manifest_digest if old else None,
            new_manifest_digest=manifest_digest,
            at_ms=now,
            reason=reason,
        )
        self.tag_history.add(entry, entry.estimated_bytes())
        self.metrics.tag_updates += 1
        return tag

    # ------------------------------------------------------------------
    # Pulls and bounded staging cleanup
    # ------------------------------------------------------------------

    def start_pull(
        self,
        repository: Optional[str] = None,
        reference: Optional[str] = None,
        manifest_digest: Optional[str] = None,
        pull_id: Optional[str] = None,
        phase: str = "",
    ) -> PullAttempt:
        with self.lock:
            display_reference = reference or manifest_digest or "unknown"
            if manifest_digest is None and repository is not None and reference is not None:
                tag = self.tags.get((repository, reference))
                if tag is None:
                    raise TagNotFoundError(f"{repository}:{reference}")
                manifest_digest = tag.manifest_digest
                display_reference = tag.reference
            if manifest_digest is None:
                raise ValueError("either manifest_digest or repository+reference is required")
            if manifest_digest not in self.manifests:
                raise ManifestNotFoundError(manifest_digest)

            pull_id = pull_id or f"pull-{self.next_sequence('pull'):04d}"
            if pull_id in self.pulls:
                raise ValueError(f"pull already exists: {pull_id}")
            manifest = self.manifests[manifest_digest]
            now = self.clock.now_ms()
            pull = PullAttempt(
                pull_id=pull_id,
                repository=repository,
                reference=display_reference,
                manifest_digest=manifest_digest,
                layer_digests=manifest.layer_digests,
                state=PullState.DOWNLOADING,
                started_at_ms=now,
                phase=phase,
                started_perf_ns=time.perf_counter_ns(),
            )
            self.pulls[pull_id] = pull
            self.references.add(
                RootRef(
                    root_id=f"pull:{pull_id}",
                    kind=RootKind.PULL,
                    display_name=f"pull {pull_id} {display_reference}",
                    manifest_digest=manifest_digest,
                    layer_digests=manifest.layer_digests,
                    created_at_ms=now,
                )
            )
            self.metrics.counters["pulls_started"] += 1
            return pull

    def pull_image(self, repository: str, tag: str, pull_id: Optional[str] = None,
                   phase: str = "real") -> PullAttempt:
        pull = self.start_pull(repository=repository, reference=tag, pull_id=pull_id, phase=phase)
        self.complete_pull(pull.pull_id)
        return pull

    def begin_layer_download(
        self,
        pull_id: str,
        layer_digest: str,
        size_bytes: int = 0,
        parent_digest: Optional[str] = None,
    ) -> StagingArtifact:
        validate_digest(layer_digest)
        with self.lock:
            pull = self._get_active_pull(pull_id)
            now = self.clock.now_ms()
            layer = self.layers.get(layer_digest)
            if layer is None:
                self.layers[layer_digest] = Layer(
                    digest=layer_digest,
                    size_bytes=max(0, int(size_bytes)),
                    parent_digest=parent_digest,
                    state=LayerState.STAGING,
                    created_at_ms=now,
                )
            artifact_id = f"stage-{pull_id}-{layer_digest.split(':', 1)[1][:16]}"
            if artifact_id in self.staging:
                raise ValueError(f"staging artifact already exists: {artifact_id}")
            artifact = StagingArtifact(
                artifact_id=artifact_id,
                pull_id=pull_id,
                layer_digest=layer_digest,
                relative_path=f"staging/{pull_id}/{layer_digest}.part",
                size_bytes=max(0, int(size_bytes)),
                bytes_written=0,
                state=StagingState.WRITING,
                created_at_ms=now,
            )
            self.staging[artifact_id] = artifact
            return artifact

    def write_staging(self, artifact_id: str, bytes_written: int) -> StagingArtifact:
        with self.lock:
            artifact = self.staging.get(artifact_id)
            if artifact is None:
                raise KeyError(f"staging artifact not found: {artifact_id}")
            artifact.bytes_written = max(0, int(bytes_written))
            return artifact

    def complete_pull(self, pull_id: str, latency_ms: Optional[float] = None) -> PullAttempt:
        with self.lock:
            pull = self._get_active_pull(pull_id)
            now = self.clock.now_ms()
            for artifact in list(self.staging.values()):
                if artifact.pull_id != pull_id:
                    continue
                layer = self.layers.get(artifact.layer_digest)
                if layer is None:
                    self.layers[artifact.layer_digest] = Layer(
                        digest=artifact.layer_digest,
                        size_bytes=artifact.size_bytes,
                        state=LayerState.PRESENT,
                        created_at_ms=now,
                    )
                else:
                    layer.state = LayerState.PRESENT
                    if artifact.size_bytes:
                        layer.size_bytes = artifact.size_bytes
                pull.committed_layers.append(artifact.layer_digest)
                self.staging.pop(artifact.artifact_id, None)

            pull.state = PullState.SUCCEEDED
            pull.finished_at_ms = now
            pull.latency_ms = self._pull_latency(pull, latency_ms)
            self.references.remove(f"pull:{pull_id}")
            self.metrics.record_pull(True, pull.latency_ms, pull.phase)
            self.metrics.counters["pulls_succeeded"] += 1
            return pull

    def fail_pull(
        self,
        pull_id: str,
        reason: str = "pull failed",
        latency_ms: Optional[float] = None,
    ) -> PullAttempt:
        with self.lock:
            pull = self._get_active_pull(pull_id)
            now = self.clock.now_ms()
            pull.state = PullState.FAILED
            pull.finished_at_ms = now
            pull.failure_at_ms = now
            pull.error = reason
            pull.latency_ms = self._pull_latency(pull, latency_ms)
            for artifact in self.staging.values():
                if artifact.pull_id == pull_id and artifact.state is StagingState.WRITING:
                    artifact.state = StagingState.PARTIAL
                    artifact.failed_at_ms = now
                    artifact.expires_at_ms = now + self.config.failed_pull_grace_ms
            self.references.remove(f"pull:{pull_id}")
            self.metrics.record_pull(False, pull.latency_ms, pull.phase)
            self.metrics.counters["pulls_failed"] += 1
            return pull

    def reap_staging(
        self,
        now_ms: Optional[int] = None,
        batch_size: Optional[int] = None,
    ) -> CleanupReport:
        with self.lock:
            now = self.clock.now_ms() if now_ms is None else int(now_ms)
            limit = int(batch_size or self.config.staging_reap_batch_size)
            due = [
                artifact
                for artifact in self.staging.values()
                if artifact.state is StagingState.PARTIAL
                and artifact.expires_at_ms is not None
                and artifact.expires_at_ms <= now
            ]
            due.sort(key=lambda item: (item.expires_at_ms or 0, item.artifact_id))
            selected = due[:limit]
            items = []
            max_latency = 0.0
            bytes_cleaned = 0
            for artifact in selected:
                pull = self.pulls.get(artifact.pull_id)
                failure_at = (
                    pull.failure_at_ms if pull is not None and pull.failure_at_ms is not None
                    else artifact.failed_at_ms
                    or artifact.created_at_ms
                )
                latency = max(0.0, float(now - failure_at))
                self.staging.pop(artifact.artifact_id, None)
                layer = self.layers.get(artifact.layer_digest)
                if (
                    layer is not None
                    and layer.state is LayerState.STAGING
                    and not self.references.is_referenced(artifact.layer_digest)
                ):
                    self.layers.pop(artifact.layer_digest, None)
                self.metrics.record_staging_cleanup(latency, artifact.size_bytes)
                bytes_cleaned += artifact.size_bytes
                max_latency = max(max_latency, latency)
                items.append(
                    {
                        "artifact_id": artifact.artifact_id,
                        "pull_id": artifact.pull_id,
                        "digest": artifact.layer_digest,
                        "path": artifact.relative_path,
                        "latency_ms": round(latency, 3),
                    }
                )
            remaining = sum(
                1
                for artifact in self.staging.values()
                if artifact.state is StagingState.PARTIAL
                and artifact.expires_at_ms is not None
                and artifact.expires_at_ms <= now
            )
            return CleanupReport(
                processed=len(selected),
                bytes_cleaned=bytes_cleaned,
                remaining_due=remaining,
                max_latency_ms=max_latency,
                at_ms=now,
                items=items,
            )

    def cleanup_due_staging(self, now_ms: Optional[int] = None) -> CleanupReport:
        reports: List[CleanupReport] = []
        while True:
            report = self.reap_staging(now_ms=now_ms)
            reports.append(report)
            if report.processed == 0 or report.remaining_due == 0:
                break
        total_processed = sum(report.processed for report in reports)
        total_bytes = sum(report.bytes_cleaned for report in reports)
        max_latency = max((report.max_latency_ms for report in reports), default=0.0)
        items = [item for report in reports for item in report.items]
        remaining = reports[-1].remaining_due if reports else 0
        at_ms = reports[-1].at_ms if reports else self.clock.now_ms()
        return CleanupReport(total_processed, total_bytes, remaining, max_latency, at_ms, items)

    # ------------------------------------------------------------------
    # Containers
    # ------------------------------------------------------------------

    def start_container(
        self,
        container_id: str,
        repository: str,
        tag: str,
        manifest_digest: Optional[str] = None,
    ) -> Container:
        with self.lock:
            existing = self.containers.get(container_id)
            if existing is not None and existing.state is ContainerState.RUNNING:
                raise ValueError(f"container is already running: {container_id}")

            if manifest_digest is None:
                tag_record = self.tags.get((repository, tag))
                if tag_record is None:
                    raise TagNotFoundError(f"{repository}:{tag}")
                manifest_digest = tag_record.manifest_digest
            if manifest_digest not in self.manifests:
                raise ManifestNotFoundError(manifest_digest)
            manifest = self.manifests[manifest_digest]
            missing = [
                digest
                for digest in manifest.layer_digests
                if digest not in self.layers or self.layers[digest].state is not LayerState.PRESENT
            ]
            if missing:
                self.metrics.container_start_failures += 1
                raise LayerChainIncompleteError(manifest_digest, missing)

            root = RootRef(
                root_id=f"container:{container_id}",
                kind=RootKind.CONTAINER,
                display_name=f"container {container_id} from {repository}:{tag}",
                manifest_digest=manifest_digest,
                layer_digests=manifest.layer_digests,
                created_at_ms=self.clock.now_ms(),
            )
            self.references.add(root)
            container = Container(
                container_id=container_id,
                repository=repository,
                tag=tag,
                manifest_digest=manifest_digest,
                state=ContainerState.RUNNING,
                started_at_ms=self.clock.now_ms(),
            )
            self.containers[container_id] = container
            self.metrics.container_starts += 1
            return container

    def stop_container(self, container_id: str) -> Container:
        with self.lock:
            container = self.containers.get(container_id)
            if container is None:
                raise KeyError(f"container not found: {container_id}")
            if container.state is ContainerState.RUNNING:
                container.state = ContainerState.STOPPED
                container.stopped_at_ms = self.clock.now_ms()
                self.references.remove(f"container:{container_id}")
                self.metrics.container_stops += 1
            return container

    # ------------------------------------------------------------------
    # GC facade
    # ------------------------------------------------------------------

    def plan_gc(self, run_id: Optional[str] = None):
        with self.lock:
            return self.gc.plan(run_id)

    def process_gc_batch(self, plan, batch_size: Optional[int] = None):
        with self.lock:
            return self.gc.process_batch(plan, batch_size)

    def complete_gc(self, plan) -> GCRun:
        with self.lock:
            return self.gc.complete(plan)

    def interrupt_gc(self, run_id: str, reason: str = "gc worker interrupted") -> GCRun:
        with self.lock:
            return self.gc.interrupt(run_id, reason)

    def resume_gc(self, run_id: str) -> GCRun:
        with self.gc_serial_lock:
            with self.lock:
                return self.gc.resume(run_id)

    def run_gc(self, run_id: Optional[str] = None, fault_after_deletes: int = 0) -> GCRun:
        with self.gc_serial_lock:
            plan = self.plan_gc(run_id)
            if fault_after_deletes > 0:
                while plan.run.deleted_count < fault_after_deletes and plan.cursor < len(
                    plan.candidates
                ):
                    self.process_gc_batch(plan, 1)
                return self.interrupt_gc(
                    plan.run.run_id,
                    f"injected worker restart after {fault_after_deletes} deletions",
                )
            while plan.cursor < len(plan.candidates):
                result = self.process_gc_batch(plan)
                if result.window_exceeded:
                    break
            return self.complete_gc(plan)

    # ------------------------------------------------------------------
    # Validation and accounting
    # ------------------------------------------------------------------

    def verify_invariants(self) -> List[str]:
        errors: List[str] = []
        for root in self.references.roots.values():
            allowed = {LayerState.PRESENT.value}
            if root.kind is RootKind.PULL:
                allowed.add(LayerState.STAGING.value)
            for digest in root.layer_digests:
                layer = self.layers.get(digest)
                if layer is None:
                    errors.append(f"root {root.root_id} references missing layer {digest}")
                    continue
                if layer.state.value not in allowed:
                    errors.append(
                        f"root {root.root_id} references {layer.state.value} layer {digest}"
                    )

        for key, tag in self.tags.items():
            root_id = f"tag:{key[0]}:{key[1]}"
            if root_id not in self.references.roots:
                errors.append(f"tag {tag.reference} has no reference root")
            if tag.manifest_digest not in self.manifests:
                errors.append(f"tag {tag.reference} points to missing manifest")

        for container in self.containers.values():
            if container.state is ContainerState.RUNNING:
                root_id = f"container:{container.container_id}"
                root = self.references.roots.get(root_id)
                if root is None:
                    errors.append(f"running container {container.container_id} has no root")
                elif root.manifest_digest != container.manifest_digest:
                    errors.append(
                        f"container {container.container_id} root manifest mismatch"
                    )

        for digest, tombstone in self.tombstones.items():
            if self.references.is_referenced(digest):
                errors.append(f"tombstoned layer {digest} is still referenced")
            layer = self.layers.get(digest)
            if layer is not None and layer.state is not LayerState.DELETED:
                errors.append(f"tombstoned layer {digest} is not terminal deleted")
            if tombstone.digest != digest:
                errors.append(f"tombstone key mismatch for {digest}")

        for digest, layer in self.layers.items():
            if layer.state is LayerState.DELETED and digest not in self.tombstones:
                errors.append(f"deleted layer {digest} has no tombstone")
            if layer.state is LayerState.DELETED and self.references.is_referenced(digest):
                errors.append(f"deleted layer {digest} remains referenced")
        return errors

    def memory_report(self) -> MemoryReport:
        references = self.references.memory_snapshot()
        gc_tasks = self.gc.task_memory_snapshot()
        tag_history = self.tag_history.snapshot()
        total = references["used_bytes"] + gc_tasks["total_used_bytes"] + tag_history["used_bytes"]
        budget = (
            self.config.reference_memory_budget_bytes
            + self.config.gc_task_memory_budget_bytes
            + self.config.tag_history_memory_budget_bytes
        )
        return MemoryReport(
            references=references,
            gc_tasks=gc_tasks,
            tag_history=tag_history,
            total_used_bytes=total,
            total_budget_bytes=budget,
            within_budget=(
                references["within_budget"]
                and gc_tasks["within_budget"]
                and tag_history["within_budget"]
                and total <= budget
            ),
        )

    def _get_active_pull(self, pull_id: str) -> PullAttempt:
        pull = self.pulls.get(pull_id)
        if pull is None:
            raise KeyError(f"pull not found: {pull_id}")
        if pull.state is not PullState.DOWNLOADING:
            raise PullStateError(
                f"pull {pull_id} is {pull.state.value}; expected downloading"
            )
        return pull

    @staticmethod
    def _pull_latency(pull: PullAttempt, override: Optional[float]) -> float:
        if override is not None:
            return float(override)
        if pull.started_perf_ns:
            return max(0.0, (time.perf_counter_ns() - pull.started_perf_ns) / 1_000_000.0)
        return 0.0
