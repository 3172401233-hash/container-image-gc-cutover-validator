from __future__ import annotations

from typing import TYPE_CHECKING, List, Optional

from .budget import BoundedByteLog
from .journal import GCJournal
from .models import (
    GCItem,
    GCPlan,
    GCProcessResult,
    GCRun,
    GCRunStatus,
    LayerState,
    Tombstone,
)

if TYPE_CHECKING:
    from .engine import ImageGCCutover


class GarbageCollector:
    """Reference-aware mark-sweep executor with resumable GC tasks.

    Deletion is split into claim and delete transitions. Every candidate is
    rechecked against the live reverse reference index immediately before the
    terminal transition. A restart replays the journal and never issues a
    second physical deletion for a tombstoned layer.
    """

    def __init__(self, engine: "ImageGCCutover", journal: Optional[GCJournal] = None):
        self.engine = engine
        self.config = engine.config
        self.journal = journal or engine.journal
        self.active_runs: dict[str, GCRun] = {}
        self.history = BoundedByteLog[GCRun](
            max_entries=self.config.gc_max_history_runs,
            max_bytes=self.config.gc_task_memory_budget_bytes,
        )

    def plan(self, run_id: Optional[str] = None) -> GCPlan:
        now = self.engine.clock.now_ms()
        run_id = run_id or f"gc-{self.engine.next_sequence('gc'):04d}"
        if run_id in self.active_runs:
            raise ValueError(f"GC run is already active: {run_id}")
        run = GCRun(
            run_id=run_id,
            status=GCRunStatus.RUNNING,
            started_at_ms=now,
            deadline_ms=now + self.config.maintenance_window_ms,
            window_ms=self.config.maintenance_window_ms,
        )
        candidates = self.candidate_digests()
        run.candidate_count = len(candidates)
        self.active_runs[run_id] = run
        self.journal.append(
            "run_planned",
            run_id=run_id,
            at_ms=now,
            candidate_count=len(candidates),
            candidates=candidates,
        )
        return GCPlan(run=run, candidates=candidates)

    def candidate_digests(self) -> List[str]:
        live = self.engine.refs.live_layers()
        candidates = []
        for digest, layer in self.engine.layers.items():
            if layer.state is LayerState.PRESENT and digest not in live:
                candidates.append(digest)
        return sorted(candidates)

    def resumable_digests(self, run_id: str) -> List[str]:
        live = self.engine.refs.live_layers()
        candidates = []
        for digest, layer in self.engine.layers.items():
            if digest in live:
                continue
            if layer.state is LayerState.PRESENT:
                candidates.append(digest)
            elif (
                layer.state is LayerState.DELETING
                and layer.deletion_run_id == run_id
                and digest not in self.engine.tombstones
            ):
                candidates.append(digest)
        return sorted(candidates)

    def process_batch(self, plan: GCPlan, batch_size: Optional[int] = None) -> GCProcessResult:
        result = GCProcessResult()
        limit = int(batch_size or self.config.gc_batch_size)
        run = plan.run
        while plan.cursor < len(plan.candidates) and result.processed < limit:
            digest = plan.candidates[plan.cursor]
            plan.cursor += 1
            result.processed += 1
            item = self._delete_one(run, digest)
            result.items.append(item)
            if item.status == "deleted":
                result.deleted += 1
            elif item.status == "skipped_referenced":
                result.skipped_referenced += 1
                run.skipped_referenced += 1
            elif item.status == "window_exceeded":
                result.window_exceeded = True
                break
        return result

    def process_until_deleted(self, plan: GCPlan, target_deleted: int) -> GCProcessResult:
        aggregate = GCProcessResult()
        while plan.run.deleted_count < target_deleted and plan.cursor < len(plan.candidates):
            batch = self.process_batch(plan, 1)
            aggregate.processed += batch.processed
            aggregate.deleted += batch.deleted
            aggregate.skipped_referenced += batch.skipped_referenced
            aggregate.items.extend(batch.items)
            if batch.window_exceeded:
                aggregate.window_exceeded = True
                break
        return aggregate

    def _delete_one(self, run: GCRun, digest: str) -> GCItem:
        now = self.engine.clock.now_ms()
        cost = float(self.config.gc_delete_cost_ms_per_layer)
        layer = self.engine.layers.get(digest)
        size = layer.size_bytes if layer is not None else 0

        if run.elapsed_ms + cost > run.window_ms:
            run.status = GCRunStatus.WINDOW_EXCEEDED
            return GCItem(digest, size, "window_exceeded", now, run.run_id)

        if layer is None:
            run.reconciled_deleted += 1
            return GCItem(digest, size, "already_absent", now, run.run_id)

        if self.engine.refs.is_referenced(digest):
            self.engine.metrics.gc_protected_skips += 1
            return GCItem(digest, size, "skipped_referenced", now, run.run_id)

        if layer.state is LayerState.DELETED or digest in self.engine.tombstones:
            run.reconciled_deleted += 1
            return GCItem(digest, size, "already_deleted", now, run.run_id)

        if layer.state is LayerState.DELETING:
            if layer.deletion_run_id != run.run_id:
                return GCItem(digest, size, "blocked_deleting", now, run.run_id)
        elif layer.state is not LayerState.PRESENT:
            return GCItem(digest, size, "blocked_state", now, run.run_id)
        else:
            layer.state = LayerState.DELETING
            layer.deletion_run_id = run.run_id
            self.journal.append(
                "layer_claimed",
                run_id=run.run_id,
                digest=digest,
                size_bytes=size,
                at_ms=now,
            )

        layer.state = LayerState.DELETED
        layer.deleted_at_ms = now
        layer.delete_calls += 1
        self.engine.tombstones[digest] = Tombstone(
            digest=digest,
            size_bytes=size,
            run_id=run.run_id,
            deleted_at_ms=now,
        )
        self.journal.append(
            "layer_deleted",
            run_id=run.run_id,
            digest=digest,
            size_bytes=size,
            at_ms=now,
            delete_call=layer.delete_calls,
        )

        run.deleted_count += 1
        run.bytes_freed += size
        run.elapsed_ms += cost
        item = GCItem(digest, size, "deleted", now, run.run_id)
        run.recent_items.append(item)
        if len(run.recent_items) > 128:
            del run.recent_items[:-128]

        metrics = self.engine.metrics
        metrics.gc_layers_deleted += 1
        metrics.gc_bytes_freed += size
        return item

    def complete(self, plan: GCPlan) -> GCRun:
        run = plan.run
        now = self.engine.clock.now_ms()
        if plan.cursor < len(plan.candidates):
            return run
        if run.status is not GCRunStatus.WINDOW_EXCEEDED:
            run.status = GCRunStatus.COMPLETED
        run.completed_at_ms = now
        self.journal.append(
            "run_completed",
            run_id=run.run_id,
            at_ms=now,
            deleted_count=run.deleted_count,
            reconciled_deleted=run.reconciled_deleted,
            bytes_freed=run.bytes_freed,
            elapsed_ms=run.elapsed_ms,
        )
        self.active_runs.pop(run.run_id, None)
        self.engine.metrics.gc_runs_completed += 1
        self.history.add(run, run.estimated_bytes())
        return run

    def interrupt(self, run_id: str, reason: str = "gc worker interrupted") -> GCRun:
        run = self.active_runs[run_id]
        run.status = GCRunStatus.INTERRUPTED
        run.interruption_reason = reason
        self.journal.append(
            "run_interrupted",
            run_id=run_id,
            at_ms=self.engine.clock.now_ms(),
            deleted_count=run.deleted_count,
            reason=reason,
        )
        self.engine.metrics.gc_runs_interrupted += 1
        return run

    def resume(self, run_id: str) -> GCRun:
        run = self.active_runs.get(run_id)
        if run is None:
            raise KeyError(f"no active GC run to resume: {run_id}")

        deleted_events = [
            event
            for event in self.journal.events_for_run(run_id)
            if event.get("type") == "layer_deleted"
        ]
        run.reconciled_deleted = len(deleted_events)
        self.engine.metrics.gc_reconciled_deleted += len(deleted_events)
        for event in deleted_events:
            digest = event["digest"]
            if digest in self.engine.tombstones:
                run.recent_items.append(
                    GCItem(
                        digest=digest,
                        size_bytes=int(event.get("size_bytes", 0)),
                        status="reconciled_deleted",
                        at_ms=self.engine.clock.now_ms(),
                        run_id=run_id,
                    )
                )
        if len(run.recent_items) > 128:
            del run.recent_items[:-128]

        candidates = self.resumable_digests(run_id)
        plan = GCPlan(run=run, candidates=candidates)
        run.status = GCRunStatus.RUNNING
        self.journal.append(
            "run_resumed",
            run_id=run_id,
            at_ms=self.engine.clock.now_ms(),
            reconciled_deleted=len(deleted_events),
            remaining_candidates=len(candidates),
        )
        while plan.cursor < len(plan.candidates):
            result = self.process_batch(plan, self.config.gc_batch_size)
            if result.window_exceeded:
                break
        return self.complete(plan)

    def task_memory_snapshot(self) -> dict:
        active_bytes = sum(run.estimated_bytes() for run in self.active_runs.values())
        history = self.history.snapshot()
        return {
            "active_runs": len(self.active_runs),
            "active_bytes": active_bytes,
            "history": history,
            "total_used_bytes": active_bytes + history["used_bytes"],
            "budget_bytes": self.config.gc_task_memory_budget_bytes,
            "within_budget": active_bytes + history["used_bytes"]
            <= self.config.gc_task_memory_budget_bytes,
        }
