from __future__ import annotations

from dataclasses import asdict, dataclass, field
import random
from typing import Any, Dict, List, Optional

from .clock import VirtualClock
from .engine import ImageGCCutover
from .errors import TombstonedLayerError
from .models import LayerState, ValidatorConfig, digest_for_seed
from .slo import DeterministicLatencyModel


MI_BYTES = 1024 * 1024


@dataclass
class AcceptanceReport:
    success: bool
    seed: int
    checks: Dict[str, bool]
    slo: Dict[str, Any]
    memory: Dict[str, Any]
    timeline: List[Dict[str, Any]] = field(default_factory=list)
    notes: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def render_text(self) -> str:
        lines = [
            "容器镜像 GC 切回验收报告",
            f"seed={self.seed} result={'PASS' if self.success else 'FAIL'}",
            "",
            "SLO:",
            f"  拉取成功率: {self.slo['pull_success_rate']:.4%} "
            f"(目标 >= {self.slo['pull_success_target']:.0%}, "
            f"{self.slo['pull_successes']}/{self.slo['pull_attempts']})",
            f"  正常拉取 P95: 基线 {self.slo['p95_baseline_ms']:.3f}ms -> "
            f"GC 并发 {self.slo['p95_cutover_ms']:.3f}ms, "
            f"比值 {self.slo['p95_ratio']:.4f} (上限 {1 + self.slo['p95_overhead_limit']:.2f})",
            f"  真实无引用层回收率: {self.slo['recovery_rate']:.2%} "
            f"({self.slo['recovered_layers']}/{self.slo['eligible_orphan_layers']}, "
            f"目标 >= {self.slo['recovery_target']:.0%})",
            f"  GC 处理耗时: {self.slo['gc_elapsed_ms']:.1f}ms / "
            f"维护窗口 {self.slo['maintenance_window_ms']}ms "
            f"({self.slo['gc_status']})",
            f"  失败半成品最大清理延迟: {self.slo['staging_max_cleanup_ms']:.0f}ms / "
            f"有界上限 {self.slo['staging_bound_ms']}ms",
            f"  内存峰值/预算: {self.memory['total_used_bytes']} / "
            f"{self.memory['total_budget_bytes']} bytes "
            f"({'within budget' if self.memory['within_budget'] else 'OVER BUDGET'})",
            "",
            "不变量检查:",
        ]
        for name, ok in self.checks.items():
            lines.append(f"  [{'PASS' if ok else 'FAIL'}] {name}")
        if self.timeline:
            lines.extend(["", "关键时间线:"])
            for event in self.timeline:
                detail = {
                    key: value
                    for key, value in event.items()
                    if key not in {"t_ms", "event"} and not isinstance(value, (list, dict))
                }
                suffix = " ".join(f"{key}={value}" for key, value in detail.items())
                lines.append(f"  t={event['t_ms']:<6} {event['event']} {suffix}".rstrip())
        return "\n".join(lines)


def run_acceptance(
    seed: int = 20261210,
    config: Optional[ValidatorConfig] = None,
    journal_path: Optional[str] = None,
) -> AcceptanceReport:
    config = config or ValidatorConfig()
    config.validate()
    clock = VirtualClock(start_ms=0)
    engine = ImageGCCutover(config=config, clock=clock, journal_path=journal_path)
    rng = random.Random(seed)
    latency = DeterministicLatencyModel(seed=seed + 9173)
    timeline: List[Dict[str, Any]] = []

    def record(event: str, **details: Any) -> Dict[str, Any]:
        entry = {"t_ms": clock.now_ms(), "event": event, **details}
        timeline.append(entry)
        return entry

    base_digest = digest_for_seed("container-image-gc-cutover:shared-base-alpine")
    engine.add_layer(base_digest, 24 * MI_BYTES)

    def make_image(prefix: str, app_mib: int, config_mib: int):
        app_digest = digest_for_seed(f"{prefix}:application-layer")
        config_digest = digest_for_seed(f"{prefix}:config-layer")
        engine.add_layer(app_digest, app_mib * MI_BYTES, parent_digest=base_digest)
        engine.add_layer(config_digest, config_mib * MI_BYTES, parent_digest=app_digest)
        return engine.add_manifest([base_digest, app_digest, config_digest], name=prefix)

    manifest_v1 = make_image("app-v1", 42, 8)
    manifest_v2 = make_image("app-v2", 46, 9)
    manifest_v3 = make_image("app-v3", 38, 7)

    engine.put_tag("registry.example/app", "stable", manifest_v1.digest, retained=True)
    engine.put_tag("registry.example/web", "stable", manifest_v1.digest, retained=True)
    engine.put_tag("registry.example/app", "beta", manifest_v2.digest, retained=True)
    engine.put_tag("registry.example/app", "dev", manifest_v3.digest, retained=False)

    old_container = engine.start_container(
        "container-old", "registry.example/app", "stable"
    )
    active_pull = engine.start_pull(
        repository="registry.example/app",
        reference="beta",
        pull_id="pull-active-shared",
        phase="cutover",
    )
    clock.advance(1000)
    record(
        "initial_race_topology",
        old_container=old_container.container_id,
        active_pull=active_pull.pull_id,
        shared_base=base_digest,
    )

    baseline_refs = [
        ("registry.example/app", "stable", manifest_v1),
        ("registry.example/app", "beta", manifest_v2),
        ("registry.example/app", "dev", manifest_v3),
    ]
    for index in range(60):
        repository, tag, manifest = baseline_refs[index % len(baseline_refs)]
        pull = engine.start_pull(
            repository=repository,
            reference=tag,
            pull_id=f"pull-baseline-{index:03d}",
            phase="baseline",
        )
        engine.complete_pull(pull.pull_id, latency_ms=latency.sample(manifest, engine, False))

    orphan_digests: List[str] = []
    for index in range(48):
        parent = digest_for_seed(f"orphan-parent-{seed}-{index}")
        child = digest_for_seed(f"orphan-child-{seed}-{index}")
        engine.add_layer(parent, rng.randint(200_000, 1_000_000))
        engine.add_layer(child, rng.randint(100_000, 800_000), parent_digest=parent)
        orphan_digests.extend([parent, child])
    for index in range(16):
        digest = digest_for_seed(f"orphan-standalone-{seed}-{index}")
        engine.add_layer(digest, rng.randint(50_000, 500_000))
        orphan_digests.append(digest)
    orphan_bytes = sum(engine.layers[digest].size_bytes for digest in orphan_digests)
    record("true_unreferenced_layers_prepared", count=len(orphan_digests), bytes=orphan_bytes)

    plan = engine.plan_gc("gc-cutover-001")
    protected_at_scan = set(engine.references.live_layers())
    record(
        "gc_planned_during_concurrency",
        run_id=plan.run.run_id,
        candidates=len(plan.candidates),
        live_layers=len(protected_at_scan),
    )

    first_batch = engine.process_gc_batch(plan, 16)
    record(
        "gc_first_batch_before_tag_switch",
        deleted=first_batch.deleted,
        skipped=first_batch.skipped_referenced,
        total_deleted=plan.run.deleted_count,
    )

    updated_tags = engine.update_tags(
        [
            ("registry.example/app", "stable", manifest_v2.digest),
            ("registry.example/web", "stable", manifest_v2.digest),
        ],
        reason="concurrent_cross_repository_tag_cutover",
    )
    new_container = engine.start_container(
        "container-new", "registry.example/app", "stable"
    )
    web_container = engine.start_container(
        "container-web", "registry.example/web", "stable"
    )
    record(
        "cross_repo_tag_updated_and_container_started",
        tags=len(updated_tags),
        new_container=new_container.container_id,
        web_container=web_container.container_id,
        app_stable=engine.tags[("registry.example/app", "stable")].manifest_digest[:25],
    )

    cutover_refs = [
        ("registry.example/app", "stable", manifest_v2),
        ("registry.example/web", "stable", manifest_v2),
        ("registry.example/app", "beta", manifest_v2),
        ("registry.example/app", "dev", manifest_v3),
    ]
    failed_pull_records: List[Dict[str, str]] = []
    for index in range(220):
        if index in (47, 139):
            failure_index = len(failed_pull_records) + 1
            failed_pull = engine.start_pull(
                repository="registry.example/app",
                reference="beta",
                pull_id=f"pull-failed-{failure_index:02d}",
                phase="cutover",
            )
            half_digest = digest_for_seed(f"half-product-{seed}-{failure_index}")
            artifact = engine.begin_layer_download(
                failed_pull.pull_id,
                half_digest,
                size_bytes=3_000_000,
                parent_digest=base_digest,
            )
            engine.write_staging(artifact.artifact_id, 1_234_567 + index)
            engine.fail_pull(
                failed_pull.pull_id,
                reason="sha256 mismatch while assembling shared layer",
                latency_ms=latency.sample(manifest_v2, engine, True),
            )
            failed_pull_records.append(
                {"pull_id": failed_pull.pull_id, "digest": half_digest}
            )
            record(
                "pull_failed_with_half_product",
                pull_id=failed_pull.pull_id,
                half_digest=half_digest,
            )

            retry_pull = engine.start_pull(
                repository="registry.example/app",
                reference="beta",
                pull_id=f"pull-retry-{failure_index:02d}",
                phase="cutover",
            )
            engine.complete_pull(
                retry_pull.pull_id,
                latency_ms=latency.sample(manifest_v2, engine, True),
            )
        else:
            repository, tag, manifest = cutover_refs[index % len(cutover_refs)]
            pull = engine.start_pull(
                repository=repository,
                reference=tag,
                pull_id=f"pull-cutover-{index:03d}",
                phase="cutover",
            )
            engine.complete_pull(
                pull.pull_id,
                latency_ms=latency.sample(manifest, engine, True),
            )

    second_batch = engine.process_gc_batch(plan, 12)
    engine.interrupt_gc(plan.run.run_id, "simulated GC worker restart after partial sweep")
    record(
        "gc_task_interrupted_for_restart",
        deleted_before_restart=plan.run.deleted_count,
        second_batch_deleted=second_batch.deleted,
    )

    resumed_run = engine.resume_gc(plan.run.run_id)
    record(
        "gc_restart_reconciled_and_resumed",
        run_id=resumed_run.run_id,
        reconciled_deleted=resumed_run.reconciled_deleted,
        total_deleted=resumed_run.deleted_count,
        status=resumed_run.status.value,
    )

    engine.complete_pull(
        active_pull.pull_id,
        latency_ms=latency.sample(manifest_v2, engine, True),
    )
    record("long_active_pull_completed_after_gc")

    clock.advance(config.failed_pull_grace_ms + 1)
    cleanup = engine.cleanup_due_staging()
    record(
        "failed_pull_half_products_reaped",
        processed=cleanup.processed,
        max_latency_ms=cleanup.max_latency_ms,
        remaining=cleanup.remaining_due,
    )

    history_tag = "history-rotation"
    engine.put_tag(
        "registry.example/app", history_tag, manifest_v1.digest, retained=True,
        reason="tag_history_budget_init",
    )
    rotation_manifests = [manifest_v1, manifest_v2, manifest_v3]
    for index in range(80):
        engine.update_tag(
            "registry.example/app",
            history_tag,
            rotation_manifests[index % len(rotation_manifests)].digest,
            reason=f"bounded_tag_history_rotation_{index:03d}",
        )
    record(
        "tag_history_ring_bounded",
        entries=len(engine.tag_history),
        max_entries=config.tag_history_max_entries,
        bytes_used=engine.tag_history.bytes_used,
    )

    republish_blocked = False
    republish_error = ""
    try:
        engine.publish_layer(orphan_digests[0], size_bytes=1)
    except TombstonedLayerError as exc:
        republish_blocked = True
        republish_error = str(exc)
    record("deleted_layer_republish_attempt", blocked=republish_blocked)

    audit_run = engine.run_gc(run_id="gc-post-cutover-audit")
    record(
        "post_cutover_idle_gc_audit",
        run_id=audit_run.run_id,
        candidates=audit_run.candidate_count,
        deleted=audit_run.deleted_count,
        status=audit_run.status.value,
    )

    invariant_errors = engine.verify_invariants()
    memory = engine.memory_report()
    metrics = engine.metrics

    recovered_layers = sum(
        1
        for digest in orphan_digests
        if digest in engine.tombstones
        and engine.layers.get(digest) is not None
        and engine.layers[digest].state is LayerState.DELETED
    )
    journal_deleted_events = len(engine.journal.deleted_digests("gc-cutover-001"))
    unique_delete_calls = all(
        engine.layers[digest].delete_calls == 1 for digest in orphan_digests
    )
    protected_survived = all(
        digest in engine.layers and engine.layers[digest].state is LayerState.PRESENT
        for digest in protected_at_scan
    )
    baseline_p95 = metrics.p95("baseline")
    cutover_p95 = metrics.p95("cutover")
    p95_ratio = cutover_p95 / baseline_p95 if baseline_p95 > 0 else 1.0
    success_rate = metrics.success_rate()
    recovery_rate = recovered_layers / len(orphan_digests)
    staging_max_latency = cleanup.max_latency_ms
    tag_history_within = (
        len(engine.tag_history.items) <= config.tag_history_max_entries
        and engine.tag_history.bytes_used <= config.tag_history_memory_budget_bytes
    )

    checks = {
        "reference_invariants_clean": not invariant_errors,
        "protected_active_pull_container_tag_layers_survive": protected_survived,
        "retained_tag_chains_resolve_after_cross_repo_update": all(
            engine.layers[digest].state is LayerState.PRESENT
            for container_id in ("container-old", "container-new", "container-web")
            for digest in engine.manifests[
                engine.containers[container_id].manifest_digest
            ].layer_digests
        ),
        "gc_restart_does_not_redelete_released_layers": unique_delete_calls
        and journal_deleted_events == len(orphan_digests),
        "deleted_layer_cannot_republish_as_valid": republish_blocked,
        "failed_pull_half_products_cleaned_within_bound": (
            cleanup.processed == len(failed_pull_records)
            and staging_max_latency <= config.staging_cleanup_bound_ms
            and not engine.staging
        ),
        "gc_completes_within_maintenance_window": (
            resumed_run.status.value == "completed"
            and resumed_run.elapsed_ms <= config.maintenance_window_ms
        ),
        "pull_success_rate_at_least_99_percent": success_rate >= config.pull_success_target,
        "normal_pull_p95_overhead_at_most_15_percent": (
            p95_ratio <= 1.0 + config.p95_overhead_limit
        ),
        "true_unreferenced_layer_recovery_at_least_95_percent": (
            recovery_rate >= config.recovery_target
        ),
        "reference_gc_tag_history_memory_within_fixed_budget": memory.within_budget,
        "tag_history_ring_is_bounded": tag_history_within,
    }
    if invariant_errors:
        checks["reference_invariants_clean"] = False

    slo = {
        "pull_attempts": metrics.pull_attempts,
        "pull_successes": metrics.pull_successes,
        "pull_failures": metrics.pull_failures,
        "pull_success_rate": round(success_rate, 6),
        "pull_success_target": config.pull_success_target,
        "p95_baseline_ms": round(baseline_p95, 3),
        "p95_cutover_ms": round(cutover_p95, 3),
        "p95_overhead_limit": config.p95_overhead_limit,
        "p95_ratio": round(p95_ratio, 4),
        "recovery_rate": round(recovery_rate, 6),
        "recovered_layers": recovered_layers,
        "eligible_orphan_layers": len(orphan_digests),
        "recovery_target": config.recovery_target,
        "gc_run_id": resumed_run.run_id,
        "gc_status": resumed_run.status.value,
        "gc_elapsed_ms": round(resumed_run.elapsed_ms, 3),
        "maintenance_window_ms": config.maintenance_window_ms,
        "gc_deleted_total": resumed_run.deleted_count,
        "gc_reconciled_after_restart": resumed_run.reconciled_deleted,
        "journal_deleted_events": journal_deleted_events,
        "staging_max_cleanup_ms": round(staging_max_latency, 3),
        "staging_bound_ms": config.staging_cleanup_bound_ms,
        "tag_history_entries": len(engine.tag_history),
        "tag_history_bytes": engine.tag_history.bytes_used,
        "invariant_errors": invariant_errors,
        "metrics": metrics.to_dict(),
    }

    notes = [
        "This scenario is a deterministic in-process validator; latency is modeled by the workload profile.",
        "All GC claim/reference checks and restart reconciliation use the same protocol as the coordinator API.",
        f"Republish error: {republish_error}",
    ]
    report = AcceptanceReport(
        success=all(checks.values()),
        seed=seed,
        checks=checks,
        slo=slo,
        memory=asdict(memory),
        timeline=timeline,
        notes=notes,
    )
    return report
