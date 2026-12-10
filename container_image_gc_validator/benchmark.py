from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List

from .engine import ImageGCCutover
from .metrics import percentile
from .models import ValidatorConfig, digest_for_seed
from .clock import SystemClock


def _build_benchmark_engine(orphans: int) -> ImageGCCutover:
    config = ValidatorConfig(
        maintenance_window_ms=60_000,
        gc_batch_size=32,
        gc_delete_cost_ms_per_layer=0.0,
        reference_memory_budget_bytes=16 * 1024 * 1024,
        gc_task_memory_budget_bytes=8 * 1024 * 1024,
        tag_history_memory_budget_bytes=4 * 1024 * 1024,
    )
    engine = ImageGCCutover(config=config, clock=SystemClock())
    base = digest_for_seed("benchmark:base")
    app = digest_for_seed("benchmark:app")
    cfg = digest_for_seed("benchmark:config")
    engine.add_layer(base, 24 * 1024 * 1024)
    engine.add_layer(app, 42 * 1024 * 1024, parent_digest=base)
    engine.add_layer(cfg, 8 * 1024 * 1024, parent_digest=app)
    manifest = engine.add_manifest([base, app, cfg], name="benchmark-image")
    engine.put_tag("registry.example/bench", "stable", manifest.digest, retained=True)
    for index in range(orphans):
        digest = digest_for_seed(f"benchmark:orphan:{index}")
        engine.add_layer(digest, 64 * 1024)
    return engine


def _run_pull_workers(
    engine: ImageGCCutover,
    pulls: int,
    workers: int,
    phase: str,
    simulated_io_ms: float = 2.0,
) -> List[float]:
    samples: List[float] = []
    sample_lock = threading.Lock()

    def worker(worker_index: int, count: int) -> None:
        local: List[float] = []
        for offset in range(count):
            pull_index = worker_index * max(1, pulls // workers) + offset
            pull_id = f"{phase}-w{worker_index}-{offset}-{pull_index}"
            started = time.perf_counter()
            if simulated_io_ms > 0:
                time.sleep(simulated_io_ms / 1000.0)
            engine.pull_image("registry.example/bench", "stable", pull_id=pull_id, phase=phase)
            local.append((time.perf_counter() - started) * 1000.0)
        with sample_lock:
            samples.extend(local)

    per_worker = pulls // workers
    remainder = pulls % workers
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = []
        for worker_index in range(workers):
            count = per_worker + (1 if worker_index < remainder else 0)
            futures.append(pool.submit(worker, worker_index, count))
        for future in futures:
            future.result()
    return samples


def run_benchmark(
    pulls: int = 160,
    workers: int = 8,
    orphans: int = 512,
    simulated_io_ms: float = 2.0,
) -> Dict[str, object]:
    if pulls < workers:
        workers = pulls
    engine = _build_benchmark_engine(orphans)
    warmup = _run_pull_workers(
        engine, min(16, pulls), min(4, workers), "warmup", simulated_io_ms
    )

    baseline = _run_pull_workers(engine, pulls, workers, "baseline", simulated_io_ms)

    gc_errors: List[str] = []
    stop_gc = threading.Event()

    def gc_worker() -> None:
        try:
            run = engine.run_gc(run_id="gc-benchmark-concurrent")
            while not stop_gc.is_set():
                index = 0
                while index < 32:
                    digest = digest_for_seed(f"benchmark:dynamic-orphan:{time.time_ns()}:{index}")
                    engine.add_layer(digest, 4096)
                    index += 1
                engine.run_gc(run_id=f"gc-benchmark-dynamic-{time.time_ns()}")
                time.sleep(0.001)
        except Exception as exc:  # pragma: no cover - benchmark failure reporting
            gc_errors.append(repr(exc))

    gc_thread = threading.Thread(target=gc_worker, name="image-gc-benchmark", daemon=True)
    gc_thread.start()
    try:
        cutover = _run_pull_workers(
            engine, pulls, workers, "cutover", simulated_io_ms
        )
    finally:
        stop_gc.set()
        gc_thread.join(timeout=10)

    invariant_errors = engine.verify_invariants()
    baseline_p95 = percentile(baseline, 95)
    cutover_p95 = percentile(cutover, 95)
    ratio = cutover_p95 / baseline_p95 if baseline_p95 > 0 else 1.0
    success_rate = engine.metrics.success_rate()
    memory = engine.memory_report()
    operational_success = (
        success_rate >= 0.99
        and not invariant_errors
        and not gc_errors
    )
    slo_pass = operational_success and ratio <= 1.15
    return {
        "success": operational_success,
        "slo_pass": slo_pass,
        "pulls": pulls,
        "workers": workers,
        "simulated_io_ms": simulated_io_ms,
        "warmup_p95_ms": round(percentile(warmup, 95), 4),
        "baseline_p95_ms": round(baseline_p95, 4),
        "cutover_p95_ms": round(cutover_p95, 4),
        "p95_ratio": round(ratio, 4),
        "p95_limit_ratio": 1.15,
        "pull_success_rate": round(success_rate, 6),
        "invariant_errors": invariant_errors,
        "gc_errors": gc_errors,
        "memory": {
            "total_used_bytes": memory.total_used_bytes,
            "total_budget_bytes": memory.total_budget_bytes,
            "within_budget": memory.within_budget,
        },
    }
