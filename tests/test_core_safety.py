from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from container_image_gc_validator.engine import ImageGCCutover
from container_image_gc_validator.errors import (
    LayerChainIncompleteError,
    MemoryBudgetExceededError,
    TombstonedLayerError,
)
from container_image_gc_validator.journal import GCJournal
from container_image_gc_validator.models import (
    LayerState,
    ValidatorConfig,
    digest_for_seed,
)
from container_image_gc_validator.clock import VirtualClock

MI_BYTES = 1024 * 1024


def make_engine(config: ValidatorConfig | None = None, journal_path: str | None = None,
                clock: VirtualClock | None = None) -> ImageGCCutover:
    return ImageGCCutover(
        config=config or ValidatorConfig(),
        clock=clock or VirtualClock(),
        journal_path=journal_path,
    )


def build_image_fixture(engine: ImageGCCutover, prefix: str = "core") -> dict:
    base = digest_for_seed(f"{prefix}:base")
    v1_app = digest_for_seed(f"{prefix}:v1-app")
    v1_cfg = digest_for_seed(f"{prefix}:v1-config")
    v2_app = digest_for_seed(f"{prefix}:v2-app")
    v2_cfg = digest_for_seed(f"{prefix}:v2-config")

    engine.add_layer(base, 24 * MI_BYTES)
    engine.add_layer(v1_app, 42 * MI_BYTES, parent_digest=base)
    engine.add_layer(v1_cfg, 8 * MI_BYTES, parent_digest=v1_app)
    engine.add_layer(v2_app, 46 * MI_BYTES, parent_digest=base)
    engine.add_layer(v2_cfg, 9 * MI_BYTES, parent_digest=v2_app)

    manifest_v1 = engine.add_manifest([base, v1_app, v1_cfg], name="v1")
    manifest_v2 = engine.add_manifest([base, v2_app, v2_cfg], name="v2")
    engine.put_tag("registry.example/app", "stable", manifest_v1.digest)
    engine.put_tag("registry.example/web", "stable", manifest_v1.digest)
    engine.put_tag("registry.example/app", "beta", manifest_v2.digest)
    return {
        "base": base,
        "v1": [base, v1_app, v1_cfg],
        "v2": [base, v2_app, v2_cfg],
        "manifest_v1": manifest_v1,
        "manifest_v2": manifest_v2,
    }


def add_orphans(engine: ImageGCCutover, count: int, prefix: str = "orphan") -> list[str]:
    digests = []
    for index in range(count):
        digest = digest_for_seed(f"{prefix}:{index}")
        engine.add_layer(digest, 128 * 1024)
        digests.append(digest)
    return digests


class CoreSafetyTests(unittest.TestCase):
    def test_gc_protects_active_pull_container_and_retained_tags(self):
        engine = make_engine()
        fixture = build_image_fixture(engine)
        engine.start_container("container-old", "registry.example/app", "stable")
        active_pull = engine.start_pull(
            repository="registry.example/app", reference="beta", pull_id="pull-active"
        )
        orphans = add_orphans(engine, 8)

        run = engine.run_gc(run_id="gc-protect")

        self.assertEqual(run.status.value, "completed")
        self.assertEqual(run.deleted_count, len(orphans))
        for digest in fixture["v1"] + fixture["v2"]:
            self.assertIs(engine.layers[digest].state, LayerState.PRESENT)
        for digest in orphans:
            self.assertIs(engine.layers[digest].state, LayerState.DELETED)
            self.assertIn(digest, engine.tombstones)
        self.assertEqual(engine.verify_invariants(), [])
        self.assertEqual(active_pull.state.value, "downloading")

        engine.complete_pull(active_pull.pull_id, latency_ms=1.0)
        self.assertEqual(engine.verify_invariants(), [])

    def test_tag_update_during_gc_and_new_container_chain(self):
        engine = make_engine()
        fixture = build_image_fixture(engine)
        engine.start_container("container-old", "registry.example/app", "stable")
        orphans = add_orphans(engine, 6, prefix="race-orphan")

        plan = engine.plan_gc("gc-race")
        first = engine.process_gc_batch(plan, 1)
        self.assertEqual(first.deleted, 1)

        engine.update_tags(
            [
                ("registry.example/app", "stable", fixture["manifest_v2"].digest),
                ("registry.example/web", "stable", fixture["manifest_v2"].digest),
            ],
            reason="race-cutover",
        )
        new_container = engine.start_container(
            "container-new", "registry.example/app", "stable"
        )
        web_container = engine.start_container(
            "container-web", "registry.example/web", "stable"
        )

        while plan.cursor < len(plan.candidates):
            engine.process_gc_batch(plan, 4)
        run = engine.complete_gc(plan)

        self.assertEqual(run.status.value, "completed")
        self.assertEqual(run.deleted_count, len(orphans))
        self.assertEqual(
            engine.tags[("registry.example/app", "stable")].manifest_digest,
            fixture["manifest_v2"].digest,
        )
        self.assertEqual(new_container.manifest_digest, fixture["manifest_v2"].digest)
        self.assertEqual(web_container.manifest_digest, fixture["manifest_v2"].digest)
        for digest in fixture["v1"] + fixture["v2"]:
            self.assertIs(engine.layers[digest].state, LayerState.PRESENT)
        self.assertEqual(engine.verify_invariants(), [])

    def test_broken_container_chain_fails_without_reference(self):
        engine = make_engine()
        broken_digest = digest_for_seed("broken-staging-layer")
        engine.add_layer(broken_digest, 1024, state=LayerState.STAGING)
        manifest = engine.add_manifest([broken_digest])
        engine.put_tag("registry.example/broken", "latest", manifest.digest)

        with self.assertRaises(LayerChainIncompleteError) as context:
            engine.start_container("container-broken", "registry.example/broken", "latest")
        self.assertIn(broken_digest, context.exception.missing)
        self.assertNotIn("container-broken", engine.containers)
        self.assertNotIn("container:container-broken", engine.references.roots)
        self.assertIn(f"tag:registry.example/broken:latest", engine.references.roots)

    def test_deleted_layer_tombstone_blocks_republish_and_second_gc(self):
        engine = make_engine()
        add_orphans(engine, 3, prefix="tombstone")
        run = engine.run_gc("gc-tombstone")
        deleted_digest = next(iter(engine.tombstones))
        self.assertEqual(run.deleted_count, 3)

        with self.assertRaises(TombstonedLayerError):
            engine.publish_layer(deleted_digest, size_bytes=1)

        audit = engine.run_gc("gc-audit")
        self.assertEqual(audit.candidate_count, 0)
        self.assertEqual(audit.deleted_count, 0)
        for layer in engine.layers.values():
            if layer.state is LayerState.DELETED:
                self.assertEqual(layer.delete_calls, 1)

    def test_maintenance_window_stops_batch_without_unsafe_deletes(self):
        config = ValidatorConfig(
            maintenance_window_ms=1,
            gc_delete_cost_ms_per_layer=10,
            gc_batch_size=2,
        )
        engine = make_engine(config=config)
        orphans = add_orphans(engine, 5, prefix="window")
        run = engine.run_gc("gc-window")

        self.assertEqual(run.status.value, "window_exceeded")
        self.assertEqual(run.deleted_count, 0)
        for digest in orphans:
            self.assertIs(engine.layers[digest].state, LayerState.PRESENT)

    def test_reference_memory_budget_is_hard_limit(self):
        config = ValidatorConfig(reference_memory_budget_bytes=64)
        engine = make_engine(config=config)
        digest = digest_for_seed("budget-layer")
        engine.add_layer(digest, 1024)
        manifest = engine.add_manifest([digest])

        with self.assertRaises(MemoryBudgetExceededError):
            engine.put_tag("registry.example/budget", "latest", manifest.digest)
        self.assertNotIn(("registry.example/budget", "latest"), engine.tags)
        self.assertEqual(engine.references.root_count(), 0)


class RecoveryAndBoundedCleanupTests(unittest.TestCase):
    def test_gc_restart_replays_journal_and_deletes_each_layer_once(self):
        with tempfile.TemporaryDirectory() as temporary:
            journal_path = str(Path(temporary) / "gc-journal.jsonl")
            engine = make_engine(journal_path=journal_path)
            fixture = build_image_fixture(engine, prefix="restart")
            orphans = add_orphans(engine, 20, prefix="restart-orphan")

            interrupted = engine.run_gc(run_id="gc-restart", fault_after_deletes=7)
            self.assertEqual(interrupted.status.value, "interrupted")
            self.assertEqual(interrupted.deleted_count, 7)
            self.assertTrue(Path(journal_path).exists())

            resumed = engine.resume_gc("gc-restart")
            self.assertEqual(resumed.status.value, "completed")
            self.assertEqual(resumed.deleted_count, len(orphans))
            self.assertEqual(resumed.reconciled_deleted, 7)

            for digest in orphans:
                self.assertEqual(engine.layers[digest].delete_calls, 1, digest)
            deleted_events = engine.journal.deleted_digests("gc-restart")
            self.assertEqual(len(deleted_events), len(orphans))
            self.assertEqual(len(set(deleted_events)), len(orphans))
            for digest in fixture["v1"] + fixture["v2"]:
                self.assertIs(engine.layers[digest].state, LayerState.PRESENT)

            restarted_journal = GCJournal(journal_path)
            replayed = restarted_journal.replay()
            self.assertGreaterEqual(len(replayed), len(orphans) + 3)
            self.assertEqual(
                len(restarted_journal.deleted_digests("gc-restart")), len(orphans)
            )
            self.assertEqual(engine.verify_invariants(), [])

    def test_failed_pull_half_products_cleanup_after_bounded_grace(self):
        config = ValidatorConfig(
            failed_pull_grace_ms=1_000,
            staging_reap_batch_size=2,
            staging_cleanup_bound_ms=1_500,
        )
        clock = VirtualClock(start_ms=0)
        engine = make_engine(config=config, clock=clock)
        fixture = build_image_fixture(engine, prefix="staging")

        half_digests = []
        for index in range(5):
            pull = engine.start_pull(
                repository="registry.example/app",
                reference="beta",
                pull_id=f"pull-fail-{index}",
                phase="cutover",
            )
            half = digest_for_seed(f"half-product-{index}")
            artifact = engine.begin_layer_download(
                pull.pull_id, half, size_bytes=3_000_000, parent_digest=fixture["base"]
            )
            engine.write_staging(artifact.artifact_id, 1_000 + index)
            engine.fail_pull(pull.pull_id, reason="checksum failure")
            half_digests.append(half)

        before_grace = engine.reap_staging()
        self.assertEqual(before_grace.processed, 0)
        self.assertEqual(len(engine.staging), 5)

        clock.advance(1_000)
        first_batch = engine.reap_staging(batch_size=2)
        self.assertEqual(first_batch.processed, 2)
        self.assertEqual(first_batch.remaining_due, 3)

        cleanup = engine.cleanup_due_staging()
        self.assertEqual(cleanup.processed, 3)
        self.assertEqual(cleanup.remaining_due, 0)
        self.assertLessEqual(cleanup.max_latency_ms, config.staging_cleanup_bound_ms)
        self.assertEqual(engine.staging, {})
        for digest in half_digests:
            self.assertNotIn(digest, engine.layers)
        self.assertEqual(engine.metrics.staging_artifacts_cleaned, 5)
        self.assertEqual(engine.verify_invariants(), [])

    def test_tag_history_is_bounded_by_entries_and_bytes(self):
        config = ValidatorConfig(
            tag_history_max_entries=10,
            tag_history_memory_budget_bytes=2_000,
        )
        engine = make_engine(config=config)
        first = engine.add_layer(digest_for_seed("history-a"), 1024)
        second = engine.add_layer(digest_for_seed("history-b"), 2048)
        manifest_a = engine.add_manifest([first.digest])
        manifest_b = engine.add_manifest([second.digest])
        engine.put_tag("repo/history", "tag", manifest_a.digest)

        for index in range(40):
            manifest = manifest_a if index % 2 == 0 else manifest_b
            engine.update_tag("repo/history", "tag", manifest.digest, reason=f"rotate-{index}")

        self.assertLessEqual(len(engine.tag_history), 10)
        self.assertLessEqual(engine.tag_history.bytes_used, 2_000)
        self.assertLessEqual(engine.memory_report().tag_history["used_bytes"], 2_000)
        self.assertEqual(engine.verify_invariants(), [])


if __name__ == "__main__":
    unittest.main()
