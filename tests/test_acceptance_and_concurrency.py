from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from container_image_gc_validator.benchmark import run_benchmark
from container_image_gc_validator.metrics import percentile
from container_image_gc_validator.simulator import run_acceptance

ROOT = Path(__file__).resolve().parents[1]


class AcceptanceScenarioTests(unittest.TestCase):
    def test_default_narrative_meets_all_requirements(self):
        report = run_acceptance(seed=20261210)

        self.assertTrue(report.success, msg=report.render_text())
        self.assertTrue(all(report.checks.values()), msg=report.checks)
        slo = report.slo
        self.assertGreaterEqual(slo["pull_success_rate"], 0.99)
        self.assertLessEqual(slo["p95_ratio"], 1.15)
        self.assertGreaterEqual(slo["recovery_rate"], 0.95)
        self.assertLessEqual(slo["gc_elapsed_ms"], slo["maintenance_window_ms"])
        self.assertLessEqual(
            slo["staging_max_cleanup_ms"], slo["staging_bound_ms"]
        )
        self.assertEqual(slo["invariant_errors"], [])
        self.assertTrue(report.memory["within_budget"])
        self.assertEqual(slo["gc_reconciled_after_restart"], 28)
        self.assertEqual(slo["journal_deleted_events"], slo["eligible_orphan_layers"])

    def test_multiple_deterministic_seeds_pass(self):
        for seed in (1, 7, 42, 999):
            with self.subTest(seed=seed):
                report = run_acceptance(seed=seed)
                self.assertTrue(report.success, msg=report.render_text())
                self.assertGreaterEqual(report.slo["pull_success_rate"], 0.99)
                self.assertLessEqual(report.slo["p95_ratio"], 1.15)
                self.assertGreaterEqual(report.slo["recovery_rate"], 0.95)

    def test_cli_acceptance_writes_json_and_returns_zero(self):
        with tempfile.TemporaryDirectory() as temporary:
            report_path = Path(temporary) / "acceptance.json"
            completed = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "container_image_gc_validator",
                    "acceptance",
                    "--seed",
                    "11",
                    "--json",
                    str(report_path),
                ],
                cwd=ROOT,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            self.assertEqual(completed.returncode, 0, msg=completed.stderr + completed.stdout)
            self.assertTrue(report_path.exists())
            payload = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertTrue(payload["success"])
            self.assertIn("容器镜像 GC 切回验收报告", completed.stdout)

    def test_percentile_interpolation(self):
        self.assertAlmostEqual(percentile([1.0, 2.0, 3.0, 4.0], 95), 3.85, places=10)
        self.assertEqual(percentile([], 95), 0.0)


class ThreadedConcurrencyTests(unittest.TestCase):
    def test_real_threads_pull_and_gc_keep_invariants(self):
        result = run_benchmark(pulls=96, workers=8, orphans=128)
        self.assertTrue(result["success"], msg=json.dumps(result, indent=2))
        self.assertGreaterEqual(result["pull_success_rate"], 0.99)
        self.assertEqual(result["invariant_errors"], [])
        self.assertEqual(result["gc_errors"], [])
        self.assertTrue(result["memory"]["within_budget"])


if __name__ == "__main__":
    unittest.main()
