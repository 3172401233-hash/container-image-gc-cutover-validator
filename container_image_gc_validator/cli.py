from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from . import __version__
from .simulator import run_acceptance


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m container_image_gc_validator",
        description="Container image GC cutover safety and SLO validator",
    )
    parser.add_argument("--version", action="version", version=f"container-image-gc-validator {__version__}")
    subparsers = parser.add_subparsers(dest="command")

    acceptance = subparsers.add_parser("acceptance", help="run deterministic race and SLO acceptance")
    acceptance.add_argument("--seed", type=int, default=20261210)
    acceptance.add_argument("--json", dest="json_path", default=None, help="write machine-readable report JSON")

    demo = subparsers.add_parser("demo", help="run the default Chinese narrative demo")
    demo.add_argument("--seed", type=int, default=20261210)
    demo.add_argument("--json", dest="json_path", default=None)

    benchmark = subparsers.add_parser("benchmark", help="run real threaded pull/GC benchmark")
    benchmark.add_argument("--pulls", type=int, default=160)
    benchmark.add_argument("--workers", type=int, default=8)
    benchmark.add_argument("--orphans", type=int, default=512)
    benchmark.add_argument("--strict-slo", action="store_true")

    return parser


def _write_json(path: str, payload: dict) -> None:
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8")


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    command = args.command or "acceptance"

    if command in {"acceptance", "demo"}:
        report = run_acceptance(seed=args.seed)
        print(report.render_text())
        if args.json_path:
            _write_json(args.json_path, report.to_dict())
            print(f"\nreport written: {args.json_path}")
        return 0 if report.success else 1

    if command == "benchmark":
        from .benchmark import run_benchmark

        result = run_benchmark(pulls=args.pulls, workers=args.workers, orphans=args.orphans)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if args.strict_slo and not result.get("slo_pass", False):
            return 1
        return 0 if result.get("success", False) else 1

    parser.error(f"unknown command: {command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
