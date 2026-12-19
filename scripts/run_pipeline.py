#!/usr/bin/env python3
"""Run the offline SCD Type 1 / Type 2 pipeline and write reports."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from scd_pipeline.pipeline import run_pipeline  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data" / "raw")
    parser.add_argument(
        "--db", type=Path, default=ROOT / "data" / "processed" / "scd_demo.sqlite"
    )
    parser.add_argument("--reports", type=Path, default=ROOT / "reports")
    args = parser.parse_args(argv)

    metrics = run_pipeline(args.data_dir, args.db, args.reports)
    print(json.dumps(metrics["totals"], indent=2))
    failed = [name for name, passed in metrics["checks"].items() if not passed]
    if failed:
        print("FAILED checks: " + ", ".join(failed), file=sys.stderr)
        return 1
    print(f"All {len(metrics['checks'])} verification checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
