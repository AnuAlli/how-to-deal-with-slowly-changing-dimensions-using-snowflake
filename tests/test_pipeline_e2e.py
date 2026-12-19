from __future__ import annotations

import csv
import json
import math
from pathlib import Path

import pytest

from conftest import ROOT
from scd_pipeline.pipeline import run_pipeline

DATA_DIR = ROOT / "data" / "raw"


@pytest.fixture(scope="module")
def pipeline_run(tmp_path_factory):
    base = tmp_path_factory.mktemp("pipeline")
    metrics = run_pipeline(DATA_DIR, base / "scd.sqlite", base / "reports")
    return metrics, base


def test_generated_snapshot_dataset_is_complete():
    files = sorted(DATA_DIR.glob("customers_*.csv"))
    assert [f.name for f in files] == [
        "customers_20261215_090000.csv",
        "customers_20261216_090000.csv",
        "customers_20261217_090000.csv",
        "customers_20261218_090000.csv",
        "customers_20261219_090000.csv",
    ]
    raw_total = 0
    for path in files:
        with path.open(encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        assert list(rows[0].keys()) == [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "street",
            "state",
            "country",
        ]
        raw_total += len(rows)
    assert raw_total == 352


def test_pipeline_verified_totals(pipeline_run):
    metrics, _base = pipeline_run
    totals = metrics["totals"]

    assert all(metrics["checks"].values()) is True
    assert len(metrics["checks"]) == 6
    assert totals == {
        "batches": 5,
        "input_rows": 352,
        "rejected_rows": 2,
        "duplicate_rows_removed": 3,
        "valid_unique_rows": 347,
        "unique_customers": 76,
        "stream_insert_events": 76,
        "stream_update_events": 21,
        "stream_delete_events": 0,
        "scd1_inserts": 76,
        "scd1_updates": 21,
        "scd1_deletes": 0,
        "scd1_final_rows": 76,
        "scd2_new_customers": 76,
        "scd2_changed_customers": 21,
        "scd2_deleted_customers": 0,
        "scd2_versions_created": 97,
        "scd2_versions_closed": 21,
        "scd2_total_rows": 97,
        "scd2_current_rows": 76,
        "scd2_historical_rows": 21,
        "customers_with_multiple_versions": 20,
        "max_versions_per_customer": 3,
    }


def test_batches_show_change_capture_and_idempotent_last_day(pipeline_run):
    metrics, _base = pipeline_run
    batches = {batch["batch_id"]: batch for batch in metrics["batches"]}

    day2 = batches["customers_20261216_090000.csv"]
    assert day2["stream_insert_events"] == 6
    assert day2["stream_update_events"] == 9
    assert day2["scd2_versions_created"] == 15

    day3 = batches["customers_20261217_090000.csv"]
    assert day3["input_rows"] == 75
    assert day3["rejected_rows"] == 2
    assert day3["duplicate_rows_removed"] == 2
    assert day3["valid_unique_rows"] == 71
    assert day3["stream_update_events"] == 6
    assert day3["scd2_versions_created"] == 11
    assert day3["scd2_versions_closed"] == 6

    day5 = batches["customers_20261219_090000.csv"]
    assert day5["input_rows"] == 76
    assert day5["stream_update_events"] == 0
    assert day5["scd1_updated"] == 0
    assert day5["scd2_changed_customers"] == 0
    assert day5["scd2_versions_created"] == 2
    assert day5["scd2_versions_closed"] == 0


def test_reports_are_strict_and_complete(pipeline_run):
    metrics, base = pipeline_run
    reports = base / "reports"
    expected = {
        "metrics.json",
        "batch_summary.csv",
        "dimension_type1.csv",
        "dimension_type2_history.csv",
        "rejected_rows.csv",
    }
    assert expected.issubset({path.name for path in reports.iterdir()})

    loaded = json.loads((reports / "metrics.json").read_text(encoding="utf-8"))
    assert loaded == metrics

    def walk(value):
        if isinstance(value, dict):
            for item in value.values():
                yield from walk(item)
        elif isinstance(value, list):
            for item in value:
                yield from walk(item)
        elif isinstance(value, float):
            yield value

    assert all(math.isfinite(number) for number in walk(loaded))

    with (reports / "dimension_type2_history.csv").open(encoding="utf-8", newline="") as handle:
        history_rows = list(csv.DictReader(handle))
    assert len(history_rows) == 97
    assert sum(1 for row in history_rows if row["is_current"] == "1") == 76

    with (reports / "batch_summary.csv").open(encoding="utf-8", newline="") as handle:
        assert len(list(csv.DictReader(handle))) == 5

    assert metrics["examples"]["most_versions_customer"]["customer_id"] == "CUST-0001"
    example_versions = metrics["examples"]["most_versions_customer"]["versions"]
    assert [item["version"] for item in example_versions] == [1, 2, 3]
    assert example_versions[0]["valid_to"] == example_versions[1]["valid_from"]
    assert example_versions[1]["valid_to"] == example_versions[2]["valid_from"]
    assert example_versions[2]["valid_to"] is None
    assert example_versions[2]["is_current"] == 1


def test_pipeline_is_deterministic(tmp_path):
    first = run_pipeline(DATA_DIR, tmp_path / "first.sqlite", tmp_path / "reports1")
    second = run_pipeline(DATA_DIR, tmp_path / "second.sqlite", tmp_path / "reports2")
    assert first == second
    assert (tmp_path / "reports1" / "dimension_type2_history.csv").read_text() == (
        tmp_path / "reports2" / "dimension_type2_history.csv"
    ).read_text()


def test_readme_matches_generated_metrics(pipeline_run):
    metrics, _base = pipeline_run
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    totals = metrics["totals"]
    needles = [
        f"{totals['input_rows']} raw data rows",
        f"**{totals['unique_customers']} unique customers**",
        f"| SCD Type 1 final rows | {totals['scd1_final_rows']} "
        f"({totals['scd1_inserts']} inserts, {totals['scd1_updates']} overwrites, "
        f"{totals['scd1_deletes']} deletes) |",
        f"| SCD Type 2 total versions | {totals['scd2_total_rows']} |",
        f"| SCD Type 2 closed historical rows | {totals['scd2_historical_rows']} |",
        "| Tests | 29 passed |",
        "All 6 verification checks passed",
    ]
    for needle in needles:
        assert needle in readme, f"README is missing verified metric text: {needle}"
    assert "`29 passed`" in readme


def test_generator_reproduces_committed_data(tmp_path):
    import importlib.util

    script = ROOT / "scripts" / "generate_data.py"
    spec = importlib.util.spec_from_file_location("generate_data", script)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)

    out_dir = tmp_path / "raw"
    assert module.main(["--out-dir", str(out_dir)]) == 0
    simulated = sorted(out_dir.glob("customers_*.csv"))
    committed = sorted(DATA_DIR.glob("customers_*.csv"))
    assert [p.name for p in simulated] == [p.name for p in committed]
    for left, right in zip(simulated, committed):
        assert left.read_bytes() == right.read_bytes()
