"""End-to-end local pipeline: staged snapshots -> change streams -> SCD dimensions -> reports."""
from __future__ import annotations

import csv
import json
import platform
import sqlite3
from pathlib import Path

from . import __version__
from .ingest import BatchLoad, discover_batch_files, load_batch, parse_batch_timestamp, read_csv_rows
from .schema import STREAM_NAMES, init_db
from .tasks import apply_scd_type1, apply_scd_type2

PROJECT_NAME = "how-to-deal-with-slowly-changing-dimensions-using-snowflake"


def _one(conn: sqlite3.Connection, sql: str, params: tuple = ()):
    row = conn.execute(sql, params).fetchone()
    return row[0] if row else None


def _stream_event_counts(conn: sqlite3.Connection, batch_id: str) -> dict[str, int]:
    rows = conn.execute(
        "SELECT action, COUNT(*) FROM change_stream WHERE batch_id = ? GROUP BY action",
        (batch_id,),
    ).fetchall()
    counts = {"INSERT": 0, "UPDATE": 0, "DELETE": 0}
    for action, count in rows:
        counts[action] = int(count)
    return counts


def verify_state(conn: sqlite3.Connection) -> tuple[dict[str, bool], dict[str, object]]:
    """Check that the staging table, Type 1 and Type 2 dimensions are consistent."""
    staging_rows = [
        tuple(row)
        for row in conn.execute(
            """
            SELECT customer_id, first_name, last_name, email, street, state, country
            FROM staging_customers
            ORDER BY customer_id
            """
        ).fetchall()
    ]
    type1_rows = [
        tuple(row)
        for row in conn.execute(
            """
            SELECT customer_id, first_name, last_name, email, street, state, country
            FROM dim_customer_type1
            ORDER BY customer_id
            """
        ).fetchall()
    ]
    type2_current_rows = [
        tuple(row)
        for row in conn.execute(
            """
            SELECT customer_id, first_name, last_name, email, street, state, country
            FROM dim_customer_type2
            WHERE is_current = 1
            ORDER BY customer_id
            """
        ).fetchall()
    ]

    unique_customers = len(staging_rows)
    customers_with_bad_current = _one(
        conn,
        """
        SELECT COUNT(*) FROM (
            SELECT customer_id FROM dim_customer_type2 GROUP BY customer_id HAVING SUM(is_current) != 1
        )
        """,
    )
    customers_missing_current = _one(
        conn,
        """
        SELECT COUNT(*) FROM staging_customers s
        WHERE NOT EXISTS (
            SELECT 1 FROM dim_customer_type2 t WHERE t.customer_id = s.customer_id AND t.is_current = 1
        )
        """,
    )

    history_rows = conn.execute(
        """
        SELECT customer_id, version, valid_from, valid_to, is_current
        FROM dim_customer_type2
        ORDER BY customer_id, version
        """
    ).fetchall()
    by_customer: dict[str, list[tuple]] = {}
    for customer_id, version, valid_from, valid_to, is_current in history_rows:
        by_customer.setdefault(customer_id, []).append((version, valid_from, valid_to, is_current))

    history_violations: list[dict[str, object]] = []
    for customer_id, versions in by_customer.items():
        expected_versions = list(range(1, len(versions) + 1))
        if [int(v[0]) for v in versions] != expected_versions:
            history_violations.append({"customer_id": customer_id, "issue": "non_contiguous_versions"})
        for index, (version, valid_from, valid_to, is_current) in enumerate(versions):
            is_last = index == len(versions) - 1
            if is_last:
                if int(is_current) != 1 or valid_to is not None:
                    history_violations.append(
                        {"customer_id": customer_id, "issue": "latest_version_not_open_current"}
                    )
            else:
                if int(is_current) != 0 or valid_to is None:
                    history_violations.append(
                        {"customer_id": customer_id, "issue": "historical_version_not_closed"}
                    )
                next_valid_from = versions[index + 1][1]
                if valid_to != next_valid_from:
                    history_violations.append(
                        {"customer_id": customer_id, "issue": "gap_or_overlap_between_versions"}
                    )
                if valid_to is not None and valid_from is not None and valid_to < valid_from:
                    history_violations.append(
                        {"customer_id": customer_id, "issue": "valid_to_before_valid_from"}
                    )

    max_change_id = _one(conn, "SELECT COALESCE(MAX(change_id), 0) FROM change_stream") or 0
    offsets = {
        name: int(
            _one(conn, "SELECT last_change_id FROM stream_offsets WHERE stream_name = ?", (name,)) or 0
        )
        for name in STREAM_NAMES
    }
    streams_caught_up = all(offset == int(max_change_id) for offset in offsets.values())

    staging_set = set(staging_rows)
    checks = {
        "type1_matches_staging": set(type1_rows) == staging_set,
        "type2_current_matches_staging": set(type2_current_rows) == staging_set,
        "one_current_version_per_customer": customers_with_bad_current == 0
        and customers_missing_current == 0,
        "type2_history_contiguous_and_closed": len(history_violations) == 0,
        "streams_caught_up": streams_caught_up,
    }
    detail = {
        "unique_customers": unique_customers,
        "type1_rows": len(type1_rows),
        "type2_total_rows": _one(conn, "SELECT COUNT(*) FROM dim_customer_type2"),
        "type2_current_rows": len(type2_current_rows),
        "type2_historical_rows": int(_one(conn, "SELECT COUNT(*) FROM dim_customer_type2") or 0)
        - len(type2_current_rows),
        "customers_with_bad_current_count": customers_with_bad_current,
        "customers_missing_current_count": customers_missing_current,
        "history_violation_count": len(history_violations),
        "history_violations_sample": history_violations[:5],
        "stream_offsets": offsets,
        "max_change_id": int(max_change_id),
    }
    return checks, detail


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, object]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key) for key in fieldnames})


def _query_dicts(conn: sqlite3.Connection, sql: str) -> list[dict[str, object]]:
    cursor = conn.execute(sql)
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def write_reports(conn: sqlite3.Connection, reports_dir: Path, metrics: dict) -> None:
    reports_dir.mkdir(parents=True, exist_ok=True)
    (reports_dir / "metrics.json").write_text(
        json.dumps(metrics, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
        encoding="utf-8",
    )

    batch_fields = list(metrics["batches"][0].keys())
    _write_csv(reports_dir / "batch_summary.csv", batch_fields, metrics["batches"])

    type1_rows = _query_dicts(
        conn,
        """
        SELECT customer_id, first_name, last_name, email, street, state, country,
               first_seen_at, last_updated_at, source_batch_id, version
        FROM dim_customer_type1 ORDER BY customer_id
        """,
    )
    _write_csv(
        reports_dir / "dimension_type1.csv",
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "street",
            "state",
            "country",
            "first_seen_at",
            "last_updated_at",
            "source_batch_id",
            "version",
        ],
        type1_rows,
    )

    type2_rows = _query_dicts(
        conn,
        """
        SELECT sk_customer, customer_id, first_name, last_name, email, street, state, country,
               valid_from, valid_to, is_current, version, source_batch_id
        FROM dim_customer_type2 ORDER BY customer_id, version
        """,
    )
    _write_csv(
        reports_dir / "dimension_type2_history.csv",
        [
            "sk_customer",
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "street",
            "state",
            "country",
            "valid_from",
            "valid_to",
            "is_current",
            "version",
            "source_batch_id",
        ],
        type2_rows,
    )

    rejected_rows = _query_dicts(
        conn, "SELECT batch_id, row_number, reason, raw_row FROM rejected_rows ORDER BY id"
    )
    _write_csv(
        reports_dir / "rejected_rows.csv",
        ["batch_id", "row_number", "reason", "raw_row"],
        rejected_rows,
    )


def run_on_connection(conn: sqlite3.Connection, data_dir: Path, reports_dir: Path | None) -> dict:
    """Run every batch in data_dir on an open connection and return metrics."""
    init_db(conn)
    batch_files = discover_batch_files(data_dir)
    if not batch_files:
        raise FileNotFoundError(f"no customers_*.csv batches found in {data_dir}")

    batches: list[dict[str, object]] = []
    for path in batch_files:
        batch_id = path.name
        batch_ts = parse_batch_timestamp(batch_id)
        rows = read_csv_rows(path)
        load: BatchLoad
        load, _quality = load_batch(conn, rows, batch_id, batch_ts)
        events = _stream_event_counts(conn, batch_id)
        scd1 = apply_scd_type1(conn)
        scd2 = apply_scd_type2(conn)

        batches.append(
            {
                "batch_id": batch_id,
                "batch_ts": batch_ts,
                "input_rows": load.input_rows,
                "rejected_rows": load.rejected_rows,
                "duplicate_rows_removed": load.duplicate_rows_removed,
                "valid_unique_rows": load.valid_unique_rows,
                "stream_insert_events": events["INSERT"],
                "stream_update_events": events["UPDATE"],
                "stream_delete_events": events["DELETE"],
                "scd1_inserted": scd1["inserted"],
                "scd1_updated": scd1["updated"],
                "scd1_unchanged": scd1["unchanged"],
                "scd1_deleted": scd1["deleted"],
                "scd1_rows_after": _one(conn, "SELECT COUNT(*) FROM dim_customer_type1"),
                "scd2_new_customers": scd2["new_customers"],
                "scd2_changed_customers": scd2["changed_customers"],
                "scd2_deleted_customers": scd2["deleted_customers"],
                "scd2_unchanged": scd2["unchanged"],
                "scd2_versions_created": scd2["versions_created"],
                "scd2_versions_closed": scd2["versions_closed"],
                "scd2_total_rows": _one(conn, "SELECT COUNT(*) FROM dim_customer_type2"),
                "scd2_current_rows": _one(
                    conn, "SELECT COUNT(*) FROM dim_customer_type2 WHERE is_current = 1"
                ),
            }
        )

    checks, detail = verify_state(conn)
    rejected_logged = int(_one(conn, "SELECT COUNT(*) FROM rejected_rows") or 0)
    checks["rejected_rows_logged"] = rejected_logged == sum(
        int(batch["rejected_rows"]) for batch in batches
    )

    unique_customers = int(detail["unique_customers"])
    type2_total = int(detail["type2_total_rows"])
    type2_current = int(detail["type2_current_rows"])
    multiple_versions = int(
        _one(
            conn,
            "SELECT COUNT(*) FROM (SELECT customer_id FROM dim_customer_type2 GROUP BY customer_id HAVING COUNT(*) > 1)",
        )
        or 0
    )
    max_versions = int(
        _one(
            conn,
            "SELECT COALESCE(MAX(c), 0) FROM (SELECT COUNT(*) AS c FROM dim_customer_type2 GROUP BY customer_id)",
        )
        or 0
    )

    example_customer = _one(
        conn,
        """
        SELECT customer_id FROM dim_customer_type2
        GROUP BY customer_id
        ORDER BY COUNT(*) DESC, customer_id
        LIMIT 1
        """,
    )
    examples: dict[str, object] = {}
    if example_customer:
        cursor = conn.execute(
            """
            SELECT version, valid_from, valid_to, is_current, email, state, country
            FROM dim_customer_type2
            WHERE customer_id = ?
            ORDER BY version
            """,
            (example_customer,),
        )
        columns = [description[0] for description in cursor.description]
        examples["most_versions_customer"] = {
            "customer_id": example_customer,
            "versions": [dict(zip(columns, row)) for row in cursor.fetchall()],
        }

    def total(field: str) -> int:
        return int(sum(int(batch[field]) for batch in batches))

    totals = {
        "batches": len(batches),
        "input_rows": total("input_rows"),
        "rejected_rows": total("rejected_rows"),
        "duplicate_rows_removed": total("duplicate_rows_removed"),
        "valid_unique_rows": total("valid_unique_rows"),
        "unique_customers": unique_customers,
        "stream_insert_events": total("stream_insert_events"),
        "stream_update_events": total("stream_update_events"),
        "stream_delete_events": total("stream_delete_events"),
        "scd1_inserts": total("scd1_inserted"),
        "scd1_updates": total("scd1_updated"),
        "scd1_deletes": total("scd1_deleted"),
        "scd1_final_rows": int(_one(conn, "SELECT COUNT(*) FROM dim_customer_type1")),
        "scd2_new_customers": total("scd2_new_customers"),
        "scd2_changed_customers": total("scd2_changed_customers"),
        "scd2_deleted_customers": total("scd2_deleted_customers"),
        "scd2_versions_created": total("scd2_versions_created"),
        "scd2_versions_closed": total("scd2_versions_closed"),
        "scd2_total_rows": type2_total,
        "scd2_current_rows": type2_current,
        "scd2_historical_rows": type2_total - type2_current,
        "customers_with_multiple_versions": multiple_versions,
        "max_versions_per_customer": max_versions,
    }

    try:
        import faker

        faker_version = faker.VERSION
    except Exception:  # pragma: no cover - Faker is only needed for data generation
        faker_version = None

    metrics = {
        "project": PROJECT_NAME,
        "version": __version__,
        "environment": {
            "python": platform.python_version(),
            "sqlite": sqlite3.sqlite_version,
            "faker": faker_version,
        },
        "parameters": {
            "seed": 20261219,
            "scenario": "5 daily full-snapshot customer batches with updates, new customers, duplicates and invalid rows",
        },
        "totals": totals,
        "checks": checks,
        "checks_detail": detail,
        "examples": examples,
        "batches": batches,
    }

    if reports_dir is not None:
        write_reports(conn, reports_dir, metrics)
    return metrics


def run_pipeline(
    data_dir: Path,
    db_path: Path | str = ":memory:",
    reports_dir: Path | None = None,
    *,
    reset: bool = True,
) -> dict:
    """Run the full pipeline against a fresh local SQLite database."""
    db_path_str = str(db_path)
    if db_path_str != ":memory:" and reset:
        Path(db_path_str).parent.mkdir(parents=True, exist_ok=True)
        Path(db_path_str).unlink(missing_ok=True)
    conn = sqlite3.connect(db_path_str)
    try:
        return run_on_connection(conn, data_dir, reports_dir)
    finally:
        conn.close()
