"""Load validated customer batches into the staging table."""
from __future__ import annotations

import csv
import datetime as dt
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path

from .quality import QualityResult, prepare_batch
from .schema import REQUIRED_COLUMNS, STAGING_COLUMNS

BATCH_FILENAME_RE = r"^customers_(\d{8})_(\d{6})\.csv$"


@dataclass
class BatchLoad:
    batch_id: str
    batch_ts: str
    input_rows: int
    rejected_rows: int
    duplicate_rows_removed: int
    valid_unique_rows: int


def parse_batch_timestamp(batch_id: str) -> str:
    """Derive an ISO-8601 UTC timestamp from customers_YYYYMMDD_HHMMSS.csv."""
    import re

    match = re.match(BATCH_FILENAME_RE, batch_id)
    if not match:
        raise ValueError(f"batch file name does not contain a timestamp: {batch_id}")
    stamp = dt.datetime.strptime(match.group(1) + match.group(2), "%Y%m%d%H%M%S")
    return stamp.strftime("%Y-%m-%dT%H:%M:%SZ")


def discover_batch_files(data_dir: Path) -> list[Path]:
    """Return customer batch CSVs in chronological filename order."""
    if not data_dir.is_dir():
        raise FileNotFoundError(f"data directory does not exist: {data_dir}")
    files = sorted(
        path
        for path in data_dir.glob("customers_*.csv")
        if path.is_file() and re.match(BATCH_FILENAME_RE, path.name)
    )
    for path in files:
        parse_batch_timestamp(path.name)
    return files


def read_csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        header = tuple(reader.fieldnames or ())
        if header != REQUIRED_COLUMNS:
            raise ValueError(
                f"{path.name}: expected header {REQUIRED_COLUMNS}, found {header}"
            )
        return [dict(row) for row in reader]


UPSERT_SQL = """
INSERT INTO staging_customers (
    customer_id, first_name, last_name, email, street, state, country, batch_id, loaded_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (customer_id) DO UPDATE SET
    first_name = excluded.first_name,
    last_name  = excluded.last_name,
    email      = excluded.email,
    street     = excluded.street,
    state      = excluded.state,
    country    = excluded.country,
    batch_id   = excluded.batch_id,
    loaded_at  = excluded.loaded_at
WHERE staging_customers.first_name IS NOT excluded.first_name
   OR staging_customers.last_name  IS NOT excluded.last_name
   OR staging_customers.email      IS NOT excluded.email
   OR staging_customers.street     IS NOT excluded.street
   OR staging_customers.state      IS NOT excluded.state
   OR staging_customers.country    IS NOT excluded.country
"""


def load_batch(
    conn: sqlite3.Connection,
    rows: list[dict[str, object]],
    batch_id: str,
    batch_ts: str,
    *,
    commit: bool = True,
) -> tuple[BatchLoad, QualityResult]:
    """Validate, reject bad rows, deduplicate and merge rows into staging.

    Only rows whose business columns are new or changed are written, so triggers
    append one change event per real change. Unchanged rows are no-ops.
    """
    quality = prepare_batch(rows)
    for rejected in quality.rejected:
        conn.execute(
            "INSERT INTO rejected_rows (batch_id, row_number, reason, raw_row) VALUES (?, ?, ?, ?)",
            (batch_id, rejected["row_number"], rejected["reason"], rejected["raw_row"]),
        )

    for record in quality.valid_rows:
        conn.execute(
            UPSERT_SQL,
            (
                record["customer_id"],
                record["first_name"],
                record["last_name"],
                record["email"],
                record["street"],
                record["state"],
                record["country"],
                batch_id,
                batch_ts,
            ),
        )

    if commit:
        conn.commit()

    load = BatchLoad(
        batch_id=batch_id,
        batch_ts=batch_ts,
        input_rows=quality.input_rows,
        rejected_rows=len(quality.rejected),
        duplicate_rows_removed=quality.duplicates_removed,
        valid_unique_rows=len(quality.valid_rows),
    )
    return load, quality
