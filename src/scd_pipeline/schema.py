"""SQLite schema, change-capture triggers and constants for the offline SCD reference.

The schema mirrors the Snowflake building blocks used by the project templates:
staging table -> change stream (append-only log) -> per-stream offsets -> dimension tasks.
"""
from __future__ import annotations

import sqlite3

REQUIRED_COLUMNS: tuple[str, ...] = (
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "street",
    "state",
    "country",
)
TRACKED_COLUMNS: tuple[str, ...] = (
    "first_name",
    "last_name",
    "email",
    "street",
    "state",
    "country",
)
STAGING_COLUMNS: tuple[str, ...] = REQUIRED_COLUMNS
STREAM_NAMES: tuple[str, ...] = ("scd1_stream", "scd2_stream")

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS staging_customers (
    customer_id TEXT PRIMARY KEY,
    first_name  TEXT NOT NULL,
    last_name   TEXT NOT NULL,
    email       TEXT NOT NULL,
    street      TEXT NOT NULL,
    state       TEXT NOT NULL,
    country     TEXT NOT NULL,
    batch_id    TEXT NOT NULL,
    loaded_at   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS change_stream (
    change_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id  TEXT NOT NULL,
    action       TEXT NOT NULL CHECK (action IN ('INSERT', 'UPDATE', 'DELETE')),
    is_update    INTEGER NOT NULL DEFAULT 0 CHECK (is_update IN (0, 1)),
    batch_id     TEXT,
    recorded_at  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_change_stream_customer ON change_stream (customer_id);

CREATE TABLE IF NOT EXISTS stream_offsets (
    stream_name     TEXT PRIMARY KEY,
    last_change_id  INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS rejected_rows (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id   TEXT NOT NULL,
    row_number INTEGER NOT NULL,
    reason     TEXT NOT NULL,
    raw_row    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_customer_type1 (
    customer_id      TEXT PRIMARY KEY,
    first_name       TEXT NOT NULL,
    last_name        TEXT NOT NULL,
    email            TEXT NOT NULL,
    street           TEXT NOT NULL,
    state            TEXT NOT NULL,
    country          TEXT NOT NULL,
    first_seen_at    TEXT NOT NULL,
    last_updated_at  TEXT NOT NULL,
    source_batch_id  TEXT NOT NULL,
    version          INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS dim_customer_type2 (
    sk_customer      INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id      TEXT NOT NULL,
    first_name       TEXT NOT NULL,
    last_name        TEXT NOT NULL,
    email            TEXT NOT NULL,
    street           TEXT NOT NULL,
    state            TEXT NOT NULL,
    country          TEXT NOT NULL,
    valid_from       TEXT NOT NULL,
    valid_to         TEXT,
    is_current       INTEGER NOT NULL CHECK (is_current IN (0, 1)),
    version          INTEGER NOT NULL,
    source_batch_id  TEXT NOT NULL,
    UNIQUE (customer_id, version)
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_customer_type2_one_current
    ON dim_customer_type2 (customer_id) WHERE is_current = 1;

CREATE INDEX IF NOT EXISTS ix_dim_customer_type2_history
    ON dim_customer_type2 (customer_id, version);

CREATE TRIGGER IF NOT EXISTS trg_staging_after_insert
AFTER INSERT ON staging_customers
BEGIN
    INSERT INTO change_stream (customer_id, action, is_update, batch_id, recorded_at)
    VALUES (NEW.customer_id, 'INSERT', 0, NEW.batch_id, NEW.loaded_at);
END;

CREATE TRIGGER IF NOT EXISTS trg_staging_after_update
AFTER UPDATE ON staging_customers
WHEN OLD.first_name IS NOT NEW.first_name
  OR OLD.last_name IS NOT NEW.last_name
  OR OLD.email IS NOT NEW.email
  OR OLD.street IS NOT NEW.street
  OR OLD.state IS NOT NEW.state
  OR OLD.country IS NOT NEW.country
BEGIN
    INSERT INTO change_stream (customer_id, action, is_update, batch_id, recorded_at)
    VALUES (NEW.customer_id, 'UPDATE', 1, NEW.batch_id, NEW.loaded_at);
END;

CREATE TRIGGER IF NOT EXISTS trg_staging_after_delete
AFTER DELETE ON staging_customers
BEGIN
    INSERT INTO change_stream (customer_id, action, is_update, batch_id, recorded_at)
    VALUES (OLD.customer_id, 'DELETE', 0, OLD.batch_id, OLD.loaded_at);
END;
"""


def init_db(conn: sqlite3.Connection) -> None:
    """Create tables, indexes and change-capture triggers if they do not exist."""
    conn.executescript(SCHEMA_SQL)
    for stream_name in STREAM_NAMES:
        conn.execute(
            "INSERT OR IGNORE INTO stream_offsets (stream_name, last_change_id) VALUES (?, 0)",
            (stream_name,),
        )
    conn.commit()
