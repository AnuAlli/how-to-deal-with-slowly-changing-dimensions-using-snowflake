from __future__ import annotations

from conftest import customer_row
from scd_pipeline.ingest import load_batch
from scd_pipeline.tasks import apply_scd_type1


def test_type1_insert_then_overwrite_keeps_one_current_row(conn):
    load_batch(
        conn,
        [customer_row("CUST-0001"), customer_row("CUST-0002")],
        "customers_20261215_090000.csv",
        "2026-12-15T09:00:00Z",
    )
    stats1 = apply_scd_type1(conn)
    assert stats1["inserted"] == 2
    assert stats1["updated"] == 0

    load_batch(
        conn,
        [
            customer_row("CUST-0001", email="changed@example.com", state="Changed"),
            customer_row("CUST-0002"),
        ],
        "customers_20261216_090000.csv",
        "2026-12-16T09:00:00Z",
    )
    stats2 = apply_scd_type1(conn)

    assert stats2 == {
        "events_processed": 1,
        "inserted": 0,
        "updated": 1,
        "unchanged": 0,
        "deleted": 0,
    }
    rows = conn.execute(
        """
        SELECT customer_id, email, state, first_seen_at, last_updated_at, source_batch_id, version
        FROM dim_customer_type1 ORDER BY customer_id
        """
    ).fetchall()
    assert rows == [
        (
            "CUST-0001",
            "changed@example.com",
            "Changed",
            "2026-12-15T09:00:00Z",
            "2026-12-16T09:00:00Z",
            "customers_20261216_090000.csv",
            2,
        ),
        (
            "CUST-0002",
            "cust-0002@example.com",
            "London",
            "2026-12-15T09:00:00Z",
            "2026-12-15T09:00:00Z",
            "customers_20261215_090000.csv",
            1,
        ),
    ]
    assert conn.execute("SELECT COUNT(*) FROM dim_customer_type1").fetchone()[0] == 2


def test_type1_rerun_without_new_events_is_noop(conn):
    load_batch(conn, [customer_row("CUST-0001")], "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")
    apply_scd_type1(conn)

    second = apply_scd_type1(conn)
    assert second["events_processed"] == 0
    assert second["updated"] == 0
    offset = conn.execute(
        "SELECT last_change_id FROM stream_offsets WHERE stream_name = 'scd1_stream'"
    ).fetchone()[0]
    max_change = conn.execute("SELECT MAX(change_id) FROM change_stream").fetchone()[0]
    assert offset == max_change


def test_type1_delete_removes_customer_row(conn):
    load_batch(conn, [customer_row("CUST-0001")], "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")
    apply_scd_type1(conn)
    conn.execute("DELETE FROM staging_customers WHERE customer_id = 'CUST-0001'")
    conn.commit()

    stats = apply_scd_type1(conn)
    assert stats["deleted"] == 1
    assert conn.execute("SELECT COUNT(*) FROM dim_customer_type1").fetchone()[0] == 0


def test_type1_revert_between_runs_does_not_bump_version(conn):
    load_batch(conn, [customer_row("CUST-0001")], "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")
    apply_scd_type1(conn)

    # Stage a change and change it back before the task consumes the stream.
    load_batch(
        conn,
        [customer_row("CUST-0001", email="temporary@example.com")],
        "customers_20261216_090000.csv",
        "2026-12-16T09:00:00Z",
    )
    load_batch(
        conn,
        [customer_row("CUST-0001")],
        "customers_20261217_090000.csv",
        "2026-12-17T09:00:00Z",
    )
    stats = apply_scd_type1(conn)

    assert stats["events_processed"] == 2
    assert stats["unchanged"] == 2
    version = conn.execute(
        "SELECT version, email FROM dim_customer_type1 WHERE customer_id = 'CUST-0001'"
    ).fetchone()
    assert tuple(version) == (1, "cust-0001@example.com")
