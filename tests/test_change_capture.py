from __future__ import annotations

from conftest import customer_row
from scd_pipeline.ingest import load_batch


def stream_events(conn):
    return conn.execute(
        "SELECT customer_id, action, is_update, batch_id, recorded_at FROM change_stream ORDER BY change_id"
    ).fetchall()


def test_identical_reload_does_not_create_new_change_events(conn):
    rows = [customer_row("CUST-0001"), customer_row("CUST-0002")]

    load_batch(conn, rows, "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")
    first_events = stream_events(conn)
    load_batch(conn, rows, "customers_20261216_090000.csv", "2026-12-16T09:00:00Z")
    second_events = stream_events(conn)

    assert len(first_events) == 2
    assert all(event[1] == "INSERT" and event[2] == 0 for event in first_events)
    assert second_events == first_events


def test_changed_attribute_emits_one_update_event_with_batch_timestamp(conn):
    load_batch(
        conn,
        [customer_row("CUST-0001"), customer_row("CUST-0002")],
        "customers_20261215_090000.csv",
        "2026-12-15T09:00:00Z",
    )
    changed = [
        customer_row("CUST-0001", email="new-address@example.com"),
        customer_row("CUST-0002"),
    ]
    load_batch(conn, changed, "customers_20261216_090000.csv", "2026-12-16T09:00:00Z")

    events = stream_events(conn)
    update_events = [event for event in events if event[1] == "UPDATE"]
    assert len(update_events) == 1
    assert update_events[0] == (
        "CUST-0001",
        "UPDATE",
        1,
        "customers_20261216_090000.csv",
        "2026-12-16T09:00:00Z",
    )


def test_delete_on_staging_emits_delete_event(conn):
    load_batch(conn, [customer_row("CUST-0001")], "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")
    conn.execute("DELETE FROM staging_customers WHERE customer_id = 'CUST-0001'")
    conn.commit()

    actions = [event[1] for event in stream_events(conn)]
    assert actions == ["INSERT", "DELETE"]


def test_invalid_and_duplicate_rows_are_audited(conn):
    rows = [
        customer_row("CUST-0001", email="first@example.com"),
        customer_row("CUST-0001", email="second@example.com"),
        customer_row("CUST-0002", email="bad-email"),
    ]
    load, _quality = load_batch(conn, rows, "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")

    assert load.input_rows == 3
    assert load.duplicate_rows_removed == 1
    assert load.rejected_rows == 1
    assert load.valid_unique_rows == 1
    rejected = conn.execute("SELECT batch_id, row_number, reason FROM rejected_rows").fetchall()
    assert rejected == [("customers_20261215_090000.csv", 3, "invalid email format")]
    assert stream_events(conn)[0][0] == "CUST-0001"
