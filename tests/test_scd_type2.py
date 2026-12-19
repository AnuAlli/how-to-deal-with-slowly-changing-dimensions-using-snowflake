from __future__ import annotations

import pytest

from conftest import customer_row
from scd_pipeline.ingest import load_batch
from scd_pipeline.tasks import apply_scd_type1, apply_scd_type2


def history(conn, customer_id="CUST-0001"):
    return [
        tuple(row)
        for row in conn.execute(
            """
            SELECT version, email, state, valid_from, valid_to, is_current
            FROM dim_customer_type2 WHERE customer_id = ? ORDER BY version
            """,
            (customer_id,),
        ).fetchall()
    ]


def test_type2_creates_versions_with_contiguous_validity(conn):
    load_batch(conn, [customer_row("CUST-0001")], "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")
    stats1 = apply_scd_type2(conn)
    assert stats1["new_customers"] == 1
    assert stats1["versions_created"] == 1

    load_batch(
        conn,
        [customer_row("CUST-0001", email="v2@example.com")],
        "customers_20261216_090000.csv",
        "2026-12-16T09:00:00Z",
    )
    stats2 = apply_scd_type2(conn)
    assert stats2["changed_customers"] == 1
    assert stats2["versions_created"] == 1
    assert stats2["versions_closed"] == 1

    load_batch(
        conn,
        [customer_row("CUST-0001", email="v2@example.com", state="Paris")],
        "customers_20261217_090000.csv",
        "2026-12-17T09:00:00Z",
    )
    stats3 = apply_scd_type2(conn)
    assert stats3["changed_customers"] == 1

    assert history(conn) == [
        (1, "cust-0001@example.com", "London", "2026-12-15T09:00:00Z", "2026-12-16T09:00:00Z", 0),
        (2, "v2@example.com", "London", "2026-12-16T09:00:00Z", "2026-12-17T09:00:00Z", 0),
        (3, "v2@example.com", "Paris", "2026-12-17T09:00:00Z", None, 1),
    ]


def test_type2_unchanged_reload_creates_no_new_version(conn):
    load_batch(conn, [customer_row("CUST-0001")], "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")
    apply_scd_type2(conn)

    load_batch(conn, [customer_row("CUST-0001")], "customers_20261216_090000.csv", "2026-12-16T09:00:00Z")
    stats = apply_scd_type2(conn)

    assert stats["events_processed"] == 0
    assert stats["versions_created"] == 0
    assert len(history(conn)) == 1


def test_type2_delete_closes_current_version_without_replacement(conn):
    load_batch(
        conn,
        [customer_row("CUST-0001"), customer_row("CUST-0002")],
        "customers_20261215_090000.csv",
        "2026-12-15T09:00:00Z",
    )
    apply_scd_type2(conn)
    conn.execute("DELETE FROM staging_customers WHERE customer_id = 'CUST-0001'")
    conn.commit()

    stats = apply_scd_type2(conn)
    assert stats["deleted_customers"] == 1
    assert stats["versions_closed"] == 1
    assert history(conn) == [
        (1, "cust-0001@example.com", "London", "2026-12-15T09:00:00Z", "2026-12-15T09:00:00Z", 0)
    ]
    assert conn.execute("SELECT COUNT(*) FROM dim_customer_type2 WHERE is_current = 1").fetchone()[0] == 1


def test_type2_streams_advance_independently_of_type1(conn):
    load_batch(conn, [customer_row("CUST-0001")], "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")
    apply_scd_type2(conn)

    scd1_offset = conn.execute(
        "SELECT last_change_id FROM stream_offsets WHERE stream_name = 'scd1_stream'"
    ).fetchone()[0]
    scd2_offset = conn.execute(
        "SELECT last_change_id FROM stream_offsets WHERE stream_name = 'scd2_stream'"
    ).fetchone()[0]
    assert scd1_offset == 0
    assert scd2_offset == 1

    apply_scd_type1(conn)
    assert conn.execute(
        "SELECT last_change_id FROM stream_offsets WHERE stream_name = 'scd1_stream'"
    ).fetchone()[0] == 1
    # Type 1 consumed its own stream only; Type 2 data is untouched.
    assert len(history(conn)) == 1


def test_type2_unique_current_index_blocks_two_current_rows(conn):
    load_batch(conn, [customer_row("CUST-0001")], "customers_20261215_090000.csv", "2026-12-15T09:00:00Z")
    apply_scd_type2(conn)
    with pytest.raises(Exception):
        conn.execute(
            """
            INSERT INTO dim_customer_type2 (
                customer_id, first_name, last_name, email, street, state, country,
                valid_from, valid_to, is_current, version, source_batch_id
            ) VALUES ('CUST-0001', 'A', 'B', 'x@example.com', 's', 'st', 'c',
                      '2026-12-16T09:00:00Z', NULL, 1, 2, 'b')
            """
        )
