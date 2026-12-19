"""Stream consumers that apply SCD Type 1 and Type 2 to the customer dimension."""
from __future__ import annotations

import sqlite3

from .schema import TRACKED_COLUMNS

_OFFSET_DEFAULT = 0


def _get_offset(conn: sqlite3.Connection, stream_name: str) -> int:
    conn.execute(
        "INSERT OR IGNORE INTO stream_offsets (stream_name, last_change_id) VALUES (?, ?)",
        (stream_name, _OFFSET_DEFAULT),
    )
    row = conn.execute(
        "SELECT last_change_id FROM stream_offsets WHERE stream_name = ?", (stream_name,)
    ).fetchone()
    return int(row[0])


def _set_offset(conn: sqlite3.Connection, stream_name: str, last_change_id: int) -> None:
    conn.execute(
        "UPDATE stream_offsets SET last_change_id = ? WHERE stream_name = ?",
        (last_change_id, stream_name),
    )


def _fetch_events(conn: sqlite3.Connection, stream_name: str) -> tuple[int, list[tuple]]:
    offset = _get_offset(conn, stream_name)
    events = conn.execute(
        """
        SELECT change_id, customer_id, action, is_update, batch_id, recorded_at
        FROM change_stream
        WHERE change_id > ?
        ORDER BY change_id
        """,
        (offset,),
    ).fetchall()
    return offset, [tuple(event) for event in events]


def _fetch_staging(conn: sqlite3.Connection, customer_id: str):
    return conn.execute(
        """
        SELECT customer_id, first_name, last_name, email, street, state, country, batch_id, loaded_at
        FROM staging_customers
        WHERE customer_id = ?
        """,
        (customer_id,),
    ).fetchone()


def apply_scd_type1(
    conn: sqlite3.Connection,
    stream_name: str = "scd1_stream",
    *,
    commit: bool = True,
) -> dict[str, int]:
    """Consume a stream and overwrite the current row in dim_customer_type1.

    INSERT adds a new current row; UPDATE overwrites all tracked attributes and
    increments version while keeping first_seen_at; DELETE removes the row.
    """
    stats = {
        "events_processed": 0,
        "inserted": 0,
        "updated": 0,
        "unchanged": 0,
        "deleted": 0,
    }
    offset, events = _fetch_events(conn, stream_name)
    last_change_id = offset

    for change_id, customer_id, action, _is_update, batch_id, recorded_at in events:
        stats["events_processed"] += 1
        last_change_id = change_id
        staging = _fetch_staging(conn, customer_id)
        current = conn.execute(
            """
            SELECT customer_id, first_name, last_name, email, street, state, country, version
            FROM dim_customer_type1
            WHERE customer_id = ?
            """,
            (customer_id,),
        ).fetchone()

        if action == "DELETE" or staging is None:
            if current is None:
                stats["unchanged"] += 1
            else:
                conn.execute("DELETE FROM dim_customer_type1 WHERE customer_id = ?", (customer_id,))
                stats["deleted"] += 1
            continue

        staged_values = tuple(staging[1:7])
        if current is None:
            conn.execute(
                """
                INSERT INTO dim_customer_type1 (
                    customer_id, first_name, last_name, email, street, state, country,
                    first_seen_at, last_updated_at, source_batch_id, version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                """,
                (customer_id, *staged_values, recorded_at, recorded_at, staging[7] or batch_id),
            )
            stats["inserted"] += 1
            continue

        current_values = tuple(current[1:7])
        if current_values != staged_values:
            conn.execute(
                """
                UPDATE dim_customer_type1
                SET first_name = ?, last_name = ?, email = ?, street = ?, state = ?, country = ?,
                    last_updated_at = ?, source_batch_id = ?, version = version + 1
                WHERE customer_id = ?
                """,
                (*staged_values, recorded_at, staging[7] or batch_id, customer_id),
            )
            stats["updated"] += 1
        else:
            stats["unchanged"] += 1

    if last_change_id != offset:
        _set_offset(conn, stream_name, last_change_id)
    if commit:
        conn.commit()
    return stats


def apply_scd_type2(
    conn: sqlite3.Connection,
    stream_name: str = "scd2_stream",
    *,
    commit: bool = True,
) -> dict[str, int]:
    """Consume a stream and maintain full history in dim_customer_type2.

    INSERT adds version 1. UPDATE closes the current row by setting valid_to and
    is_current = 0, then inserts a new current row with the next version. DELETE
    only closes the current row. Unchanged rows are no-ops.
    """
    stats = {
        "events_processed": 0,
        "new_customers": 0,
        "changed_customers": 0,
        "deleted_customers": 0,
        "unchanged": 0,
        "versions_created": 0,
        "versions_closed": 0,
    }
    offset, events = _fetch_events(conn, stream_name)
    last_change_id = offset

    for change_id, customer_id, action, _is_update, batch_id, recorded_at in events:
        stats["events_processed"] += 1
        last_change_id = change_id
        staging = _fetch_staging(conn, customer_id)
        current = conn.execute(
            """
            SELECT sk_customer, first_name, last_name, email, street, state, country, version
            FROM dim_customer_type2
            WHERE customer_id = ? AND is_current = 1
            """,
            (customer_id,),
        ).fetchone()

        if action == "DELETE" or staging is None:
            if current is None:
                stats["unchanged"] += 1
            else:
                conn.execute(
                    "UPDATE dim_customer_type2 SET valid_to = ?, is_current = 0 WHERE sk_customer = ?",
                    (recorded_at, current[0]),
                )
                stats["deleted_customers"] += 1
                stats["versions_closed"] += 1
            continue

        staged_values = tuple(staging[1:7])
        if current is None:
            conn.execute(
                """
                INSERT INTO dim_customer_type2 (
                    customer_id, first_name, last_name, email, street, state, country,
                    valid_from, valid_to, is_current, version, source_batch_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 1, 1, ?)
                """,
                (customer_id, *staged_values, recorded_at, staging[7] or batch_id),
            )
            stats["new_customers"] += 1
            stats["versions_created"] += 1
            continue

        current_values = tuple(current[1:7])
        if current_values == staged_values:
            stats["unchanged"] += 1
            continue

        conn.execute(
            "UPDATE dim_customer_type2 SET valid_to = ?, is_current = 0 WHERE sk_customer = ?",
            (recorded_at, current[0]),
        )
        conn.execute(
            """
            INSERT INTO dim_customer_type2 (
                customer_id, first_name, last_name, email, street, state, country,
                valid_from, valid_to, is_current, version, source_batch_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 1, ?, ?)
            """,
            (
                customer_id,
                *staged_values,
                recorded_at,
                int(current[7]) + 1,
                staging[7] or batch_id,
            ),
        )
        stats["changed_customers"] += 1
        stats["versions_closed"] += 1
        stats["versions_created"] += 1

    if last_change_id != offset:
        _set_offset(conn, stream_name, last_change_id)
    if commit:
        conn.commit()
    return stats


def tracked_columns() -> tuple[str, ...]:
    """Expose the tracked business columns for reports and tests."""
    return TRACKED_COLUMNS
