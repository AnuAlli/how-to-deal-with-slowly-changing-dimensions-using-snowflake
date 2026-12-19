from __future__ import annotations

from conftest import customer_row
from scd_pipeline.quality import prepare_batch


def test_prepare_batch_normalizes_whitespace_and_email_case():
    result = prepare_batch([customer_row(email="  CUST-0001@EXAMPLE.COM  ")])

    assert result.input_rows == 1
    assert result.rejected == []
    assert result.duplicates_removed == 0
    assert result.valid_rows[0]["email"] == "cust-0001@example.com"
    assert result.valid_rows[0]["first_name"] == "Ada"


def test_prepare_batch_rejects_missing_fields_and_invalid_email():
    rows = [
        customer_row("CUST-0001", email="not-an-email"),
        customer_row("CUST-0002", customer_id=""),
        customer_row("CUST-0003", first_name=""),
        customer_row("CUST-0004"),
    ]

    result = prepare_batch(rows)

    assert result.input_rows == 4
    assert len(result.rejected) == 3
    reasons = [item["reason"] for item in result.rejected]
    assert "invalid email format" in reasons
    assert "empty required field(s): customer_id" in reasons
    assert "empty required field(s): first_name" in reasons
    assert [row["customer_id"] for row in result.valid_rows] == ["CUST-0004"]


def test_prepare_batch_deduplicates_keeping_last_occurrence():
    rows = [
        customer_row("CUST-0001", email="first@example.com"),
        customer_row("CUST-0002"),
        customer_row("CUST-0001", email="second@example.com", state="Right"),
    ]

    result = prepare_batch(rows)

    assert result.duplicates_removed == 1
    assert len(result.valid_rows) == 2
    by_id = {row["customer_id"]: row for row in result.valid_rows}
    assert by_id["CUST-0001"]["email"] == "second@example.com"
    assert by_id["CUST-0001"]["state"] == "Right"
