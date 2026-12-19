from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from scd_pipeline.schema import init_db  # noqa: E402


@pytest.fixture
def conn() -> sqlite3.Connection:
    connection = sqlite3.connect(":memory:")
    init_db(connection)
    try:
        yield connection
    finally:
        connection.close()


def customer_row(customer_id: str = "CUST-0001", /, **overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "customer_id": customer_id,
        "first_name": "Ada",
        "last_name": "Lovelace",
        "email": f"{customer_id.lower()}@example.com",
        "street": "1 Analytical Engine Way",
        "state": "London",
        "country": "United Kingdom",
    }
    row.update(overrides)
    return row
