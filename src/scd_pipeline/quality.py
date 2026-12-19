"""Data-quality rules applied to each incoming customer snapshot batch."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field

from .schema import REQUIRED_COLUMNS, STAGING_COLUMNS

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


@dataclass
class QualityResult:
    input_rows: int = 0
    valid_rows: list[dict[str, str]] = field(default_factory=list)
    rejected: list[dict[str, object]] = field(default_factory=list)
    duplicates_removed: int = 0


def normalize_value(value: object) -> str:
    """Return a trimmed string; missing or None becomes an empty string."""
    if value is None:
        return ""
    return str(value).strip()


def prepare_batch(rows: list[dict[str, object]]) -> QualityResult:
    """Validate, normalize and deduplicate one batch of raw customer rows.

    Rules:
    - All seven expected columns must be present and non-empty.
    - Email is trimmed, lower-cased and must look like an email address.
    - A repeated customer_id inside one batch is deduplicated by keeping the
      last occurrence (the later row wins); the earlier one is counted as a
      duplicate and not loaded.
    """
    result = QualityResult(input_rows=len(rows))
    dedup: dict[str, dict[str, str]] = {}

    for index, raw in enumerate(rows, start=1):
        missing = [column for column in REQUIRED_COLUMNS if column not in raw]
        if missing:
            result.rejected.append(
                {
                    "row_number": index,
                    "reason": "missing column(s): " + ", ".join(missing),
                    "raw_row": json.dumps(raw, ensure_ascii=False, sort_keys=True),
                }
            )
            continue

        record = {column: normalize_value(raw.get(column)) for column in STAGING_COLUMNS}
        empty = [column for column in REQUIRED_COLUMNS if record[column] == ""]
        if empty:
            result.rejected.append(
                {
                    "row_number": index,
                    "reason": "empty required field(s): " + ", ".join(empty),
                    "raw_row": json.dumps(raw, ensure_ascii=False, sort_keys=True),
                }
            )
            continue

        record["email"] = record["email"].lower()
        if not EMAIL_RE.match(record["email"]):
            result.rejected.append(
                {
                    "row_number": index,
                    "reason": "invalid email format",
                    "raw_row": json.dumps(raw, ensure_ascii=False, sort_keys=True),
                }
            )
            continue

        customer_id = record["customer_id"]
        if customer_id in dedup:
            result.duplicates_removed += 1
        dedup[customer_id] = record

    result.valid_rows = list(dedup.values())
    return result
