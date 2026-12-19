#!/usr/bin/env python3
"""Generate deterministic synthetic daily customer snapshot CSVs with Faker.

Synthetic data only: emails use Faker's reserved safe_email() domains
(example.com / example.org / example.net). The same seed reproduces the same
five daily files, named customers_YYYYMMDD_HHMMSS.csv.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = [
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "street",
    "state",
    "country",
]
COUNTRIES = ["United States", "Canada", "United Kingdom", "Germany", "India"]
DEFAULT_SEED = 20261219
DEFAULT_START_DATE = "2026-12-15"

BATCH_SPECS = [
    {"new": 60, "email_only": 0, "address_only": 0, "both": 0, "duplicates": "none", "invalid": 0},
    {"new": 6, "email_only": 4, "address_only": 3, "both": 2, "duplicates": "none", "invalid": 0},
    {
        "new": 5,
        "email_only": 3,
        "address_only": 2,
        "both": 1,
        "duplicates": "override_and_identical",
        "invalid": 2,
    },
    {
        "new": 3,
        "email_only": 4,
        "address_only": 1,
        "both": 1,
        "duplicates": "override",
        "invalid": 0,
        "repeat_address_ids": ["CUST-0001"],
    },
    {"new": 2, "email_only": 0, "address_only": 0, "both": 0, "duplicates": "none", "invalid": 0},
]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, default=ROOT / "data" / "raw")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--start-date", default=DEFAULT_START_DATE)
    args = parser.parse_args(argv)

    out_dir: Path = args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    for old_file in out_dir.glob("customers_*.csv"):
        old_file.unlink()

    fake = Faker("en_US")
    fake.seed_instance(args.seed)
    customers: dict[str, dict[str, str]] = {}
    used_emails: set[str] = set()
    next_id = 1
    cursor = 0

    def new_email() -> str:
        while True:
            email = fake.safe_email()
            if email not in used_emails:
                used_emails.add(email)
                return email

    def new_person(customer_id: str) -> dict[str, str]:
        return {
            "customer_id": customer_id,
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "email": new_email(),
            "street": fake.street_address(),
            "state": fake.state(),
            "country": fake.random_element(elements=COUNTRIES),
        }

    def add_customers(count: int) -> list[str]:
        nonlocal next_id
        added: list[str] = []
        for _ in range(count):
            customer_id = f"CUST-{next_id:04d}"
            next_id += 1
            customers[customer_id] = new_person(customer_id)
            added.append(customer_id)
        return added

    def change_email(customer_id: str) -> None:
        customers[customer_id]["email"] = new_email()

    def address_tuple(record: dict[str, str]) -> tuple[str, str, str]:
        return record["street"], record["state"], record["country"]

    def change_address(customer_id: str) -> None:
        record = customers[customer_id]
        old = address_tuple(record)
        for _ in range(100):
            candidate = (
                fake.street_address(),
                fake.state(),
                fake.random_element(elements=COUNTRIES),
            )
            if candidate != old:
                record.update(street=candidate[0], state=candidate[1], country=candidate[2])
                return
        raise RuntimeError(f"could not generate a different address for {customer_id}")

    start = datetime.strptime(args.start_date, "%Y-%m-%d").replace(hour=9, minute=0, second=0)

    for batch_index, spec in enumerate(BATCH_SPECS):
        batch_time = start + timedelta(days=batch_index)
        existing_ids = sorted(customers)
        changed_ids: list[str] = []

        def take(count: int) -> list[str]:
            nonlocal cursor
            picked: list[str] = []
            for _ in range(count):
                if existing_ids:
                    picked.append(existing_ids[cursor % len(existing_ids)])
                    cursor += 1
            return picked

        email_ids = take(int(spec["email_only"]))
        address_ids = take(int(spec["address_only"]))
        both_ids = take(int(spec["both"]))
        repeat_address_ids = list(spec.get("repeat_address_ids") or [])
        if repeat_address_ids:
            address_ids = repeat_address_ids + address_ids[len(repeat_address_ids):]

        for customer_id in email_ids:
            change_email(customer_id)
            changed_ids.append(customer_id)
        for customer_id in address_ids:
            change_address(customer_id)
            changed_ids.append(customer_id)
        for customer_id in both_ids:
            change_email(customer_id)
            change_address(customer_id)
            changed_ids.append(customer_id)

        new_ids = add_customers(int(spec["new"]))
        rows = [dict(customers[customer_id]) for customer_id in sorted(customers)]
        duplicates_appended = 0

        if spec["duplicates"] == "override_and_identical":
            override_id = changed_ids[0]
            override = dict(customers[override_id])
            override["email"] = new_email()
            customers[override_id] = override
            rows.append(override)
            duplicates_appended += 1
            unchanged = [
                customer_id
                for customer_id in sorted(customers)
                if customer_id not in set(changed_ids) and customer_id not in set(new_ids)
            ]
            rows.append(dict(customers[unchanged[-1]]))
            duplicates_appended += 1
        elif spec["duplicates"] == "override":
            override_id = changed_ids[0]
            override = dict(customers[override_id])
            old = address_tuple(override)
            for _ in range(100):
                candidate = (
                    fake.street_address(),
                    fake.state(),
                    fake.random_element(elements=COUNTRIES),
                )
                if candidate != old:
                    override.update(
                        street=candidate[0], state=candidate[1], country=candidate[2]
                    )
                    break
            customers[override_id] = override
            rows.append(override)
            duplicates_appended += 1

        invalid_appended = 0
        if int(spec["invalid"]) > 0:
            sorted_ids = sorted(customers)
            bad_email = dict(customers[sorted_ids[0]])
            bad_email["customer_id"] = "CUST-BAD1"
            bad_email["email"] = "not-an-email"
            rows.append(bad_email)
            invalid_appended += 1
        if int(spec["invalid"]) >= 2:
            sorted_ids = sorted(customers)
            bad_id = dict(customers[sorted_ids[1]])
            bad_id["customer_id"] = ""
            rows.append(bad_id)
            invalid_appended += 1

        filename = f"customers_{batch_time:%Y%m%d_%H%M%S}.csv"
        output_path = out_dir / filename
        with output_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=COLUMNS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)

        print(
            f"{filename}: rows={len(rows)} unique_customers={len(customers)} "
            f"new={len(new_ids)} changed={len(set(changed_ids))} "
            f"duplicates_appended={duplicates_appended} invalid_appended={invalid_appended}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
