from __future__ import annotations

import re
from pathlib import Path

from conftest import ROOT

SNOWFLAKE = ROOT / "snowflake"
FORBIDDEN_SECRET_PATTERNS = [
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"aws_secret_access_key", re.IGNORECASE),
    re.compile(r"password\s*=", re.IGNORECASE),
    re.compile(r"PRIVATE KEY"),
]


def read(name: str) -> str:
    return (SNOWFLAKE / name).read_text(encoding="utf-8")


def test_setup_template_has_snowpipe_stage_and_two_streams():
    sql = read("01_setup.sql")
    assert "CREATE DATABASE IF NOT EXISTS" in sql
    assert "CREATE OR REPLACE STAGE" in sql
    assert "STORAGE_INTEGRATION" in sql
    assert "CREATE PIPE IF NOT EXISTS" in sql
    assert "AUTO_INGEST = TRUE" in sql
    assert "COPY INTO SCD_DEMO.CUSTOMERS.STAGING_CUSTOMERS" in sql
    assert "PATTERN = '.*customers_[0-9]{8}_[0-9]{6}" in sql
    assert sql.count("CREATE STREAM IF NOT EXISTS") == 2
    assert "STAGING_STREAM_SCD1" in sql and "STAGING_STREAM_SCD2" in sql
    assert "ON TABLE SCD_DEMO.CUSTOMERS.STAGING_CUSTOMERS" in sql


def test_dimension_templates_define_type1_and_type2_schemas():
    sql = read("02_dimensions.sql")
    assert "DIM_CUSTOMER_TYPE1" in sql
    assert "DIM_CUSTOMER_TYPE2" in sql
    for column in ["VALID_FROM", "VALID_TO", "IS_CURRENT", "VERSION", "SK_CUSTOMER"]:
        assert column in sql
    assert "UNIQUE (CUSTOMER_ID, VERSION)" in sql
    assert "FIRST_SEEN_AT" in sql and "LAST_UPDATED_AT" in sql


def test_procedure_templates_use_streams_and_scd_rules():
    sql = read("03_procedures.sql")
    assert "SP_APPLY_SCD_TYPE1" in sql
    assert "SP_APPLY_SCD_TYPE2" in sql
    assert sql.count("CREATE OR REPLACE PROCEDURE") == 2
    assert sql.count("$$") == 4
    assert "METADATA$ACTION" in sql
    assert "METADATA$ISUPDATE" in sql
    assert "NOT (s.METADATA$ACTION = 'DELETE' AND s.METADATA$ISUPDATE = TRUE)" in sql
    assert "IS DISTINCT FROM" in sql
    assert "MERGE INTO SCD_DEMO.CUSTOMERS.DIM_CUSTOMER_TYPE1" in sql
    assert "UPDATE SCD_DEMO.CUSTOMERS.DIM_CUSTOMER_TYPE2" in sql
    assert "INSERT INTO SCD_DEMO.CUSTOMERS.DIM_CUSTOMER_TYPE2" in sql

    type1_procedure = sql.split("SP_APPLY_SCD_TYPE2")[0]
    assert "MERGE INTO" in type1_procedure
    assert "VALID_TO" not in type1_procedure
    type2_procedure = sql.split("SP_APPLY_SCD_TYPE2", 1)[1]
    assert "VALID_TO = CURRENT_TIMESTAMP()" in type2_procedure
    assert "IS_CURRENT = FALSE" in type2_procedure
    assert "IS_CURRENT = TRUE" in type2_procedure


def test_task_templates_are_guarded_by_their_own_streams():
    sql = read("04_tasks.sql")
    assert sql.count("CREATE OR REPLACE TASK") == 2
    assert "SYSTEM$STREAM_HAS_DATA('SCD_DEMO.CUSTOMERS.STAGING_STREAM_SCD1')" in sql
    assert "SYSTEM$STREAM_HAS_DATA('SCD_DEMO.CUSTOMERS.STAGING_STREAM_SCD2')" in sql
    assert "CALL SCD_DEMO.CUSTOMERS.SP_APPLY_SCD_TYPE1();" in sql
    assert "CALL SCD_DEMO.CUSTOMERS.SP_APPLY_SCD_TYPE2();" in sql
    assert "SCHEDULE = '1 MINUTE'" in sql
    assert "WAREHOUSE = SCD_LOAD_WH" in sql
    assert sql.count("RESUME;") == 2


def test_validation_queries_cover_current_and_history_checks():
    sql = read("05_validation_queries.sql")
    assert "HAVING SUM(CASE WHEN IS_CURRENT THEN 1 ELSE 0 END) <> 1" in sql
    assert "FULL OUTER JOIN SCD_DEMO.CUSTOMERS.STAGING_CUSTOMERS" in sql
    assert "LEAD(VALID_FROM) OVER (PARTITION BY CUSTOMER_ID ORDER BY VERSION)" in sql
    assert "VALID_TO IS DISTINCT FROM NEXT_VALID_FROM" in sql


def test_templates_do_not_contain_credentials():
    for path in sorted(SNOWFLAKE.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        for pattern in FORBIDDEN_SECRET_PATTERNS:
            assert not pattern.search(text), f"possible secret in {path.name}: {pattern.pattern}"
        assert "TEMPLATE ONLY" in text or "Template only" in text or path.name == "02_dimensions.sql"
        assert path.stat().st_size > 200
