"""End-to-end: every extraction-level check must trigger on a deliberately broken batch."""
from __future__ import annotations

import json
import shutil

import extract
from conftest import DAY, clean_rows, statuses


def test_clean_batch_passes_every_check(env):
    env.write_clean()
    result = env.extract()
    assert result["status"] == "APPROVED"
    found = statuses(result)
    assert set(found.values()) == {"PASS"}
    names = {name for name, _ in found}
    assert {"Source Connection", "File Accessibility", "Columns Exist", "Record Count Integrity",
            "Present Identifiers", "Primary Key Uniqueness", "Domain Completeness",
            "Execution Completion"} <= names
    assert "source_row" in result["dataframes"]["sales"].columns   # traceability to the source file


def test_source_connection(env):
    shutil.rmtree(env.root / "entry")
    result = env.extract()
    assert result["status"] == "REJECTED"
    assert statuses(result)[("Source Connection", None)] == "FAIL"


def test_file_accessibility_missing_file(env):
    rows = clean_rows()
    env.write("stocks", rows["stocks"]); env.write("expenses", rows["expenses"])   # no sales file
    result = env.extract()
    found = statuses(result)
    assert result["status"] == "REJECTED"
    assert found[("File Accessibility", "sales")] == "FAIL"
    assert found[("Domain Completeness", None)] == "FAIL"          # the absent domain is reported
    assert result["metadata"]["error_message"] == "MISSING_FILE:sales"


def test_file_accessibility_empty_file_is_quarantined(env):
    env.write_clean()
    (env.root / "entry" / f"sales_{DAY}.csv").write_text("", encoding="utf-8")
    result = env.extract()
    assert result["status"] == "REJECTED"
    assert statuses(result)[("File Accessibility", "sales")] == "FAIL"
    assert (env.root / "quarantine" / "files" / f"sales_{DAY}.csv").exists()
    assert not (env.root / "entry" / f"sales_{DAY}.csv").exists()   # not reprocessed next run


def test_columns_exist_schema_drift(env):
    env.write_clean()
    rows = clean_rows()["sales"]
    header = ["customer_name", "phone_number", "shop_name", "qty", "unit_price",   # quantity renamed
              "sale_date", "recorded_by", "stock_id"]
    env.write("sales", rows, header=header)
    result = env.extract()
    assert result["status"] == "REJECTED"
    assert statuses(result)[("Columns Exist", "sales")] == "FAIL"
    assert (env.root / "quarantine" / "files" / f"sales_{DAY}.csv").exists()


def test_present_identifiers_null_foreign_keys(env):
    rows = clean_rows()
    rows["stocks"][0][5] = ""        # recorded_by missing
    rows["sales"][1][7] = ""         # stock_id missing
    env.write_clean(**rows)
    result = env.extract()
    found = statuses(result)
    assert result["status"] == "REJECTED"
    assert found[("Present Identifiers", "stocks")] == "FAIL"
    assert found[("Present Identifiers", "sales")] == "FAIL"


def test_primary_key_uniqueness_duplicate_rows(env):
    rows = clean_rows()
    rows["stocks"].append(list(rows["stocks"][0]))          # identical row twice
    env.write_clean(**rows)
    result = env.extract()
    assert result["status"] == "REJECTED"
    assert statuses(result)[("Primary Key Uniqueness", "stocks")] == "FAIL"


def test_record_count_integrity(env, monkeypatch):
    env.write_clean()
    monkeypatch.setattr(extract, "count_raw_records", lambda path: 99)   # a truncated read
    result = env.extract()
    assert result["status"] == "REJECTED"
    assert statuses(result)[("Record Count Integrity", "stocks")] == "FAIL"


def test_execution_completion_within_time_limit(env, monkeypatch):
    env.write_clean()
    monkeypatch.setattr(extract, "TIMEOUT_SECONDS", -1)   # any elapsed time is now "too long"
    result = env.extract()
    assert result["status"] == "REJECTED"
    assert statuses(result)[("Execution Completion", None)] == "FAIL"


def test_unparseable_date_holds_the_batch(env):
    rows = clean_rows()
    rows["expenses"][1][3] = "not a date"
    env.write_clean(**rows)
    result = env.extract()
    assert result["status"] == "MANUAL REVIEW"
    assert statuses(result)[("Date Format", "expenses")] == "WARNING"
    assert list((env.root / "staging").glob("run_*_expenses.csv"))   # staged, not handed over
    assert result["dataframes"] == {}


def test_no_records_for_the_day_holds_the_batch(env):
    env.write_clean(day="2026-10-19")
    for d in ("stocks", "sales", "expenses"):                      # files named for DAY, rows for another day
        shutil.move(env.root / "entry" / f"{d}_2026-10-19.csv", env.root / "entry" / f"{d}_{DAY}.csv")
    result = env.extract()
    assert result["status"] == "MANUAL REVIEW"
    assert statuses(result)[("Extraction Window", "stocks")] == "WARNING"


def test_unusually_low_volume_holds_the_batch(env):
    history = {"status": "APPROVED", "records_extracted": {"stocks": 100, "sales": 100, "expenses": 100}}
    (env.root / "audit" / "extraction" / "run_20261001_000000.json").write_text(json.dumps(history), encoding="utf-8")
    env.write_clean()
    result = env.extract()
    assert result["status"] == "MANUAL REVIEW"
    assert statuses(result)[("Record Volume", "sales")] == "WARNING"
