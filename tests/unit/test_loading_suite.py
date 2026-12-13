# Author: RANDHEL Q. BROSOTO, CRESMARIE A. CODIZAL, MARY ROSE O. JULONGBAYAN
# Date: 2026-12-06
# Test Suite: Loading
# Description: Unit tests for the loading functions of the ETL pipeline (load.py): _rows,
#              handover_problems, load_table, verify_table, load_once, load_tables, and run_load.
#              Every test uses a mocked database connection; no real database is opened.
import json
import sqlite3
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest
from unittest.mock import MagicMock

import load
from conftest import NEVER_CREATED_DB, executed_sql


@pytest.fixture(autouse=True)
def isolated_outputs(tmp_path, monkeypatch):
    """run_load writes a log and an audit file; send them to a temporary folder, skip waiting
    between retries, and run the Prefect task as a plain function (no Prefect server)."""
    monkeypatch.setattr(load, "LOGS_DIR", tmp_path / "logs")
    monkeypatch.setattr(load, "AUDIT_DIR", tmp_path / "audit")
    monkeypatch.setattr(load.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(load, "load_tables", load.load_tables.fn)
    return tmp_path


def use_connection(monkeypatch, con):
    monkeypatch.setattr(load, "connect", lambda: con)
    return con


def audit_of(tmp_path, outcome):
    return json.loads((tmp_path / "audit" / "load" / f"{outcome['metadata']['run_id']}.json").read_text(encoding="utf-8"))


# =========================================================================== #
# Test Case 1: Successful Data Preparation for Loading
# =========================================================================== #
def test_tc1_records_are_prepared_in_the_target_column_order(transformed_frames):
    rows = load._rows(transformed_frames["stocks"], load.TABLES["stocks"]["cols"])
    assert rows[0] == ("CHB-6", 100, "pcs", Decimal("12.50"), "2026-11-01 08:00:00", 1)
    assert len(rows) == 2


def test_tc1_sales_records_include_the_derived_total_amount(transformed_frames):
    cols = load.TABLES["sales"]["cols"]
    row = dict(zip(cols, load._rows(transformed_frames["sales"], cols)[0]))
    assert row["total_amount"] == Decimal("125.00") and row["stock_id"] == 1


def test_tc1_values_are_plain_python_types_the_database_can_bind(transformed_frames):
    cols = load.TABLES["stocks"]["cols"]
    first = load._rows(transformed_frames["stocks"], cols)[0]
    assert type(first[1]) is int and type(first[5]) is int       # not numpy / pandas integers


def test_tc1_missing_values_become_none():
    df = pd.DataFrame({"category": ["fuel"], "description": ["x"], "amount": [Decimal("1.00")],
                       "expense_date": ["2026-11-01 07:00:00"], "recorded_by": pd.array([None], dtype="Int64")})
    assert load._rows(df, load.TABLES["expenses"]["cols"])[0][-1] is None


def test_tc1_insert_statement_targets_the_expected_table_and_columns(mock_connection, transformed_frames):
    con = mock_connection()
    load.load_table(con, "stocks", transformed_frames["stocks"])
    sql, params = con.executemany.call_args.args
    assert " ".join(sql.split()).startswith(
        "INSERT INTO stocks (size, quantity, unit, unit_price, updated_at, recorded_by)")
    assert len(params) == 2 and len(params[0]) == 12              # each row is passed twice (insert + NOT EXISTS match)


# =========================================================================== #
# Test Case 2: Existing Record Validation (simulated target database response)
# =========================================================================== #
def test_tc2_records_already_in_the_target_are_not_inserted(mock_connection, transformed_frames):
    con = mock_connection(start_counts={"stocks": 2}, existing_rows={"stocks": 2})
    result = load.load_table(con, "stocks", transformed_frames["stocks"])
    assert result["inserted"] == 0 and result["already_present"] == 2
    assert result["rows_before"] == result["rows_after"] == 2
    assert "WHERE NOT EXISTS" in con.executemany.call_args.args[0]    # the existing-row filter is in the statement


def test_tc2_only_the_missing_part_of_a_batch_is_inserted(mock_connection, transformed_frames):
    con = mock_connection(start_counts={"stocks": 1}, existing_rows={"stocks": 1})
    result = load.load_table(con, "stocks", transformed_frames["stocks"])   # 2 rows, 1 already there
    assert (result["inserted"], result["already_present"]) == (1, 1)


def test_tc2_rows_with_a_handed_over_key_are_upserted_not_duplicated(mock_connection, transformed_frames):
    df = transformed_frames["stocks"].copy()
    df.insert(0, "stock_id", pd.array([1, 2], dtype="Int64"))
    con = mock_connection(start_counts={"stocks": 2})
    result = load.load_table(con, "stocks", df)
    assert result["mode"] == "upsert on stock_id"
    assert "ON CONFLICT(stock_id) DO UPDATE" in " ".join(con.executemany.call_args.args[0].split())


# =========================================================================== #
# Test Case 3: New Record Identification (simulated target database response)
# =========================================================================== #
def test_tc3_new_records_are_identified_and_inserted(mock_connection, transformed_frames):
    con = mock_connection()
    result = load.load_table(con, "sales", transformed_frames["sales"])
    assert result["inserted"] == 2 and result["already_present"] == 0
    assert result["rows_before"] == 0 and result["rows_after"] == 2


def test_tc3_unrelated_existing_records_are_not_part_of_the_insertion(mock_connection, transformed_frames):
    con = mock_connection(start_counts={"stocks": 5})                  # 5 unrelated rows already in the table
    result = load.load_table(con, "stocks", transformed_frames["stocks"])
    assert result["inserted"] == 2 and result["rows_after"] == 7
    assert len(con.executemany.call_args.args[1]) == 2                 # only the batch's own rows were sent


# =========================================================================== #
# Test Case 4: Database Connection Error Handling
# =========================================================================== #
def test_tc4_connection_failure_gives_an_error_and_no_insertion(monkeypatch, isolated_outputs, transformed_handover):
    attempts = []
    def failing_connect():
        attempts.append(1)
        raise sqlite3.OperationalError("unable to open database file")
    insert_spy = MagicMock(name="load_table")
    monkeypatch.setattr(load, "connect", failing_connect)
    monkeypatch.setattr(load, "load_table", insert_spy)

    outcome = load.run_load(transformed_handover)

    assert outcome["status"] == "FAILED"
    assert "OperationalError" in outcome["metadata"]["error_message"]
    assert "unable to open database file" in outcome["metadata"]["error_message"]
    insert_spy.assert_not_called()                                    # nothing was inserted
    assert audit_of(isolated_outputs, outcome)["status"] == "FAILED"


def test_tc4_a_busy_database_is_retried_three_times_before_giving_up(monkeypatch, transformed_frames):
    attempts = []
    def failing_connect():
        attempts.append(1)
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(load, "connect", failing_connect)
    with pytest.raises(sqlite3.OperationalError, match="database is locked"):
        load.load_tables(transformed_frames)
    assert len(attempts) == 1 + load.MAX_RETRIES                      # first try + 3 retries


def test_tc4_no_statement_is_sent_when_the_connection_cannot_start_a_transaction(monkeypatch, mock_connection, transformed_frames):
    con = mock_connection()
    original = con.execute.side_effect
    def execute(sql, params=()):
        if " ".join(str(sql).split()) == "BEGIN IMMEDIATE":
            raise sqlite3.OperationalError("database is locked")
        return original(sql, params)
    con.execute.side_effect = execute
    use_connection(monkeypatch, con)
    with pytest.raises(sqlite3.OperationalError):
        load.load_once(transformed_frames)
    con.executemany.assert_not_called()                               # the insert method was never called
    con.close.assert_called_once()


# =========================================================================== #
# Test Case 5: Data Integrity Validation
#   The target constraints (primary key, NOT NULL, CHECK, foreign key) are enforced by SQLite;
#   Load reports violations as errors and keeps invalid data out of the committed batch.
# =========================================================================== #
def test_tc5_a_missing_required_column_is_reported_and_nothing_is_inserted(mock_connection, transformed_frames):
    con = mock_connection()
    broken = transformed_frames["stocks"].drop(columns=["unit_price"])
    with pytest.raises(load.LoadError, match=r"stocks: handed-over data has no column\(s\): unit_price"):
        load.load_table(con, "stocks", broken)
    con.executemany.assert_not_called()


def test_tc5_an_empty_or_incomplete_handover_is_rejected_before_any_database_call(monkeypatch, transformed_handover):
    transformed_handover["dataframes"]["sales"] = transformed_handover["dataframes"]["sales"].iloc[0:0]
    del transformed_handover["dataframes"]["expenses"]
    transformed_handover["metadata"] = None
    transformed_handover["status"] = "MANUAL REVIEW"
    problems = load.handover_problems(transformed_handover)
    assert problems == ["Transform status is MANUAL REVIEW, not APPROVED", "sales DataFrame is empty",
                        "expenses DataFrame missing", "Transform metadata missing"]
    connect_spy = MagicMock()
    monkeypatch.setattr(load, "connect", connect_spy)
    outcome = load.run_load(transformed_handover)
    assert outcome["status"] == "FAILED"
    assert outcome["metadata"]["error_message"].startswith("INPUT_HANDOVER_FAILED")
    connect_spy.assert_not_called()


def test_tc5_foreign_key_violations_are_reported_and_the_batch_is_not_committed(monkeypatch, mock_connection, transformed_frames):
    con = use_connection(monkeypatch, mock_connection(foreign_key_violations=[("sales", 1, "stocks", 0)]))
    with pytest.raises(load.LoadError, match=r"foreign key check found 1 violation\(s\), first in table sales"):
        load.load_once(transformed_frames)
    statements = executed_sql(con)
    assert "COMMIT" not in statements and "ROLLBACK" in statements


def test_tc5_rows_that_cannot_be_found_after_the_insert_fail_the_verification(monkeypatch, mock_connection, transformed_frames):
    con = use_connection(monkeypatch, mock_connection(rows_found=False))
    with pytest.raises(load.LoadError, match=r"stocks verification failed: 2 of 2 rows not found after the load"):
        load.load_once(transformed_frames)
    assert "COMMIT" not in executed_sql(con)


def test_tc5_verify_table_reports_a_count_that_does_not_match(mock_connection, transformed_frames):
    con = mock_connection()
    result = {"rows_before": 0, "rows_after": 5, "inserted": 2, "rows_received": 2}   # table grew by 5, not 2
    assert "row count does not match the inserted count" in load.verify_table(con, "stocks", transformed_frames["stocks"], result)


# =========================================================================== #
# Test Case 6: Successful Loading Validation
# =========================================================================== #
def test_tc6_a_complete_approved_handover_has_no_problems(transformed_handover):
    assert load.handover_problems(transformed_handover) == []


def test_tc6_verification_passes_for_a_correctly_inserted_batch(mock_connection, transformed_frames):
    con = mock_connection()
    result = load.load_table(con, "stocks", transformed_frames["stocks"])
    assert load.verify_table(con, "stocks", transformed_frames["stocks"], result) == []


def test_tc6_every_table_passes_the_loading_validations(monkeypatch, mock_connection, transformed_frames):
    con = use_connection(monkeypatch, mock_connection())
    results = load.load_once(transformed_frames)                      # raises LoadError if any validation fails
    assert {t: r["inserted"] for t, r in results.items()} == {"stocks": 2, "sales": 2, "expenses": 2}
    assert "PRAGMA foreign_key_check" in executed_sql(con)            # referential integrity was checked


# =========================================================================== #
# Test Case 7: Loading Failure Handling (mocked connection, no real database)
# =========================================================================== #
def test_tc7_a_constraint_violation_rolls_the_transaction_back(monkeypatch, mock_connection, transformed_frames):
    con = use_connection(monkeypatch, mock_connection())
    con.executemany.side_effect = sqlite3.IntegrityError("UNIQUE constraint failed: stocks.stock_id")
    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE constraint failed"):
        load.load_once(transformed_frames)
    statements = executed_sql(con)
    assert statements.count("ROLLBACK") == 1                          # the rollback method was called
    assert "COMMIT" not in statements                                 # nothing was committed
    con.close.assert_called_once()


def test_tc7_an_unexpected_database_error_also_rolls_back(monkeypatch, mock_connection, transformed_frames):
    con = use_connection(monkeypatch, mock_connection())
    con.executemany.side_effect = sqlite3.DatabaseError("disk image is malformed")
    with pytest.raises(sqlite3.DatabaseError):
        load.load_once(transformed_frames)
    assert "ROLLBACK" in executed_sql(con) and "COMMIT" not in executed_sql(con)


def test_tc7_run_load_returns_the_error_response_and_saves_the_audit_record(monkeypatch, mock_connection, isolated_outputs, transformed_handover):
    con = use_connection(monkeypatch, mock_connection())
    con.executemany.side_effect = sqlite3.IntegrityError("CHECK constraint failed: quantity > 0")
    outcome = load.run_load(transformed_handover)
    assert outcome["status"] == "FAILED"
    assert outcome["metadata"]["error_message"] == "IntegrityError: CHECK constraint failed: quantity > 0"
    audit = audit_of(isolated_outputs, outcome)
    assert audit["status"] == "FAILED" and audit["verification"] == "FAIL"
    assert audit["batch_id"] == "BATCH_20261101" and audit["error_traceback"]
    assert "ROLLBACK" in executed_sql(con)


def test_tc7_a_data_error_is_not_retried(monkeypatch, mock_connection, transformed_frames):
    opened = []
    con = mock_connection()
    con.executemany.side_effect = sqlite3.IntegrityError("FOREIGN KEY constraint failed")
    monkeypatch.setattr(load, "connect", lambda: opened.append(1) or con)
    with pytest.raises(sqlite3.IntegrityError):
        load.load_tables(transformed_frames)
    assert len(opened) == 1                                           # only a locked/busy database is retried


# =========================================================================== #
# Test Case 8: Successful Database Insertion (mocked connection, no real database)
# =========================================================================== #
def test_tc8_each_table_is_inserted_in_order_with_the_expected_records(monkeypatch, mock_connection, transformed_frames):
    con = use_connection(monkeypatch, mock_connection())
    load.load_once(transformed_frames)
    calls = con.executemany.call_args_list
    targets = [" ".join(c.args[0].split()).split()[2] for c in calls]
    assert targets == ["stocks", "sales", "expenses"]                 # parents before children
    stock_rows = [r[:6] for r in calls[0].args[1]]
    assert stock_rows == load._rows(transformed_frames["stocks"], load.TABLES["stocks"]["cols"])


def test_tc8_the_transaction_is_committed_once_after_the_verification(monkeypatch, mock_connection, transformed_frames):
    con = use_connection(monkeypatch, mock_connection())
    load.load_once(transformed_frames)
    statements = executed_sql(con)
    assert statements.count("BEGIN IMMEDIATE") == 1 and statements.count("COMMIT") == 1
    assert "ROLLBACK" not in statements
    assert statements.index("PRAGMA foreign_key_check") < statements.index("COMMIT")
    con.close.assert_called_once()


def test_tc8_run_load_returns_the_success_response(monkeypatch, mock_connection, isolated_outputs, transformed_handover):
    con = use_connection(monkeypatch, mock_connection())
    monkeypatch.setattr(load, "recount", lambda: {t: con.counts[t] for t in load.LOAD_ORDER})
    outcome = load.run_load(transformed_handover)
    assert outcome["status"] == "LOADED"
    audit = audit_of(isolated_outputs, outcome)
    assert audit["verification"] == "PASS" and audit["error_message"] == "NONE"
    assert {t: v["inserted"] for t, v in audit["tables"].items()} == {"stocks": 2, "sales": 2, "expenses": 2}
    assert audit["row_counts_after_commit"] == {"stocks": 2, "sales": 2, "expenses": 2}


def test_tc8_no_real_database_was_touched(monkeypatch, mock_connection, transformed_frames):
    use_connection(monkeypatch, mock_connection())
    load.load_once(transformed_frames)
    assert not Path(NEVER_CREATED_DB).exists()
    assert Path(load.DB_PATH) == Path(NEVER_CREATED_DB)               # the configured path is the unused one
