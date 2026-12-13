# Author: RANDHEL Q. BROSOTO, CRESMARIE A. CODIZAL, MARY ROSE O. JULONGBAYAN
# Date: 2026-12-06
# Test Suite: Shared setup for the Extraction, Transformation, and Loading suites
# Description: Pytest fixtures that keep every unit test away from the real source files and
#              the real blockflow.db: the database path points to a file that must never be
#              created, sqlite3.connect is blocked, and a mocked database connection is provided.
import os
import sqlite3
import sys
import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

# The ETL modules live in Pipeline/ and import each other by plain name (import extract).
PIPELINE_DIR = Path(__file__).resolve().parents[2] / "Pipeline"
sys.path.insert(0, str(PIPELINE_DIR))

# This must be set BEFORE the ETL modules are imported: load.py and transform.py read it once.
# The file is never created; a test that tried to use it would find nothing.
NEVER_CREATED_DB = Path(tempfile.mkdtemp(prefix="blockflow_unit_")) / "must_never_be_created.db"
os.environ["BLOCKFLOW_DB"] = str(NEVER_CREATED_DB)
os.environ.setdefault("PREFECT_LOGGING_TO_API_ENABLED", "false")   # no Prefect server needed

BATCH_ID = "BATCH_20261101"


@pytest.fixture(autouse=True)
def point_modules_at_unused_database(monkeypatch):
    """load.py / transform.py read BLOCKFLOW_DB once, at import. If another test module (or a
    pre-existing conftest) imported them first, DB_PATH would still be the real blockflow.db,
    so it is pointed at the unused path here for every test."""
    for name in ("load", "transform"):
        module = sys.modules.get(name)
        if module is not None and hasattr(module, "DB_PATH"):
            monkeypatch.setattr(module, "DB_PATH", NEVER_CREATED_DB)
    yield


@pytest.fixture(autouse=True)
def block_real_database(monkeypatch):
    """Fail loudly if any test opens a real SQLite database (Step 4 of the activity)."""
    def refuse(*args, **kwargs):
        raise AssertionError("A unit test tried to open a real database: " + repr(args[:1]))
    monkeypatch.setattr(sqlite3, "connect", refuse)
    yield
    assert not NEVER_CREATED_DB.exists(), "A unit test created a real database file"


# --------------------------------------------------------------------------- #
# Sample data (text values, exactly as Extraction hands them to Transformation)
# --------------------------------------------------------------------------- #
STOCK_ROW = {"size": "CHB-6", "quantity": "100", "unit": "pcs", "unit_price": "12.50",
             "updated_at": "2026-11-01 08:00:00", "recorded_by": "1"}
SALE_ROW = {"customer_name": "Juan Dela Cruz", "phone_number": "09171234567",
            "shop_name": "JDC Hardware", "quantity": "10", "unit_price": "12.50",
            "sale_date": "2026-11-01 09:00:00", "recorded_by": "1", "stock_id": "1"}
EXPENSE_ROW = {"category": "Fuel", "description": "Diesel for the delivery truck",
               "amount": "1500.00", "expense_date": "2026-11-01 07:00:00", "recorded_by": "1"}
BASE_ROWS = {"stocks": STOCK_ROW, "sales": SALE_ROW, "expenses": EXPENSE_ROW}

# Parent keys that exist in the (mocked) database
PARENTS = {"stock_ids": {1, 2, 3}, "user_ids": {1, 2}, "source": "mock"}


def make_frame(domain: str, rows: list[dict]) -> pd.DataFrame:
    """A DataFrame of text values, the way Extraction reads a CSV (dtype=str)."""
    return pd.DataFrame(rows, dtype=str)


def row_with(domain: str, **changes) -> dict:
    return {**BASE_ROWS[domain], **changes}


@pytest.fixture
def transformed_frames():
    """Valid, already transformed DataFrames (the output Load receives)."""
    import transform
    out = {}
    for domain in ("stocks", "sales", "expenses"):
        rows = [BASE_ROWS[domain],
                {**BASE_ROWS[domain], **({"size": "CHB-7"} if domain == "stocks" else
                                         {"customer_name": "Ana Reyes"} if domain == "sales" else
                                         {"description": "Mixer repair"})}]
        out[domain] = transform.clean_table(domain, make_frame(domain, rows), PARENTS, BATCH_ID)["df"]
    return out


@pytest.fixture
def transformed_handover(transformed_frames):
    """The complete, APPROVED handover from Transformation to Load."""
    return {"status": "APPROVED", "dataframes": transformed_frames,
            "metadata": {"run_id": "transform_20261102_000012", "parent_run_id": "run_20261102_000000",
                         "batch_id": BATCH_ID, "batch_window": "2026-11-01"}}


# --------------------------------------------------------------------------- #
# A mocked database connection (no real database is touched)
# --------------------------------------------------------------------------- #
def build_mock_connection(existing_rows=None, start_counts=None, foreign_key_violations=None,
                          rows_found=True):
    """Return a MagicMock that behaves like the sqlite3 connection load.py expects.

    existing_rows: {table: n} rows of the batch that the simulated database already holds
    start_counts: {table: n} rows in each table before the load
    foreign_key_violations: rows that PRAGMA foreign_key_check should report
    rows_found: False simulates rows that cannot be found again after the insert
    """
    import load
    existing_rows = existing_rows or {}
    counts = {"users": 0, "stocks": 0, "sales": 0, "expenses": 0}
    counts.update(start_counts or {})
    con = MagicMock(name="mock_sqlite_connection")
    con.in_transaction = False

    def execute(sql, params=()):
        text = " ".join(str(sql).split())
        cursor = MagicMock(name="cursor")
        if text == "BEGIN IMMEDIATE":
            con.in_transaction = True
        elif text in ("COMMIT", "ROLLBACK"):
            con.in_transaction = False
        elif text.startswith("SELECT COUNT(*) FROM "):
            cursor.fetchone.return_value = (counts[text.split()[-1]],)
        elif text.startswith("PRAGMA table_info("):
            table = text[len("PRAGMA table_info("):-1]
            cursor.__iter__.return_value = iter(list(enumerate(load.TABLES[table]["cols"])))
        elif text == "PRAGMA foreign_key_check":
            cursor.fetchall.return_value = list(foreign_key_violations or [])
        elif text.startswith("SELECT 1 FROM "):
            cursor.fetchone.return_value = (1,) if rows_found else None
        return cursor

    def executemany(sql, rows):
        table = sql.split()[2]
        already = existing_rows.get(table, 0) if "WHERE NOT EXISTS" in sql else 0
        counts[table] += len(rows) - min(already, len(rows))

    con.execute.side_effect = execute
    con.executemany.side_effect = executemany
    con.counts = counts
    return con


def executed_sql(con) -> list[str]:
    """Every SQL statement sent through con.execute, whitespace-normalised."""
    return [" ".join(str(call.args[0]).split()) for call in con.execute.call_args_list]


@pytest.fixture
def mock_connection():
    return build_mock_connection
