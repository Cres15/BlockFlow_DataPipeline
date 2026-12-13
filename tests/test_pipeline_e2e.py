"""End-to-end: the whole Prefect pipeline on synthetic batches; blockflow.db must stay clean."""
from __future__ import annotations

import time

import pandas as pd

from conftest import DAY, clean_rows


def test_happy_path_loads_everything(env):
    env.write_clean()
    out = env.pipeline()
    assert out["pipeline"] == "SUCCESS"
    assert (out["extraction"], out["transform"], out["load"]) == ("APPROVED", "APPROVED", "LOADED")
    assert (env.count("sales"), env.count("expenses"), env.count("stocks")) == (3, 2, 3)
    assert env.sql("SELECT SUM(total_amount) FROM sales")[0][0] == 100 * 12.5 + 100 * 16 + 30 * 22


def test_rerun_never_duplicates_rows(env):
    env.write_clean()
    env.pipeline()
    time.sleep(1.1)
    env.pipeline()
    assert (env.count("sales"), env.count("expenses"), env.count("stocks")) == (3, 2, 3)


def test_bad_rows_inside_the_threshold_are_quarantined_not_loaded(env):
    # 20 sales rows, 1 bad (5%): within the 5% limit, so the batch loads WITHOUT the bad row
    sales = [[f"Customer {i}", f"0917000{i:04d}", "Shop", 10 + i, "12.50", f"{DAY} 09:{i:02d}:00", 2, 1]
             for i in range(20)]
    sales[7][3] = -3
    env.write_clean(sales=sales)
    out = env.pipeline()
    assert out["pipeline"] == "PARTIAL SUCCESS" and out["load"] == "LOADED"
    assert env.count("sales") == 19
    assert env.sql("SELECT COUNT(*) FROM sales WHERE quantity <= 0")[0][0] == 0
    assert len(pd.read_csv(next((env.root / "quarantine" / "rows").glob("*_sales_rejected.csv")))) == 1

    audit = env.audit("pipeline")                       # nothing was lost silently
    assert audit["totals"]["records_rejected"] == 1
    assert audit["totals"]["records_extracted"] == 3 + 20 + 2
    t = env.audit("transform")["tables"]["sales"]
    assert t["records_read"] == t["records_transformed"] + t["records_rejected"] == 20
    load = env.audit("load")["tables"]["sales"]
    assert load["rows_received"] == t["records_transformed"] and load["rows_after"] == env.count("sales")


def test_batch_over_the_threshold_is_held_and_nothing_is_written(env):
    rows = clean_rows()
    rows["sales"][2][3] = -5
    env.write_clean(**rows)
    out = env.pipeline()
    assert (out["extraction"], out["transform"], out["load"]) == ("APPROVED", "MANUAL REVIEW", None)
    assert out["pipeline"] == "PARTIAL SUCCESS"
    assert (env.count("sales"), env.count("expenses")) == (0, 0)     # database untouched
    time.sleep(1.1)
    out = env.pipeline(accept=True)                                  # the Owner accepts the warning
    assert out["load"] == "LOADED" and env.count("sales") == 2
    assert env.sql("SELECT COUNT(*) FROM sales WHERE quantity <= 0")[0][0] == 0


def test_corrupted_source_never_reaches_the_database(env):
    rows = clean_rows()
    rows["sales"][0][7] = ""                                         # null stock_id
    env.write_clean(**rows)
    out = env.pipeline()
    assert out["pipeline"] == "FAILURE" and out["extraction"] == "REJECTED"
    assert out["transform"] is None and out["load"] is None
    assert (env.count("sales"), env.count("expenses")) == (0, 0)
    assert (env.root / "quarantine" / "files" / f"sales_{DAY}.csv").exists()   # quarantined


def test_schema_drift_never_reaches_the_database(env):
    env.write_clean()
    env.write("expenses", clean_rows()["expenses"],
              header=["category", "details", "amount", "expense_date", "recorded_by"])   # renamed column
    out = env.pipeline()
    assert out["pipeline"] == "FAILURE" and out["load"] is None
    assert env.count("expenses") == 0


def test_orphan_foreign_keys_are_caught_before_the_load(env):
    rows = clean_rows()
    rows["sales"][1][6] = 77                                         # recorded_by that is not a user
    env.write_clean(**rows)
    out = env.pipeline(accept=True)
    assert out["load"] == "LOADED" and env.count("sales") == 2       # orphan row quarantined
    assert env.sql("PRAGMA foreign_key_check") == []
