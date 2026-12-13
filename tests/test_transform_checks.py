"""End-to-end: every transformation check (V-01 to V-11) must trigger and block bad data."""
from __future__ import annotations

from decimal import Decimal

import pandas as pd

from conftest import clean_rows, statuses, tamper


def _transform(env, **override):
    env.write_clean(**override)
    extraction = env.extract()
    assert extraction["status"] == "APPROVED"
    return env.transform(extraction)


def _failed(result) -> set[str]:
    return {c["id"] for c in result["metadata"]["validation_results"] if c["status"] == "FAIL"}


def test_clean_batch_passes_all_checks(env):
    result = _transform(env)
    assert result["status"] == "APPROVED"
    assert {c["status"] for c in result["metadata"]["validation_results"]} == {"PASS"}
    ids = {c["id"] for c in result["metadata"]["validation_results"]}
    assert ids == {f"V-{n:02d}" for n in range(1, 12)}


def test_v01_input_handover(env):
    result = env.transform({"status": "REJECTED", "dataframes": {}, "metadata": {}})
    assert result["status"] == "REJECTED"
    assert _failed(result) == {"V-01"}
    assert result["dataframes"] == {}


def test_v02_record_reconciliation(env, monkeypatch):
    tamper(monkeypatch, "stocks", lambda r: r["stats"].__setitem__("rows_out", r["stats"]["rows_out"] - 1))
    result = _transform(env)
    assert result["status"] == "REJECTED" and "V-02" in _failed(result)


def test_v03_required_values_not_null(env, monkeypatch):
    tamper(monkeypatch, "stocks", lambda r: r["df"].__setitem__("unit", [None, "pcs", "pcs"]))
    result = _transform(env)
    assert result["status"] == "REJECTED" and "V-03" in _failed(result)


def test_v04_key_uniqueness(env, monkeypatch):
    tamper(monkeypatch, "stocks",
           lambda r: r.__setitem__("df", pd.concat([r["df"], r["df"].iloc[[0]]], ignore_index=True)))
    result = _transform(env)
    assert result["status"] == "REJECTED" and "V-04" in _failed(result)


def test_v05_data_type_and_format(env, monkeypatch):
    tamper(monkeypatch, "stocks", lambda r: r["df"].__setitem__("unit_price", ["12.5", "16", "22"]))
    result = _transform(env)
    assert result["status"] == "REJECTED" and "V-05" in _failed(result)


def test_v06_referential_integrity(env, monkeypatch):
    tamper(monkeypatch, "sales", lambda r: r["df"].__setitem__("recorded_by", pd.array([99, 2, 2], dtype="Int64")))
    result = _transform(env)
    assert result["status"] == "REJECTED" and "V-06" in _failed(result)


def test_v07_business_rules(env, monkeypatch):
    def wrong_total(r):
        totals = list(r["df"]["total_amount"]); totals[0] = Decimal("1.00")
        r["df"]["total_amount"] = totals
    tamper(monkeypatch, "sales", wrong_total)
    result = _transform(env)
    assert result["status"] == "REJECTED" and "V-07" in _failed(result)


def test_v08_aggregate_reconciliation_catches_silent_loss(env, monkeypatch):
    # a row vanishes from the output but the counters say nothing was lost
    tamper(monkeypatch, "expenses", lambda r: r.__setitem__("df", r["df"].iloc[:-1]))
    result = _transform(env)
    assert result["status"] == "REJECTED" and "V-08" in _failed(result)
    assert result["dataframes"] == {}                      # nothing is handed to Load


def test_v09_output_completeness(env):
    rows = clean_rows()
    for r in rows["stocks"]:
        r[1] = 0                                           # every stock row has quantity 0
    result = _transform(env, **rows)
    assert result["status"] == "REJECTED" and "V-09" in _failed(result)
    assert len(list((env.root / "quarantine" / "rows").glob("*_stocks_rejected.csv"))) == 1


def test_v10_rejection_rate_holds_the_batch_then_owner_accepts(env):
    rows = clean_rows()
    rows["sales"][2][3] = -5                               # 1 of 3 sales rows is bad: 33% > 5%
    env.write_clean(**rows)
    extraction = env.extract()
    held = env.transform(extraction)
    assert held["status"] == "MANUAL REVIEW"
    assert statuses(held)[("Rejection Rate", "sales")] == "WARNING"
    assert held["dataframes"] == {}                        # paused: nothing reaches Load
    assert list((env.root / "staging").glob("transform_*_sales.csv"))
    accepted = env.transform(extraction, accept=True)      # the Owner accepts the warning
    assert accepted["status"] == "APPROVED" and accepted["metadata"]["warnings_accepted"] is True


def test_v11_outlier_holds_the_batch(env):
    rows = clean_rows()
    rows["stocks"] = [[f"CHB-{i}", 100, "pcs", "12.00", "2026-10-20 08:00:00", 1] for i in range(1, 6)]
    rows["stocks"].append(["CHB-9", 100, "pcs", "5000.00", "2026-10-20 08:00:00", 1])
    result = _transform(env, **rows)
    assert result["status"] == "MANUAL REVIEW"
    assert statuses(result)[("Value Outliers", "stocks")] == "WARNING"
    assert result["dataframes"] == {}


def test_rejected_rows_are_logged_without_personal_data(env):
    sales = clean_rows()["sales"]
    sales += [
        ["Ana Cruz", "09201111111", "Cruz Store", 10, "12.50", "2026-10-20 14:00:00", 99, 1],     # row 4 orphan user
        ["Ben Diaz", "09202222222", "Diaz Store", "", "12.50", "2026-10-20 14:05:00", 2, 1],      # row 5 null quantity
        ["Cai Eve", "09203333333", "Eve Store", -4, "12.50", "2026-10-20 14:10:00", 2, 1],        # row 6 negative
        ["JUAN DELA CRUZ ", "0917-123-4567", "jdc hardware", 100, "12.5", "2026-10-20 09:30:00", 2, 1],  # row 7 duplicate of row 1
    ]
    env.write_clean(sales=sales)
    held = env.transform()
    assert held["status"] == "MANUAL REVIEW"               # 4 of 7 rejected
    path = next((env.root / "quarantine" / "rows").glob("transform_*_sales_rejected.csv"))
    log = pd.read_csv(path, dtype=str, keep_default_na=False)
    run_id = held["metadata"]["run_id"]

    for col in ("run_id", "batch_id", "source_row", "record_id", "rule_id", "rejection_reason"):
        assert col in log.columns
    assert not {"customer_name", "phone_number"} & set(log.columns)          # no personal fields
    text = path.read_text(encoding="utf-8")
    for secret in ("Ana Cruz", "Ben Diaz", "Cai Eve", "09201111111", "09202222222", "09203333333", "4567"):
        assert secret not in text

    assert set(log["run_id"]) == {run_id} and set(log["batch_id"]) == {"BATCH_20261020"}
    by_row = dict(zip(log["source_row"], log["rule_id"]))
    assert by_row == {"4": "C-08", "5": "C-05", "6": "C-06", "7": "C-07"}    # traceable to source rows
    assert all(log["rejection_reason"])


def test_data_reconciliation_read_equals_output_plus_rejected(env):
    sales = clean_rows()["sales"]
    sales += [["Ben Diaz", "09202222222", "Diaz Store", "", "12.50", "2026-10-20 14:05:00", 2, 1],
              ["JUAN DELA CRUZ ", "0917-123-4567", "jdc hardware", 100, "12.5", "2026-10-20 09:30:00", 2, 1]]
    env.write_clean(sales=sales)
    result = env.transform(accept=True)
    assert result["status"] == "APPROVED"
    for domain, t in result["metadata"]["tables"].items():
        assert t["records_read"] == t["records_transformed"] + t["records_rejected"], domain
    assert result["metadata"]["tables"]["sales"]["records_rejected"] == 2        # null qty + duplicate
    assert result["metadata"]["tables"]["sales"]["duplicates_dropped"] == 1
