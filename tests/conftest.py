"""Shared fixtures: every test gets its own empty Pipeline folder and its own blockflow.db."""
from __future__ import annotations

import csv
import os
import sqlite3
import sys
import tempfile
from datetime import date
from pathlib import Path

os.environ["PREFECT_HOME"] = tempfile.mkdtemp(prefix="blockflow_prefect_")   # before prefect loads
os.environ.pop("PREFECT_API_URL", None)                                      # use a temporary server
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Pipeline"))

import pytest  # noqa: E402

import extract, housekeeping, load, pipeline_audit, run_pipeline, transform  # noqa: E402

DAY = "2026-10-20"
STOCK_HDR = ["size", "quantity", "unit", "unit_price", "updated_at", "recorded_by"]
SALES_HDR = ["customer_name", "phone_number", "shop_name", "quantity", "unit_price",
             "sale_date", "recorded_by", "stock_id"]
EXP_HDR = ["category", "description", "amount", "expense_date", "recorded_by"]
HEADERS = {"stocks": STOCK_HDR, "sales": SALES_HDR, "expenses": EXP_HDR}


def clean_rows(day: str = DAY) -> dict[str, list[list]]:
    return {
        "stocks": [["CHB-4", 500, "pcs", "12.50", f"{day} 08:00:00", 1],
                   ["CHB-5", 350, "pcs", "16.00", f"{day} 08:05:00", 1],
                   ["CHB-6", 200, "pcs", "22.00", f"{day} 08:10:00", 1]],
        "sales": [["Juan Dela Cruz", "09171234567", "JDC Hardware", 100, "12.50", f"{day} 09:30:00", 2, 1],
                  ["Maria Santos", "09181234567", "Santos Builders", 100, "16.00", f"{day} 10:15:00", 2, 2],
                  ["Pedro Reyes", "09191234567", "Reyes Construction", 30, "22.00", f"{day} 13:45:00", 2, 3]],
        "expenses": [["Raw materials", "Cement 20 bags", "6000.00", f"{day} 07:30:00", 1],
                     ["Maintenance", "Mixer repair", "1500.00", f"{day} 11:00:00", 1]],
    }


class Env:
    def __init__(self, root: Path) -> None:
        self.root = root

    # ---- source files ---------------------------------------------------- #
    def write(self, domain: str, rows: list[list], day: str = DAY, header: list[str] | None = None) -> Path:
        path = self.root / "entry" / f"{domain}_{day}.csv"
        with path.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(header or HEADERS[domain])
            w.writerows(rows)
        return path

    def write_clean(self, day: str = DAY, **override) -> None:
        rows = clean_rows(day)
        rows.update(override)
        for domain, data in rows.items():
            self.write(domain, data, day)

    # ---- stage runners --------------------------------------------------- #
    def extract(self, day: str = DAY) -> dict:
        return extract.extraction_flow(date.fromisoformat(day))

    def transform(self, extraction: dict | None = None, accept: bool = False) -> dict:
        return transform.run_transform(extraction or self.extract(), accept_warnings=accept)

    def pipeline(self, day: str = DAY, accept: bool = False) -> dict:
        return run_pipeline.pipeline_flow(date.fromisoformat(day), accept)

    # ---- inspection ------------------------------------------------------ #
    def count(self, table: str) -> int:
        con = sqlite3.connect(self.root / "blockflow.db")
        try:
            return con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        finally:
            con.close()

    def sql(self, query: str) -> list[tuple]:
        con = sqlite3.connect(self.root / "blockflow.db")
        try:
            return con.execute(query).fetchall()
        finally:
            con.close()

    def audit(self, prefix: str) -> dict:
        import json
        files = sorted(extract.stage_dir(self.root / "audit", prefix).glob(f"{prefix}_*.json"))
        assert files, f"no {prefix} audit file written"
        return json.loads(files[-1].read_text(encoding="utf-8"))


@pytest.fixture
def env(tmp_path, monkeypatch) -> Env:
    for sub in ("entry", "quarantine/files", "staging", "quarantine/rows",
                *(f"{b}/{s}" for b in ("logs", "audit") for s in extract.STAGE_FOLDERS.values())):
        (tmp_path / sub).mkdir(parents=True, exist_ok=True)
    paths = {"BASE_DIR": tmp_path, "ENTRY_DIR": tmp_path / "entry",
             "REJECTED_DIR": tmp_path / "quarantine" / "files", "STAGING_DIR": tmp_path / "staging",
             "ROW_REJECTED_DIR": tmp_path / "quarantine" / "rows", "LOGS_DIR": tmp_path / "logs",
             "AUDIT_DIR": tmp_path / "audit", "DB_PATH": tmp_path / "blockflow.db"}
    for module in (extract, transform, load, pipeline_audit, housekeeping, run_pipeline):
        for name, value in paths.items():
            if hasattr(module, name):
                monkeypatch.setattr(module, name, value)
    # a missing file must not wait 3 x 60 s in a test
    monkeypatch.setattr(extract, "locate_batch_file",
                        extract.locate_batch_file.with_options(retries=1, retry_delay_seconds=0))

    # blockflow.db with the parents the sample data refers to: users 1 and 2, stocks 1 to 3
    con = load.connect()
    load.init_schema(con)
    con.executemany("INSERT INTO users (user_id, username) VALUES (?, ?)", [(1, "owner"), (2, "staff")])
    con.executemany(
        "INSERT INTO stocks (stock_id, size, quantity, unit, unit_price, updated_at, recorded_by) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        [(i + 1, r[0], r[1], r[2], float(r[3]), r[4], r[5]) for i, r in enumerate(clean_rows()["stocks"])])
    con.close()
    return Env(tmp_path)


def tamper(monkeypatch, domain: str, change) -> None:
    """Corrupt one table AFTER cleaning, as a bug in the cleaning rules would, so that the
    validation checks have to catch it."""
    real = transform.clean_table

    def wrapped(d, df, parents, batch_id):
        result = real(d, df, parents, batch_id)
        if d == domain:
            change(result)
        return result

    monkeypatch.setattr(transform, "clean_table", wrapped)


def statuses(result: dict, key: str = "validation_results") -> dict:
    """{(check name, domain): status} of a stage result."""
    meta = result["metadata"]
    return {(c["check"], c["domain"]): c["status"] for c in meta[key]}
