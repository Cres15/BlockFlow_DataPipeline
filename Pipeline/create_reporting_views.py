# Author: <YOUR FULL NAME>
# Date: 2026-12-11
# Description: Creates read-only reporting views in blockflow.db for Power BI.
#              Run it once (and again after any change to this file). It never changes
#              or deletes data: it only creates/replaces views named vw_*.
#
# Usage (from the Pipeline folder):   uv run python create_reporting_views.py
import os
import sqlite3
from pathlib import Path

DB_PATH = Path(os.environ.get("BLOCKFLOW_DB", Path(__file__).resolve().parent / "blockflow.db"))

VIEWS = {
    # one row per sale, with the block size and the user who recorded it
    "vw_sales_detail": """
        SELECT s.sale_id, date(s.sale_date) AS sale_day, s.sale_date, s.customer_name,
               s.shop_name, st.size AS block_size, st.unit, s.quantity, s.unit_price,
               s.total_amount, u.username AS recorded_by
        FROM sales s
        JOIN stocks st ON st.stock_id = s.stock_id
        LEFT JOIN users u ON u.user_id = s.recorded_by""",
    # sales per day
    "vw_daily_sales": """
        SELECT date(sale_date) AS sale_day, COUNT(*) AS number_of_sales,
               SUM(quantity) AS units_sold, ROUND(SUM(total_amount), 2) AS total_sales
        FROM sales GROUP BY date(sale_date)""",
    # current stock by block size
    "vw_stock_by_size": """
        SELECT size AS block_size, unit, SUM(quantity) AS quantity_in_stock,
               ROUND(AVG(unit_price), 2) AS avg_unit_price,
               ROUND(SUM(quantity * unit_price), 2) AS stock_value
        FROM stocks GROUP BY size, unit""",
    # expenses per category per day
    "vw_expenses_by_category": """
        SELECT date(expense_date) AS expense_day, category,
               COUNT(*) AS number_of_expenses, ROUND(SUM(amount), 2) AS total_expenses
        FROM expenses GROUP BY date(expense_date), category""",
    # sales vs expenses per day (a day with only one of them still appears)
    "vw_sales_vs_expenses": """
        WITH days AS (SELECT date(sale_date) AS d FROM sales
                      UNION SELECT date(expense_date) FROM expenses)
        SELECT d AS day,
               ROUND(COALESCE((SELECT SUM(total_amount) FROM sales WHERE date(sale_date) = d), 0), 2) AS total_sales,
               ROUND(COALESCE((SELECT SUM(amount) FROM expenses WHERE date(expense_date) = d), 0), 2) AS total_expenses,
               ROUND(COALESCE((SELECT SUM(total_amount) FROM sales WHERE date(sale_date) = d), 0)
                   - COALESCE((SELECT SUM(amount) FROM expenses WHERE date(expense_date) = d), 0), 2) AS net
        FROM days""",
}
# only created when the pipeline has written its audit tables (after the first run)
AUDIT_VIEWS = {
    "vw_pipeline_runs": """
        SELECT run_id, trigger, batch_window, started_at, finished_at, duration_seconds,
               status, status_detail, records_extracted, records_rejected,
               records_transformed, records_loaded, error_message
        FROM pipeline_runs""",
    "vw_pipeline_stages": """
        SELECT run_id, stage, status, duration_seconds, records_in, records_passed,
               records_rejected, checks_passed, checks_warning, checks_failed
        FROM pipeline_stage_runs""",
}


def main() -> None:
    if not DB_PATH.exists():
        raise SystemExit(f"Database not found: {DB_PATH}\nRun the pipeline (or seed_test.py) first.")
    con = sqlite3.connect(DB_PATH)
    have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    needed = {"users", "stocks", "sales", "expenses"}
    if not needed <= have:
        raise SystemExit(f"Missing tables: {sorted(needed - have)}. Run the pipeline first.")
    wanted = dict(VIEWS)
    if {"pipeline_runs", "pipeline_stage_runs"} <= have:
        wanted.update(AUDIT_VIEWS)
    for name, sql in wanted.items():
        con.execute(f"DROP VIEW IF EXISTS {name}")
        con.execute(f"CREATE VIEW {name} AS {sql}")
        print(f"  created {name}")
    con.commit()
    con.close()
    print(f"Done. {len(wanted)} views in {DB_PATH}")


if __name__ == "__main__":
    main()
