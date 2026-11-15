r"""
Convert the BlockFlow monthly stock Excel export into daily stocks_YYYY-MM-DD.csv
files, and create empty (header-only) expenses_YYYY-MM-DD.csv files, so every day
that has a sales file has all three files the pipeline needs.

Usage (from the Pipeline folder):
    uv run python convert_stock_xlsx.py "C:\path\to\BlockFlow_stock_2026-09-01_to_2026-09-30_detail.xlsx"

ASSUMPTIONS - edit if wrong:
"""
import sys
from pathlib import Path
import pandas as pd

ENTRY_DIR = Path(__file__).resolve().parent / "entry"
USER_IDS = {"Admin": 1}  # users table: 1=owner, 2=staff
# The stock export has no price column, but the stocks table requires unit_price.
# These are the selling prices implied by the sales export (Total Amount / Quantity).
UNIT_PRICES = {"CHB-4": 9.50, "CHB-5": 10.50, "CHB-6": 16.00}

STOCK_COLS = ["size", "quantity", "unit", "unit_price", "updated_at", "recorded_by"]
EXPENSE_COLS = ["category", "description", "amount", "expense_date", "recorded_by"]

raw = pd.read_excel(Path(sys.argv[1]), header=None)
hdr = raw.index[raw[0].astype(str).str.strip() == "No."][0]
df = raw.iloc[hdr + 1:].copy()
df.columns = [str(c).strip() for c in raw.iloc[hdr]]
df = df.dropna(subset=["Date Added"])
df["day"] = pd.to_datetime(df["Date Added"]).dt.date

out = pd.DataFrame({
    "size": df["Size"], "quantity": df["Quantity"].astype(int), "unit": df["Unit"],
    "unit_price": df["Size"].map(UNIT_PRICES),
    "updated_at": pd.to_datetime(df["Date Added"]).dt.strftime("%Y-%m-%d %H:%M:%S"),
    "recorded_by": df["Recorded By"].map(USER_IDS),
})
if out[["unit_price", "recorded_by"]].isna().any().any():
    sys.exit("Unknown size or user - fix UNIT_PRICES / USER_IDS")

# every day that already has a sales file needs stocks + expenses files too
days = {p.stem.split("_", 1)[1] for p in ENTRY_DIR.glob("sales_2026-09-*.csv")}
days |= {str(d) for d in df["day"]}
made = 0
for day in sorted(days):
    part = out[df["day"].astype(str).values == day]
    part.to_csv(ENTRY_DIR / f"stocks_{day}.csv", index=False, columns=STOCK_COLS)
    pd.DataFrame(columns=EXPENSE_COLS).to_csv(ENTRY_DIR / f"expenses_{day}.csv", index=False)
    made += 1
print(f"Wrote stocks + expenses files for {made} days ({len(out)} stock rows) to {ENTRY_DIR}")
