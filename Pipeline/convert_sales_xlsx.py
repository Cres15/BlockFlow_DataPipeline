r"""
Convert the BlockFlow monthly sales Excel export into the daily CSV files the
pipeline expects: sales_YYYY-MM-DD.csv (one per day).

Usage (from the Pipeline folder):
    uv run python convert_sales_xlsx.py "path\to\BlockFlow_sales_2026-09-01_to_2026-09-30_detail.xlsx"
Files are written to entry\ .

ASSUMPTIONS - edit these if they are wrong:
"""
import sys
from pathlib import Path
import pandas as pd

ENTRY_DIR = Path(__file__).resolve().parent / "entry"
USER_IDS = {"Admin": 1}                          # users table: 1=owner, 2=staff
STOCK_IDS = {"CHB-4": 1, "CHB-5": 2, "CHB-6": 3}  # newest stock row per size in blockflow.db

src = Path(sys.argv[1])
raw = pd.read_excel(src, header=None)
hdr = raw.index[raw[0].astype(str).str.strip() == "No."][0]
df = raw.iloc[hdr + 1:].copy()
df.columns = [str(c).strip() for c in raw.iloc[hdr]]
df = df.dropna(subset=["Date"])

df["quantity"] = df["Quantity"].astype(int)
df["unit_price"] = (df["Total Amount"].astype(float) / df["quantity"]).round(2)
df["sale_date"] = pd.to_datetime(df["Date"])
out = pd.DataFrame({
    "customer_name": df["Customer Name"],
    "phone_number": df["Customer Number"].astype(str).str.replace(" ", "", regex=False),
    "shop_name": df["Shop Name"],
    "quantity": df["quantity"],
    "unit_price": df["unit_price"],
    "sale_date": df["sale_date"].dt.strftime("%Y-%m-%d %H:%M:%S"),
    "recorded_by": df["Recorded By"].map(USER_IDS),
    "stock_id": df["Product Size"].map(STOCK_IDS),
})
bad = out[out[["recorded_by", "stock_id"]].isna().any(axis=1)]
if len(bad):
    sys.exit(f"{len(bad)} rows have an unknown user or size - fix USER_IDS / STOCK_IDS")

ENTRY_DIR.mkdir(exist_ok=True)
for day, part in out.groupby(df["sale_date"].dt.date):
    part.sort_index(ascending=False).to_csv(ENTRY_DIR / f"sales_{day}.csv", index=False)
print(f"Wrote {out['sale_date'].str[:10].nunique()} daily sales files ({len(out)} rows) to {ENTRY_DIR}")
