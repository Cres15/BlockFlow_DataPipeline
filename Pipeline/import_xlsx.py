r"""
One command: finds the BlockFlow sales + stock Excel files by itself (in this
Pipeline folder or in your Downloads folder) and creates all the daily CSV files
in entry\ . Nothing to type except:   uv run python import_xlsx.py
Needs convert_sales_xlsx.py and convert_stock_xlsx.py in the same folder.
"""
import subprocess
import sys
from pathlib import Path

here = Path(__file__).resolve().parent
folders = [here, Path.home() / "Downloads"]

def newest(pattern):
    found = [p for f in folders for p in f.glob(pattern) if not p.name.startswith("~$")]
    return max(found, key=lambda p: p.stat().st_mtime) if found else None

sales, stock = newest("*BlockFlow_sales_*.xlsx"), newest("*BlockFlow_stock_*.xlsx")
if not sales or not stock:
    sys.exit(f"Could not find both files. sales: {sales}  stock: {stock}\n"
             f"Copy them into {here} and run again.")
print("Sales file:", sales)
print("Stock file:", stock)
for script, f in (("convert_sales_xlsx.py", sales), ("convert_stock_xlsx.py", stock)):
    subprocess.run([sys.executable, str(here / script), str(f)], check=True)
print("Done. Now run a day from the Prefect page (Deployments > Run > Custom run).")
