"""Run once: move the files of earlier runs into the new folders. Nothing is overwritten."""
from extract import AUDIT_DIR, BASE_DIR, LOGS_DIR, REJECTED_DIR, ROW_REJECTED_DIR, STAGE_FOLDERS, stage_dir


def move(source, folder):
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / source.name
    if target.exists():
        print(f"Skipped (already there): {source}")
    else:
        source.rename(target)


for base in (LOGS_DIR, AUDIT_DIR):
    for path in list(base.glob("*")):
        # the housekeeping master audit stays at the top of audit/
        if path.is_file() and path.name != "housekeeping_audit.jsonl" and path.name.split("_")[0] in STAGE_FOLDERS:
            move(path, stage_dir(base, path.name))
for old, new in ((BASE_DIR / "entry" / "rejected", REJECTED_DIR), (BASE_DIR / "rejected", ROW_REJECTED_DIR)):
    for path in list(old.glob("*.csv")):
        move(path, new)
print("Done.")
