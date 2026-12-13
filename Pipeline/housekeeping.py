"""
BlockFlow ETL - Data housekeeping (Issue 6: monthly archiving and log retention)

Runs on the 1st of every month (01:00 AM, Asia/Manila) and does three things:

  1. ARCHIVE   Every file of a PREVIOUS month is compressed into one zip per kind:
                 archive/logs_YYYYMM.zip      logs/      operational logs
                 archive/audit_YYYYMM.zip     audit/     audit summaries
                 archive/rejected_YYYYMM.zip  rejected/  rejected-row logs
  2. VERIFY    Each archive is re-opened and every member is checked (readable, CRC and size
               equal to the original) BEFORE the original file is deleted. If anything does
               not match, the originals are kept.
  3. RETAIN    Archives older than their retention period are deleted:
                 logs and rejected rows: 12 months      audit summaries: 3 years (36 months)

Never archived and never deleted (stays in the active folders / archive):
  - files of a batch that is still unresolved: a run with status MANUAL REVIEW, REJECTED,
    FAILED/FAILURE or PARTIAL SUCCESS whose batch window has not been LOADED since
  - files of any batch, run ID or batch window listed in housekeeping_hold.txt
    (one entry per line, '#' starts a comment): "under investigation"

Every deletion (original after archiving, expired archive) is written, with file name,
timestamp and reason, to the master audit file  audit/housekeeping_audit.jsonl  (append-only;
this file is never archived or deleted). Each run also writes audit/housekeeping_<time>.json
and logs/housekeeping_<time>.log.

Run now:            python housekeeping.py
Preview only:       python housekeeping.py --dry-run
Pretend it is:      python housekeeping.py --today 2026-12-01
Scheduled:          python run_pipeline.py --serve      (together with the daily pipeline)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import zlib
import zipfile
from datetime import date, datetime
from pathlib import Path

os.environ.setdefault("PREFECT_LOGGING_EXTRA_LOGGERS", "blockflow")

from prefect import flow  # noqa: E402

from extract import (  # noqa: E402
    AUDIT_DIR,
    stage_dir,
    BASE_DIR,
    LOG_FORMAT,
    LOG_LEVEL,
    LOGS_DIR,
    ROW_REJECTED_DIR,
    TIMEOUT_SECONDS,
)

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
HOUSEKEEPING_VERSION = "1.0.0"
HOUSEKEEPING_CRON = "0 1 1 * *"        # 1st of every month, 01:00 AM (after the 12:00 AM run)
RETENTION_MONTHS = {"logs": 12, "audit": 36, "rejected": 12}
HOLD_FILE_NAME = "housekeeping_hold.txt"
MASTER_AUDIT_NAME = "housekeeping_audit.jsonl"

STAGE_KINDS = "run|transform|load|pipeline|housekeeping"
LOG_RE = re.compile(rf"^(?P<stem>(?:{STAGE_KINDS})_(?P<day>\d{{8}})_\d{{6}})\.(?:log|jsonl)$")
AUDIT_RE = re.compile(rf"^(?P<stem>(?:{STAGE_KINDS})_(?P<day>\d{{8}})_\d{{6}})\.json$")
REJECTED_RE = re.compile(r"^(?P<stem>transform_(?P<day>\d{8})_\d{6})_\w+_rejected\.csv$")
ARCHIVE_RE = re.compile(r"^(?P<kind>logs|audit|rejected)_(?P<tag>\d{6})\.zip$")

UNRESOLVED_STATUSES = {"MANUAL REVIEW", "REJECTED", "FAILED", "FAILURE", "PARTIAL SUCCESS"}

log = logging.getLogger("blockflow.housekeeping")


def archive_dir() -> Path:
    return BASE_DIR / "archive"


def hold_file() -> Path:
    return BASE_DIR / HOLD_FILE_NAME


def master_audit_file() -> Path:
    return AUDIT_DIR / MASTER_AUDIT_NAME


def source_dirs() -> dict[str, tuple[Path, re.Pattern]]:
    return {"logs": (LOGS_DIR, LOG_RE), "audit": (AUDIT_DIR, AUDIT_RE),
            "rejected": (ROW_REJECTED_DIR, REJECTED_RE)}


def month_index(day8_or_tag: str) -> int:
    """'20261026' or '202610' -> months since year 0 (so months can be subtracted)."""
    return int(day8_or_tag[:4]) * 12 + int(day8_or_tag[4:6])


# --------------------------------------------------------------------------- #
# Master audit file
# --------------------------------------------------------------------------- #
def record_event(events: list[dict], event: str, file: str, reason: str, **extra) -> None:
    entry = {"timestamp": datetime.now().isoformat(sep=" ", timespec="seconds"),
             "event": event, "file": file, "reason": reason, **extra}
    events.append(entry)
    log.info("%s | %s | %s", event, file, reason)


def write_master_audit(events: list[dict], run_id: str) -> None:
    if not events:
        return
    AUDIT_DIR.mkdir(parents=True, exist_ok=True)
    with master_audit_file().open("a", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps({"housekeeping_run": run_id, **e}) + "\n")


# --------------------------------------------------------------------------- #
# What must not be touched
# --------------------------------------------------------------------------- #
def read_hold_tokens() -> set[str]:
    path = hold_file()
    if not path.is_file():
        return set()
    tokens = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            tokens.add(line)
    return tokens


def _stem_of(name: str) -> str | None:
    for pattern in (LOG_RE, AUDIT_RE, REJECTED_RE):
        m = pattern.match(name)
        if m:
            return m["stem"]
    return None


def _window_of(data: dict) -> str | None:
    window = data.get("batch_window") or data.get("extraction_window")
    if window:
        return str(window)
    batch = str(data.get("batch_id") or "")
    m = re.fullmatch(r"BATCH_(\d{4})(\d{2})(\d{2})", batch)
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else None


def _audit_records() -> dict[str, dict]:
    """stem -> audit JSON, from the active audit folder and from audit archives."""
    records: dict[str, dict] = {}
    if AUDIT_DIR.is_dir():
        for path in AUDIT_DIR.rglob("*.json"):
            m = AUDIT_RE.match(path.name)
            if not m:
                continue
            try:
                records[m["stem"]] = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                log.warning("Could not read audit file %s; treating its batch as protected", path.name)
                records[m["stem"]] = {"status": "UNREADABLE"}
    if archive_dir().is_dir():
        for zpath in archive_dir().glob("audit_??????.zip"):
            try:
                with zipfile.ZipFile(zpath) as z:
                    for name in z.namelist():
                        m = AUDIT_RE.match(name)
                        if m and m["stem"] not in records:
                            records[m["stem"]] = json.loads(z.read(name).decode("utf-8"))
            except (OSError, zipfile.BadZipFile, json.JSONDecodeError):
                continue
    return records


def protected_stems() -> dict[str, str]:
    """stem -> reason, for every run whose files must be kept."""
    records = _audit_records()
    holds = read_hold_tokens()
    loaded = {_window_of(d) for stem, d in records.items()
              if stem.startswith("load_") and d.get("status") == "LOADED"}
    protected: dict[str, str] = {}

    def protect(stem: str, reason: str) -> None:
        protected.setdefault(stem, reason)

    for stem, data in records.items():
        if stem.startswith("housekeeping_"):
            continue                                          # not a data batch
        window = _window_of(data)
        status = data.get("status")
        if status in UNRESOLVED_STATUSES | {"UNREADABLE"} and window not in loaded:
            protect(stem, f"{status} batch {window} not resolved")
            for stage in data.get("stages") or []:           # a pipeline run: its stage runs too
                if stage.get("stage_run_id"):
                    protect(stage["stage_run_id"], f"stage of unresolved run {stem}")
        if holds & {stem, data.get("batch_id") or "", window or "", data.get("run_id") or ""}:
            protect(stem, f"listed in {HOLD_FILE_NAME}")
            for stage in data.get("stages") or []:
                if stage.get("stage_run_id"):
                    protect(stage["stage_run_id"], f"stage of held run {stem}")
    for token in holds:                                      # held by file/run stem directly
        protect(token, f"listed in {HOLD_FILE_NAME}")
    return protected


# --------------------------------------------------------------------------- #
# Step 1 + 2: archive and verify
# --------------------------------------------------------------------------- #
def verify_archive(zip_path: Path, files: list[Path]) -> list[str]:
    """Re-open the archive; every original must be in it, readable, with equal size and CRC."""
    problems = []
    try:
        with zipfile.ZipFile(zip_path) as z:
            bad = z.testzip()
            if bad is not None:
                problems.append(f"corrupt member {bad}")
            info = {i.filename: i for i in z.infolist()}
            for f in files:
                member = info.get(f.name)
                if member is None:
                    problems.append(f"{f.name} missing from archive")
                    continue
                data = f.read_bytes()
                if member.file_size != len(data) or member.CRC != (zlib.crc32(data) & 0xFFFFFFFF):
                    problems.append(f"{f.name} differs from the original")
    except (OSError, zipfile.BadZipFile) as exc:
        problems.append(f"archive unreadable: {exc}")
    return problems


def archive_old_files(today: date, protected: dict[str, str], events: list[dict],
                      dry_run: bool = False) -> dict:
    current = month_index(f"{today:%Y%m}")
    groups: dict[tuple[str, str], list[Path]] = {}
    kept_active: list[dict] = []
    for kind, (folder, pattern) in source_dirs().items():
        if not folder.is_dir():
            continue
        for path in sorted(folder.rglob("*")):
            m = pattern.match(path.name)
            if not m or month_index(m["day"]) >= current:
                continue                                      # current month stays where it is
            if m["stem"] in protected:
                kept_active.append({"file": path.name, "reason": protected[m["stem"]]})
                record_event(events, "ARCHIVE_SKIPPED_PROTECTED", path.name, protected[m["stem"]])
                continue
            groups.setdefault((kind, m["day"][:6]), []).append(path)

    archived, failed = [], []
    for (kind, tag), files in sorted(groups.items()):
        zip_path = archive_dir() / f"{kind}_{tag}.zip"
        if dry_run:
            log.info("[dry run] would archive %d file(s) into %s", len(files), zip_path.name)
            archived.append({"archive": zip_path.name, "files": [f.name for f in files]})
            continue
        archive_dir().mkdir(parents=True, exist_ok=True)
        existed = zip_path.exists()
        try:
            with zipfile.ZipFile(zip_path, "a" if existed else "w", zipfile.ZIP_DEFLATED) as z:
                present = set(z.namelist())
                for f in files:
                    if f.name not in present:
                        z.write(f, arcname=f.name)
        except (OSError, zipfile.BadZipFile) as exc:
            problems = [f"could not write archive: {exc}"]
        else:
            problems = verify_archive(zip_path, files)
        if problems:
            failed.append({"archive": zip_path.name, "problems": problems})
            record_event(events, "ARCHIVE_VERIFY_FAILED", zip_path.name,
                         "; ".join(problems) + " - original files kept")
            if not existed and zip_path.exists():
                zip_path.unlink()                             # a bad new archive is discarded
            continue
        for f in files:
            f.unlink()
            record_event(events, "FILE_DELETED", f.name,
                         f"archived to {zip_path.name} and verified readable", location=f.parent.name)
        archived.append({"archive": zip_path.name, "files": [f.name for f in files]})
    return {"archived": archived, "failed": failed, "kept_active": kept_active}


# --------------------------------------------------------------------------- #
# Step 3: retention
# --------------------------------------------------------------------------- #
def purge_expired_archives(today: date, protected: dict[str, str], events: list[dict],
                           dry_run: bool = False) -> dict:
    current = month_index(f"{today:%Y%m}")
    holds = read_hold_tokens()
    records = _audit_records()
    deleted, kept = [], []
    if not archive_dir().is_dir():
        return {"deleted": deleted, "kept": kept}
    for zip_path in sorted(archive_dir().iterdir()):
        m = ARCHIVE_RE.match(zip_path.name)
        if not m:
            continue
        limit = RETENTION_MONTHS[m["kind"]]
        if current - month_index(m["tag"]) <= limit:
            continue                                          # still inside its retention period
        try:
            with zipfile.ZipFile(zip_path) as z:
                names = z.namelist()
        except (OSError, zipfile.BadZipFile):
            names = []
        blocked = None
        for name in names:
            stem = _stem_of(name)
            data = records.get(stem, {}) if stem else {}
            if stem and (stem in protected or holds & {stem, data.get("batch_id") or "",
                                                       _window_of(data) or ""}):
                blocked = stem
                break
        if blocked:
            kept.append({"archive": zip_path.name, "reason": f"contains held/unresolved run {blocked}"})
            record_event(events, "RETENTION_SKIPPED_PROTECTED", zip_path.name,
                         f"past {limit}-month retention but contains held/unresolved run {blocked}")
            continue
        if dry_run:
            log.info("[dry run] would delete expired archive %s", zip_path.name)
            deleted.append(zip_path.name)
            continue
        zip_path.unlink()
        deleted.append(zip_path.name)
        record_event(events, "ARCHIVE_DELETED", zip_path.name,
                     f"retention expired: {m['kind']} are kept {limit} months", location="archive")
    return {"deleted": deleted, "kept": kept}


# --------------------------------------------------------------------------- #
# The run
# --------------------------------------------------------------------------- #
def run_housekeeping(today: date | None = None, dry_run: bool = False) -> dict:
    today = today or date.today()
    started = datetime.now()
    run_id = f"housekeeping_{started:%Y%m%d_%H%M%S}"
    stage_dir(LOGS_DIR, run_id).mkdir(parents=True, exist_ok=True)
    stage_dir(AUDIT_DIR, run_id).mkdir(parents=True, exist_ok=True)
    handler = logging.FileHandler(stage_dir(LOGS_DIR, run_id) / f"{run_id}.log", encoding="utf-8")
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    log.setLevel(LOG_LEVEL)
    log.addHandler(handler)
    log.info("Starting %s (v%s) for %s%s", run_id, HOUSEKEEPING_VERSION, today,
             " [dry run]" if dry_run else "")
    events: list[dict] = []
    try:
        protected = protected_stems()
        if protected:
            log.info("%d run(s) are protected from archiving and deletion", len(protected))
        archive = archive_old_files(today, protected, events, dry_run)
        retention = purge_expired_archives(today, protected, events, dry_run)
        status = "FAILED" if archive["failed"] else "COMPLETED"
    except Exception:
        log.exception("Housekeeping failed")
        log.removeHandler(handler)
        handler.close()
        raise
    summary = {
        "run_id": run_id, "version": HOUSEKEEPING_VERSION, "status": status,
        "run_date": today.isoformat(), "dry_run": dry_run,
        "start": started.isoformat(sep=" ", timespec="seconds"),
        "end": datetime.now().isoformat(sep=" ", timespec="seconds"),
        "retention_months": RETENTION_MONTHS,
        "archived": archive["archived"], "archive_failures": archive["failed"],
        "kept_active_protected": archive["kept_active"],
        "expired_archives_deleted": retention["deleted"],
        "expired_archives_kept": retention["kept"],
        "events": events,
    }
    if not dry_run:
        write_master_audit(events, run_id)
        (stage_dir(AUDIT_DIR, run_id) / f"{run_id}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    log.info("Run %s finished: %s | archives %d | expired archives deleted %d",
             run_id, status, len(archive["archived"]), len(retention["deleted"]))
    log.removeHandler(handler)
    handler.close()
    return summary


@flow(name="blockflow-housekeeping", timeout_seconds=TIMEOUT_SECONDS)
def housekeeping_flow(today: date | None = None, dry_run: bool = False) -> dict:
    return run_housekeeping(today, dry_run)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="BlockFlow monthly housekeeping")
    parser.add_argument("--today", type=date.fromisoformat, help="pretend today is YYYY-MM-DD")
    parser.add_argument("--dry-run", action="store_true", help="show what would happen, change nothing")
    args = parser.parse_args()
    result = housekeeping_flow(args.today, args.dry_run)
    print(f"Housekeeping: {result['status']} | archives: {len(result['archived'])} | "
          f"expired archives deleted: {len(result['expired_archives_deleted'])} | "
          f"protected files kept: {len(result['kept_active_protected'])}")
