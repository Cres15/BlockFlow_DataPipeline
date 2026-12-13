"""
BlockFlow ETL - daily pipeline: Extract (Stage 1), Transform (Stage 2), Load (Stage 3).

Run once now:      python run_pipeline.py
Re-run a day:      python run_pipeline.py --date 2026-10-20
Many days:         python run_pipeline.py --from 2026-10-01 --to 2026-11-30
                   python run_pipeline.py --from 2026-10-01          (up to yesterday)
                   python run_pipeline.py --last-days 60             (the last 60 days)
Automatic:         python run_pipeline.py --auto      process every new complete day in entry\\
                   python run_pipeline.py --watch     keep watching entry\\ and process new files
Owner accepts the Transform warnings of a re-run:
                   python run_pipeline.py --date 2026-10-20 --accept-warnings
Run on schedule:   python run_pipeline.py --serve      (12:00 AM daily, Asia/Manila;
                                                        housekeeping on the 1st at 01:00 AM)
Housekeeping now:  python run_pipeline.py --housekeeping

A range runs the days one after the other, oldest first. Every day is its own batch
(BATCH_YYYYMMDD) with its own audit record, so a rerun of the whole range is safe. A day
that has no batch files, or only some of the three, is skipped and listed in the summary
(run that day alone with --date to see the full error).

Automatic mode (--auto, --watch): drop the batch files in entry\\, as many days as you
like (15, 20, 60...). A day is processed when all three of its files (stocks, sales,
expenses) are there, the files have finished copying, and the day is before today. A day
is NOT processed again unless one of its files is newer than its last run, so a held or
failed day is not repeated until you replace the file.

Transform only runs when extraction is APPROVED, and Load only when Transform is APPROVED.
Re-running the same day is safe: Load never duplicates a row that is already in blockflow.db.

Every run is followed by pipeline_audit.PipelineAudit: one JSON-lines log, one audit file
(audit/pipeline_<timestamp>.json) and rows in the pipeline_runs / pipeline_stage_runs
tables of blockflow.db. Run status: SUCCESS, PARTIAL SUCCESS or FAILURE.
"""
from __future__ import annotations

import argparse
import re
import sqlite3
import time
from datetime import date, datetime, timedelta

from prefect import flow, serve
from prefect.schedules import Cron
from prefect.client.schemas.objects import ConcurrencyLimitConfig, ConcurrencyLimitStrategy

from extract import (DOMAINS, ENTRY_DIR, FILE_PATTERN, MAX_RETRIES, RETRY_DELAY_SECONDS,
                     REJECTED_DIR, TIMEOUT_SECONDS, count_raw_records, extraction_flow)
from housekeeping import HOUSEKEEPING_CRON, housekeeping_flow
from load import DB_PATH, run_load
from pipeline_audit import FAILURE, PipelineAudit
from transform import run_transform


# Issue 5 settings
SCHEDULE_CRON = "0 0 * * *"           # every day at 12:00 AM
SCHEDULE_TIMEZONE = "Asia/Manila"
MAX_ACTIVE_RUNS = 1                   # one pipeline run at a time (SQLite single writer)
PIPELINE_TIMEOUT_SECONDS = TIMEOUT_SECONDS   # 30-minute limit on the whole flow
# Task-level retries (MAX_RETRIES attempts of retry_delay_seconds each) are set on the tasks:
#   extract.py   locate_batch_file / extract_domain
#   transform.py transform_tables
#   load.py      load_tables (retries when the database is locked/busy)


def empty_domains(day: date) -> list[str]:
    """Domains with no data for this day: no file, or a file without any data row (N/A)."""
    out = []
    for d in DOMAINS:
        path = ENTRY_DIR / FILE_PATTERN.format(domain=d, day=day.isoformat())
        if not path.is_file() and (REJECTED_DIR / path.name).is_file():
            continue                   # quarantined by a failed run: not "no data", let it fail again
        try:
            if not path.is_file() or path.stat().st_size == 0 or count_raw_records(path) == 0:
                out.append(d)
        except Exception:
            pass                       # unreadable: let extraction report it as an error
    return out


@flow(name="blockflow-pipeline", timeout_seconds=PIPELINE_TIMEOUT_SECONDS)
def pipeline_flow(target_day: date | None = None, accept_warnings: bool = False) -> dict:
    if target_day is not None and len(empty_domains(target_day)) == len(DOMAINS):
        # Nothing was recorded that day (no sales, stocks or expenses): N/A, not an error.
        print(f"{target_day}: N/A - no data in any batch file")
        return {"extraction": "N/A", "transform": None, "load": None,
                "pipeline": "N/A", "pipeline_run_id": "-"}
    audit = PipelineAudit(target_day)
    outcome = {"extraction": None, "transform": None, "load": None}
    try:
        extraction = audit.run_stage("extraction", extraction_flow, target_day)
        outcome["extraction"] = extraction["status"]
        if extraction["status"] == "APPROVED":
            transformed = audit.run_stage("transform", run_transform, extraction,
                                          accept_warnings=accept_warnings)
            outcome["transform"] = transformed["status"]
            if transformed["status"] == "APPROVED":
                rows = sum(len(df) for df in transformed["dataframes"].values())
                loaded = audit.run_stage("load", run_load, transformed, records_in=rows)
                outcome["load"] = loaded["status"]
        # MANUAL REVIEW holds the pipeline and REJECTED stops it: later stages do not run.
    except BaseException:
        audit.finish()          # the audit record is written even when a stage raised
        raise
    summary = audit.finish()
    return {**outcome, "pipeline": summary["status"], "pipeline_run_id": summary["run_id"]}


# --------------------------------------------------------------------------- #
# Many days in one command (--from / --to / --last-days)
# --------------------------------------------------------------------------- #
MAX_RANGE_DAYS = 400          # a safety limit against a mistyped date


def days_between(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def missing_files(day: date) -> list[str]:
    """Domains whose batch file for this day is not in the entry folder."""
    return [d for d in DOMAINS
            if not (ENTRY_DIR / FILE_PATTERN.format(domain=d, day=day.isoformat())).is_file()]


def run_days(days: list[date], accept_warnings: bool = False) -> list[dict]:
    """Run the pipeline for each given day, in order, one day at a time."""
    rows: list[dict] = []
    for day in days:
        if len(empty_domains(day)) == len(DOMAINS):
            rows.append({"day": day, "pipeline": "N/A", "note": "no data for this day"})
            continue
        try:
            out = pipeline_flow(day, accept_warnings)
        except Exception as exc:                  # one bad day must not stop the others
            rows.append({"day": day, "pipeline": FAILURE, "note": f"{type(exc).__name__}: {exc}"})
            continue
        rows.append({"day": day, "pipeline": out["pipeline"], "extraction": out["extraction"],
                     "transform": out["transform"], "load": out["load"],
                     "note": out["pipeline_run_id"]})
    return rows


def run_range(start: date, end: date, accept_warnings: bool = False) -> list[dict]:
    """Run the pipeline for every day from start to end, oldest first."""
    return run_days(days_between(start, end), accept_warnings)


# --------------------------------------------------------------------------- #
# Automatic mode: find the new days in the entry folder
# --------------------------------------------------------------------------- #
FILE_SETTLE_SECONDS = 10      # a file changed less than this long ago may still be copying
_FILE_RE = re.compile(r"^(?P<domain>[a-z]+)_(?P<day>\d{4}-\d{2}-\d{2})\.csv$")


def _last_attempt(day: date) -> datetime | None:
    """When the pipeline last ran this day (any outcome), from the audit tables."""
    if not DB_PATH.is_file():
        return None
    try:
        con = sqlite3.connect(f"{DB_PATH.as_uri()}?mode=ro", uri=True, timeout=30)
        try:
            row = con.execute("SELECT MAX(started_at) FROM pipeline_runs WHERE batch_window = ?",
                              (day.isoformat(),)).fetchone()
        finally:
            con.close()
    except sqlite3.Error:
        return None
    return datetime.fromisoformat(row[0]) if row and row[0] else None


def find_new_days(today: date | None = None) -> tuple[list[date], list[str]]:
    """Days in entry\\ that are ready to run, oldest first, and notes on the ones that are not."""
    today = today or date.today()
    found: dict[date, dict[str, float]] = {}
    if ENTRY_DIR.is_dir():
        for path in ENTRY_DIR.iterdir():
            m = _FILE_RE.match(path.name)
            if m and m["domain"] in DOMAINS and path.is_file():
                try:
                    found.setdefault(date.fromisoformat(m["day"]), {})[m["domain"]] = path.stat().st_mtime
                except ValueError:
                    continue                       # not a real date, e.g. 2026-13-45
    ready, notes = [], []
    now = time.time()
    for day in sorted(found):
        files = found[day]
        if day >= today:
            notes.append(f"{day}: not closed yet (only days before today are processed)")
        elif len(files) < len(DOMAINS):
            notes.append(f"{day}: waiting for {', '.join(d for d in DOMAINS if d not in files)}")
        elif now - max(files.values()) < FILE_SETTLE_SECONDS:
            notes.append(f"{day}: files are still being copied")
        else:
            last = _last_attempt(day)
            if last is None or last < datetime.fromtimestamp(max(files.values())):
                ready.append(day)                  # never run, or a file is newer than the last run
    return ready, notes


def run_auto(accept_warnings: bool = False) -> list[dict]:
    ready, notes = find_new_days()
    for note in notes:
        print(f"  waiting - {note}")
    if not ready:
        print("Nothing new to process.")
        return []
    print(f"Found {len(ready)} new day(s): {ready[0]} to {ready[-1]}")
    rows = run_days(ready, accept_warnings)
    print_range_summary(rows)
    return rows


def watch(every: int, accept_warnings: bool = False) -> None:
    print(f"Watching {ENTRY_DIR} every {every} seconds. Press Ctrl+C to stop.")
    while True:
        ready, _ = find_new_days()
        if ready:
            print(f"\n[{datetime.now():%Y-%m-%d %H:%M:%S}] {len(ready)} new day(s): "
                  f"{ready[0]} to {ready[-1]}")
            print_range_summary(run_days(ready, accept_warnings))
            print(f"Watching {ENTRY_DIR} ...")
        time.sleep(every)


def print_range_summary(rows: list[dict]) -> None:
    print(f"\n{'day':<12}{'pipeline':<17}{'extraction':<14}{'transform':<15}{'load':<8}note")
    for r in rows:
        print(f"{r['day'].isoformat():<12}{r['pipeline']:<17}{str(r.get('extraction') or '-'):<14}"
              f"{str(r.get('transform') or '-'):<15}{str(r.get('load') or '-'):<8}{r.get('note', '')}")
    counts = {}
    for r in rows:
        counts[r["pipeline"]] = counts.get(r["pipeline"], 0) + 1
    print("\nDays: " + ", ".join(f"{n} {s}" for s, n in sorted(counts.items())))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="BlockFlow daily pipeline")
    parser.add_argument("--serve", action="store_true",
                        help="serve on the 12:00 AM daily schedule (max 1 active run)")
    parser.add_argument("--housekeeping", action="store_true",
                        help="run the monthly housekeeping (archive + retention) once, now")
    parser.add_argument("--date", type=date.fromisoformat,
                        help="run a specific YYYY-MM-DD instead of yesterday")
    parser.add_argument("--from", dest="start", type=date.fromisoformat, metavar="YYYY-MM-DD",
                        help="first day of a range (the last day is --to, default yesterday)")
    parser.add_argument("--to", dest="end", type=date.fromisoformat, metavar="YYYY-MM-DD",
                        help="last day of a range (default: yesterday)")
    parser.add_argument("--last-days", type=int, metavar="N",
                        help="run the last N days, up to yesterday")
    parser.add_argument("--auto", action="store_true",
                        help="process every new complete day found in entry\\ once, then stop")
    parser.add_argument("--watch", action="store_true",
                        help="keep watching entry\\ and process new days as the files arrive")
    parser.add_argument("--every", type=int, default=60, metavar="SECONDS",
                        help="how often --watch looks for new files (default 60)")
    parser.add_argument("--accept-warnings", action="store_true",
                        help="Owner accepts non-critical Transform warnings for this run")
    args = parser.parse_args()

    yesterday = date.today() - timedelta(days=1)
    if args.last_days is not None:
        if args.last_days < 1 or args.start or args.end:
            parser.error("--last-days must be 1 or more and cannot be combined with --from/--to")
        args.end = yesterday
        args.start = yesterday - timedelta(days=args.last_days - 1)
    elif args.start or args.end:
        args.end = args.end or yesterday
        args.start = args.start or args.end
    if (args.auto or args.watch) and (args.start or args.date or args.serve or args.housekeeping):
        parser.error("--auto and --watch cannot be combined with --date, --from/--to, --serve or --housekeeping")
    if args.auto and args.watch:
        parser.error("use either --auto or --watch")
    if args.every < 1:
        parser.error("--every must be 1 second or more")
    if args.start:
        if args.date or args.serve or args.housekeeping:
            parser.error("a range cannot be combined with --date, --serve or --housekeeping")
        if args.start > args.end:
            parser.error("the first day is after the last day")
        if (args.end - args.start).days + 1 > MAX_RANGE_DAYS:
            parser.error(f"a range is limited to {MAX_RANGE_DAYS} days per command")

    if args.watch:
        try:
            watch(args.every, args.accept_warnings)
        except KeyboardInterrupt:
            print("\nStopped watching.")
    elif args.auto:
        if any(r["pipeline"] == FAILURE for r in run_auto(args.accept_warnings)):
            raise SystemExit(1)
    elif args.start:
        summary = run_range(args.start, args.end, args.accept_warnings)
        print_range_summary(summary)
        if any(r["pipeline"] == FAILURE for r in summary):
            raise SystemExit(1)
    elif args.housekeeping:
        result = housekeeping_flow()
        print(f"Housekeeping: {result['status']} | archives: {len(result['archived'])}")
    elif args.serve:
        daily = pipeline_flow.to_deployment(
            name="blockflow-pipeline-daily",
            schedule=Cron(SCHEDULE_CRON, timezone=SCHEDULE_TIMEZONE),
            concurrency_limit=ConcurrencyLimitConfig(      # at most 1 active run of this deployment
                limit=MAX_ACTIVE_RUNS,
                collision_strategy=ConcurrencyLimitStrategy.CANCEL_NEW,
            ),
        )
        monthly = housekeeping_flow.to_deployment(         # 1st of the month, 01:00 AM
            name="blockflow-housekeeping-monthly",
            schedule=Cron(HOUSEKEEPING_CRON, timezone=SCHEDULE_TIMEZONE),
            concurrency_limit=1,
        )
        # limit=1: the pipeline and housekeeping never run at the same time in this process
        serve(daily, monthly, limit=MAX_ACTIVE_RUNS)
    else:
        outcome = pipeline_flow(args.date, args.accept_warnings)
        print(f"Pipeline: {outcome['pipeline']}  |  Extraction: {outcome['extraction']}  |  "
              f"Transform: {outcome['transform']}  |  Load: {outcome['load']}")
        if outcome["pipeline"] != "N/A":
            print(f"Audit record: audit/pipeline_run/{outcome['pipeline_run_id']}.json")
        if outcome["pipeline"] == FAILURE:
            raise SystemExit(1)   # a scheduler or script can tell the run failed
