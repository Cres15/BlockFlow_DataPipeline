"""Monthly housekeeping: archive, verify, retention, protection and the deletion audit."""
from __future__ import annotations

import json
import zipfile
from datetime import date

import extract
import housekeeping

TODAY = date(2026, 11, 8)


def make_run(env, stamp: str, status: str = "APPROVED", window: str = "2026-10-06", kind: str = "run"):
    """A log + audit file pair (and, for transform, a rejected-rows file) for one stage run."""
    stem = f"{kind}_{stamp}"
    (extract.stage_dir(env.root / "logs", stem) / f"{stem}.log").write_text("log text", encoding="utf-8")
    audit = {"status": status, "batch_window": window, "batch_id": "BATCH_" + window.replace("-", "")}
    (extract.stage_dir(env.root / "audit", stem) / f"{stem}.json").write_text(json.dumps(audit), encoding="utf-8")
    if kind == "transform":
        (env.root / "quarantine" / "rows" / f"{stem}_sales_rejected.csv").write_text("run_id\nx\n", encoding="utf-8")
    return stem


def make_archive(env, name: str, member: str, content: dict | None = None):
    (env.root / "archive").mkdir(exist_ok=True)
    with zipfile.ZipFile(env.root / "archive" / name, "w") as z:
        z.writestr(member, json.dumps(content or {"status": "APPROVED"}))


def events(env) -> list[dict]:
    path = env.root / "audit" / "housekeeping_audit.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []


def test_previous_month_is_archived_verified_and_removed(env):
    old = make_run(env, "20261006_000000", kind="transform")
    current = make_run(env, "20261105_000000")
    result = housekeeping.run_housekeeping(TODAY)
    assert result["status"] == "COMPLETED"
    for kind, member in (("logs", f"{old}.log"), ("audit", f"{old}.json"), ("rejected", f"{old}_sales_rejected.csv")):
        zpath = env.root / "archive" / f"{kind}_202610.zip"
        with zipfile.ZipFile(zpath) as z:                    # archive is readable and holds the file
            assert z.testzip() is None and member in z.namelist()
    assert not (extract.stage_dir(env.root / "logs", old) / f"{old}.log").exists()   # original removed after verification
    assert (extract.stage_dir(env.root / "logs", current) / f"{current}.log").exists()   # current month untouched
    assert (extract.stage_dir(env.root / "audit", current) / f"{current}.json").exists()


def test_every_deletion_is_logged_with_file_timestamp_and_reason(env):
    old = make_run(env, "20261006_000000")
    housekeeping.run_housekeeping(TODAY)
    deleted = {e["file"]: e for e in events(env) if e["event"] == "FILE_DELETED"}
    assert set(deleted) == {f"{old}.log", f"{old}.json"}
    for e in deleted.values():
        assert e["timestamp"] and "archived to" in e["reason"] and e["housekeeping_run"]


def test_failed_verification_keeps_the_originals(env, monkeypatch):
    old = make_run(env, "20261006_000000")
    monkeypatch.setattr(housekeeping, "verify_archive", lambda zip_path, files: ["simulated corruption"])
    result = housekeeping.run_housekeeping(TODAY)
    assert result["status"] == "FAILED"
    assert (extract.stage_dir(env.root / "logs", old) / f"{old}.log").exists() and (extract.stage_dir(env.root / "audit", old) / f"{old}.json").exists()
    assert not list((env.root / "archive").glob("*.zip"))    # the bad archive is discarded
    assert any(e["event"] == "ARCHIVE_VERIFY_FAILED" for e in events(env))


def test_unresolved_rejected_batch_is_never_archived(env):
    held = make_run(env, "20261006_000000", status="REJECTED", window="2026-10-05")
    manual = make_run(env, "20261007_000000", status="MANUAL REVIEW", window="2026-10-06")
    done = make_run(env, "20261008_000000", status="APPROVED", window="2026-10-07")
    result = housekeeping.run_housekeeping(TODAY)
    for stem in (held, manual):
        assert (extract.stage_dir(env.root / "audit", stem) / f"{stem}.json").exists() and (extract.stage_dir(env.root / "logs", stem) / f"{stem}.log").exists()
    assert not (extract.stage_dir(env.root / "audit", done) / f"{done}.json").exists()
    assert {k["file"] for k in result["kept_active_protected"]} >= {f"{held}.json", f"{manual}.json"}


def test_resolved_batch_is_archived_once_it_was_loaded(env):
    stem = make_run(env, "20261006_000000", status="REJECTED", window="2026-10-05")
    make_run(env, "20261009_000000", status="LOADED", window="2026-10-05", kind="load")   # fixed and re-run
    housekeeping.run_housekeeping(TODAY)
    assert not (extract.stage_dir(env.root / "audit", stem) / f"{stem}.json").exists()


def test_batch_under_investigation_is_never_archived(env):
    stem = make_run(env, "20261006_000000", status="APPROVED", window="2026-10-05")
    (env.root / "housekeeping_hold.txt").write_text("# audit question\nBATCH_20261005\n", encoding="utf-8")
    housekeeping.run_housekeeping(TODAY)
    assert (extract.stage_dir(env.root / "audit", stem) / f"{stem}.json").exists() and (extract.stage_dir(env.root / "logs", stem) / f"{stem}.log").exists()


def test_retention_logs_12_months_audit_36_months(env):
    make_archive(env, "logs_202511.zip", "run_20251105_000000.log")     # exactly 12 months: kept
    make_archive(env, "logs_202510.zip", "run_20251005_000000.log")     # 13 months: deleted
    make_archive(env, "audit_202311.zip", "run_20231105_000000.json")   # exactly 36 months: kept
    make_archive(env, "audit_202310.zip", "run_20231005_000000.json")   # 37 months: deleted
    result = housekeeping.run_housekeeping(TODAY)
    left = {p.name for p in (env.root / "archive").glob("*.zip")}
    assert left == {"logs_202511.zip", "audit_202311.zip"}
    assert set(result["expired_archives_deleted"]) == {"logs_202510.zip", "audit_202310.zip"}
    gone = {e["file"]: e for e in events(env) if e["event"] == "ARCHIVE_DELETED"}
    assert set(gone) == {"logs_202510.zip", "audit_202310.zip"}
    assert all(e["timestamp"] and "retention expired" in e["reason"] for e in gone.values())


def test_expired_archive_with_a_held_batch_is_kept(env):
    make_archive(env, "audit_202210.zip", "run_20221005_000000.json",
                 {"status": "APPROVED", "batch_id": "BATCH_20221004", "batch_window": "2022-10-04"})
    make_archive(env, "audit_202209.zip", "run_20220905_000000.json")
    (env.root / "housekeeping_hold.txt").write_text("BATCH_20221004\n", encoding="utf-8")
    housekeeping.run_housekeeping(TODAY)
    left = {p.name for p in (env.root / "archive").glob("*.zip")}
    assert left == {"audit_202210.zip"}                      # held one stays, the other expired
    assert any(e["event"] == "RETENTION_SKIPPED_PROTECTED" for e in events(env))


def test_dry_run_changes_nothing(env):
    old = make_run(env, "20261006_000000")
    make_archive(env, "logs_202001.zip", "run_20200105_000000.log")
    result = housekeeping.run_housekeeping(TODAY, dry_run=True)
    assert (extract.stage_dir(env.root / "logs", old) / f"{old}.log").exists()
    assert (env.root / "archive" / "logs_202001.zip").exists()
    assert not (env.root / "archive" / "logs_202610.zip").exists()
    assert result["archived"] and result["expired_archives_deleted"] == ["logs_202001.zip"]
    assert events(env) == []


def test_second_run_appends_to_an_existing_monthly_archive(env):
    first = make_run(env, "20261006_000000")
    housekeeping.run_housekeeping(TODAY)
    second = make_run(env, "20261007_000000", window="2026-10-07")   # a late file for October
    housekeeping.run_housekeeping(TODAY)
    with zipfile.ZipFile(env.root / "archive" / "logs_202610.zip") as z:
        assert {f"{first}.log", f"{second}.log"} <= set(z.namelist())
    assert not (extract.stage_dir(env.root / "logs", second) / f"{second}.log").exists()
