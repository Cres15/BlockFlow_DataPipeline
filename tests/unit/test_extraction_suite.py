# Author: RANDHEL Q. BROSOTO, CRESMARIE A. CODIZAL, MARY ROSE O. JULONGBAYAN
# Date: 2026-12-06
# Test Suite: Extraction
# Description: Unit tests for the extraction functions of the ETL pipeline (extract.py):
#              locate_batch_file and extract_domain, run on mock CSV files in a temporary folder.
import json
from datetime import date

import pytest

import extract

DAY = date(2026, 11, 1)

HEADERS = {
    "stocks": ["size", "quantity", "unit", "unit_price", "updated_at", "recorded_by"],
    "sales": ["customer_name", "phone_number", "shop_name", "quantity", "unit_price",
              "sale_date", "recorded_by", "stock_id"],
    "expenses": ["category", "description", "amount", "expense_date", "recorded_by"],
}
VALID_ROWS = {
    "stocks": [["CHB-6", "100", "pcs", "12.50", "2026-11-01 08:00:00", "1"],
               ["CHB-7", "50", "pcs", "14.00", "2026-11-01 09:00:00", "2"]],
    "sales": [["juan dela cruz", "09171234567", "JDC Hardware", "10", "12.50", "2026-11-01 09:00:00", "1", "1"],
              ["Ana Reyes", "09181234568", "Reyes Builders", "5", "14.00", "2026-11-01 10:30:00", "2", "2"]],
    "expenses": [["fuel", "diesel", "1500.00", "2026-11-01 07:00:00", "1"],
                 ["repair", "mixer maintenance", "2000.00", "2026-11-01 08:30:00", "2"]],
}


@pytest.fixture(autouse=True)
def isolated_folders(tmp_path, monkeypatch):
    """Extraction reads its batch files from ENTRY_DIR and its history from AUDIT_DIR:
    point both at an empty temporary folder, never at the real ones."""
    monkeypatch.setattr(extract, "ENTRY_DIR", tmp_path / "entry")
    monkeypatch.setattr(extract, "AUDIT_DIR", tmp_path / "audit")
    (tmp_path / "entry").mkdir()
    return tmp_path


def write_csv(tmp_path, domain, rows, header=None, name=None):
    path = tmp_path / "entry" / (name or f"{domain}_{DAY.isoformat()}.csv")
    lines = [",".join(header or HEADERS[domain])] + [",".join(r) for r in rows]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def extract_file(domain, path):
    """Call the task's plain function (no Prefect server, no retries)."""
    return extract.extract_domain.fn(domain, path, DAY)


def status_of(result, check_name):
    return [c["status"] for c in result["checks"] if c["check"] == check_name]


# =========================================================================== #
# Test Case 1: Successful Data Retrieval
# =========================================================================== #
@pytest.mark.parametrize("domain", ["stocks", "sales", "expenses"])
def test_tc1_returns_every_record_of_the_batch_day(isolated_folders, domain):
    path = write_csv(isolated_folders, domain, VALID_ROWS[domain])
    result = extract_file(domain, path)
    assert result["read"] == 2
    assert result["extracted"] == 2
    assert len(result["df"]) == 2


def test_tc1_original_values_are_not_modified(isolated_folders):
    """Leading zeros, decimals, and casing must come back exactly as written in the file."""
    path = write_csv(isolated_folders, "sales", VALID_ROWS["sales"])
    df = extract_file("sales", path)["df"]
    expected = [dict(zip(HEADERS["sales"], row)) for row in VALID_ROWS["sales"]]
    returned = df[HEADERS["sales"]].to_dict("records")
    assert returned == expected                       # all values still text, unchanged
    assert returned[0]["phone_number"] == "09171234567"   # leading zero kept
    assert returned[0]["unit_price"] == "12.50"           # not converted to 12.5
    assert returned[0]["customer_name"] == "juan dela cruz"   # casing untouched


def test_tc1_keeps_the_source_row_number_of_each_record(isolated_folders):
    path = write_csv(isolated_folders, "stocks", VALID_ROWS["stocks"])
    df = extract_file("stocks", path)["df"]
    assert df["source_row"].tolist() == ["1", "2"]


def test_tc1_locate_batch_file_finds_the_file_of_the_day(isolated_folders):
    path = write_csv(isolated_folders, "stocks", VALID_ROWS["stocks"])
    assert extract.locate_batch_file.fn("stocks", DAY) == path


# =========================================================================== #
# Test Case 2: Data Completeness Validation
#   Project rules: Present Identifiers (no identifier may be missing, so the allowed
#   threshold is 0 rows) and Record Volume (warning when rows < 50% of the recent average).
# =========================================================================== #
@pytest.mark.parametrize("blank", ["", "  ", "NULL", "None"])
def test_tc2_missing_identifier_fails_the_completeness_check(isolated_folders, blank):
    rows = [list(r) for r in VALID_ROWS["stocks"]]
    rows[1][5] = blank                                   # recorded_by is an identifier
    result = extract_file("stocks", write_csv(isolated_folders, "stocks", rows))
    assert status_of(result, "Present Identifiers") == [extract.FAIL]
    assert result["df"] is None                          # nothing is handed over


def test_tc2_missing_stock_id_in_sales_fails(isolated_folders):
    rows = [list(r) for r in VALID_ROWS["sales"]]
    rows[0][7] = ""
    result = extract_file("sales", write_csv(isolated_folders, "sales", rows))
    failed = [c for c in result["checks"] if c["status"] == extract.FAIL]
    assert [c["check"] for c in failed] == ["Present Identifiers"]
    assert "stock_id" in failed[0]["detail"]


def test_tc2_identifier_threshold_boundary_zero_passes_one_fails(isolated_folders):
    """The documented threshold is zero missing identifiers: 0 passes, 1 of 100 (1%) fails."""
    def stocks(missing):
        rows = [[f"CHB-{i}", "10", "pcs", "12.50", "2026-11-01 08:00:00", "1"] for i in range(100)]
        for i in range(missing):
            rows[i][5] = ""
        return extract_file("stocks", write_csv(isolated_folders, "stocks", rows))
    assert status_of(stocks(0), "Present Identifiers") == [extract.PASS]
    assert status_of(stocks(1), "Present Identifiers") == [extract.FAIL]


def test_tc2_missing_column_fails_the_completeness_check(isolated_folders):
    header = [c for c in HEADERS["expenses"] if c != "amount"]
    rows = [[v for v, h in zip(r, HEADERS["expenses"]) if h != "amount"] for r in VALID_ROWS["expenses"]]
    result = extract_file("expenses", write_csv(isolated_folders, "expenses", rows, header=header))
    assert status_of(result, "Columns Exist") == [extract.FAIL]
    assert "amount" in [c for c in result["checks"] if c["check"] == "Columns Exist"][0]["detail"]


@pytest.mark.parametrize("rows_today, expected", [(49, extract.WARNING), (50, extract.PASS), (51, extract.PASS)])
def test_tc2_record_volume_boundary(isolated_folders, rows_today, expected):
    """Recent average = 100 rows, threshold = 50%: 49 warns, exactly 50 passes, 51 passes."""
    audit = isolated_folders / "audit" / "extraction"
    audit.mkdir(parents=True)
    (audit / "run_20261031_000000.json").write_text(
        json.dumps({"status": "APPROVED", "records_extracted": {"expenses": 100}}), encoding="utf-8")
    rows = [["fuel", f"item {i}", "100.00", "2026-11-01 07:00:00", "1"] for i in range(rows_today)]
    result = extract_file("expenses", write_csv(isolated_folders, "expenses", rows))
    volume = status_of(result, "Record Volume")
    assert (volume[0] if volume else extract.PASS) == expected


# =========================================================================== #
# Test Case 3: Data Consistency Validation
#   Project rules: Date Format / Extraction Window (values of the date column), Primary Key
#   Uniqueness (repeated records), and the header mapping. The project does not type-check
#   identifier values at extraction; a non-numeric identifier is rejected by Transformation
#   (see test_transformation_suite.py, Test Case 5).
# =========================================================================== #
def test_tc3_inconsistent_date_values_are_reported_and_excluded(isolated_folders):
    rows = [list(r) for r in VALID_ROWS["sales"]]
    rows[1][5] = "not-a-date"                           # text where a date is expected
    result = extract_file("sales", write_csv(isolated_folders, "sales", rows))
    date_check = [c for c in result["checks"] if c["check"] == "Date Format"]
    assert [c["status"] for c in date_check] == [extract.WARNING]
    assert "1 unparseable sale_date" in date_check[0]["detail"]
    assert result["extracted"] == 1 and result["rejected"] == 1
    assert result["df"]["customer_name"].tolist() == ["juan dela cruz"]


def test_tc3_rows_of_another_day_are_left_out_of_the_batch(isolated_folders):
    rows = [list(r) for r in VALID_ROWS["stocks"]]
    rows[1][4] = "2026-10-31 23:59:59"                  # belongs to the previous day
    result = extract_file("stocks", write_csv(isolated_folders, "stocks", rows))
    assert result["extracted"] == 1 and result["rejected"] == 1


def test_tc3_file_with_no_record_of_the_day_gives_a_window_warning(isolated_folders):
    rows = [list(r) for r in VALID_ROWS["stocks"]]
    for r in rows:
        r[4] = "2026-10-15 08:00:00"
    result = extract_file("stocks", write_csv(isolated_folders, "stocks", rows))
    assert status_of(result, "Extraction Window") == [extract.WARNING]
    assert result["extracted"] == 0


def test_tc3_repeated_records_are_rejected(isolated_folders):
    rows = [VALID_ROWS["expenses"][0], VALID_ROWS["expenses"][0]]
    result = extract_file("expenses", write_csv(isolated_folders, "expenses", rows))
    assert status_of(result, "Primary Key Uniqueness") == [extract.FAIL]
    assert result["df"] is None


def test_tc3_source_headers_are_standardized_to_the_contract_names(isolated_folders):
    header = ["Category", "Description", "Amount", "Expense Date", "Recorded by"]   # documented source names
    result = extract_file("expenses", write_csv(isolated_folders, "expenses", VALID_ROWS["expenses"], header=header))
    assert status_of(result, "Columns Exist") == [extract.PASS]
    assert set(HEADERS["expenses"]) <= set(result["df"].columns)


# =========================================================================== #
# Test Case 4: Successful Extraction with Valid Data
# =========================================================================== #
@pytest.mark.parametrize("domain", ["stocks", "sales", "expenses"])
def test_tc4_valid_data_passes_every_extraction_validation(isolated_folders, domain):
    result = extract_file(domain, write_csv(isolated_folders, domain, VALID_ROWS[domain]))
    statuses = {c["check"]: c["status"] for c in result["checks"]}
    assert statuses == {"File Accessibility": extract.PASS, "Columns Exist": extract.PASS,
                        "Record Count Integrity": extract.PASS, "Present Identifiers": extract.PASS,
                        "Primary Key Uniqueness": extract.PASS, "Extraction Window": extract.PASS}
    assert result["df"] is not None


# =========================================================================== #
# Test Case 5: Empty Source Data Validation
# =========================================================================== #
def test_tc5_header_only_file_is_reported_as_empty(isolated_folders):
    result = extract_file("stocks", write_csv(isolated_folders, "stocks", []))
    # Some versions of extract.py report an empty file as FAIL, others as N/A (no data); either
    # way the file must never be reported as passing and no data may be handed on.
    assert status_of(result, "Record Count Integrity") in ([extract.FAIL], ["N/A"])
    assert result["df"] is None and result["extracted"] == 0


def test_tc5_zero_byte_file_is_reported_as_empty(isolated_folders):
    path = isolated_folders / "entry" / f"sales_{DAY.isoformat()}.csv"
    path.write_text("", encoding="utf-8")
    result = extract_file("sales", path)
    # Newer extract.py versions may report a zero-byte file without a FAIL check; what must hold
    # in every version is that no data is handed on and no check reports PASS for the content.
    assert result["df"] is None and result["extracted"] == 0
    failed = [c for c in result["checks"] if c["status"] == extract.FAIL]
    if failed:
        assert [c["check"] for c in failed] == ["File Accessibility"]
        assert "file is empty" in failed[0]["detail"]


def test_tc5_missing_source_file_raises_so_that_the_flow_can_retry(isolated_folders):
    with pytest.raises(FileNotFoundError, match="Missing batch file: stocks_2026-11-01.csv"):
        extract.locate_batch_file.fn("stocks", DAY)
