# Author: RANDHEL Q. BROSOTO, CRESMARIE A. CODIZAL, MARY ROSE O. JULONGBAYAN
# Date: 2026-12-06
# Test Suite: Transformation
# Description: Unit tests for the transformation functions of the ETL pipeline (transform.py):
#              clean_table, transform_tables, and validate_table, run on in-memory DataFrames
#              with a mocked set of parent keys (no database).
from decimal import Decimal

import pandas as pd
import pytest

import transform
from conftest import BATCH_ID, PARENTS, make_frame, row_with


def clean(domain, rows, parents=PARENTS):
    return transform.clean_table(domain, make_frame(domain, rows), parents, BATCH_ID)


def rule_ids(result):
    return result["removed"]["rule_id"].tolist()


# =========================================================================== #
# Test Case 1: Successful Data Transformation
# =========================================================================== #
def test_tc1_valid_stocks_are_transformed_to_the_contract():
    result = clean("stocks", [row_with("stocks"), row_with("stocks", size="CHB-7", quantity="50")])
    df = result["df"]
    assert list(df.columns) == transform.TABLES["stocks"]["order"]
    assert result["stats"]["rows_in"] == 2 and result["stats"]["rows_out"] == 2
    assert result["stats"]["rejected"] == 0
    assert df.loc[0, "size"] == "CHB-6"
    assert df.loc[0, "quantity"] == 100 and str(df["quantity"].dtype) == "Int64"
    assert df.loc[0, "unit_price"] == Decimal("12.50")
    assert df.loc[0, "updated_at"] == "2026-11-01 08:00:00"
    assert df.loc[0, "recorded_by"] == 1


def test_tc1_sales_get_the_derived_total_amount():
    df = clean("sales", [row_with("sales")])["df"]       # 10 x 12.50
    assert list(df.columns) == transform.TABLES["sales"]["order"]
    assert df.loc[0, "total_amount"] == Decimal("125.00")


def test_tc1_valid_expenses_are_transformed_to_the_contract():
    df = clean("expenses", [row_with("expenses")])["df"]
    assert list(df.columns) == transform.TABLES["expenses"]["order"]
    assert df.loc[0, "amount"] == Decimal("1500.00")


def test_tc1_transform_tables_task_processes_all_three_tables_without_a_database():
    frames = {d: make_frame(d, [row_with(d)]) for d in ("stocks", "sales", "expenses")}
    outcome = transform.transform_tables.fn(frames, BATCH_ID)      # plain function, no Prefect
    assert set(outcome["tables"]) == {"stocks", "sales", "expenses"}
    assert outcome["parents"]["source"] == "unavailable"           # blockflow.db does not exist here
    for domain, result in outcome["tables"].items():
        assert result["stats"]["rejected"] == 0
        checks = transform.validate_table(domain, result, outcome["parents"])
        assert [c["status"] for c in checks if c["status"] == transform.FAIL] == []


# =========================================================================== #
# Test Case 2: Missing Value Handling
#   Project rules: C-03 fills missing sales contact fields with "Unknown", C-04 fills a
#   missing expense description with "No description", C-05 rejects a row with a missing
#   required value, C-02 treats blank and null-like text as missing.
# =========================================================================== #
def test_tc2_missing_sales_contact_fields_are_filled_with_unknown():
    result = clean("sales", [row_with("sales", customer_name="", phone_number="NULL", shop_name="  ")])
    row = result["df"].iloc[0]
    assert (row["customer_name"], row["phone_number"], row["shop_name"]) == ("Unknown",) * 3
    assert result["stats"]["values_filled"] == 3 and result["stats"]["rejected"] == 0


def test_tc2_missing_expense_description_is_filled_with_a_placeholder():
    result = clean("expenses", [row_with("expenses", description="")])
    assert result["df"].loc[0, "description"] == "No description"
    assert result["stats"]["rules_applied"]["C-04"] == 1


@pytest.mark.parametrize("domain, column", [
    ("stocks", "size"), ("stocks", "quantity"), ("sales", "quantity"), ("sales", "stock_id"),
    ("sales", "sale_date"), ("expenses", "amount"), ("expenses", "category"), ("expenses", "recorded_by"),
])
def test_tc2_missing_required_value_excludes_the_record(domain, column):
    result = clean(domain, [row_with(domain), row_with(domain, **{column: ""})])
    assert result["stats"]["rows_out"] == 1 and result["stats"]["rejected"] == 1
    assert rule_ids(result) == ["C-05"]
    assert result["removed"]["rejection_reason"].tolist() == [f"null {column}"]


@pytest.mark.parametrize("text", ["", "   ", "null", "NULL", "None", "nan"])
def test_tc2_blank_and_null_like_text_count_as_missing(text):
    result = clean("stocks", [row_with("stocks", unit=text)])
    assert result["stats"]["rejected"] == 1 and rule_ids(result) == ["C-05"]


# =========================================================================== #
# Test Case 3: Data Type Conversion
# =========================================================================== #
@pytest.mark.parametrize("text, expected", [
    ("100", 100), ("1,200", 1200), (" 75 ", 75), ("12.0", 12),
])
def test_tc3_whole_numbers_are_converted_to_integers(text, expected):
    df = clean("stocks", [row_with("stocks", quantity=text)])["df"]
    assert df.loc[0, "quantity"] == expected
    assert str(df["quantity"].dtype) == "Int64"


@pytest.mark.parametrize("text, expected", [
    ("12.5", "12.50"), ("PHP 1,234.5", "1234.50"), ("₱99", "99.00"), ("1500", "1500.00"),
    ("12.345", "12.35"),                       # rounded half up to 2 places (S-03)
])
def test_tc3_money_is_converted_to_a_two_place_decimal(text, expected):
    df = clean("stocks", [row_with("stocks", unit_price=text)])["df"]
    assert df.loc[0, "unit_price"] == Decimal(expected)
    assert isinstance(df.loc[0, "unit_price"], Decimal)


@pytest.mark.parametrize("text", [
    "2026-11-01 08:00:00", "2026-11-01T08:00:00", "2026-11-01 08:00", "11/01/2026 08:00:00",
])
def test_tc3_dates_are_converted_to_the_standard_format(text):
    df = clean("stocks", [row_with("stocks", updated_at=text)])["df"]
    assert df.loc[0, "updated_at"] == "2026-11-01 08:00:00"


def test_tc3_conversion_does_not_change_the_meaning_of_the_value():
    df = clean("stocks", [row_with("stocks", quantity="1,200", unit_price="1,200.00")])["df"]
    assert df.loc[0, "quantity"] == 1200 and df.loc[0, "unit_price"] == Decimal("1200.00")


# =========================================================================== #
# Test Case 4: Data Standardization
#   Project rules: S-04 size UPPER and unit lower, S-05 Title Case names, S-06 phone digits
#   only, C-01 trim and collapse whitespace.
# =========================================================================== #
@pytest.mark.parametrize("size, unit", [("chb-6", "PCS"), (" CHB-6 ", "Pcs"), ("Chb-6", "pcs")])
def test_tc4_codes_follow_the_casing_rules(size, unit):
    df = clean("stocks", [row_with("stocks", size=size, unit=unit)])["df"]
    assert (df.loc[0, "size"], df.loc[0, "unit"]) == ("CHB-6", "pcs")


@pytest.mark.parametrize("name", ["juan dela cruz", "JUAN DELA CRUZ", "  juan   DELA   cruz "])
def test_tc4_names_are_in_title_case_with_single_spaces(name):
    df = clean("sales", [row_with("sales", customer_name=name)])["df"]
    assert df.loc[0, "customer_name"] == "Juan Dela Cruz"


@pytest.mark.parametrize("phone", ["0917-123-4567", "(0917) 123 4567", "0917.123.4567", "09171234567"])
def test_tc4_phone_numbers_keep_digits_only(phone):
    df = clean("sales", [row_with("sales", phone_number=phone)])["df"]
    assert df.loc[0, "phone_number"] == "09171234567"


def test_tc4_standardization_is_counted_per_rule():
    result = clean("sales", [row_with("sales", customer_name="juan  dela cruz", phone_number="0917-123-4567")])
    rules = result["stats"]["rules_applied"]
    assert rules["S-05"] == 1 and rules["S-06"] == 1 and rules["C-01"] == 1


# =========================================================================== #
# Test Case 5: Invalid Data Handling
#   Values that cannot be transformed are removed from the output and written to the
#   quarantine (result["removed"]) with the rule that rejected them.
# =========================================================================== #
INVALID_CASES = [
    ("stocks", {"quantity": "ten"}, "S-02"),                   # letters in a numeric field
    ("stocks", {"unit_price": "abc"}, "S-03"),
    ("stocks", {"updated_at": "not a date"}, "S-01"),
    ("stocks", {"recorded_by": "2026-11-01"}, "S-02"),         # a date where an identifier belongs
    ("stocks", {"quantity": "0"}, "C-06"),                     # at or below zero
    ("stocks", {"quantity": "-5"}, "C-06"),
    ("stocks", {"unit_price": "-1.00"}, "C-06"),
    ("stocks", {"recorded_by": "99"}, "C-08"),                 # user does not exist
    ("sales", {"stock_id": "99"}, "C-08"),                     # stock does not exist
    ("sales", {"quantity": "1.5"}, "S-02"),                    # not a whole number
    ("expenses", {"amount": "free"}, "S-03"),
    ("expenses", {"amount": "0"}, "C-06"),
]


@pytest.mark.parametrize("domain, change, rule", INVALID_CASES)
def test_tc5_invalid_value_is_rejected_to_quarantine(domain, change, rule):
    result = clean(domain, [row_with(domain), row_with(domain, **change)])
    assert result["stats"]["rows_out"] == 1 and result["stats"]["rejected"] == 1
    assert rule_ids(result) == [rule]
    assert result["removed"]["source_row"].tolist() == ["2"]        # points back to the source row
    assert result["removed"]["batch_id"].tolist() == [BATCH_ID]


def test_tc5_valid_records_next_to_invalid_ones_are_kept():
    rows = [row_with("stocks", size=f"CHB-{i}") for i in range(5)]
    rows[2] = row_with("stocks", size="CHB-2", quantity="ten")
    result = clean("stocks", rows)
    assert result["df"]["size"].tolist() == ["CHB-0", "CHB-1", "CHB-3", "CHB-4"]
    assert result["stats"]["rows_in"] == result["stats"]["rows_out"] + result["stats"]["rejected"]


def test_tc5_personal_data_is_not_copied_to_the_quarantine():
    result = clean("sales", [row_with("sales", quantity="ten")])
    assert "customer_name" not in result["removed"].columns
    assert "phone_number" not in result["removed"].columns


def test_tc5_without_parent_lookup_orphan_keys_are_not_judged():
    """When blockflow.db cannot be read the orphan check is skipped, not failed (C-08)."""
    unavailable = {"stock_ids": None, "user_ids": None, "source": "unavailable"}
    result = clean("stocks", [row_with("stocks", recorded_by="99")], parents=unavailable)
    assert result["stats"]["rejected"] == 0


@pytest.mark.parametrize("rejected, expected", [(4, transform.PASS), (5, transform.PASS), (6, transform.WARNING)])
def test_tc5_rejection_rate_threshold_boundary(rejected, expected):
    """Threshold 5% of 100 rows: below it passes, exactly 5% passes, above it warns (V-10)."""
    rows = [row_with("stocks", size=f"CHB-{i}") for i in range(100)]
    for i in range(rejected):
        rows[i] = row_with("stocks", size=f"CHB-{i}", quantity="ten")
    result = clean("stocks", rows)
    checks = transform.validate_table("stocks", result, PARENTS)
    rate = [c for c in checks if c["check"] == "Rejection Rate"][0]
    assert result["stats"]["rejected"] == rejected
    assert rate["status"] == expected


# =========================================================================== #
# Test Case 6: Duplicate Record Handling (C-07: the first occurrence is kept)
# =========================================================================== #
def test_tc6_exact_duplicate_is_removed_and_the_first_is_kept():
    result = clean("stocks", [row_with("stocks"), row_with("stocks")])
    assert len(result["df"]) == 1
    assert result["stats"]["duplicates_dropped"] == 1
    assert rule_ids(result) == ["C-07"] and result["removed"]["source_row"].tolist() == ["2"]


def test_tc6_three_copies_leave_one_record():
    result = clean("expenses", [row_with("expenses")] * 3)
    assert len(result["df"]) == 1 and result["stats"]["duplicates_dropped"] == 2


def test_tc6_records_that_differ_only_in_format_are_duplicates():
    rows = [row_with("sales", customer_name="Juan Dela Cruz", phone_number="09171234567"),
            row_with("sales", customer_name="  juan  DELA cruz ", phone_number="0917-123-4567")]
    result = clean("sales", rows)
    assert len(result["df"]) == 1 and rule_ids(result) == ["C-07"]


def test_tc6_similar_but_different_records_are_both_kept():
    result = clean("stocks", [row_with("stocks"), row_with("stocks", quantity="101")])
    assert len(result["df"]) == 2 and result["stats"]["duplicates_dropped"] == 0


def test_tc6_output_contains_no_duplicate_entries():
    rows = [row_with("sales"), row_with("sales"), row_with("sales", quantity="3"), row_with("sales", quantity="3")]
    df = clean("sales", rows)["df"]
    assert not df.duplicated(subset=list(transform.TABLES["sales"]["columns"])).any()
    assert len(df) == 2
