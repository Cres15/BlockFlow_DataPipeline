# Unit tests for the BlockFlow ETL pipeline

Run every test (Extraction, Transformation, and Loading) with one command from the repository root:

```
uv run --with pytest pytest tests/unit -v
```

(If `pytest` is already installed in the project, `uv run pytest tests/unit` also works.)

The tests use mock data and a mocked database connection. They never read `Pipeline/entry/` and never open
`blockflow.db`: `conftest.py` points `BLOCKFLOW_DB` at a file that must not exist, blocks `sqlite3.connect`, and
fails any test that creates that file. GitHub Actions runs the same command on every push and pull request
(`.github/workflows/tests.yml`).

## Function under test for each part of the process (Step 1)

| Part | Function | File |
|---|---|---|
| Extraction: find the batch file | `locate_batch_file` | `extract.py` |
| Extraction and data validation | `extract_domain` (File Accessibility, Columns Exist, Record Count Integrity, Present Identifiers, Primary Key Uniqueness, Date Format, Extraction Window, Record Volume) | `extract.py` |
| Transformation: cleaning, conversion, standardization, rejection, duplicates | `clean_table`, `transform_tables` | `transform.py` |
| Transformation validation | `validate_table` (V-02 to V-11) | `transform.py` |
| Loading preparation | `_rows`, `handover_problems` | `load.py` |
| Loading: insert / upsert | `load_table`, `load_once`, `load_tables` | `load.py` |
| Loading validation and error handling | `verify_table`, `run_load` | `load.py` |

## Test cases

| Suite | Test case | Test file | Tests |
|---|---|---|---|
| Extraction | 1 Successful Data Retrieval | `test_extraction_suite.py` | `test_tc1_*` |
| Extraction | 2 Data Completeness Validation | same | `test_tc2_*` |
| Extraction | 3 Data Consistency Validation | same | `test_tc3_*` |
| Extraction | 4 Successful Extraction with Valid Data | same | `test_tc4_*` |
| Extraction | 5 Empty Source Data Validation | same | `test_tc5_*` |
| Transformation | 1 to 6 | `test_transformation_suite.py` | `test_tc1_*` to `test_tc6_*` |
| Loading | 1 to 8 | `test_loading_suite.py` | `test_tc1_*` to `test_tc8_*` |

## Where the project's rules differ from the wording of the test cases

The tests follow the rules the ETL project already defines and do not invent new ones.

- **Completeness threshold (Extraction 2).** The project allows no missing identifier (`recorded_by`, `stock_id`), so the
  threshold is 0 rows: 0 passes and 1 of 100 fails. The other boundary is Record Volume, a warning below 50% of the recent
  average (49 warns, exactly 50 passes). In Transformation the boundary is the 5% rejection rate (exactly 5% passes, above warns).
- **Date in an ID field (Extraction 3).** Extraction does not type-check identifiers. It checks the date column
  (`Date Format`, `Extraction Window`), repeated records, and header names. A date where an identifier belongs is rejected by
  Transformation (rule S-02), tested in Transformation test case 5.
- **Academic years, subject codes, student IDs (Transformation 4).** This project's formats are block sizes (`CHB-6`),
  units (`pcs`), names, and phone numbers, so those are what the standardization tests use.
- **Existing / new record identification (Loading 2 and 3).** `load.py` leaves this to the database (`INSERT ... WHERE NOT EXISTS`
  or `ON CONFLICT`), so the tests check the statement sent and the counts the simulated database returns.
- **Data integrity (Loading 5).** Primary key, NOT NULL, CHECK, and foreign key rules are enforced by SQLite, so they cannot
  be run without a database. The tests cover what `load.py` itself does: missing columns, an incomplete handover, the foreign
  key check result, rows not found after the insert, and the row-count check. Constraint errors from the database are tested
  in test case 7 (rollback).
