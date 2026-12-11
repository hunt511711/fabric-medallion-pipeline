"""Tests for the medallion transforms, run against DuckDB.

    pytest -q
"""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "local"))
import run_local  # noqa: E402


@pytest.fixture(scope="module")
def full(tmp_path_factory):
    db = tmp_path_factory.mktemp("full") / "lh.duckdb"
    run_local.main(db, reset=True, quiet=True)
    return duckdb.connect(str(db), read_only=True)


@pytest.fixture(scope="module")
def incremental(tmp_path_factory):
    db = tmp_path_factory.mktemp("inc") / "lh.duckdb"
    run_local.main(db, through="2026-09-15", reset=True, quiet=True)
    run_local.main(db, through="2026-10-10", quiet=True)
    run_local.main(db, quiet=True)
    return duckdb.connect(str(db), read_only=True)


def scalar(con, sql):
    return con.execute(sql).fetchone()[0]


def test_incremental_runs_match_one_full_run(full, incremental):
    q = "SELECT COUNT(*), SUM(qty_shipped), SUM(ext_cost) FROM gold.fact_order_line"
    assert full.execute(q).fetchone() == incremental.execute(q).fetchone()


def test_rerun_ingests_nothing_new(tmp_path):
    db = tmp_path / "lh.duckdb"
    run_local.main(db, reset=True, quiet=True)
    before = duckdb.connect(str(db), read_only=True)
    n = scalar(before, "SELECT COUNT(*) FROM bronze.order_lines")
    before.close()
    run_local.main(db, quiet=True)
    after = duckdb.connect(str(db), read_only=True)
    assert scalar(after, "SELECT COUNT(*) FROM bronze.order_lines") == n


def test_resent_files_do_not_double_count(full):
    assert scalar(full, "SELECT COUNT(*) - COUNT(DISTINCT line_id) FROM silver.order_lines") == 0
    resent = scalar(full, "SELECT COUNT(*) FROM bronze.order_lines WHERE _source_file LIKE '%resend%'")
    assert resent > 0


def test_corrections_win_over_original(full):
    row = full.execute("""
        SELECT s.qty_shipped, s.extract_ts, MIN(TRY_CAST(b.qty_shipped AS INT)) AS min_bronze,
               MAX(TRY_CAST(b.qty_shipped AS INT)) AS max_bronze
        FROM silver.order_lines s
        JOIN bronze.order_lines b ON b.line_id = s.line_id
        WHERE s.had_restatement AND s._source_file LIKE '%corrections%'
        GROUP BY s.line_id, s.qty_shipped, s.extract_ts
        LIMIT 1""").fetchone()
    assert row is not None
    qty, ts, lo, hi = row
    assert qty == lo and lo < hi  # correction lowered the shipped quantity


def test_dc_codes_and_dates_standardized(full):
    assert scalar(full, "SELECT COUNT(*) FROM gold.fact_order_line WHERE dc_code <> UPPER(TRIM(dc_code))") == 0
    assert scalar(full, "SELECT COUNT(DISTINCT dc_code) FROM gold.fact_order_line") == 6
    assert scalar(full, "SELECT COUNT(*) FROM gold.fact_order_line WHERE order_date IS NULL") == 0


def test_bad_rows_are_quarantined_not_dropped(full):
    reasons = dict(full.execute(
        "SELECT reject_reason, COUNT(*) FROM silver.order_lines WHERE reject_reason IS NOT NULL GROUP BY 1").fetchall())
    assert set(reasons) == {"missing qty_ordered", "item not in master"}
    valid = scalar(full, "SELECT COUNT(*) FROM silver.order_lines WHERE reject_reason IS NULL")
    assert valid == scalar(full, "SELECT COUNT(*) FROM gold.fact_order_line")
