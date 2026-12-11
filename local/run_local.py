"""Run the medallion pipeline locally with DuckDB.

The Fabric notebooks run the same SQL files with Spark. Running them here with
DuckDB lets the transforms be tested on a laptop in seconds.

    python local/run_local.py                    # ingest every landing file
    python local/run_local.py --through 2026-09-30   # ingest files up to a date
    python local/run_local.py --reset            # start from an empty lakehouse
"""
from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "landing"
SQL = ROOT / "sql"
DEFAULT_DB = ROOT / "local" / "lakehouse.duckdb"


def split_sql(path: Path) -> list[str]:
    lines = [ln for ln in path.read_text().splitlines() if not ln.lstrip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def connect(db: Path, reset: bool) -> duckdb.DuckDBPyConnection:
    if reset and db.exists():
        db.unlink()
    con = duckdb.connect(str(db))
    for schema in ("bronze", "silver", "gold", "ops"):
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    # Spark's DATEDIFF(end, start) -> DuckDB equivalent, so the SQL files stay portable
    con.execute("CREATE OR REPLACE MACRO datediff(end_date, start_date) AS date_diff('day', start_date, end_date)")
    con.execute("""CREATE TABLE IF NOT EXISTS ops.ingest_log (
        file_path VARCHAR, layer VARCHAR, rows_loaded BIGINT, ingested_at TIMESTAMP)""")
    return con


def ingest_bronze(con: duckdb.DuckDBPyConnection, through: str | None) -> int:
    """Append new WMS files to bronze.order_lines. Files already logged are skipped."""
    done = {r[0] for r in con.execute("SELECT file_path FROM ops.ingest_log").fetchall()}
    files = sorted(LANDING.glob("wms/order_lines/*/*.csv"))
    if through:
        files = [f for f in files if f.parent.name <= through]
    new = [f for f in files if str(f.relative_to(ROOT)) not in done]
    now = datetime.now().replace(microsecond=0)
    for f in new:
        rel = str(f.relative_to(ROOT))
        rel_sql = rel.replace("'", "''")
        src = f"read_csv('{f}', all_varchar = true, header = true)"
        if not con.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='bronze' AND table_name='order_lines'").fetchone()[0]:
            con.execute(f"CREATE TABLE bronze.order_lines AS SELECT *, '{rel_sql}' AS _source_file, TIMESTAMP '{now}' AS _ingested_at FROM {src} LIMIT 0")
        n = con.execute(f"INSERT INTO bronze.order_lines SELECT *, '{rel_sql}', TIMESTAMP '{now}' FROM {src}").fetchone()[0]
        con.execute("INSERT INTO ops.ingest_log VALUES (?, 'bronze', ?, ?)", [rel, n, now])

    # Masters are full snapshots: replace each run
    con.execute(f"""CREATE OR REPLACE TABLE bronze.item_master AS
        SELECT *, TIMESTAMP '{now}' AS _ingested_at
        FROM read_json('{LANDING / 'erp/item_master/item_master.json'}', format = 'array', columns = {{
            item_id: 'VARCHAR', description: 'VARCHAR', category: 'VARCHAR', unit_cost: 'VARCHAR',
            case_pack: 'VARCHAR', is_active: 'VARCHAR'}})""")
    con.execute(f"""CREATE OR REPLACE TABLE bronze.store_master AS
        SELECT *, TIMESTAMP '{now}' AS _ingested_at
        FROM read_csv('{LANDING / 'erp/store_master/store_master.csv'}', all_varchar = true, header = true)""")
    return len(new)


def run_layer(con: duckdb.DuckDBPyConnection, layer: str) -> None:
    for path in sorted((SQL / layer).glob("*.sql")):
        for stmt in split_sql(path):
            con.execute(stmt)


def run_dq(con: duckdb.DuckDBPyConnection) -> list[tuple]:
    results = []
    for stmt in split_sql(SQL / "dq" / "checks.sql"):
        rule, severity, failing = con.execute(stmt).fetchone()
        results.append((rule, severity, int(failing or 0)))
    return results


def main(db: Path = DEFAULT_DB, through: str | None = None, reset: bool = False, quiet: bool = False) -> list[tuple]:
    con = connect(db, reset)
    n_new = ingest_bronze(con, through)
    run_layer(con, "silver")
    run_layer(con, "gold")
    dq = run_dq(con)
    if not quiet:
        print(f"bronze: {n_new} new files ingested")
        for t in ("bronze.order_lines", "silver.order_lines", "gold.fact_order_line", "gold.agg_dc_daily"):
            print(f"  {t:<24} {con.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0]:>9,} rows")
        print("data quality:")
        for rule, sev, failing in dq:
            status = "PASS" if failing == 0 else ("FAIL" if sev == "error" else "WARN")
            print(f"  [{status}] {rule} ({failing})")
    con.close()
    if any(sev == "error" and failing > 0 for _, sev, failing in dq):
        raise SystemExit("data quality errors: pipeline stopped before publishing")
    return dq


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--through", help="ingest landing folders up to this date (YYYY-MM-DD)")
    p.add_argument("--reset", action="store_true")
    p.add_argument("--db", type=Path, default=DEFAULT_DB)
    a = p.parse_args()
    main(a.db, a.through, a.reset)
