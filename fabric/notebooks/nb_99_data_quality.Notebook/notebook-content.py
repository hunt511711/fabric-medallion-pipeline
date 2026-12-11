# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "LH_SupplyChain",
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Data quality gate
# Runs `sql/dq/checks.sql`. Any failing rule with severity `error` raises, which fails the
# pipeline run before anyone sees bad numbers. Every result is logged to `ops.dq_results`.

# CELL ********************

from pathlib import Path

SQL_ROOT = "/lakehouse/default/Files/sql"   # repo's sql/ folder, deployed to the lakehouse Files area


def run_sql_file(path: str) -> None:
    """Run every statement in a .sql file. The same files run in DuckDB for local tests."""
    text = "\n".join(ln for ln in Path(path).read_text().splitlines() if not ln.lstrip().startswith("--"))
    for stmt in (s.strip() for s in text.split(";")):
        if stmt:
            spark.sql(stmt)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime

text = "\n".join(ln for ln in Path(f"{SQL_ROOT}/dq/checks.sql").read_text().splitlines()
                 if not ln.lstrip().startswith("--"))
rows = []
for stmt in (s.strip() for s in text.split(";") if s.strip()):
    r = spark.sql(stmt).collect()[0]
    rows.append((r["rule"], r["severity"], int(r["failing_rows"] or 0), datetime.utcnow()))

results = spark.createDataFrame(rows, "rule STRING, severity STRING, failing_rows BIGINT, checked_at TIMESTAMP")
results.write.mode("append").saveAsTable("ops.dq_results")
display(results)

errors = [r for r in rows if r[1] == "error" and r[2] > 0]
if errors:
    raise Exception(f"Data quality errors: {errors}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
