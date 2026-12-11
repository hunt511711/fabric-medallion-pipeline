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

# # Silver transform
# Types, standardizes and de-duplicates bronze data. The newest extract of each line wins,
# so WMS correction files replace the original line. Rows that fail a rule are kept with a
# `reject_reason` instead of being dropped, so nothing disappears silently.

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

run_sql_file(f"{SQL_ROOT}/silver/00_items_stores.sql")
run_sql_file(f"{SQL_ROOT}/silver/01_order_lines.sql")
display(spark.sql("""SELECT COALESCE(reject_reason, 'valid') AS status, COUNT(*) AS lines
                     FROM silver.order_lines GROUP BY 1 ORDER BY 2 DESC"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
