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

# # Gold publish
# Builds the star schema and the daily DC aggregate used by Power BI in Direct Lake mode.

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

run_sql_file(f"{SQL_ROOT}/gold/01_star_schema.sql")
for t in ["gold.fact_order_line", "gold.agg_dc_daily"]:
    spark.sql(f"OPTIMIZE {t}")   # compact small files for faster Direct Lake reads

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
