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

# # Bronze ingest
# Appends new WMS order-line files from `Files/landing` to `bronze.order_lines` as raw strings,
# with the source file and load time. Files already in `ops.ingest_log` are skipped, so reruns are safe.
# ERP masters are full snapshots and are replaced on each run.

# PARAMETERS ********************

run_date = ""  # YYYY-MM-DD; empty means "everything landed so far"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime
from pyspark.sql import functions as F

LANDING = "Files/landing"
for schema in ("bronze", "silver", "gold", "ops"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
spark.sql("""CREATE TABLE IF NOT EXISTS ops.ingest_log
             (file_path STRING, layer STRING, rows_loaded BIGINT, ingested_at TIMESTAMP) USING DELTA""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Find landing files not yet ingested
day_folders = [f for f in notebookutils.fs.ls(f"{LANDING}/wms/order_lines") if f.isDir]
if run_date:
    day_folders = [f for f in day_folders if f.name.rstrip("/") <= run_date]
files = [f.path for d in day_folders for f in notebookutils.fs.ls(d.path) if f.name.endswith(".csv")]
done = {r.file_path for r in spark.table("ops.ingest_log").select("file_path").collect()}
new_files = [p for p in files if p not in done]
print(f"{len(new_files)} new files")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

now = datetime.utcnow()
if new_files:
    df = (spark.read.option("header", True).option("inferSchema", False).csv(new_files)
          .withColumn("_source_file", F.input_file_name())
          .withColumn("_ingested_at", F.lit(now)))
    df.write.mode("append").option("mergeSchema", True).saveAsTable("bronze.order_lines")
    log = (df.groupBy("_source_file").count()
             .select(F.col("_source_file").alias("file_path"), F.lit("bronze").alias("layer"),
                     F.col("count").alias("rows_loaded"), F.lit(now).alias("ingested_at")))
    log.write.mode("append").saveAsTable("ops.ingest_log")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Masters: full snapshot, replace
items = (spark.read.option("multiLine", True).json(f"{LANDING}/erp/item_master/item_master.json")
         .selectExpr(*[f"CAST({c} AS STRING) AS {c}" for c in
                       ["item_id", "description", "category", "unit_cost", "case_pack", "is_active"]])
         .withColumn("_ingested_at", F.lit(now)))
items.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("bronze.item_master")

stores = (spark.read.option("header", True).csv(f"{LANDING}/erp/store_master/store_master.csv")
          .withColumn("_ingested_at", F.lit(now)))
stores.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("bronze.store_master")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
