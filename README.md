# Fabric Medallion Pipeline

A Microsoft Fabric lakehouse template that turns messy daily warehouse extracts into a clean star schema: bronze, silver and gold layers, a data quality gate, and a scheduled pipeline. The transforms run in Fabric with Spark and on a laptop with DuckDB, so every rule is tested before it ships.

![What the silver layer fixed](images/silver_fixes.png)

> **All data is synthetic.** `generator/generate_raw.py` produces 60 days of made-up WMS and ERP extracts for six distribution centers. No real company data is used.

## The problem

Operational extracts are never clean. In this dataset, as in real life:

- some daily files are **sent twice**, which doubles every line if you just append them
- weekly **correction files restate** earlier lines after an inventory audit
- DC codes arrive as `DC01`, `dc01` and ` DC01`
- dates come in **two formats**
- some lines reference **items that aren't in the item master**, or have **no quantity**
- returns come through the outbound feed as **negative quantities**

A report built straight on those files overstates volume and quietly drops rows. This pipeline fixes each issue in one place, keeps rejected rows visible, and stops the run if the numbers don't reconcile.

## Architecture

```mermaid
flowchart LR
    subgraph Landing["Files/landing"]
        W[WMS order lines<br/>daily CSV per DC]
        E[ERP item and store<br/>masters]
    end
    subgraph Lakehouse["LH_SupplyChain (Delta)"]
        B[(bronze<br/>raw strings +<br/>source file)]
        S[(silver<br/>typed, deduped,<br/>latest version,<br/>reject_reason)]
        G[(gold<br/>star schema +<br/>daily DC aggregate)]
        O[(ops<br/>ingest_log,<br/>dq_results)]
    end
    WH[Fabric Warehouse<br/>rpt views +<br/>month-end snapshot]
    PBI[Power BI<br/>Direct Lake]
    W --> B
    E --> B
    B --> S --> G
    G --> WH
    G --> PBI
    B -.-> O
    G -.-> O
```

**pl_daily_medallion** runs four notebooks in order: bronze ingest, silver transform, gold publish, data quality gate. If the gate finds an error, a Fail activity stops the run and the alert names the run date.

| Layer | What happens | Design choice |
|---|---|---|
| Bronze | Append new files as raw strings with `_source_file` and `_ingested_at` | Files are logged in `ops.ingest_log`, so a rerun ingests nothing twice |
| Silver | Trim, upper-case, parse both date formats, cast types, keep the newest version of each line | `ROW_NUMBER()` over `extract_ts` makes corrections win and removes resent duplicates |
| Silver | Flag rows that fail a rule with `reject_reason` | Bad rows are quarantined, not deleted, so they can be counted and fixed at the source |
| Gold | Star schema (`fact_order_line`, `dim_item`, `dim_store`, `dim_dc`) and `agg_dc_daily` | Built for Direct Lake, `OPTIMIZE` compacts files after each run |
| DQ gate | Unique keys, no null keys, gold reconciles to silver, ship date after order date, reject rate | `error` rules fail the pipeline, `warn` rules are logged |

## Results on the synthetic data

| Layer | Rows |
|---|---:|
| bronze.order_lines | 97,352 |
| silver.order_lines | 92,635 |
| gold.fact_order_line | 89,958 |

Bronze holds 5% more rows than really exist. Without the silver layer every report built on it would overstate lines shipped by that much. The reject rate (2.9%) trips the warning rule, which is intended: 20 item IDs in the extracts are missing from the item master. Full numbers: [docs/run_report.md](docs/run_report.md).

## One set of SQL, two engines

The silver, gold and data quality logic lives in plain `.sql` files under [sql/](sql/). In Fabric, the notebooks read those files and run them with `spark.sql`. Locally, `local/run_local.py` runs the very same files with DuckDB. The SQL sticks to the subset both engines share (`TRY_CAST`, window functions, `CREATE OR REPLACE TABLE ... AS`), and one small DuckDB macro maps Spark's `DATEDIFF(end, start)`.

That means the transforms are unit tested without a Spark cluster:

```text
tests/test_pipeline.py
  test_incremental_runs_match_one_full_run   three partial loads = one full load
  test_rerun_ingests_nothing_new             reruns are idempotent
  test_resent_files_do_not_double_count
  test_corrections_win_over_original
  test_dc_codes_and_dates_standardized
  test_bad_rows_are_quarantined_not_dropped
```

## Run it locally

```bash
pip install -r requirements.txt
python generator/generate_raw.py               # writes landing/ (seeded)
python local/run_local.py --reset --through 2026-09-30
python local/run_local.py                      # second run picks up only new files
python local/make_report.py                    # docs/run_report.md and the chart
pytest -q
```

## Deploy to Fabric

1. Create a workspace with a lakehouse named `LH_SupplyChain` (schemas enabled) and connect the workspace to this repo with Fabric Git integration. The `fabric/` folder uses the Git integration format, so the notebooks and the pipeline appear as items.
2. Upload `landing/` to `Files/landing` and `sql/` to `Files/sql` in the lakehouse.
3. Attach `LH_SupplyChain` as the default lakehouse of each notebook, and point the pipeline's notebook activities at your notebook IDs. The IDs in the repo are placeholders.
4. Run `pl_daily_medallion`, then schedule it daily.
5. Optional: create a Warehouse and run the scripts in `fabric/warehouse/` for reporting views and a month-end KPI snapshot procedure.

## Repository layout

```
generator/   synthetic WMS and ERP extract generator
landing/     generated landing files (CSV and JSON)
sql/         silver, gold and data quality SQL shared by Spark and DuckDB
fabric/      notebooks and pipeline in Fabric Git format, warehouse T-SQL
local/       DuckDB runner and report
tests/       pytest suite
docs/        run report
```

## Skills shown

Microsoft Fabric lakehouse and warehouse design, medallion architecture, PySpark and Spark SQL, Delta tables, incremental and idempotent loads, data quality gates, Fabric pipelines and Git integration, T-SQL, DuckDB, automated testing.

## License

MIT
