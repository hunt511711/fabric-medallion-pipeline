-- Silver order lines: typed, standardized, de-duplicated, latest version of each line.
-- Portable SQL: runs as Spark SQL in a Fabric notebook and in DuckDB for local tests.
CREATE OR REPLACE TABLE silver.order_lines AS
WITH typed AS (
    SELECT
        TRIM(line_id)                                   AS line_id,
        TRIM(order_id)                                  AS order_id,
        UPPER(TRIM(dc_code))                            AS dc_code,
        TRIM(store_id)                                  AS store_id,
        TRIM(item_id)                                   AS item_id,
        CASE
            WHEN order_date LIKE '__/__/____'
                THEN CAST(SUBSTR(order_date, 7, 4) || '-' || SUBSTR(order_date, 1, 2) || '-' || SUBSTR(order_date, 4, 2) AS DATE)
            ELSE TRY_CAST(order_date AS DATE)
        END                                             AS order_date,
        TRY_CAST(ship_date AS DATE)                     AS ship_date,
        TRY_CAST(qty_ordered AS INT)                    AS qty_ordered,
        TRY_CAST(qty_shipped AS INT)                    AS qty_shipped,
        TRY_CAST(extract_ts AS TIMESTAMP)               AS extract_ts,
        _source_file,
        _ingested_at
    FROM bronze.order_lines
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY line_id ORDER BY extract_ts DESC, _source_file DESC) AS rn,
           COUNT(*)     OVER (PARTITION BY line_id)                                              AS versions
    FROM typed
)
SELECT
    r.line_id, r.order_id, r.dc_code, r.store_id, r.item_id, r.order_date, r.ship_date,
    r.qty_ordered, r.qty_shipped,
    r.qty_shipped < 0                                   AS is_return,
    r.versions > 1                                      AS had_restatement,
    r.extract_ts, r._source_file,
    CASE
        WHEN r.qty_ordered IS NULL  THEN 'missing qty_ordered'
        WHEN i.item_id IS NULL      THEN 'item not in master'
        WHEN r.order_date IS NULL   THEN 'bad order_date'
        WHEN r.dc_code NOT LIKE 'DC__' THEN 'bad dc_code'
    END                                                 AS reject_reason
FROM ranked r
LEFT JOIN silver.items i ON i.item_id = r.item_id
WHERE r.rn = 1;
