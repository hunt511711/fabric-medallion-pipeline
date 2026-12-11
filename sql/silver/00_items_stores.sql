-- Silver masters: trimmed, typed, one row per key.
CREATE OR REPLACE TABLE silver.items AS
SELECT item_id, description, category, unit_cost, case_pack, is_active
FROM (
    SELECT TRIM(item_id)                    AS item_id,
           TRIM(description)                AS description,
           TRIM(category)                   AS category,
           TRY_CAST(unit_cost AS DECIMAL(10, 2)) AS unit_cost,
           TRY_CAST(case_pack AS INT)       AS case_pack,
           LOWER(CAST(is_active AS STRING)) = 'true' AS is_active,
           ROW_NUMBER() OVER (PARTITION BY TRIM(item_id) ORDER BY _ingested_at DESC) AS rn
    FROM bronze.item_master
) t
WHERE rn = 1;

CREATE OR REPLACE TABLE silver.stores AS
SELECT store_id, store_name, home_dc, store_type
FROM (
    SELECT TRIM(store_id)          AS store_id,
           TRIM(store_name)        AS store_name,
           UPPER(TRIM(home_dc))    AS home_dc,
           TRIM(store_type)        AS store_type,
           ROW_NUMBER() OVER (PARTITION BY TRIM(store_id) ORDER BY _ingested_at DESC) AS rn
    FROM bronze.store_master
) t
WHERE rn = 1;
