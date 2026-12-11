-- Gold star schema for Power BI (Direct Lake) and the SQL endpoint.
CREATE OR REPLACE TABLE gold.dim_item AS
SELECT item_id, description, category, unit_cost, case_pack, is_active FROM silver.items;

CREATE OR REPLACE TABLE gold.dim_store AS
SELECT store_id, store_name, home_dc, store_type FROM silver.stores;

CREATE OR REPLACE TABLE gold.dim_dc AS
SELECT DISTINCT dc_code FROM silver.order_lines WHERE reject_reason IS NULL;

CREATE OR REPLACE TABLE gold.fact_order_line AS
SELECT
    l.line_id, l.order_id, l.dc_code, l.store_id, l.item_id,
    l.order_date, l.ship_date,
    l.qty_ordered, l.qty_shipped,
    CAST(l.qty_shipped * i.unit_cost AS DECIMAL(14, 2))      AS ext_cost,
    DATEDIFF(l.ship_date, l.order_date)                       AS days_to_ship,
    l.qty_shipped < l.qty_ordered AND NOT l.is_return         AS is_short,
    l.is_return,
    l.had_restatement
FROM silver.order_lines l
JOIN silver.items i ON i.item_id = l.item_id
WHERE l.reject_reason IS NULL;

CREATE OR REPLACE TABLE gold.agg_dc_daily AS
SELECT
    dc_code,
    ship_date,
    COUNT(DISTINCT order_id)                                                         AS orders,
    COUNT(*)                                                                         AS lines,
    SUM(CASE WHEN is_return THEN 0 ELSE qty_shipped END)                             AS units_shipped,
    SUM(CASE WHEN is_return THEN -qty_shipped ELSE 0 END)                            AS units_returned,
    ROUND(1.0 * SUM(CASE WHEN NOT is_return AND NOT is_short THEN 1 ELSE 0 END)
          / NULLIF(SUM(CASE WHEN NOT is_return THEN 1 ELSE 0 END), 0), 4)            AS line_fill_rate,
    ROUND(1.0 * SUM(CASE WHEN days_to_ship <= 1 THEN 1 ELSE 0 END) / COUNT(*), 4)    AS ship_within_1_day,
    CAST(SUM(ext_cost) AS DECIMAL(16, 2))                                            AS ext_cost
FROM gold.fact_order_line
GROUP BY dc_code, ship_date;
