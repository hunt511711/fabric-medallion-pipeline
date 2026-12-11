-- Fabric Warehouse (T-SQL). Reporting layer over the lakehouse gold tables through
-- cross-database queries on the SQL analytics endpoint. Lakehouse name: LH_SupplyChain.

CREATE SCHEMA rpt;
GO

CREATE OR ALTER VIEW rpt.v_dc_weekly AS
SELECT
    f.dc_code,
    DATEADD(DAY, -((DATEPART(WEEKDAY, f.ship_date) + @@DATEFIRST - 1) % 7), f.ship_date) AS week_start,
    COUNT(DISTINCT f.order_id)                                         AS orders,
    COUNT_BIG(*)                                                       AS lines,
    SUM(CASE WHEN f.is_return = 0 THEN f.qty_shipped ELSE 0 END)       AS units_shipped,
    CAST(AVG(CASE WHEN f.is_return = 0 THEN CASE WHEN f.is_short = 0 THEN 1.0 ELSE 0.0 END END) AS DECIMAL(6, 4)) AS line_fill_rate,
    CAST(AVG(CASE WHEN f.days_to_ship <= 1 THEN 1.0 ELSE 0.0 END) AS DECIMAL(6, 4))                            AS ship_within_1_day,
    SUM(f.ext_cost)                                                    AS ext_cost
FROM LH_SupplyChain.gold.fact_order_line AS f
GROUP BY f.dc_code,
         DATEADD(DAY, -((DATEPART(WEEKDAY, f.ship_date) + @@DATEFIRST - 1) % 7), f.ship_date);
GO

CREATE OR ALTER VIEW rpt.v_category_short_ships AS
SELECT
    i.category,
    f.dc_code,
    COUNT_BIG(*)                                                           AS lines,
    SUM(CASE WHEN f.is_short = 1 THEN 1 ELSE 0 END)                        AS short_lines,
    SUM(CASE WHEN f.is_short = 1 THEN f.qty_ordered - f.qty_shipped ELSE 0 END) AS units_short
FROM LH_SupplyChain.gold.fact_order_line AS f
JOIN LH_SupplyChain.gold.dim_item        AS i ON i.item_id = f.item_id
GROUP BY i.category, f.dc_code;
GO
