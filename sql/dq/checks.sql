-- Data quality checks. Each query returns rule, severity and failing_rows.
-- The pipeline fails on any 'error' rule with failing_rows > 0 and logs 'warn' rules.
SELECT 'silver.order_lines unique line_id' AS rule, 'error' AS severity,
       COUNT(*) - COUNT(DISTINCT line_id) AS failing_rows
FROM silver.order_lines;

SELECT 'gold.fact_order_line no null keys' AS rule, 'error' AS severity,
       SUM(CASE WHEN line_id IS NULL OR dc_code IS NULL OR item_id IS NULL OR ship_date IS NULL THEN 1 ELSE 0 END) AS failing_rows
FROM gold.fact_order_line;

SELECT 'gold lines reconcile to valid silver lines' AS rule, 'error' AS severity,
       ABS((SELECT COUNT(*) FROM gold.fact_order_line)
         - (SELECT COUNT(*) FROM silver.order_lines WHERE reject_reason IS NULL)) AS failing_rows;

SELECT 'ship_date not before order_date' AS rule, 'error' AS severity,
       SUM(CASE WHEN days_to_ship < 0 THEN 1 ELSE 0 END) AS failing_rows
FROM gold.fact_order_line;

SELECT 'rejected lines under 2% of silver' AS rule, 'warn' AS severity,
       CASE WHEN 1.0 * SUM(CASE WHEN reject_reason IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*) > 0.02
            THEN SUM(CASE WHEN reject_reason IS NOT NULL THEN 1 ELSE 0 END) ELSE 0 END AS failing_rows
FROM silver.order_lines;
