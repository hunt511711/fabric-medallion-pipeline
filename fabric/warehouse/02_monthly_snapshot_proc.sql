-- Month-end KPI snapshot. Re-running a month replaces that month only, so the
-- procedure is safe to run again after late corrections land.

CREATE TABLE rpt.kpi_monthly_snapshot (
    snapshot_month     DATE          NOT NULL,
    dc_code            VARCHAR(10)   NOT NULL,
    orders             INT           NOT NULL,
    lines              BIGINT        NOT NULL,
    units_shipped      BIGINT        NOT NULL,
    line_fill_rate     DECIMAL(6, 4) NULL,
    ship_within_1_day  DECIMAL(6, 4) NULL,
    ext_cost           DECIMAL(16, 2) NULL,
    loaded_at          DATETIME2(0)  NOT NULL
);
GO

CREATE OR ALTER PROCEDURE rpt.usp_snapshot_month @month DATE
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @start DATE = DATEFROMPARTS(YEAR(@month), MONTH(@month), 1);
    DECLARE @end   DATE = DATEADD(MONTH, 1, @start);

    BEGIN TRANSACTION;
        DELETE FROM rpt.kpi_monthly_snapshot WHERE snapshot_month = @start;

        INSERT INTO rpt.kpi_monthly_snapshot
        SELECT
            @start,
            f.dc_code,
            COUNT(DISTINCT f.order_id),
            COUNT_BIG(*),
            SUM(CASE WHEN f.is_return = 0 THEN f.qty_shipped ELSE 0 END),
            CAST(AVG(CASE WHEN f.is_return = 0 THEN CASE WHEN f.is_short = 0 THEN 1.0 ELSE 0.0 END END) AS DECIMAL(6, 4)),
            CAST(AVG(CASE WHEN f.days_to_ship <= 1 THEN 1.0 ELSE 0.0 END) AS DECIMAL(6, 4)),
            SUM(f.ext_cost),
            SYSUTCDATETIME()
        FROM LH_SupplyChain.gold.fact_order_line AS f
        WHERE f.ship_date >= @start AND f.ship_date < @end
        GROUP BY f.dc_code;
    COMMIT TRANSACTION;
END;
GO

-- EXEC rpt.usp_snapshot_month @month = '2026-09-01';
