-- Reporting views on top of the star schema.

IF SCHEMA_ID('rpt') IS NULL EXEC ('CREATE SCHEMA rpt');
GO

-- Monthly sales with month-over-month growth
CREATE OR ALTER VIEW rpt.v_monthly_sales
AS
WITH monthly AS (
    SELECT d.year,
           d.month,
           COUNT(*)                     AS orders,
           SUM(f.order_revenue)         AS revenue,
           SUM(f.units)                 AS units
    FROM dw.fact_order f
    JOIN dw.dim_date d ON d.date_key = f.order_date_key
    WHERE f.status <> 'cancelled'
    GROUP BY d.year, d.month
)
SELECT year,
       month,
       orders,
       revenue,
       units,
       CAST(revenue / NULLIF(orders, 0) AS DECIMAL(10,2)) AS avg_order_value,
       CAST(100.0 * (revenue - LAG(revenue) OVER (ORDER BY year, month))
            / NULLIF(LAG(revenue) OVER (ORDER BY year, month), 0) AS DECIMAL(6,1)) AS revenue_mom_pct
FROM monthly;
GO

-- How fast orders ship, and how many get cancelled, by month
CREATE OR ALTER VIEW rpt.v_fulfillment
AS
SELECT DISTINCT
       d.year,
       d.month,
       COUNT(*) OVER (PARTITION BY d.year, d.month) AS orders,
       SUM(CASE WHEN f.status = 'cancelled' THEN 1 ELSE 0 END) OVER (PARTITION BY d.year, d.month) AS cancelled,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.days_to_ship) OVER (PARTITION BY d.year, d.month)
           AS median_days_to_ship,
       PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY f.days_to_ship) OVER (PARTITION BY d.year, d.month)
           AS p90_days_to_ship
FROM dw.fact_order f
JOIN dw.dim_date d ON d.date_key = f.order_date_key;
GO

-- Every price change the warehouse has seen (SCD2 versions of dim_product), with units sold
-- per day under the old price and under the new one.
CREATE OR ALTER VIEW rpt.v_price_changes
AS
WITH as_of AS (
    SELECT MAX(ordered_at) AS last_order FROM dw.fact_order
),
versions AS (
    SELECT p.product_id,
           p.product_key,
           p.product_name,
           p.list_price,
           p.valid_from,
           p.valid_to,
           LAG(p.product_key) OVER (PARTITION BY p.product_id ORDER BY p.valid_from) AS previous_key
    FROM dw.dim_product p
),
rates AS (
    SELECT v.product_key,
           CAST(ISNULL(SUM(l.quantity), 0) * 1.0
                / NULLIF(DATEDIFF(DAY, v.valid_from, LEAST(v.valid_to, a.last_order)), 0) AS DECIMAL(8,2))
               AS units_per_day
    FROM versions v
    CROSS JOIN as_of a
    LEFT JOIN dw.fact_order_line l ON l.product_key = v.product_key
    GROUP BY v.product_key, v.valid_from, v.valid_to, a.last_order
)
SELECT v.product_name,
       v.valid_from                AS changed_at,
       pv.list_price               AS old_price,
       v.list_price                AS new_price,
       CAST(100.0 * (v.list_price - pv.list_price) / pv.list_price AS DECIMAL(5,1)) AS price_change_pct,
       pr.units_per_day            AS units_per_day_before,
       r.units_per_day             AS units_per_day_after
FROM versions v
JOIN versions pv ON pv.product_key = v.previous_key
JOIN rates r     ON r.product_key = v.product_key
JOIN rates pr    ON pr.product_key = pv.product_key;
GO
