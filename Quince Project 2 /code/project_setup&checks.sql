CREATE CATALOG IF NOT EXISTS quince_m2c;

CREATE SCHEMA IF NOT EXISTS quince_m2c.bronze;

CREATE SCHEMA IF NOT EXISTS quince_m2c.silver;

CREATE SCHEMA IF NOT EXISTS quince_m2c.gold;

CREATE VOLUME IF NOT EXISTS workspace.default.quince_m2c_raw;

LIST '/Volumes/workspace/default/quince_m2c_raw/orders/';

SHOW TABLES IN quince_m2c.bronze;

-- Check records counts:


SELECT 'orders' AS table_name,
       COUNT(*) AS total_records
FROM quince_m2c.bronze.orders

UNION ALL

SELECT 'order_events', COUNT(*)
FROM quince_m2c.bronze.order_events

UNION ALL

SELECT 'factories', COUNT(*)
FROM quince_m2c.bronze.factories

UNION ALL

SELECT 'factory_capacity', COUNT(*)
FROM quince_m2c.bronze.factory_capacity

UNION ALL

SELECT 'raw_materials', COUNT(*)
FROM quince_m2c.bronze.raw_materials

UNION ALL

SELECT 'factory_production', COUNT(*)
FROM quince_m2c.bronze.factory_production

UNION ALL

SELECT 'shipments', COUNT(*)
FROM quince_m2c.bronze.shipments

UNION ALL

SELECT 'customs_tariffs', COUNT(*)
FROM quince_m2c.bronze.customs_tariffs

UNION ALL

SELECT 'freight_rates', COUNT(*)
FROM quince_m2c.bronze.freight_rates

UNION ALL

SELECT 'returns', COUNT(*)
FROM quince_m2c.bronze.returns

UNION ALL

SELECT 'payments', COUNT(*)
FROM quince_m2c.bronze.payments;


SELECT *
FROM quince_m2c.bronze.orders
LIMIT 10;

SELECT *
FROM quince_m2c.bronze.order_events
ORDER BY event_ts
LIMIT 20;

SELECT *
FROM quince_m2c.bronze.factory_capacity
LIMIT 10;

SHOW TABLES IN quince_m2c.silver;

-- silver row counts

SELECT 'orders' AS table_name, COUNT(*) AS total_records
FROM quince_m2c.silver.orders

UNION ALL
SELECT 'order_events', COUNT(*)
FROM quince_m2c.silver.order_events

UNION ALL
SELECT 'factories', COUNT(*)
FROM quince_m2c.silver.factories

UNION ALL
SELECT 'factory_capacity', COUNT(*)
FROM quince_m2c.silver.factory_capacity

UNION ALL
SELECT 'raw_materials', COUNT(*)
FROM quince_m2c.silver.raw_materials

UNION ALL
SELECT 'factory_production', COUNT(*)
FROM quince_m2c.silver.factory_production

UNION ALL
SELECT 'shipments', COUNT(*)
FROM quince_m2c.silver.shipments

UNION ALL
SELECT 'customs_tariffs', COUNT(*)
FROM quince_m2c.silver.customs_tariffs

UNION ALL
SELECT 'freight_rates', COUNT(*)
FROM quince_m2c.silver.freight_rates

UNION ALL
SELECT 'returns', COUNT(*)
FROM quince_m2c.silver.returns

UNION ALL
SELECT 'payments', COUNT(*)
FROM quince_m2c.silver.payments;

-- Perform Silver data-quality checks
-- Check 1 — Invalid orders:

SELECT *
FROM quince_m2c.silver.orders
WHERE order_id IS NULL
   OR order_ts IS NULL
   OR quantity IS NULL
   OR quantity <= 0
   OR unit_selling_price_usd IS NULL
   OR unit_selling_price_usd < 0
   OR discount_pct NOT BETWEEN 0 AND 100;

-- Check 2 — Duplicate order IDs

SELECT
    order_id,
    COUNT(*) AS record_count
FROM quince_m2c.silver.orders
GROUP BY order_id
HAVING COUNT(*) > 1;

-- Check 3 — Invalid shipments
SELECT *
FROM quince_m2c.silver.shipments
WHERE shipment_id IS NULL
   OR order_id IS NULL
   OR dispatch_ts IS NULL
   OR (delivery_ts IS NOT NULL
       AND delivery_ts < dispatch_ts)
   OR freight_cost_usd < 0;

-- Check 4 — Production quality:
SELECT *
FROM quince_m2c.silver.factory_production
WHERE planned_units < 0
   OR produced_units < 0
   OR defect_units < 0
   OR defect_units > produced_units;

-- Check 5 — Referential integrity:
SELECT s.*
FROM quince_m2c.silver.shipments s
LEFT ANTI JOIN quince_m2c.silver.orders o
    ON s.order_id = o.order_id;

--  Every payment should also reference an order:
SELECT p.*
FROM quince_m2c.silver.payments p
LEFT ANTI JOIN quince_m2c.silver.orders o
    ON p.order_id = o.order_id;

SHOW TABLES IN quince_m2c.gold;

-- Validate the business metrics

SELECT
    SUM(net_sales_usd) AS total_net_sales,
    SUM(contribution_profit_usd) AS total_contribution_profit,

    CASE
        WHEN SUM(net_sales_usd) > 0
        THEN SUM(contribution_profit_usd)
            * 100.0 / SUM(net_sales_usd)
        ELSE 0
    END AS overall_margin_pct,

    SUM(total_freight_cost_usd) AS total_freight,

    SUM(estimated_customs_duty_usd) AS total_duty,

    SUM(return_refund_amount_usd) AS total_refunds

FROM quince_m2c.gold.fact_order_economics;

-- Factory performance ranking:
SELECT
    factory_id,
    factory_name,
    country,
    total_orders,
    avg_delivery_days,
    defect_rate_pct,
    on_time_delivery_rate_pct

FROM quince_m2c.gold.agg_factory_performance

ORDER BY
    on_time_delivery_rate_pct DESC,
    defect_rate_pct ASC;

-- Product profitability ranking:
SELECT
    sku,
    product_name,
    total_units_sold,
    net_sales,
    contribution_profit,
    contribution_margin_pct

FROM quince_m2c.gold.agg_sku_profitability

ORDER BY contribution_profit DESC;

-- Logistics costs by country:
SELECT
    destination_country,
    total_orders,
    total_freight_cost,
    total_customs_duty,
    avg_delivery_days,
    on_time_delivery_rate_pct

FROM quince_m2c.gold.agg_country_logistics

ORDER BY total_freight_cost DESC;


--  Checking Gold tables again:
SELECT *
FROM quince_m2c.gold.fact_order_economics
LIMIT 10;

SELECT *
FROM quince_m2c.gold.agg_finance_monthly
ORDER BY posting_month;

SELECT *
FROM quince_m2c.gold.agg_factory_performance;
