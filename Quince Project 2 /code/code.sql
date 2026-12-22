
-- ============================================================
-- QUINCE M2C LAKEHOUSE
-- BRONZE INGESTION
-- Lakeflow Declarative Pipelines
-- ============================================================

-- ------------------------------------------------------------
-- 1. CUSTOMER ORDERS
-- Source: Storefront
-- Ingestion: Batch
-- Grain: One row per order
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.orders
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/orders/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 2. ORDER EVENTS
-- Source: Storefront Webhooks
-- Ingestion: Streaming
-- Grain: One row per event
-- ------------------------------------------------------------

CREATE OR REFRESH STREAMING TABLE
quince_m2c.bronze.order_events
AS
SELECT *
FROM STREAM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/order_events/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 3. FACTORIES
-- Source: Supplier ERP
-- Ingestion: Batch
-- Grain: One row per factory
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.factories
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/factories/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 4. FACTORY CAPACITY
-- Source: Factory Planning System
-- Ingestion: Batch
-- Grain: Factory + SKU + Date
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.factory_capacity
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/factory_capacity/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 5. RAW MATERIALS
-- Source: Procurement ERP
-- Ingestion: Batch
-- Grain: One row per SKU
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.raw_materials
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/raw_materials/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 6. FACTORY PRODUCTION
-- Source: Manufacturing ERP
-- Ingestion: Batch
-- Grain: One row per production run
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.factory_production
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/factory_production/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 7. SHIPMENTS
-- Source: Carrier / 3PL
-- Ingestion: Batch in initial simulation
-- Grain: One row per shipment
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.shipments
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/shipments/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 8. CUSTOMS TARIFFS
-- Source: Customs Reference Feed
-- Ingestion: Batch
-- Grain: Origin + Destination + SKU + Effective Date
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.customs_tariffs
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/customs_tariffs/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 9. FREIGHT RATES
-- Source: Logistics Rate Cards
-- Ingestion: Batch
-- Grain: Origin + Destination + Rate Date
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.freight_rates
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/freight_rates/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 10. RETURNS
-- Source: Returns Management System
-- Ingestion: Batch
-- Grain: One row per return
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.returns
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/returns/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- ------------------------------------------------------------
-- 11. PAYMENTS
-- Source: Payment Gateway
-- Ingestion: Batch
-- Grain: One row per payment
-- ------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW
quince_m2c.bronze.payments
AS
SELECT *
FROM read_files(
    '/Volumes/workspace/default/quince_m2c_raw/payments/',
    format => 'csv',
    header => true,
    inferColumnTypes => true
);

-- =============Create Silver Tables=============


-- =========================================================
-- PHASE 4: SILVER LAYER
-- Catalog: quince_m2c
-- =========================================================


-- 1. CLEAN ORDERS
-- Grain: one row per order

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.orders AS

SELECT
    UPPER(TRIM(order_id)) AS order_id,
    TRY_CAST(order_ts AS TIMESTAMP) AS order_ts,
    UPPER(TRIM(customer_id)) AS customer_id,
    UPPER(TRIM(sku)) AS sku,
    TRIM(product_name) AS product_name,
    TRY_CAST(quantity AS INT) AS quantity,
    TRY_CAST(unit_selling_price_usd AS DECIMAL(18,2))
        AS unit_selling_price_usd,
    TRY_CAST(discount_pct AS DECIMAL(8,2)) AS discount_pct,
    INITCAP(TRIM(destination_country)) AS destination_country,
    UPPER(TRIM(destination_region)) AS destination_region,
    TRY_CAST(requested_delivery_days AS INT)
        AS requested_delivery_days,
    UPPER(TRIM(currency)) AS currency,
    CURRENT_TIMESTAMP() AS silver_processed_at

FROM quince_m2c.bronze.orders
WHERE order_id IS NOT NULL
  AND TRIM(order_id) <> '';


-- 2. CLEAN ORDER EVENTS
-- Grain: one row per event

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.order_events AS

SELECT
    event_id,
    order_id,
    event_type,
    event_ts,
    factory_id,
    event_country,
    source_system,
    silver_processed_at
FROM (
    SELECT
        UPPER(TRIM(event_id)) AS event_id,
        UPPER(TRIM(order_id)) AS order_id,
        UPPER(TRIM(event_type)) AS event_type,
        TRY_CAST(event_ts AS TIMESTAMP) AS event_ts,
        UPPER(TRIM(factory_id)) AS factory_id,
        NULLIF(TRIM(event_country), '') AS event_country,
        LOWER(TRIM(source_system)) AS source_system,
        CURRENT_TIMESTAMP() AS silver_processed_at,

        ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(event_id))
            ORDER BY TRY_CAST(event_ts AS TIMESTAMP) DESC
        ) AS rn

    FROM quince_m2c.bronze.order_events
    WHERE event_id IS NOT NULL
      AND TRIM(event_id) <> ''
)
WHERE rn = 1;


-- 3. CLEAN FACTORIES
-- Grain: one row per factory

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.factories AS

SELECT
    UPPER(TRIM(factory_id)) AS factory_id,
    TRIM(factory_name) AS factory_name,
    INITCAP(TRIM(country)) AS country,
    UPPER(TRIM(region)) AS region,
    UPPER(TRIM(ethical_audit_status)) AS ethical_audit_status,
    TRY_CAST(quality_score AS DECIMAL(5,2)) AS quality_score,
    TRY_CAST(base_lead_time_days AS INT) AS base_lead_time_days,
    TRY_CAST(active_flag AS BOOLEAN) AS active_flag,
    CURRENT_TIMESTAMP() AS silver_processed_at

FROM quince_m2c.bronze.factories;


-- 4. CLEAN FACTORY CAPACITY
-- Grain: factory + SKU + capacity date

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.factory_capacity AS

SELECT
    factory_id,
    sku,
    daily_capacity_units,
    available_capacity_units,
    capacity_date,
    silver_processed_at
FROM (
    SELECT
        UPPER(TRIM(factory_id)) AS factory_id,
        UPPER(TRIM(sku)) AS sku,
        TRY_CAST(daily_capacity_units AS INT)
            AS daily_capacity_units,
        TRY_CAST(available_capacity_units AS INT)
            AS available_capacity_units,
        TRY_CAST(capacity_date AS DATE) AS capacity_date,
        CURRENT_TIMESTAMP() AS silver_processed_at,

        ROW_NUMBER() OVER (
            PARTITION BY
                UPPER(TRIM(factory_id)),
                UPPER(TRIM(sku)),
                TRY_CAST(capacity_date AS DATE)
            ORDER BY TRY_CAST(available_capacity_units AS INT) DESC
        ) AS rn

    FROM quince_m2c.bronze.factory_capacity
)
WHERE rn = 1;


-- 5. CLEAN RAW MATERIALS
-- Grain: one row per SKU

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.raw_materials AS

SELECT
    UPPER(TRIM(sku)) AS sku,
    TRIM(material_name) AS material_name,
    TRY_CAST(material_cost_usd AS DECIMAL(18,2))
        AS material_cost_usd,
    UPPER(TRIM(material_currency)) AS material_currency,
    TRY_CAST(supplier_lead_time_days AS INT)
        AS supplier_lead_time_days,
    TRY_CAST(reorder_point_units AS INT) AS reorder_point_units,
    CURRENT_TIMESTAMP() AS silver_processed_at

FROM quince_m2c.bronze.raw_materials;


-- 6. CLEAN FACTORY PRODUCTION
-- Grain: one row per production run

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.factory_production AS

SELECT
    UPPER(TRIM(production_id)) AS production_id,
    UPPER(TRIM(factory_id)) AS factory_id,
    UPPER(TRIM(sku)) AS sku,
    TRY_CAST(planned_units AS INT) AS planned_units,
    TRY_CAST(produced_units AS INT) AS produced_units,
    TRY_CAST(defect_units AS INT) AS defect_units,
    TRY_CAST(production_date AS DATE) AS production_date,
    CURRENT_TIMESTAMP() AS silver_processed_at

FROM quince_m2c.bronze.factory_production;


-- 7. CLEAN SHIPMENTS
-- Grain: one row per shipment

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.shipments AS

SELECT
    shipment_id,
    order_id,
    factory_id,
    carrier,
    origin_country,
    destination_country,
    dispatch_ts,
    delivery_ts,
    shipping_status,
    freight_cost_usd,
    tracking_event_count,
    silver_processed_at
FROM (
    SELECT
        UPPER(TRIM(shipment_id)) AS shipment_id,
        UPPER(TRIM(order_id)) AS order_id,
        UPPER(TRIM(factory_id)) AS factory_id,
        UPPER(TRIM(carrier)) AS carrier,
        INITCAP(TRIM(origin_country)) AS origin_country,
        INITCAP(TRIM(destination_country)) AS destination_country,
        TRY_CAST(dispatch_ts AS TIMESTAMP) AS dispatch_ts,
        TRY_CAST(delivery_ts AS TIMESTAMP) AS delivery_ts,
        UPPER(TRIM(shipping_status)) AS shipping_status,
        TRY_CAST(freight_cost_usd AS DECIMAL(18,2))
            AS freight_cost_usd,
        TRY_CAST(tracking_event_count AS INT)
            AS tracking_event_count,
        CURRENT_TIMESTAMP() AS silver_processed_at,

        ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(shipment_id))
            ORDER BY TRY_CAST(dispatch_ts AS TIMESTAMP) DESC
        ) AS rn

    FROM quince_m2c.bronze.shipments
    WHERE shipment_id IS NOT NULL
      AND TRIM(shipment_id) <> ''
)
WHERE rn = 1;


-- 8. CLEAN CUSTOMS TARIFFS
-- Grain: origin + destination + SKU + effective date

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.customs_tariffs AS

SELECT
    INITCAP(TRIM(origin_country)) AS origin_country,
    INITCAP(TRIM(destination_country)) AS destination_country,
    UPPER(TRIM(sku)) AS sku,
    TRY_CAST(duty_rate_pct AS DECIMAL(8,4)) AS duty_rate_pct,
    TRY_CAST(effective_date AS DATE) AS effective_date,
    UPPER(TRIM(tariff_code)) AS tariff_code,
    CURRENT_TIMESTAMP() AS silver_processed_at

FROM quince_m2c.bronze.customs_tariffs;


-- 9. CLEAN FREIGHT RATES
-- Grain: origin + destination + rate date

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.freight_rates AS

SELECT
    INITCAP(TRIM(origin_country)) AS origin_country,
    INITCAP(TRIM(destination_country)) AS destination_country,
    TRY_CAST(freight_rate_usd_per_unit AS DECIMAL(18,2))
        AS freight_rate_usd_per_unit,
    TRY_CAST(fuel_surcharge_pct AS DECIMAL(8,4))
        AS fuel_surcharge_pct,
    TRY_CAST(rate_date AS DATE) AS rate_date,
    CURRENT_TIMESTAMP() AS silver_processed_at

FROM quince_m2c.bronze.freight_rates;


-- 10. CLEAN RETURNS
-- Grain: one row per return

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.returns AS

SELECT
    UPPER(TRIM(return_id)) AS return_id,
    UPPER(TRIM(order_id)) AS order_id,
    UPPER(TRIM(sku)) AS sku,
    TRY_CAST(return_initiated_date AS DATE)
        AS return_initiated_date,
    UPPER(TRIM(return_reason)) AS return_reason,
    TRY_CAST(refund_amount_usd AS DECIMAL(18,2))
        AS refund_amount_usd,
    UPPER(TRIM(disposition)) AS disposition,
    TRY_CAST(salvage_recovery_usd AS DECIMAL(18,2))
        AS salvage_recovery_usd,
    CURRENT_TIMESTAMP() AS silver_processed_at

FROM quince_m2c.bronze.returns;


-- 11. CLEAN PAYMENTS
-- Grain: one row per payment

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.silver.payments AS

SELECT
    UPPER(TRIM(payment_id)) AS payment_id,
    UPPER(TRIM(order_id)) AS order_id,
    UPPER(TRIM(payment_method)) AS payment_method,
    TRY_CAST(gross_collected_usd AS DECIMAL(18,2))
        AS gross_collected_usd,
    TRY_CAST(gateway_fee_usd AS DECIMAL(18,2))
        AS gateway_fee_usd,
    TRY_CAST(refund_processed_usd AS DECIMAL(18,2))
        AS refund_processed_usd,
    UPPER(TRIM(payment_status)) AS payment_status,
    CURRENT_TIMESTAMP() AS silver_processed_at

FROM quince_m2c.bronze.payments;

-- ==========GOLD LAYER TABLES===================

--  This table stores information about the manufacturing factories.
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.dim_factory AS

SELECT
    factory_id,
    factory_name,
    country,
    region,
    ethical_audit_status,
    quality_score,
    base_lead_time_days,
    active_flag
FROM quince_m2c.silver.factories;

-- Our product dimension is built from orders and raw material data.
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.dim_product AS

SELECT
    o.sku,
    MAX(o.product_name) AS product_name,
    MAX(r.material_name) AS material_name,
    MAX(r.material_cost_usd) AS material_cost_usd,
    MAX(r.supplier_lead_time_days) AS supplier_lead_time_days
FROM quince_m2c.silver.orders o

LEFT JOIN quince_m2c.silver.raw_materials r
    ON o.sku = r.sku
GROUP BY o.sku;

-- We need geography for country-wise performance, customs, delivery, freight and revenue.
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.dim_geography AS

SELECT DISTINCT
    destination_country,
    destination_region
FROM quince_m2c.silver.orders
WHERE destination_country IS NOT NULL;

-- We'll build a date dimension from order dates.
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.dim_date AS

SELECT DISTINCT
    CAST(order_ts AS DATE) AS date_key,
    YEAR(order_ts) AS year,
    MONTH(order_ts) AS month_number,
    DATE_FORMAT(order_ts, 'MMMM') AS month_name,
    QUARTER(order_ts) AS quarter_number,
    DATE_FORMAT(order_ts, 'yyyy-MM') AS year_month,
    DAYOFMONTH(order_ts) AS day_of_month,
    DAYOFWEEK(order_ts) AS day_of_week_number
FROM quince_m2c.silver.orders
WHERE order_ts IS NOT NULL;

--  =======Create the Gold fact tables========

-- How much did each factory plan to produce, how much did it actually produce, and how many defective units were created?
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.fact_factory_production AS

SELECT
    production_id,
    factory_id,
    sku,
    production_date,
    planned_units,
    produced_units,
    defect_units,

    planned_units - produced_units AS production_variance_units,

    CASE
        WHEN produced_units > 0
        THEN defect_units * 100.0 / produced_units
        ELSE 0
    END AS defect_rate_pct,

    CASE
        WHEN planned_units > 0
        THEN produced_units * 100.0 / planned_units
        ELSE 0
    END AS production_completion_pct

FROM quince_m2c.silver.factory_production;


-- How much production capacity is available at each factory for each SKU and date?
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.fact_factory_capacity AS

SELECT
    factory_id,
    sku,
    capacity_date,
    daily_capacity_units,
    available_capacity_units,

    daily_capacity_units - available_capacity_units
        AS utilized_capacity_units,

    CASE
        WHEN daily_capacity_units > 0
        THEN
            (daily_capacity_units - available_capacity_units)
            * 100.0 / daily_capacity_units
        ELSE 0
    END AS capacity_utilization_pct

FROM quince_m2c.silver.factory_capacity;


-- What products are returned, why are they returned, and how much financial loss or salvage recovery do they create?
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.fact_returns AS

SELECT
    return_id,
    order_id,
    sku,
    return_initiated_date,
    return_reason,
    refund_amount_usd,
    disposition,
    salvage_recovery_usd,

    refund_amount_usd - salvage_recovery_usd
        AS net_return_loss_usd

FROM quince_m2c.silver.returns;


-- How much money was collected, what did payment gateways charge us, and how much was refunded?
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.fact_payments AS

SELECT
    payment_id,
    order_id,
    payment_method,
    gross_collected_usd,
    gateway_fee_usd,
    refund_processed_usd,
    payment_status,

    gross_collected_usd - gateway_fee_usd
        AS net_after_gateway_fee_usd,

    gross_collected_usd
        - gateway_fee_usd
        - refund_processed_usd
        AS net_payment_retained_usd

FROM quince_m2c.silver.payments;

-- """
-- order economics
-- It connects:
-- - Orders
-- - Product material costs
-- - Shipment costs
-- - Customs tariffs
-- - Payment gateway fees
-- - Return/refund data
-- - Factory information
-- """

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.fact_order_economics AS

WITH order_base AS (

    SELECT
        o.order_id,
        o.order_ts,
        o.customer_id,
        o.sku,
        o.product_name,
        o.quantity,
        o.unit_selling_price_usd,
        o.discount_pct,
        o.destination_country,
        o.destination_region,
        o.currency,

        o.quantity * o.unit_selling_price_usd
            AS gross_revenue_usd,

        o.quantity * o.unit_selling_price_usd
            * (1 - COALESCE(o.discount_pct, 0) / 100.0)
            AS net_sales_usd

    FROM quince_m2c.silver.orders o
),

shipment_by_order AS (

    SELECT
        order_id,
        MAX(factory_id) AS factory_id,
        MAX(origin_country) AS origin_country,
        MAX(carrier) AS carrier,
        SUM(freight_cost_usd) AS freight_cost_usd,
        MIN(dispatch_ts) AS dispatch_ts,
        MAX(delivery_ts) AS delivery_ts,
        MAX(shipping_status) AS shipping_status

    FROM quince_m2c.silver.shipments

    GROUP BY order_id
),

payment_by_order AS (

    SELECT
        order_id,
        SUM(gross_collected_usd) AS gross_collected_usd,
        SUM(gateway_fee_usd) AS gateway_fee_usd,
        SUM(refund_processed_usd) AS refund_processed_usd

    FROM quince_m2c.silver.payments

    GROUP BY order_id
),

returns_by_order AS (

    SELECT
        order_id,
        SUM(refund_amount_usd) AS return_refund_amount_usd,
        SUM(salvage_recovery_usd) AS salvage_recovery_usd,
        COUNT(*) AS return_count

    FROM quince_m2c.silver.returns

    GROUP BY order_id
),

costs AS (

    SELECT
        ob.*,

        sh.factory_id,
        sh.origin_country,
        sh.carrier,
        sh.freight_cost_usd,
        sh.dispatch_ts,
        sh.delivery_ts,
        sh.shipping_status,

        rm.material_cost_usd,

        ob.quantity * COALESCE(rm.material_cost_usd, 0)
            AS total_material_cost_usd,

        COALESCE(p.gateway_fee_usd, 0)
            AS gateway_fee_usd,

        COALESCE(p.refund_processed_usd, 0)
            AS payment_refund_usd,

        COALESCE(r.return_refund_amount_usd, 0)
            AS return_refund_amount_usd,

        COALESCE(r.salvage_recovery_usd, 0)
            AS salvage_recovery_usd,

        COALESCE(r.return_count, 0)
            AS return_count,

        COALESCE(sh.freight_cost_usd, 0)
            AS total_freight_cost_usd,

        COALESCE(p.gross_collected_usd, 0)
            AS gross_collected_usd

    FROM order_base ob

    LEFT JOIN shipment_by_order sh
        ON ob.order_id = sh.order_id

    LEFT JOIN quince_m2c.silver.raw_materials rm
        ON ob.sku = rm.sku

    LEFT JOIN payment_by_order p
        ON ob.order_id = p.order_id

    LEFT JOIN returns_by_order r
        ON ob.order_id = r.order_id
),

tariff_lookup AS (

    SELECT
        c.*,

        t.duty_rate_pct,

        ROW_NUMBER() OVER (
            PARTITION BY c.order_id
            ORDER BY t.effective_date DESC
        ) AS tariff_rank

    FROM costs c

    LEFT JOIN quince_m2c.silver.customs_tariffs t
        ON c.origin_country = t.origin_country
       AND c.destination_country = t.destination_country
       AND c.sku = t.sku
       AND t.effective_date <= CAST(c.order_ts AS DATE)
),

final_costs AS (

    SELECT
        *,

        total_material_cost_usd
            * COALESCE(duty_rate_pct, 0) / 100.0
            AS estimated_customs_duty_usd

    FROM tariff_lookup

    WHERE tariff_rank = 1
)

SELECT

    order_id,
    order_ts,
    CAST(order_ts AS DATE) AS order_date,

    customer_id,
    sku,
    product_name,
    quantity,

    destination_country,
    destination_region,
    origin_country,
    factory_id,
    carrier,

    currency,

    gross_revenue_usd,
    net_sales_usd,

    total_material_cost_usd,
    total_freight_cost_usd,
    estimated_customs_duty_usd,
    gateway_fee_usd,

    return_refund_amount_usd,
    payment_refund_usd,
    salvage_recovery_usd,
    return_count,

    gross_collected_usd,

    net_sales_usd
        - total_material_cost_usd
        - total_freight_cost_usd
        - estimated_customs_duty_usd
        - gateway_fee_usd
        - return_refund_amount_usd
        + salvage_recovery_usd
        AS contribution_profit_usd,

    CASE
        WHEN net_sales_usd > 0
        THEN (
            net_sales_usd
            - total_material_cost_usd
            - total_freight_cost_usd
            - estimated_customs_duty_usd
            - gateway_fee_usd
            - return_refund_amount_usd
            + salvage_recovery_usd
        ) * 100.0 / net_sales_usd
        ELSE 0
    END AS contribution_margin_pct,

    dispatch_ts,
    delivery_ts,
    shipping_status,

    CASE
        WHEN dispatch_ts IS NOT NULL
        THEN DATEDIFF(
            CAST(dispatch_ts AS DATE),
            CAST(order_ts AS DATE)
        )
    END AS order_to_dispatch_days,

    CASE
        WHEN delivery_ts IS NOT NULL
        THEN DATEDIFF(
            CAST(delivery_ts AS DATE),
            CAST(order_ts AS DATE)
        )
    END AS order_to_delivery_days,

    CURRENT_TIMESTAMP() AS gold_processed_at

FROM final_costs;


-- order fulfillment:

-- """
-- Business questions:
-- - How long does an order take to reach the customer?
-- - How long does factory production take?
-- - Are we meeting the delivery promise?
-- - Which factories and carriers are causing delays?
-- - How many orders are still undelivered?
-- """
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.fact_order_fulfillment AS

WITH event_summary AS (

    SELECT
        order_id,

        MIN(CASE
            WHEN event_type = 'FACTORY_ALLOCATED'
            THEN event_ts
        END) AS factory_allocated_ts,

        MIN(CASE
            WHEN event_type = 'PACKED_AT_FACTORY'
            THEN event_ts
        END) AS packed_at_factory_ts,

        MIN(CASE
            WHEN event_type = 'ORDER_PLACED'
            THEN event_ts
        END) AS order_event_ts,

        COUNT(*) AS total_events

    FROM quince_m2c.silver.order_events

    GROUP BY order_id
),

shipment_summary AS (

    SELECT
        order_id,
        MAX(factory_id) AS factory_id,
        MAX(carrier) AS carrier,
        MIN(dispatch_ts) AS dispatch_ts,
        MAX(delivery_ts) AS delivery_ts,
        MAX(shipping_status) AS shipping_status

    FROM quince_m2c.silver.shipments

    GROUP BY order_id
)

SELECT

    o.order_id,
    o.order_ts,
    CAST(o.order_ts AS DATE) AS order_date,

    o.sku,
    o.quantity,

    o.destination_country,
    o.destination_region,

    s.factory_id,
    s.carrier,

    e.factory_allocated_ts,
    e.packed_at_factory_ts,

    s.dispatch_ts,
    s.delivery_ts,

    s.shipping_status,
    e.total_events,

    o.requested_delivery_days,

    DATE_ADD(
        CAST(o.order_ts AS DATE),
        o.requested_delivery_days
    ) AS promised_delivery_date,

    DATEDIFF(
        CAST(e.factory_allocated_ts AS DATE),
        CAST(o.order_ts AS DATE)
    ) AS allocation_delay_days,

    DATEDIFF(
        CAST(s.dispatch_ts AS DATE),
        CAST(o.order_ts AS DATE)
    ) AS order_to_dispatch_days,

    DATEDIFF(
        CAST(s.delivery_ts AS DATE),
        CAST(o.order_ts AS DATE)
    ) AS total_order_to_delivery_days,

    DATEDIFF(
        CAST(s.dispatch_ts AS DATE),
        CAST(e.factory_allocated_ts AS DATE)
    ) AS allocation_to_dispatch_days,

    CASE
        WHEN s.delivery_ts IS NULL
            THEN 'NOT_DELIVERED'

        WHEN CAST(s.delivery_ts AS DATE)
            <= DATE_ADD(
                CAST(o.order_ts AS DATE),
                o.requested_delivery_days
            )
            THEN 'ON_TIME'

        ELSE 'LATE'
    END AS delivery_performance_status,

    CASE
        WHEN s.delivery_ts IS NULL
            THEN NULL

        WHEN CAST(s.delivery_ts AS DATE)
            <= DATE_ADD(
                CAST(o.order_ts AS DATE),
                o.requested_delivery_days
            )
            THEN 1

        ELSE 0
    END AS on_time_delivery_flag,

    CURRENT_TIMESTAMP() AS gold_processed_at

FROM quince_m2c.silver.orders o

LEFT JOIN event_summary e
    ON o.order_id = e.order_id

LEFT JOIN shipment_summary s
    ON o.order_id = s.order_id;

-- Build Finance aggregate tables

CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.agg_finance_monthly AS

SELECT

    DATE_TRUNC('MONTH', order_ts) AS posting_month,
    currency,

    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units_sold,

    SUM(gross_revenue_usd) AS gross_revenue,
    SUM(net_sales_usd) AS net_sales,

    SUM(total_material_cost_usd) AS material_cost,
    SUM(total_freight_cost_usd) AS freight_cost,
    SUM(estimated_customs_duty_usd) AS customs_duty,
    SUM(gateway_fee_usd) AS payment_fees,

    SUM(return_refund_amount_usd) AS refund_amount,
    SUM(salvage_recovery_usd) AS salvage_recovery,

    SUM(contribution_profit_usd) AS contribution_profit,

    CASE
        WHEN SUM(net_sales_usd) > 0
        THEN SUM(contribution_profit_usd)
            * 100.0 / SUM(net_sales_usd)
        ELSE 0
    END AS contribution_margin_pct

FROM quince_m2c.gold.fact_order_economics

GROUP BY
    DATE_TRUNC('MONTH', order_ts),
    currency;


CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.agg_sku_profitability AS

SELECT

    sku,
    product_name,
    currency,

    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units_sold,

    SUM(net_sales_usd) AS net_sales,
    SUM(total_material_cost_usd) AS material_cost,
    SUM(total_freight_cost_usd) AS freight_cost,
    SUM(estimated_customs_duty_usd) AS customs_duty,
    SUM(gateway_fee_usd) AS payment_fees,
    SUM(return_refund_amount_usd) AS refunds,

    SUM(contribution_profit_usd) AS contribution_profit,

    CASE
        WHEN SUM(net_sales_usd) > 0
        THEN SUM(contribution_profit_usd)
            * 100.0 / SUM(net_sales_usd)
        ELSE 0
    END AS contribution_margin_pct

FROM quince_m2c.gold.fact_order_economics

GROUP BY
    sku,
    product_name,
    currency;


-- This table combines production efficiency and order fulfillment performance.
CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.agg_factory_performance AS

WITH production AS (

    SELECT
        factory_id,

        SUM(planned_units) AS planned_units,
        SUM(produced_units) AS produced_units,
        SUM(defect_units) AS defect_units,

        CASE
            WHEN SUM(produced_units) > 0
            THEN SUM(defect_units) * 100.0
                / SUM(produced_units)
            ELSE 0
        END AS defect_rate_pct

    FROM quince_m2c.gold.fact_factory_production

    GROUP BY factory_id
),

fulfillment AS (

    SELECT
        factory_id,

        COUNT(DISTINCT order_id) AS total_orders,

        AVG(total_order_to_delivery_days)
            AS avg_delivery_days,

        AVG(order_to_dispatch_days)
            AS avg_dispatch_days,

        SUM(on_time_delivery_flag)
            AS on_time_orders,

        COUNT(on_time_delivery_flag)
            AS delivered_orders,

        CASE
            WHEN COUNT(on_time_delivery_flag) > 0
            THEN SUM(on_time_delivery_flag) * 100.0
                / COUNT(on_time_delivery_flag)
            ELSE 0
        END AS on_time_delivery_rate_pct

    FROM quince_m2c.gold.fact_order_fulfillment

    GROUP BY factory_id
)

SELECT

    f.factory_id,
    f.factory_name,
    f.country,
    f.ethical_audit_status,
    f.quality_score,
    f.base_lead_time_days,

    p.planned_units,
    p.produced_units,
    p.defect_units,
    p.defect_rate_pct,

    o.total_orders,
    o.avg_delivery_days,
    o.avg_dispatch_days,
    o.on_time_orders,
    o.delivered_orders,
    o.on_time_delivery_rate_pct

FROM quince_m2c.gold.dim_factory f

LEFT JOIN production p
    ON f.factory_id = p.factory_id

LEFT JOIN fulfillment o
    ON f.factory_id = o.factory_id;


CREATE OR REFRESH MATERIALIZED VIEW quince_m2c.gold.agg_country_logistics AS

SELECT

    e.destination_country,
    e.currency,

    COUNT(DISTINCT e.order_id) AS total_orders,

    SUM(e.quantity) AS total_units,

    SUM(e.net_sales_usd) AS net_sales,

    SUM(e.total_freight_cost_usd) AS total_freight_cost,

    SUM(e.estimated_customs_duty_usd) AS total_customs_duty,

    AVG(f.total_order_to_delivery_days)
        AS avg_delivery_days,

    SUM(f.on_time_delivery_flag) AS on_time_orders,

    COUNT(f.on_time_delivery_flag) AS delivered_orders,

    CASE
        WHEN COUNT(f.on_time_delivery_flag) > 0
        THEN SUM(f.on_time_delivery_flag) * 100.0
            / COUNT(f.on_time_delivery_flag)
        ELSE 0
    END AS on_time_delivery_rate_pct

FROM quince_m2c.gold.fact_order_economics e

LEFT JOIN quince_m2c.gold.fact_order_fulfillment f
    ON e.order_id = f.order_id

GROUP BY
    e.destination_country,
    e.currency;
