{{
    config(
        materialized='table'
    )
}}

WITH items AS (
    SELECT * FROM {{ ref('stg_order_items') }}
),

orders AS (
    SELECT 
        order_id, 
        order_purchase_timestamp,
        order_status
    FROM {{ ref('stg_orders') }}
),

-- Deduplicate snapshot rows per entity + business extraction timestamp to prevent join fan-out
sellers_scd_dedup AS (
    SELECT
        seller_id,
        seller_city,
        seller_state,
        seller_zip_code_prefix,
        COALESCE(extracted_at, dbt_valid_from) AS effective_ts
    FROM {{ ref('snap_sellers') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY seller_id, COALESCE(extracted_at, dbt_valid_from)
        ORDER BY dbt_valid_from DESC
    ) = 1
),

-- Build mutually exclusive business-time SCD2 windows; Version 1 covers all orders prior to Version 2
sellers_scd AS (
    SELECT
        seller_id,
        seller_city,
        seller_state,
        seller_zip_code_prefix,
        CASE
            WHEN ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY effective_ts ASC) = 1
                THEN TIMESTAMP('1900-01-01 00:00:00')
            ELSE effective_ts
        END AS valid_from_ts,
        LEAD(effective_ts) OVER (
            PARTITION BY seller_id
            ORDER BY effective_ts ASC
        ) AS valid_to_ts
    FROM sellers_scd_dedup
),

products_scd_dedup AS (
    SELECT
        product_id,
        product_category_name,
        product_weight_g,
        ROUND(product_length_cm * product_height_cm * product_width_cm, 2) AS product_volume_cm3,
        COALESCE(extracted_at, dbt_valid_from) AS effective_ts
    FROM {{ ref('snap_products') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY product_id, COALESCE(extracted_at, dbt_valid_from)
        ORDER BY dbt_valid_from DESC
    ) = 1
),

-- Build mutually exclusive business-time SCD2 windows; Version 1 covers all orders prior to Version 2
products_scd AS (
    SELECT
        product_id,
        product_category_name,
        product_weight_g,
        product_volume_cm3,
        CASE
            WHEN ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY effective_ts ASC) = 1
                THEN TIMESTAMP('1900-01-01 00:00:00')
            ELSE effective_ts
        END AS valid_from_ts,
        LEAD(effective_ts) OVER (
            PARTITION BY product_id
            ORDER BY effective_ts ASC
        ) AS valid_to_ts
    FROM products_scd_dedup
)

SELECT
    i.order_item_key,
    i.order_id,
    i.order_item_id,
    o.order_purchase_timestamp,
    o.order_status,
    i.product_id,
    COALESCE(p.product_category_name, 'unknown') AS product_category_at_purchase,
    p.product_weight_g,
    p.product_volume_cm3,
    i.seller_id,
    COALESCE(s.seller_city, 'unknown') AS seller_city_at_purchase,
    COALESCE(s.seller_state, 'unknown') AS seller_state_at_purchase,
    i.price,
    i.freight_value,
    i.total_item_value,
    -- Economic metrics
    ROUND(SAFE_DIVIDE(i.freight_value, i.total_item_value), 4) AS freight_share_ratio,
    i.extracted_at,
    i.ingested_at
FROM items i
INNER JOIN orders o
    ON i.order_id = o.order_id
LEFT JOIN sellers_scd s
    ON i.seller_id = s.seller_id
    AND o.order_purchase_timestamp >= s.valid_from_ts
    AND (o.order_purchase_timestamp < s.valid_to_ts OR s.valid_to_ts IS NULL)
LEFT JOIN products_scd p
    ON i.product_id = p.product_id
    AND o.order_purchase_timestamp >= p.valid_from_ts
    AND (o.order_purchase_timestamp < p.valid_to_ts OR p.valid_to_ts IS NULL)
