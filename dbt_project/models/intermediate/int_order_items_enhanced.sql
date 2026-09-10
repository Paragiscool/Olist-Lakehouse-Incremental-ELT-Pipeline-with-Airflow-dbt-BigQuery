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

-- Join with sellers SCD2 snapshot based on valid_from and valid_to
sellers_scd AS (
    SELECT 
        seller_id,
        seller_city,
        seller_state,
        seller_zip_code_prefix,
        dbt_valid_from,
        dbt_valid_to
    FROM {{ ref('snap_sellers') }}
),

-- Join with products SCD2 snapshot based on valid_from and valid_to
products_scd AS (
    SELECT
        product_id,
        product_category_name,
        product_weight_g,
        product_volume_cm3,
        dbt_valid_from,
        dbt_valid_to
    FROM (
        SELECT 
            product_id,
            product_category_name,
            product_weight_g,
            ROUND(product_length_cm * product_height_cm * product_width_cm, 2) AS product_volume_cm3,
            dbt_valid_from,
            dbt_valid_to
        FROM {{ ref('snap_products') }}
    )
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
    AND o.order_purchase_timestamp >= s.dbt_valid_from
    AND (o.order_purchase_timestamp < s.dbt_valid_to OR s.dbt_valid_to IS NULL)
LEFT JOIN products_scd p
    ON i.product_id = p.product_id
    AND o.order_purchase_timestamp >= p.dbt_valid_from
    AND (o.order_purchase_timestamp < p.dbt_valid_to OR p.dbt_valid_to IS NULL)
