{{
    config(
        materialized='table'
    )
}}

WITH sellers_snapshot AS (
    SELECT
        dbt_scd_id,
        seller_id,
        seller_zip_code_prefix,
        seller_city,
        seller_state,
        dbt_valid_from AS valid_from,
        dbt_valid_to AS valid_to,
        CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current_record
    FROM {{ ref('snap_sellers') }}
),

seller_performance AS (
    SELECT
        seller_id,
        COUNT(order_item_key) AS lifetime_items_sold,
        SUM(price) AS lifetime_gross_sales,
        ROUND(AVG(price), 2) AS avg_item_price,
        ROUND(AVG(freight_share_ratio), 4) AS avg_freight_share_ratio
    FROM {{ ref('int_order_items_enhanced') }}
    GROUP BY 1
)

SELECT
    s.dbt_scd_id AS seller_sk,
    s.seller_id,
    s.seller_zip_code_prefix,
    s.seller_city,
    s.seller_state,
    s.valid_from,
    s.valid_to,
    s.is_current_record,
    COALESCE(p.lifetime_items_sold, 0) AS lifetime_items_sold,
    COALESCE(p.lifetime_gross_sales, 0) AS lifetime_gross_sales,
    COALESCE(p.avg_item_price, 0) AS avg_item_price,
    COALESCE(p.avg_freight_share_ratio, 0) AS avg_freight_share_ratio
FROM sellers_snapshot s
LEFT JOIN seller_performance p ON s.seller_id = p.seller_id
