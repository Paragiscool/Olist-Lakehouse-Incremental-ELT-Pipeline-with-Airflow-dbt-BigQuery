{{
    config(
        materialized='table'
    )
}}

WITH products_snapshot AS (
    SELECT
        dbt_scd_id,
        product_id,
        product_category_name,
        product_name_length,
        product_description_length,
        product_photos_qty,
        product_weight_g,
        product_length_cm,
        product_height_cm,
        product_width_cm,
        product_volume_cm3,
        dbt_valid_from AS valid_from,
        dbt_valid_to AS valid_to,
        CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current_record
    FROM {{ ref('snap_products') }}
),

product_sales AS (
    SELECT
        product_id,
        COUNT(order_item_key) AS lifetime_units_sold,
        SUM(price) AS lifetime_product_revenue
    FROM {{ ref('int_order_items_enhanced') }}
    GROUP BY 1
)

SELECT
    p.dbt_scd_id AS product_sk,
    p.product_id,
    p.product_category_name,
    p.product_name_length,
    p.product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_volume_cm3,
    -- Size categorization
    CASE
        WHEN p.product_weight_g >= 5000 THEN 'heavy'
        WHEN p.product_weight_g >= 1000 THEN 'medium'
        ELSE 'light'
    END AS weight_category,
    p.valid_from,
    p.valid_to,
    p.is_current_record,
    COALESCE(s.lifetime_units_sold, 0) AS lifetime_units_sold,
    COALESCE(s.lifetime_product_revenue, 0) AS lifetime_product_revenue
FROM products_snapshot p
LEFT JOIN product_sales s ON p.product_id = s.product_id
