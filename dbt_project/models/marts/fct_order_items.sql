{{
    config(
        materialized='table',
        cluster_by=["seller_id", "product_id"]
    )
}}

SELECT
    order_item_key,
    order_id,
    order_item_id,
    order_purchase_timestamp,
    order_status,
    product_id,
    product_category_at_purchase,
    product_weight_g,
    product_volume_cm3,
    seller_id,
    seller_city_at_purchase,
    seller_state_at_purchase,
    price,
    freight_value,
    total_item_value,
    freight_share_ratio
FROM {{ ref('int_order_items_enhanced') }}
