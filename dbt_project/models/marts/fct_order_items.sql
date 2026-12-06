{{
    config(
        materialized='incremental',
        unique_key='order_item_key',
        incremental_strategy='merge',
        on_schema_change='sync_all_columns',
        partition_by={
            "field": "order_purchase_timestamp",
            "data_type": "timestamp",
            "granularity": "month"
        },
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
{% if is_incremental() %}
    {% if var('is_backfill', false) %}
WHERE DATE(order_purchase_timestamp) = DATE('{{ var("backfill_date") }}')
    {% else %}
WHERE order_purchase_timestamp >= COALESCE(
    TIMESTAMP_SUB((SELECT MAX(order_purchase_timestamp) FROM {{ this }}), INTERVAL 3 DAY),
    TIMESTAMP('1900-01-01 00:00:00')
)
    {% endif %}
{% endif %}
