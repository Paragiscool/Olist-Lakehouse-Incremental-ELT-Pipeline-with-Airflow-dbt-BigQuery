{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        on_schema_change='sync_all_columns',
        partition_by={
            "field": "order_purchase_timestamp",
            "data_type": "timestamp",
            "granularity": "month"
        },
        cluster_by=["customer_id", "order_status"]
    )
}}

WITH base_orders AS (
    SELECT * FROM {{ ref('int_order_aggregates') }}
),

customers AS (
    SELECT 
        customer_id,
        customer_unique_id,
        customer_city,
        customer_state
    FROM {{ ref('stg_customers') }}
)

SELECT
    o.order_id,
    o.customer_id,
    c.customer_unique_id,
    c.customer_city,
    c.customer_state,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    o.delivery_duration_days,
    o.delivery_delta_days,
    o.is_delivery_delayed,
    -- Financials
    o.total_items,
    o.total_sellers,
    o.total_products,
    o.items_subtotal,
    o.freight_subtotal,
    o.order_gross_total,
    o.total_amount_paid,
    o.total_payment_splits,
    o.max_installments,
    o.payment_methods_used,
    -- Satisfaction
    o.total_reviews,
    o.average_review_score,
    o.min_review_score,
    o.max_review_score
FROM base_orders o
LEFT JOIN customers c ON o.customer_id = c.customer_id
{% if is_incremental() %}
    {% if var('is_backfill', false) %}
WHERE DATE(o.order_purchase_timestamp) = DATE('{{ var("backfill_date") }}')
    {% else %}
WHERE o.order_purchase_timestamp >= COALESCE(
    TIMESTAMP_SUB((SELECT MAX(order_purchase_timestamp) FROM {{ this }}), INTERVAL 3 DAY),
    TIMESTAMP('1900-01-01 00:00:00')
)
    {% endif %}
{% endif %}
