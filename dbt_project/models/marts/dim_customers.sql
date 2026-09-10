{{
    config(
        materialized='table'
    )
}}

WITH customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),

orders AS (
    SELECT * FROM {{ ref('int_order_aggregates') }}
),

customer_metrics AS (
    SELECT
        c.customer_unique_id,
        COUNT(DISTINCT o.order_id) AS lifetime_orders_count,
        SUM(o.order_gross_total) AS lifetime_revenue_spent,
        ROUND(AVG(o.order_gross_total), 2) AS average_order_value,
        MIN(o.order_purchase_timestamp) AS first_order_timestamp,
        MAX(o.order_purchase_timestamp) AS latest_order_timestamp,
        ROUND(AVG(o.average_review_score), 2) AS lifetime_avg_review_score
    FROM customers c
    LEFT JOIN orders o ON c.customer_id = o.customer_id
    GROUP BY 1
)

SELECT
    c.customer_id,
    c.customer_unique_id,
    c.customer_city,
    c.customer_state,
    c.customer_zip_code_prefix,
    -- Customer Lifetime Metrics
    COALESCE(m.lifetime_orders_count, 0) AS lifetime_orders_count,
    COALESCE(m.lifetime_revenue_spent, 0) AS lifetime_revenue_spent,
    COALESCE(m.average_order_value, 0) AS average_order_value,
    m.first_order_timestamp,
    m.latest_order_timestamp,
    m.lifetime_avg_review_score,
    -- Customer Segmentation Flag
    CASE
        WHEN m.lifetime_orders_count > 1 THEN 'repeat_buyer'
        WHEN m.lifetime_orders_count = 1 THEN 'one_time_buyer'
        ELSE 'prospect_no_orders'
    END AS customer_retention_segment
FROM customers c
LEFT JOIN customer_metrics m ON c.customer_unique_id = m.customer_unique_id
