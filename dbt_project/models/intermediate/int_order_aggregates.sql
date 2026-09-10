{{
    config(
        materialized='table'
    )
}}

WITH items AS (
    SELECT
        order_id,
        COUNT(order_item_id) AS total_items,
        COUNT(DISTINCT seller_id) AS total_sellers,
        COUNT(DISTINCT product_id) AS total_products,
        SUM(price) AS items_subtotal,
        SUM(freight_value) AS freight_subtotal,
        SUM(total_item_value) AS order_gross_total
    FROM {{ ref('stg_order_items') }}
    GROUP BY 1
),

payments AS (
    SELECT
        order_id,
        COUNT(payment_sequential) AS total_payment_splits,
        SUM(payment_value) AS total_amount_paid,
        MAX(payment_installments) AS max_installments,
        STRING_AGG(DISTINCT payment_type, ', ' ORDER BY payment_type) AS payment_methods_used
    FROM {{ ref('stg_payments') }}
    GROUP BY 1
),

reviews AS (
    SELECT
        order_id,
        COUNT(review_id) AS total_reviews,
        ROUND(AVG(review_score), 2) AS average_review_score,
        MIN(review_score) AS min_review_score,
        MAX(review_score) AS max_review_score
    FROM {{ ref('stg_reviews') }}
    GROUP BY 1
)

SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    o.delivery_duration_days,
    o.delivery_delta_days,
    o.is_delivery_delayed,
    -- Item Aggregations
    COALESCE(i.total_items, 0) AS total_items,
    COALESCE(i.total_sellers, 0) AS total_sellers,
    COALESCE(i.total_products, 0) AS total_products,
    COALESCE(i.items_subtotal, 0) AS items_subtotal,
    COALESCE(i.freight_subtotal, 0) AS freight_subtotal,
    COALESCE(i.order_gross_total, 0) AS order_gross_total,
    -- Payment Aggregations
    COALESCE(p.total_payment_splits, 0) AS total_payment_splits,
    COALESCE(p.total_amount_paid, 0) AS total_amount_paid,
    COALESCE(p.max_installments, 1) AS max_installments,
    COALESCE(p.payment_methods_used, 'none') AS payment_methods_used,
    -- Review Aggregations
    COALESCE(r.total_reviews, 0) AS total_reviews,
    r.average_review_score,
    r.min_review_score,
    r.max_review_score
FROM {{ ref('stg_orders') }} o
LEFT JOIN items i ON o.order_id = i.order_id
LEFT JOIN payments p ON o.order_id = p.order_id
LEFT JOIN reviews r ON o.order_id = r.order_id
