{{
    config(
        materialized='view'
    )
}}

WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_order_items') }}
),

cleaned AS (
    SELECT
        order_id,
        CAST(order_item_id AS INT64) AS order_item_id,
        product_id,
        seller_id,
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', shipping_limit_date) AS shipping_limit_date,
        CAST(price AS NUMERIC) AS price,
        CAST(freight_value AS NUMERIC) AS freight_value,
        _batch_id,
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) AS extracted_at,
        _ingested_at AS ingested_at
    FROM source
    WHERE order_id IS NOT NULL AND order_item_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id, order_item_id
        ORDER BY PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) DESC, _ingested_at DESC
    ) = 1
)

SELECT
    CONCAT(order_id, '_', CAST(order_item_id AS STRING)) AS order_item_key,
    order_id,
    order_item_id,
    product_id,
    seller_id,
    shipping_limit_date,
    price,
    freight_value,
    (price + freight_value) AS total_item_value,
    _batch_id,
    extracted_at,
    ingested_at
FROM cleaned
