{{
    config(
        materialized='view'
    )
}}

WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_order_payments') }}
),

cleaned AS (
    SELECT
        order_id,
        CAST(payment_sequential AS INT64) AS payment_sequential,
        LOWER(TRIM(payment_type)) AS payment_type,
        CAST(payment_installments AS INT64) AS payment_installments,
        CAST(payment_value AS NUMERIC) AS payment_value,
        _batch_id,
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) AS extracted_at,
        _ingested_at AS ingested_at
    FROM source
    WHERE order_id IS NOT NULL AND payment_sequential IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id, payment_sequential
        ORDER BY PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) DESC, _ingested_at DESC
    ) = 1
)

SELECT
    CONCAT(order_id, '_', CAST(payment_sequential AS STRING)) AS payment_key,
    order_id,
    payment_sequential,
    payment_type,
    payment_installments,
    payment_value,
    _batch_id,
    extracted_at,
    ingested_at
FROM cleaned
