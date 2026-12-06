{{
    config(
        materialized='view'
    )
}}

WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_customers') }}
),

cleaned AS (
    SELECT
        customer_id,
        customer_unique_id,
        CAST(customer_zip_code_prefix AS STRING) AS customer_zip_code_prefix,
        INITCAP(TRIM(customer_city)) AS customer_city,
        UPPER(TRIM(customer_state)) AS customer_state,
        _batch_id,
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) AS extracted_at,
        _ingested_at AS ingested_at
    FROM source
    WHERE customer_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY customer_id
        ORDER BY PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) DESC, _ingested_at DESC
    ) = 1
)

SELECT
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state,
    _batch_id,
    extracted_at,
    ingested_at
FROM cleaned
