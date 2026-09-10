{{
    config(
        materialized='view'
    )
}}

WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_sellers') }}
),

cleaned AS (
    SELECT
        seller_id,
        CAST(seller_zip_code_prefix AS STRING) AS seller_zip_code_prefix,
        INITCAP(TRIM(seller_city)) AS seller_city,
        UPPER(TRIM(seller_state)) AS seller_state,
        _batch_id,
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) AS extracted_at,
        _ingested_at AS ingested_at
    FROM source
    WHERE seller_id IS NOT NULL
)

SELECT
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state,
    _batch_id,
    extracted_at,
    ingested_at
FROM cleaned
