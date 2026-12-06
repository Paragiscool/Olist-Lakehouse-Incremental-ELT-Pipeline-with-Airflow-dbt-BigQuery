{{
    config(
        materialized='view'
    )
}}

WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_products') }}
),

cleaned AS (
    SELECT
        product_id,
        COALESCE(LOWER(TRIM(product_category_name)), 'unassigned') AS product_category_name,
        CAST(product_name_lenght AS INT64) AS product_name_length,
        CAST(product_description_lenght AS INT64) AS product_description_length,
        CAST(product_photos_qty AS INT64) AS product_photos_qty,
        CAST(product_weight_g AS FLOAT64) AS product_weight_g,
        CAST(product_length_cm AS FLOAT64) AS product_length_cm,
        CAST(product_height_cm AS FLOAT64) AS product_height_cm,
        CAST(product_width_cm AS FLOAT64) AS product_width_cm,
        _batch_id,
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) AS extracted_at,
        _ingested_at AS ingested_at
    FROM source
    WHERE product_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY product_id
        ORDER BY PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) DESC, _ingested_at DESC
    ) = 1
)

SELECT
    product_id,
    product_category_name,
    product_name_length,
    product_description_length,
    product_photos_qty,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm,
    -- Volume approximation in cubic centimeters
    ROUND(product_length_cm * product_height_cm * product_width_cm, 2) AS product_volume_cm3,
    _batch_id,
    extracted_at,
    ingested_at
FROM cleaned
