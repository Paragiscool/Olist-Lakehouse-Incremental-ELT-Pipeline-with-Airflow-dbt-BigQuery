{% snapshot snap_products %}

{{
    config(
        target_schema='snapshots',
        unique_key='product_id',
        strategy='check',
        check_cols=['product_category_name', 'product_weight_g', 'product_length_cm', 'product_height_cm', 'product_width_cm'],
        invalidate_hard_deletes=True
    )
}}

{% set target_batch_id = var('batch_id', none) %}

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
    PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) AS extracted_at,
    _batch_id
FROM {{ source('raw', 'raw_products') }}
WHERE product_id IS NOT NULL
{% if target_batch_id %}
    AND _batch_id = '{{ target_batch_id }}'
{% endif %}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY product_id
    ORDER BY PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) DESC, _ingested_at DESC
) = 1

{% endsnapshot %}
