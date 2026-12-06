{% snapshot snap_sellers %}

{{
    config(
        target_schema='snapshots',
        unique_key='seller_id',
        strategy='check',
        check_cols=['seller_city', 'seller_state', 'seller_zip_code_prefix'],
        invalidate_hard_deletes=True
    )
}}

{% set target_batch_id = var('batch_id', none) %}

SELECT
    seller_id,
    CAST(seller_zip_code_prefix AS STRING) AS seller_zip_code_prefix,
    INITCAP(TRIM(seller_city)) AS seller_city,
    UPPER(TRIM(seller_state)) AS seller_state,
    PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) AS extracted_at,
    _batch_id
FROM {{ source('raw', 'raw_sellers') }}
WHERE seller_id IS NOT NULL
{% if target_batch_id %}
    AND _batch_id = '{{ target_batch_id }}'
{% endif %}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY seller_id
    ORDER BY PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) DESC, _ingested_at DESC
) = 1

{% endsnapshot %}
