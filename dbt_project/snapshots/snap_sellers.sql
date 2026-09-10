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

SELECT
    seller_id,
    CAST(seller_zip_code_prefix AS STRING) AS seller_zip_code_prefix,
    LOWER(TRIM(seller_city)) AS seller_city,
    UPPER(TRIM(seller_state)) AS seller_state,
    PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) AS extracted_at,
    _batch_id
FROM {{ source('raw', 'raw_sellers') }}

{% endsnapshot %}
