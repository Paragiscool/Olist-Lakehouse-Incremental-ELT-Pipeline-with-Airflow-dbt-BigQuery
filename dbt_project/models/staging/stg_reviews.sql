{{
    config(
        materialized='view'
    )
}}

WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_order_reviews') }}
),

cleaned AS (
    SELECT
        review_id,
        order_id,
        CAST(review_score AS INT64) AS review_score,
        TRIM(review_comment_title) AS review_comment_title,
        TRIM(review_comment_message) AS review_comment_message,
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', review_creation_date) AS review_creation_date,
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', review_answer_timestamp) AS review_answer_timestamp,
        _batch_id,
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) AS extracted_at,
        _ingested_at AS ingested_at
    FROM source
    WHERE review_id IS NOT NULL AND order_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY review_id
        ORDER BY PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) DESC, _ingested_at DESC
    ) = 1
)

SELECT
    review_id,
    order_id,
    review_score,
    CASE 
        WHEN review_score >= 4 THEN 'positive'
        WHEN review_score = 3 THEN 'neutral'
        ELSE 'negative'
    END AS review_sentiment_band,
    review_comment_title,
    review_comment_message,
    review_creation_date,
    review_answer_timestamp,
    TIMESTAMP_DIFF(review_answer_timestamp, review_creation_date, HOUR) AS review_response_time_hours,
    _batch_id,
    extracted_at,
    ingested_at
FROM cleaned
