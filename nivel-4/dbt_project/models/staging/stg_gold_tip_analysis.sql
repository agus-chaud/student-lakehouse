SELECT
    payment_type AS payment_method,
    year,
    month,
    trip_count AS total_trips,
    average_tip AS avg_tip_usd,
    total_tip AS total_tips_usd
FROM {{ source('gold_layer', 'gold_tip_analysis') }}
