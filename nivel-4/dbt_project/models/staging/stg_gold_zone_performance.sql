SELECT
    pickup_zone,
    year,
    month,
    trip_count AS total_trips,
    total_amount AS total_revenue_usd
FROM {{ source('gold_layer', 'gold_zone_performance') }}
