SELECT
    pickup_zone,
    dropoff_zone,
    year,
    month,
    trip_count AS total_trips,
    avg_fare_amount AS avg_fare_usd,
    total_tip_amount AS total_tips_usd,
    avg_tip_percentage
FROM {{ source('gold_layer', 'gold_route_analysis') }}
