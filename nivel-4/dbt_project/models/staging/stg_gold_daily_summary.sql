SELECT
    trip_date::date AS trip_date,
    EXTRACT(ISODOW FROM trip_date)::int AS day_of_week,
    CASE WHEN EXTRACT(ISODOW FROM trip_date) >= 6 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    year,
    month,
    trip_count AS total_trips,
    fare_amount AS total_fare_usd,
    tip_amount AS total_tips_usd,
    total_amount AS total_revenue_usd
FROM {{ source('gold_layer', 'gold_daily_summary') }}
