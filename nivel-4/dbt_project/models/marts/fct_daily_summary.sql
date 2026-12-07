SELECT
    trip_date,
    day_of_week,
    day_type,
    total_trips,
    ROUND(total_revenue_usd::numeric, 2) AS total_revenue_usd,
    ROUND(total_tips_usd::numeric, 2) AS total_tips_usd,
    ROUND((total_revenue_usd / NULLIF(total_trips, 0))::numeric, 2) AS revenue_per_trip_usd
FROM {{ ref('stg_gold_daily_summary') }}
