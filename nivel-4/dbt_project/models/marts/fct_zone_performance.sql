SELECT
    pickup_zone AS zone_name,
    year,
    SUM(total_trips) AS total_trips,
    ROUND(SUM(total_revenue_usd)::numeric, 2) AS total_revenue_usd,
    ROUND((SUM(total_revenue_usd) / SUM(total_trips))::numeric, 2) AS revenue_per_trip_usd,
    COUNT(*) FILTER (WHERE rank_in_month = 1) AS months_as_top_zone
FROM {{ ref('int_monthly_zone_share') }}
GROUP BY pickup_zone, year
