WITH monthly AS (
    SELECT
        year,
        month,
        SUM(total_trips) AS month_trips
    FROM {{ ref('stg_gold_daily_summary') }}
    GROUP BY year, month
)

SELECT
    z.pickup_zone,
    z.year,
    z.month,
    z.total_trips,
    z.total_revenue_usd,
    ROUND(100.0 * z.total_trips / m.month_trips, 2) AS pct_of_month_trips,
    RANK() OVER (PARTITION BY z.year, z.month ORDER BY z.total_trips DESC) AS rank_in_month
FROM {{ ref('stg_gold_zone_performance') }} AS z
JOIN monthly AS m
    ON z.year = m.year
    AND z.month = m.month
