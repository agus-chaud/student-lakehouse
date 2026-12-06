SELECT
    pickup_hour AS pickup_at,
    pickup_hour::date AS pickup_date,
    EXTRACT(HOUR FROM pickup_hour)::int AS hour_of_day,
    CASE WHEN EXTRACT(ISODOW FROM pickup_hour) >= 6 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    year,
    month,
    trip_count AS total_trips
FROM {{ source('gold_layer', 'gold_hourly_demand') }}
