SELECT
    payment_type AS payment_method,
    year,
    month,
    trip_count AS total_trips,
    revenue AS total_revenue_usd
FROM {{ source('gold_layer', 'gold_revenue_by_payment') }}
