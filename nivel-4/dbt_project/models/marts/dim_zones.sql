SELECT DISTINCT
    pickup_zone AS zone_name,
    CASE
        WHEN pickup_zone LIKE '%Airport%' THEN 'Airport'
        WHEN pickup_zone IN ('N/A', 'Outside of NYC') THEN 'Other'
        ELSE 'City'
    END AS zone_type
FROM {{ ref('stg_gold_zone_performance') }}
