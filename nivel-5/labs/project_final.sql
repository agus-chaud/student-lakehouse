-- Final check: the week that travelled through Kafka must match its source.

-- 1. Same rows and same trips on both sides.
SELECT 'gold_hourly_demand' AS table_name, count(*) AS row_count, sum(trip_count) AS trips
FROM gold_hourly_demand
WHERE pickup_hour >= '2024-01-01' AND pickup_hour < '2024-01-08'
UNION ALL
SELECT 'stream_sink', count(*), sum(trip_count)
FROM stream_sink;

-- 2. Hours that are missing, repeated or different. Must be 0.
WITH source AS (
    SELECT pickup_hour, trip_count
    FROM gold_hourly_demand
    WHERE pickup_hour >= '2024-01-01' AND pickup_hour < '2024-01-08'
),
sink AS (
    SELECT pickup_hour, sum(trip_count) AS trip_count
    FROM stream_sink
    GROUP BY pickup_hour
)
SELECT count(*) AS different_hours
FROM source
FULL JOIN sink USING (pickup_hour)
WHERE source.trip_count IS DISTINCT FROM sink.trip_count;
