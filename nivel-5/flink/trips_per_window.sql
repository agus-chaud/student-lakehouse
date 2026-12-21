-- Trips added up in 30-second windows while the events arrive.
-- The window uses the arrival time (PROCTIME), not the hour of the trip.
SET 'sql-client.execution.result-mode' = 'tableau';

-- Describes the events in Kafka. It does not store any data.
CREATE TEMPORARY TABLE taxi_trips (
    pickup_hour TIMESTAMP(0),
    trip_count  BIGINT,
    arrived_at  AS PROCTIME()
) WITH (
    'connector' = 'kafka',
    'topic' = 'taxi-trips',
    'properties.bootstrap.servers' = 'kafka:29092',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

SELECT window_start, window_end, COUNT(*) AS events, SUM(trip_count) AS trips
FROM TUMBLE(TABLE taxi_trips, DESCRIPTOR(arrived_at), INTERVAL '30' SECOND)
GROUP BY window_start, window_end;
