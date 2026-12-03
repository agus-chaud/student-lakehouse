"""The 5 benchmark queries, shared by PostgreSQL and DuckDB.

Each query uses placeholders ({zone_performance}, {route_analysis}, ...) for
its Gold tables. Each script fills them with its own source: a PostgreSQL
table name, or a read_parquet(...) over the partitioned Gold in MinIO. The SQL
text is otherwise identical, so the timings compare the same work.

All queries aggregate the 12 months of 2024, because Gold stores one row
per group per month.

Rounding casts use an explicit numeric(24, 10): a bare `numeric` is
DECIMAL(18, 3) in DuckDB, which rounds twice (18.5349 -> 18.535 -> 18.54) and
disagrees with PostgreSQL (18.53) in the last digit.
"""

TABLES = ["zone_performance", "hourly_demand", "route_analysis",
          "revenue_by_payment", "tip_analysis", "daily_summary"]

QUERIES = {
    # Simple aggregation + HAVING + ORDER BY + LIMIT (3,023 rows -> 10)
    "1_zone_aggregation": """
        SELECT pickup_zone,
               sum(trip_count) AS trips,
               round(CAST(sum(total_amount) / sum(trip_count) AS numeric(24, 10)), 2) AS ticket_avg
        FROM {zone_performance}
        GROUP BY pickup_zone
        HAVING sum(trip_count) > 100
        ORDER BY trips DESC, pickup_zone
        LIMIT 10
    """,
    # Multi-key aggregation over dates: hour of day x weekend (8,783 rows -> 48)
    "2_hourly_demand": """
        SELECT CAST(extract(hour FROM pickup_hour) AS integer) AS hour_of_day,
               extract(isodow FROM pickup_hour) >= 6 AS is_weekend,
               sum(trip_count) AS trips
        FROM {hourly_demand}
        GROUP BY 1, 2
        ORDER BY 1, 2
    """,
    # Window function: most frequent destination per pickup zone (306,230 rows -> 20)
    "3_route_ranking": """
        WITH routes AS (
            SELECT pickup_zone, dropoff_zone, sum(trip_count) AS trips
            FROM {route_analysis}
            GROUP BY pickup_zone, dropoff_zone
        )
        SELECT pickup_zone, dropoff_zone, trips
        FROM (
            SELECT pickup_zone, dropoff_zone, trips,
                   RANK() OVER (PARTITION BY pickup_zone ORDER BY trips DESC) AS rnk
            FROM routes
        ) ranked
        WHERE rnk = 1
        ORDER BY trips DESC, pickup_zone, dropoff_zone
        LIMIT 20
    """,
    # Two CTEs + JOIN: revenue and tip per trip by payment type (48 + 48 rows)
    "4_cte_payment": """
        WITH pay AS (
            SELECT payment_type, sum(trip_count) AS trips, sum(revenue) AS revenue
            FROM {revenue_by_payment}
            GROUP BY payment_type
        ),
        tip AS (
            SELECT payment_type, sum(total_tip) AS tips
            FROM {tip_analysis}
            GROUP BY payment_type
        )
        SELECT p.payment_type, p.trips,
               round(CAST(p.revenue AS numeric(24, 10)), 2) AS revenue,
               round(CAST(t.tips / p.trips AS numeric(24, 10)), 2) AS tip_per_trip
        FROM pay p
        LEFT JOIN tip t ON t.payment_type = p.payment_type
        ORDER BY p.trips DESC, p.payment_type
    """,
    # Daily time series for the whole year (366 rows)
    "5_daily_timeseries": """
        SELECT CAST(trip_date AS date) AS day,
               trip_count,
               round(CAST(fare_amount / trip_count AS numeric(24, 10)), 2) AS fare_avg
        FROM {daily_summary}
        ORDER BY day
    """,
}

REPS = 5  # timed runs per query, after one discarded warm-up run
