"""Benchmark: DuckDB reading Parquet straight from MinIO.

Benchmark 1 runs the same 5 Gold queries as bench_postgres.py (identical SQL
from bench_queries.py), reading the partitioned Gold Parquet in MinIO.
Benchmark 2 runs 5 queries over the raw Silver of all of 2024 (~35.6 M trips),
data that PostgreSQL does not have loaded.

The MinIO connection (credentials from config/minio.env, never printed) is
reused from olap_duckdb/queries.py.

Usage:
    python bench_duckdb.py
"""
import statistics
import sys
import time
from pathlib import Path

from bench_queries import QUERIES, REPS, TABLES

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "olap_duckdb"))
from queries import connect, gold  # noqa: E402

SILVER_REPS = 3  # each Silver query scans the whole year, so fewer runs
SILVER = ("read_parquet('s3://silver/yellow_taxi/year=*/month=*/*.parquet', "
          "hive_partitioning = true, hive_types = {'year': INTEGER, 'month': INTEGER})")

SILVER_QUERIES = {
    "6_trips_by_hour": f"""
        SELECT pickup_hour, count(*) AS trips,
               round(avg(fare_amount), 2) AS avg_fare,
               round(avg(trip_distance), 2) AS avg_dist
        FROM {SILVER}
        GROUP BY pickup_hour
        ORDER BY pickup_hour
    """,
    "7_trips_by_payment": f"""
        SELECT payment_type, count(*) AS trips,
               round(avg(tip_percentage), 2) AS avg_tip_pct,
               round(avg(fare_amount), 2) AS avg_fare
        FROM {SILVER}
        WHERE fare_amount > 0
        GROUP BY payment_type
        ORDER BY trips DESC
    """,
    "8_weekend_vs_weekday": f"""
        SELECT is_weekend, count(*) AS trips,
               round(avg(fare_amount), 2) AS avg_fare,
               round(avg(trip_duration_minutes), 2) AS avg_dur
        FROM {SILVER}
        WHERE fare_amount > 0
        GROUP BY is_weekend
    """,
    "9_top_zones": f"""
        SELECT pulocationid, count(*) AS trips,
               round(avg(fare_amount), 2) AS avg_fare,
               round(sum(total_amount), 2) AS total_revenue
        FROM {SILVER}
        WHERE fare_amount > 0
        GROUP BY pulocationid
        ORDER BY trips DESC
        LIMIT 10
    """,
    "10_speed_outliers": f"""
        SELECT pickup_hour, count(*) AS fast_trips,
               round(avg(speed_mph), 2) AS avg_speed
        FROM {SILVER}
        WHERE speed_mph > 50
        GROUP BY pickup_hour
        ORDER BY pickup_hour
    """,
}


def bench(con, queries, reps):
    """Warm-up once, then time `reps` runs; return {name: (median_s, rows)}."""
    results = {}
    for name, sql in queries.items():
        con.execute(sql).fetchall()  # warm-up
        times = []
        for _ in range(reps):
            start = time.perf_counter()
            rows = con.execute(sql).fetchall()
            times.append(time.perf_counter() - start)
        results[name] = (statistics.median(times), len(rows))
        print(f"  {name:<22} {results[name][0] * 1000:9.2f} ms  ({len(rows)} filas)")
    return results


def main():
    con = connect()
    sources = {t: gold(t) for t in TABLES}
    gold_queries = {name: sql.format(**sources) for name, sql in QUERIES.items()}

    print("=" * 65)
    print(f"BENCHMARK 1: DuckDB sobre Gold Parquet en MinIO (mediana de {REPS})")
    print("=" * 65)
    gold_res = bench(con, gold_queries, REPS)

    print()
    print("=" * 65)
    print(f"BENCHMARK 2: DuckDB sobre Silver 2024 en MinIO (mediana de {SILVER_REPS})")
    print("=" * 65)
    silver_res = bench(con, SILVER_QUERIES, SILVER_REPS)

    print()
    print("=" * 65)
    print("RESUMEN")
    print("=" * 65)
    print(f"  Gold (pre-agregado, 12 meses):  {sum(t for t, _ in gold_res.values()) * 1000:9.1f} ms total")
    print(f"  Silver (crudo, ~35,6 M viajes): {sum(t for t, _ in silver_res.values()) * 1000:9.1f} ms total")
    print("=" * 65)
    con.close()


if __name__ == "__main__":
    main()
