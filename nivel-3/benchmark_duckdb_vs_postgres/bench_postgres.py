"""Benchmark: the 5 queries against the Gold tables loaded in PostgreSQL.

Credentials come from config/postgres.env (never printed). Runs from the
Codespace terminal, so PostgreSQL is reached at localhost:5432.

Each query runs once as a warm-up (discarded) and then REPS times; the
median is reported, because at sub-millisecond scale one slow run would
distort an average.

Usage:
    python bench_postgres.py
"""
import statistics
import sys
import time
from pathlib import Path

import psycopg2
from dotenv import dotenv_values

from bench_queries import QUERIES, REPS, TABLES

REPO_ROOT = Path(__file__).resolve().parents[2]


def connect():
    env = dotenv_values(REPO_ROOT / "config" / "postgres.env")
    missing = [k for k in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD") if not env.get(k)]
    if missing:
        sys.exit(f"ERROR: faltan variables en config/postgres.env: {', '.join(missing)}")
    return psycopg2.connect(host="localhost", port=5432, dbname=env["POSTGRES_DB"],
                            user=env["POSTGRES_USER"], password=env["POSTGRES_PASSWORD"])


def run(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


def main():
    conn = connect()
    cur = conn.cursor()
    sources = {t: f"gold_{t}" for t in TABLES}

    print("=" * 65)
    print(f"BENCHMARK: PostgreSQL, tablas Gold 2024 (mediana de {REPS})")
    print("=" * 65)
    total = 0.0
    for name, template in QUERIES.items():
        sql = template.format(**sources)
        run(cur, sql)  # warm-up
        times = []
        for _ in range(REPS):
            start = time.perf_counter()
            rows = run(cur, sql)
            times.append(time.perf_counter() - start)
        med = statistics.median(times)
        total += med
        print(f"  {name:<20} {med * 1000:8.2f} ms  ({len(rows)} filas)")
    print("=" * 65)
    print(f"  {'TOTAL':<20} {total * 1000:8.2f} ms  ({len(QUERIES)} consultas)")
    print("=" * 65)
    cur.close()
    conn.close()


if __name__ == "__main__":
    main()
