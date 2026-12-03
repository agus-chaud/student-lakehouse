"""Latency breakdown: where do DuckDB's milliseconds go?

Runs the same 5 Gold queries (bench_queries.py) four ways, changing only
where the data lives:

  A   DuckDB + MinIO          network + Parquet read + engine
  B   DuckDB + local disk     Parquet read + engine (same files, no network)
  B'  DuckDB + in-memory      engine only (tables loaded into DuckDB first)
  C   PostgreSQL + its RAM    engine only (Gold tables already cached)

By subtraction:
  network       = A - B
  Parquet read  = B - B'
  engine        = B' vs C  (both with data already in memory)

Phase B' is not in the course material: it lets us compare the two engines
on equal terms instead of assuming they are equivalent.

The 72 Gold objects are downloaded byte for byte (same files, same
year=/month= folders) to a temporary folder outside the repo, which is
removed at the end. Credentials come from config/*.env, never printed.

Usage:
    python bench_overhead_desglose.py
"""
import shutil
import statistics
import sys
import tempfile
import time
from pathlib import Path

import boto3
import duckdb
from dotenv import dotenv_values

from bench_postgres import connect as pg_connect
from bench_queries import QUERIES, REPS, TABLES

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "olap_duckdb"))
from queries import REPO_ROOT, connect as minio_connect, gold  # noqa: E402

S3_PREFIX = "s3://gold/yellow_taxi"


def timed(execute, sql):
    """One discarded warm-up, then REPS runs; median in milliseconds."""
    execute(sql)
    times = []
    for _ in range(REPS):
        start = time.perf_counter()
        execute(sql)
        times.append(time.perf_counter() - start)
    return statistics.median(times) * 1000


def download_gold(dest):
    env = dotenv_values(REPO_ROOT / "config" / "minio.env")
    s3 = boto3.client("s3", endpoint_url="http://localhost:9000",
                      aws_access_key_id=env["MINIO_ROOT_USER"],
                      aws_secret_access_key=env["MINIO_ROOT_PASSWORD"])
    count, size = 0, 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="gold", Prefix="yellow_taxi/"):
        for obj in page.get("Contents", []):
            target = dest / obj["Key"].removeprefix("yellow_taxi/")
            target.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file("gold", obj["Key"], str(target))
            count, size = count + 1, size + obj["Size"]
    return count, size


def phase(title, execute, sources):
    print(title)
    print("-" * 70)
    res = {}
    for name, tpl in QUERIES.items():
        res[name] = timed(execute, tpl.format(**sources))
        print(f"  {name:<22} {res[name]:9.2f} ms")
    print(f"  {'TOTAL':<22} {sum(res.values()):9.2f} ms\n")
    return res


def main():
    local = Path(tempfile.mkdtemp(prefix="gold_local_"))
    try:
        print("=" * 70)
        print("PREPARACION: copiando el Gold de MinIO a disco local")
        print("=" * 70)
        start = time.perf_counter()
        count, size = download_gold(local)
        print(f"  {count} archivos, {size / 1e6:.1f} MB en {(time.perf_counter() - start) * 1000:.0f} ms\n")

        remote = {t: gold(t) for t in TABLES}
        on_disk = {t: gold(t).replace(S3_PREFIX, str(local)) for t in TABLES}

        dk_remote = minio_connect()
        a = phase("FASE A: DuckDB sobre MinIO (red + lectura + motor)",
                  lambda q: dk_remote.execute(q).fetchall(), remote)
        dk_remote.close()

        dk_local = duckdb.connect()
        b = phase("FASE B: DuckDB sobre disco local (lectura + motor)",
                  lambda q: dk_local.execute(q).fetchall(), on_disk)
        for t in TABLES:
            dk_local.execute(f"CREATE TABLE mem_{t} AS SELECT * FROM {on_disk[t]}")
        b2 = phase("FASE B': DuckDB con tablas en memoria (solo motor)",
                   lambda q: dk_local.execute(q).fetchall(), {t: f"mem_{t}" for t in TABLES})
        dk_local.close()

        pg = pg_connect()
        cur = pg.cursor()

        def pg_exec(q):
            cur.execute(q)
            return cur.fetchall()

        c = phase("FASE C: PostgreSQL con tablas en RAM (solo motor)",
                  pg_exec, {t: f"gold_{t}" for t in TABLES})
        pg.close()

        print("=" * 70)
        print("DESGLOSE POR CONSULTA (ms)")
        print("=" * 70)
        read_col = "lectura B-B'"
        print(f"  {'consulta':<20} {'red A-B':>9} {read_col:>12} {'motor DuckDB':>13} {'motor PG':>9}")
        for name in QUERIES:
            print(f"  {name:<20} {a[name] - b[name]:9.2f} {b[name] - b2[name]:12.2f} "
                  f"{b2[name]:13.2f} {c[name]:9.2f}")
        ta, tb, tb2, tc = (sum(x.values()) for x in (a, b, b2, c))
        print(f"  {'TOTAL':<20} {ta - tb:9.2f} {tb - tb2:12.2f} {tb2:13.2f} {tc:9.2f}")
        print("=" * 70)
    finally:
        shutil.rmtree(local, ignore_errors=True)


if __name__ == "__main__":
    main()
