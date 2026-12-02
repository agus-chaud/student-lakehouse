# nivel-3/olap_duckdb/queries.py
"""
Consultas OLAP con DuckDB sobre el Gold de 2024 guardado en MinIO.

Adaptado del material del nivel-3 al pipeline de este repo:
- Gold esta particionado por mes: s3://gold/yellow_taxi/year=YYYY/month=MM/<tabla>.parquet
- Las columnas son las de este pipeline (trip_count, pickup_zone, total_amount...).
- Las credenciales se leen de config/minio.env (los mismos archivos que usan
  los contenedores). Nunca se imprimen.

Uso (desde nivel-3/olap_duckdb/, con el venv activo):
    python queries.py
"""

from pathlib import Path

import duckdb
from dotenv import dotenv_values

REPO_ROOT = Path(__file__).resolve().parents[2]
# El script corre en la terminal del Codespace, fuera de Docker:
# MinIO se alcanza por el puerto publicado. Sin "http://": DuckDB lo agrega.
MINIO_ENDPOINT = "localhost:9000"

GOLD = "s3://gold/yellow_taxi/year=*/month=*/{table}.parquet"
# hive_partitioning: las carpetas year=/month= se vuelven columnas.
# hive_types: sin esto, month queda como texto ("03") por el cero adelante.
READ_OPTS = "hive_partitioning = true, hive_types = {'year': INTEGER, 'month': INTEGER}"


def connect() -> duckdb.DuckDBPyConnection:
    """Abre DuckDB en memoria y lo configura para leer MinIO."""
    creds = dotenv_values(REPO_ROOT / "config" / "minio.env")
    missing = [k for k in ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD") if not creds.get(k)]
    if missing:
        raise SystemExit(f"Faltan variables en config/minio.env: {missing}")

    con = duckdb.connect()
    con.execute(f"SET s3_access_key_id = '{creds['MINIO_ROOT_USER']}'")
    con.execute(f"SET s3_secret_access_key = '{creds['MINIO_ROOT_PASSWORD']}'")
    con.execute(f"SET s3_endpoint = '{MINIO_ENDPOINT}'")
    con.execute("SET s3_use_ssl = false")
    con.execute("SET s3_url_style = 'path'")
    return con


def gold(table: str) -> str:
    """Devuelve la llamada read_parquet para leer los 12 meses de una tabla Gold."""
    return f"read_parquet('{GOLD.format(table=table)}', {READ_OPTS})"


def main() -> None:
    con = connect()

    print("=" * 64)
    print("OLAP con DuckDB sobre el Gold 2024 en MinIO (12 particiones)")
    print("=" * 64)

    print("\n1. Viajes por mes:")
    rows = con.execute(f"""
        SELECT year, month, sum(trip_count) AS trips
        FROM {gold('hourly_demand')}
        GROUP BY year, month
        ORDER BY year, month
    """).fetchall()
    for year, month, trips in rows:
        print(f"   {year}-{month:02d}: {trips:>12,}")
    print(f"   TOTAL:   {sum(r[2] for r in rows):>12,}")

    print("\n2. Top 10 zonas de origen del año:")
    rows = con.execute(f"""
        SELECT pickup_zone, sum(trip_count) AS trips, sum(total_amount) AS revenue
        FROM {gold('zone_performance')}
        GROUP BY pickup_zone
        ORDER BY trips DESC
        LIMIT 10
    """).fetchall()
    for zone, trips, revenue in rows:
        print(f"   {zone:<32} {trips:>10,} viajes  ${revenue:>14,.0f}")

    print("\n3. Horas del día con más viajes (todo el año):")
    rows = con.execute(f"""
        SELECT hour(pickup_hour) AS hour, sum(trip_count) AS trips
        FROM {gold('hourly_demand')}
        GROUP BY hour
        ORDER BY trips DESC
        LIMIT 5
    """).fetchall()
    for hour, trips in rows:
        print(f"   {hour:02d}:00  {trips:>12,}")

    print("\n4. Formas de pago (todo el año):")
    rows = con.execute(f"""
        SELECT payment_type,
               sum(trip_count) AS trips,
               round(100.0 * sum(trip_count) / sum(sum(trip_count)) OVER (), 1) AS pct,
               sum(revenue) AS revenue
        FROM {gold('revenue_by_payment')}
        GROUP BY payment_type
        ORDER BY trips DESC
    """).fetchall()
    for payment, trips, pct, revenue in rows:
        print(f"   {payment:<14} {trips:>12,} ({pct:>4}%)  ${revenue:>16,.0f}")

    print("\n5. Solo marzo (poda de particiones):")
    march_sql = f"SELECT sum(trip_count) FROM {gold('hourly_demand')} WHERE month = 3"
    trips = con.execute(march_sql).fetchone()[0]
    print(f"   Viajes de marzo: {trips:,}")
    plan = con.execute("EXPLAIN ANALYZE " + march_sql).fetchall()[0][1]
    for line in plan.splitlines():
        if "Files" in line:
            print("   Plan de DuckDB ->", line.strip(" │"))

    print("\n6. Calidad: viajes cuya hora de inicio cae fuera de su mes:")
    rows = con.execute(f"""
        SELECT year, month,
               sum(trip_count) AS trips_outside,
               min(pickup_hour) AS earliest,
               max(pickup_hour) AS latest
        FROM {gold('hourly_demand')}
        WHERE year(pickup_hour) <> year OR month(pickup_hour) <> month
        GROUP BY year, month
        ORDER BY year, month
    """).fetchall()
    total_outside = sum(r[2] for r in rows)
    for year, month, n, first, last in rows:
        print(f"   {year}-{month:02d}: {n:>5} viajes  (de {first} a {last})")
    print(f"   TOTAL fuera de su mes: {total_outside:,}")

    print("\n" + "=" * 64)
    con.close()


if __name__ == "__main__":
    main()
