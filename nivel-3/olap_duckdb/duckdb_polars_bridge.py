# nivel-3/olap_duckdb/duckdb_polars_bridge.py
"""
Puente DuckDB <-> Polars con Arrow (cero copias), sobre los viajes de Silver.

Adaptado del material del nivel-3 al pipeline de este repo:
1. DuckDB lee un mes de Silver desde MinIO (solo las columnas necesarias).
2. El resultado pasa a Polars como tabla Arrow, sin copiar los datos.
3. Polars calcula una columna nueva (tarifa por milla) y filtra.
4. El DataFrame de Polars vuelve a DuckDB, también vía Arrow.
5. DuckDB lo cruza con la tabla de zonas y resume.

Uso (desde nivel-3/olap_duckdb/, con el venv activo):
    python duckdb_polars_bridge.py            # marzo de 2024
    python duckdb_polars_bridge.py 7          # julio de 2024
"""

import sys
import time

import polars as pl

from queries import connect

YEAR = 2024

SILVER = (
    "read_parquet('s3://silver/yellow_taxi/year=*/month=*/*.parquet', "
    "hive_partitioning = true, hive_types = {'year': INTEGER, 'month': INTEGER})"
)
ZONES = "read_csv_auto('s3://bronze/taxi_zone_lookup/*.csv')"


def first_buffer_address(table, column: str) -> int:
    """Dirección de memoria donde empiezan los valores de una columna Arrow."""
    return table.column(column).chunk(0).buffers()[1].address


def main() -> None:
    MONTH = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    con = connect()
    print("=" * 64)
    print(f"Puente DuckDB <-> Polars vía Arrow  ({YEAR}-{MONTH:02d}, Silver)")
    print("=" * 64)

    # 1. DuckDB lee de MinIO: solo 3 columnas y solo la partición del mes.
    t = time.perf_counter()
    arrow_in = con.execute(f"""
        SELECT pulocationid, trip_distance, fare_amount
        FROM {SILVER}
        WHERE year = {YEAR} AND month = {MONTH}
    """).to_arrow_table()
    print(f"\n1. DuckDB -> Arrow: {arrow_in.num_rows:,} viajes, "
          f"{arrow_in.num_columns} columnas, {arrow_in.nbytes / 1e6:.0f} MB en memoria "
          f"({(time.perf_counter() - t) * 1000:.0f} ms, incluye leer MinIO)")

    # 2. Arrow -> Polars: Polars usa esos mismos bloques de memoria.
    # DuckDB entrega cada columna en varios bloques (chunks). Por defecto,
    # from_arrow los junta en uno solo (rechunk=True) y eso SÍ copia.
    # Con rechunk=False, Polars usa los bloques tal cual: cero copias.
    t = time.perf_counter()
    df = pl.from_arrow(arrow_in, rechunk=False)
    ms = (time.perf_counter() - t) * 1000
    same = first_buffer_address(arrow_in, "fare_amount") == first_buffer_address(df.to_arrow(), "fare_amount")
    print(f"2. Arrow -> Polars: {df.shape[0]:,} filas en {ms:.1f} ms "
          f"({arrow_in.column('fare_amount').num_chunks} bloques por columna). "
          f"¿Misma memoria para fare_amount? {'sí' if same else 'no'}")

    # 3. Polars transforma.
    t = time.perf_counter()
    df = (
        df.filter(pl.col("trip_distance") >= 0.5)
          .with_columns((pl.col("fare_amount") / pl.col("trip_distance")).alias("rate_per_mile"))
          .filter(pl.col("rate_per_mile") < 50)
    )
    print(f"3. Polars: tarifa por milla calculada; quedan {df.shape[0]:,} viajes "
          f"({(time.perf_counter() - t) * 1000:.0f} ms)")

    # 4. Polars -> Arrow -> DuckDB. DuckDB encuentra la variable por su nombre.
    arrow_out = df.to_arrow()  # noqa: F841 (DuckDB la lee por nombre en el SQL)
    t = time.perf_counter()
    con.execute("CREATE OR REPLACE TABLE trips_rated AS SELECT * FROM arrow_out")
    n = con.execute("SELECT count(*) FROM trips_rated").fetchone()[0]
    print(f"4. Polars -> Arrow -> DuckDB: tabla trips_rated con {n:,} filas "
          f"({(time.perf_counter() - t) * 1000:.0f} ms)")

    # 5. DuckDB cruza con las zonas (CSV de Bronze) y resume.
    rows = con.execute(f"""
        SELECT z.Zone, count(*) AS trips, round(median(t.rate_per_mile), 2) AS median_rate
        FROM trips_rated t
        JOIN {ZONES} z ON z.LocationID = t.pulocationid
        GROUP BY z.Zone
        ORDER BY trips DESC
        LIMIT 5
    """).fetchall()
    print("\n5. Top 5 zonas de origen y su tarifa mediana por milla:")
    print(f"   {'Zona':<30} {'Viajes':>9}  $/milla")
    for zone, trips, rate in rows:
        print(f"   {zone:<30} {trips:>9,}  {rate:>6.2f}")

    print("\n" + "=" * 64)
    con.close()


if __name__ == "__main__":
    main()
