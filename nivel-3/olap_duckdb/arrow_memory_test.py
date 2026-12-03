# nivel-3/olap_duckdb/arrow_memory_test.py
"""
Arrow contra "filas de Python": cuánto cuesta pasar datos de DuckDB a Polars.

Adaptado del material del nivel-3:
- Se mide sobre un mes de Silver (~3 M de viajes), no sobre una tabla Gold
  de 253 filas, donde la diferencia no se nota.
- La memoria se mide como el pico de RAM de todo el proceso (ru_maxrss).
  tracemalloc, que usa el material, solo ve la memoria que reserva Python,
  no la de DuckDB ni la de Arrow, así que subestima el método A.
- Cada medición corre en un proceso nuevo, para que una no ensucie a la otra,
  y se repite varias veces (se informa la mediana).

Método A (Arrow):  DuckDB -> tabla Arrow -> Polars (sin copiar)
Método B (filas):  DuckDB -> lista de tuplas de Python -> Polars (copia todo dos veces)

Uso (desde nivel-3/olap_duckdb/, con el venv activo):
    python arrow_memory_test.py            # marzo de 2024, 3 repeticiones
    python arrow_memory_test.py 7 5        # julio, 5 repeticiones
"""

import json
import resource
import statistics
import subprocess
import sys
import time

YEAR = 2024
COLUMNS = "pulocationid, trip_distance, fare_amount"


def run_once(method: str, month: int) -> dict:
    """Se ejecuta en un proceso hijo: hace un solo traspaso y mide."""
    import polars as pl

    from duckdb_polars_bridge import SILVER
    from queries import connect

    con = connect()
    sql = f"SELECT {COLUMNS} FROM {SILVER} WHERE year = {YEAR} AND month = {month}"
    con.execute("SELECT 1").fetchall()  # calentar: cargar la extensión S3 antes de medir

    rss_before_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    t = time.perf_counter()
    if method == "arrow":
        df = pl.from_arrow(con.execute(sql).to_arrow_table(), rechunk=False)
    else:
        rows = con.execute(sql).fetchall()
        df = pl.DataFrame(rows, schema=["pulocationid", "trip_distance", "fare_amount"], orient="row")
    seconds = time.perf_counter() - t
    rss_peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024

    return {"rows": df.height, "seconds": seconds,
            "peak_mb": rss_peak_mb, "extra_mb": rss_peak_mb - rss_before_mb,
            "checksum": round(df["fare_amount"].sum(), 2)}


def main() -> None:
    month = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    reps = int(sys.argv[2]) if len(sys.argv) > 2 else 3

    print("=" * 64)
    print(f"Arrow vs filas de Python  ({YEAR}-{month:02d}, Silver, {reps} repeticiones)")
    print("=" * 64)

    results = {}
    for method, label in [("arrow", "A. Arrow (sin copias)"), ("rows", "B. Filas de Python")]:
        runs = []
        for _ in range(reps):
            out = subprocess.run([sys.executable, __file__, "--child", method, str(month)],
                                 capture_output=True, text=True, check=True)
            runs.append(json.loads(out.stdout.strip().splitlines()[-1]))
        results[method] = {
            "label": label,
            "rows": runs[0]["rows"],
            "checksum": runs[0]["checksum"],
            "seconds": statistics.median(r["seconds"] for r in runs),
            "extra_mb": statistics.median(r["extra_mb"] for r in runs),
            "peak_mb": statistics.median(r["peak_mb"] for r in runs),
        }
        r = results[method]
        print(f"\n{label}")
        print(f"   filas: {r['rows']:,}   tiempo (mediana): {r['seconds']:.2f} s")
        print(f"   RAM extra durante el traspaso: {r['extra_mb']:.0f} MB   pico del proceso: {r['peak_mb']:.0f} MB")

    a, b = results["arrow"], results["rows"]
    same = a["rows"] == b["rows"] and a["checksum"] == b["checksum"]
    print("\n" + "=" * 64)
    print(f"Mismos datos en los dos métodos: {'sí' if same else 'NO'} "
          f"(filas y suma de fare_amount = {a['checksum']:,.2f})")
    print(f"Filas de Python tarda {b['seconds'] / a['seconds']:.0f} veces más "
          f"y usa {b['extra_mb'] / max(a['extra_mb'], 1):.0f} veces más RAM extra.")
    print("=" * 64)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        print(json.dumps(run_once(sys.argv[2], int(sys.argv[3]))))
    else:
        main()
