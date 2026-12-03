import os
import sys
from datetime import datetime, timezone
from time import perf_counter

import polars as pl
import pyarrow.parquet as pq

from etl_pipeline_polars.utils import load_config, measure, resolve_period, setup_logging
from etl_pipeline_polars import extract
from etl_pipeline_polars.silver import load_silver, transform_silver
from etl_pipeline_polars import transform_gold
from etl_pipeline_polars import load_gold
from etl_pipeline_polars.run_log import record_run

DEFAULT_CONFIG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.yml")


logger = setup_logging()

def stage_extract(cfg: dict, s3) -> dict:
    """Bronze: descarga viajes y lookup a S3 y valida. Devuelve solo conteos."""
    logger.info("── ETAPA 1: EXTRACT BRONZE — Viajes ──")
    pqfile = extract.run(cfg, s3=s3)

    logger.info("── ETAPA 2: EXTRACT BRONZE — Lookup ──")
    extract.run_lookup(cfg, s3=s3)
    lookup = extract.read_bronze_csv(s3, cfg["lookup"]["bucket"], cfg["lookup"]["object_path"])

    logger.info("── ETAPA 3: BRONZE — Validación ──")
    extract.validate_bronze(s3, cfg, pqfile, lookup)
    trips = pqfile.metadata.num_rows
    return {"rows_in": trips, "rows_out": trips}


def stage_silver(cfg: dict, s3) -> dict:
    """Silver: relee Bronze desde S3, transforma y persiste Silver."""
    logger.info("── ETAPA 4: TRANSFORM + LOAD SILVER ──")
    pqfile = extract.read_bronze_parquet(s3, cfg["bronze"]["bucket"], cfg["bronze"]["object_path"])
    silver_frames = (
        transform_silver.run(
            pl.from_arrow(pqfile.read_row_group(index)),
            year=cfg["period"]["year"],
            month=cfg["period"]["month"],
        )
        for index in range(pqfile.num_row_groups)
    )
    result = load_silver.run(cfg, s3, silver_frames)
    return {"rows_in": pqfile.metadata.num_rows, "rows_out": result["total_rows"], **result}


def stage_gold(cfg: dict, s3) -> dict:
    """Gold: lee Silver y el lookup desde S3, agrega y carga a MinIO/PostgreSQL."""
    logger.info("── ETAPA 5: TRANSFORM + LOAD GOLD ──")
    df_zones = extract.read_bronze_csv(s3, cfg["lookup"]["bucket"], cfg["lookup"]["object_path"])
    # Gold lee de Silver solo las columnas que necesita (evita cargar todo Silver).
    df_silver = load_silver.read_silver(cfg, s3, columns=sorted(transform_gold.GOLD_INPUT_COLUMNS))
    rows_in = df_silver.height
    with measure("transform_gold", rows=rows_in):
        gold_models = transform_gold.run(df_silver, df_zones)
    del df_silver
    rows_out = sum(m.height for m in gold_models.values())
    with measure("load_gold", rows=rows_out):
        models = load_gold.run(cfg, s3, gold_models)
    return {"rows_in": rows_in, "rows_out": rows_out, "models": models}


STAGES = {"extract": stage_extract, "silver": stage_silver, "gold": stage_gold}


def run_pipeline(config, stages=None, year=None, month=None, run_context=None) -> None:
    """Ejecuta las etapas indicadas (por defecto todas, en orden).

    `config` puede ser una ruta a config.yml o un dict ya cargado.
    `year` y `month` eligen el período a procesar (por defecto, los del config).
    Las etapas se comunican solo vía S3, por eso pueden correr por separado.
    Ante un error la excepción se propaga (Airflow marca la tarea como fallida).
    Cada etapa deja una fila en pipeline_runs, salga bien o mal; `run_context`
    agrega el id de la ejecución de Airflow y el número de intento.
    """
    stages = list(stages) if stages else list(STAGES)
    unknown = [s for s in stages if s not in STAGES]
    if unknown:
        raise ValueError(f"Etapas desconocidas: {unknown}. Válidas: {list(STAGES)}")

    t_global = perf_counter()
    logger.info("Pipeline ETL iniciado — etapas: %s", stages)

    cfg = load_config(config) if isinstance(config, (str, os.PathLike)) else config
    cfg = resolve_period(cfg, year=year, month=month)
    logger.info("Período: %04d-%02d", cfg["period"]["year"], cfg["period"]["month"])
    s3 = extract.build_s3_client(cfg)

    results = {}
    for name in stages:
        started_at = datetime.now(timezone.utc)
        try:
            results[name] = STAGES[name](cfg, s3)
        except Exception as error:
            logger.error(f"Fallo en etapa '{name}': {error}", exc_info=True)
            record_run(cfg, name, "failed", started_at, datetime.now(timezone.utc),
                       error=error, run_context=run_context)
            raise
        record_run(cfg, name, "success", started_at, datetime.now(timezone.utc),
                   rows_in=results[name].get("rows_in"), rows_out=results[name].get("rows_out"),
                   run_context=run_context)

    logger.info("Pipeline finalizado | etapas=%s | tiempo_total=%.2fs", stages, perf_counter() - t_global)
    if results.get("silver"):
        logger.info("  silver_rows=%s", results["silver"]["total_rows"])
    for model_name, metrics in ((results.get("gold") or {}).get("models") or {}).items():
        logger.info("  %s: %s filas → PostgreSQL", model_name, metrics["rows"])


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="ETL Pipeline — NYC Taxi Lakehouse (Polars)")
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--stages", nargs="+", choices=list(STAGES), default=None,
                        help="Etapas a ejecutar (por defecto: todas)")
    parser.add_argument("--year", type=int, default=None, help="Año a procesar")
    parser.add_argument("--month", type=int, default=None, help="Mes a procesar (1-12)")
    args = parser.parse_args()
    try:
        run_pipeline(args.config, stages=args.stages, year=args.year, month=args.month)
    except Exception:
        sys.exit(1)
