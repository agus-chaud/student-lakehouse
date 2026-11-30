"""Registro de ejecuciones (observabilidad): una fila por etapa en `pipeline_runs`.

La fila se escribe siempre, salga bien o mal la etapa, en una conexión propia
(fuera de la transacción de la carga Gold): si esa carga se deshace, el registro
de la falla queda igual. Si registrar falla, se avisa en el log y el pipeline
sigue: el registro nunca tapa el error real de la etapa.
"""

import logging
from datetime import datetime
from typing import Optional

from sqlalchemy import create_engine, text

from etl_pipeline_polars.load import build_connection_string

logger = logging.getLogger("etl_pipeline")

TABLE = "pipeline_runs"

CREATE_TABLE = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    id               BIGSERIAL PRIMARY KEY,
    year             SMALLINT,
    month            SMALLINT,
    stage            TEXT NOT NULL,
    airflow_run_id   TEXT,
    try_number       INTEGER,
    status           TEXT NOT NULL CHECK (status IN ('success', 'failed')),
    rows_in          BIGINT,
    rows_out         BIGINT,
    rows_dropped     BIGINT,
    duration_seconds NUMERIC(10, 2),
    error_message    TEXT,
    started_at       TIMESTAMPTZ NOT NULL,
    finished_at      TIMESTAMPTZ NOT NULL
)
"""

INSERT_ROW = f"""
INSERT INTO {TABLE} (
    year, month, stage, airflow_run_id, try_number, status,
    rows_in, rows_out, rows_dropped, duration_seconds, error_message,
    started_at, finished_at
) VALUES (
    :year, :month, :stage, :airflow_run_id, :try_number, :status,
    :rows_in, :rows_out, :rows_dropped, :duration_seconds, :error_message,
    :started_at, :finished_at
)
"""


def record_run(
    cfg: dict,
    stage: str,
    status: str,
    started_at: datetime,
    finished_at: datetime,
    rows_in: Optional[int] = None,
    rows_out: Optional[int] = None,
    error: Optional[BaseException] = None,
    run_context: Optional[dict] = None,
) -> None:
    """Escribe una fila en pipeline_runs. Nunca lanza excepciones."""
    period = cfg.get("period") or {}
    context = run_context or {}
    rows_dropped = rows_in - rows_out if rows_in is not None and rows_out is not None and stage == "silver" else None
    row = {
        "year": period.get("year"),
        "month": period.get("month"),
        "stage": stage,
        "airflow_run_id": context.get("airflow_run_id"),
        "try_number": context.get("try_number"),
        "status": status,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "rows_dropped": rows_dropped,
        "duration_seconds": round((finished_at - started_at).total_seconds(), 2),
        "error_message": str(error)[:2000] if error else None,
        "started_at": started_at,
        "finished_at": finished_at,
    }
    try:
        engine = create_engine(build_connection_string(cfg))
        try:
            with engine.begin() as conn:
                conn.execute(text(CREATE_TABLE))
                conn.execute(text(INSERT_ROW), row)
        finally:
            engine.dispose()
        logger.info("Ejecución registrada en %s | etapa=%s | estado=%s", TABLE, stage, status)
    except Exception as log_error:  # el registro nunca debe romper el pipeline
        logger.warning("No se pudo registrar la ejecución en %s: %s", TABLE, log_error)
