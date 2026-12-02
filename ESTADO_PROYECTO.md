# Estado del proyecto — Student Lakehouse

*Actualizado: 2026-11-30. Pipeline Polars en Airflow, mensual, con backfill de 2024, prueba de falla real y registro de ejecuciones. Lab de nivel-2 cerrado.*

Bitácora técnica: qué hay hoy, qué se decidió y qué se midió. Para una vista general del proyecto, ver el `README.md`.

## 1. Estado actual

- **DAG vivo:** `etl_pipeline_polars` (`dags/dag_etl_pipeline_polars.py`), 3 tareas: `extract_bronze → process_silver → process_gold`.
  - `@monthly`, `start_date` 2024-01-01, `end_date` 2024-12-31, `catchup=True`, `max_active_runs=1`, `retries=1`, `retry_delay` 2 min.
  - Cada tarea toma año y mes de `data_interval_start` y llama a `run_pipeline(cfg, stages=[...], year, month, run_context)`.
- **Código:** `dags/etl_pipeline_polars/` (`config.yml`, `extract.py`, `silver/`, `gold.py`, `load.py`, `run_log.py`, `utils.py`, `main.py`).
- **Imagen de Airflow:** `airflow-polars:latest`, construida desde `nivel-2/airflow-image/` (Airflow 2.11.2, Python 3.12, Polars 2.2).
- **Datos cargados:** todo 2024 (12 meses) en Bronze, Silver y Gold (MinIO) y en las 6 tablas Gold de PostgreSQL, con columnas `year` y `month`.
- **Registro de ejecuciones:** tabla `pipeline_runs` en PostgreSQL, una fila por etapa (sección 5).
- **DAGs retirados (2026-11-30):** `etl_pipeline_v2` (pandas, 1 tarea), `etl_pipeline` (pandas, 3 tareas, diario) y `etl_fase2_monolith`, junto con su código en `dags/etl_pipeline_v2/`. Siguen en el historial de Git; el pipeline pandas original vive en `nivel-1/`.

## 2. Un mes por ejecución (Fase 3)

- **Fuente:** NYC TLC publica un archivo por mes, con ~2 meses de demora. No hay archivos diarios.
- **Config con marcadores** `{year}` y `{month}` en la URL y en las rutas; `resolve_period` (en `utils.py`) los completa y valida el mes.
- **MinIO particionado** estilo Hive: `.../year=2024/month=03/...` en Bronze, Silver y Gold.
- **PostgreSQL:** cada carga Gold borra las filas de ese año y mes e inserta las nuevas en una sola transacción (`load_period_to_postgres` en `load.py`). Si la tabla existe sin `year`/`month`, frena con un mensaje claro. **Sin particionamiento nativo de PostgreSQL**: las tablas son chicas y no se justifica.
- **Backfill de 2024:** el catchup no creó ejecuciones porque arranca desde la última ejecución registrada, y el DAG diario anterior (mismo `dag_id`) ya había corrido el 2026-11-26, después del `end_date`. Se lanzó a mano: `airflow dags backfill -s 2024-01-01 -e 2024-12-01 etl_pipeline_polars`. Resultado: 12/12 en verde, 36 tareas, ~5 minutos.
- Antes del backfill se borraron las 6 tablas Gold del diseño anterior (sin `year`/`month`).

### Resultados del backfill

| Métrica | Valor |
|---|---|
| Viajes válidos 2024 | ~35,6 M (de 2,60 M en agosto a 3,30 M en octubre) |
| Tiempo medio por mes | extract ~3,6 s · silver ~7,1 s · gold + carga ~4,8 s |
| `gold_hourly_demand` | ~8.900 filas en 12 meses; enero 749 filas / 2.724.160 viajes (igual que antes del rediseño) |
| `gold_route_analysis` | 306.231 filas en 12 meses |

## 3. Prueba de falla real (Fase 4)

Con marzo de 2024 (747 filas / 3.036.554 viajes en `gold_hourly_demand`):

- **Vuelta 1:** MinIO apagado mientras Silver escribía → falla. El reintento automático (2 min) también falló porque MinIO seguía apagado → ejecución `failed`, Gold `upstream_failed`. Recuperación con `airflow dags backfill ... --rerun-failed-tasks`: solo Silver y Gold; Bronze no se repitió.
- **Vuelta 2:** MinIO apagado ~30 s → Silver falla y el reintento automático, 2 min después, sale bien. Gold corre y la ejecución termina en verde.
- **En todas las vueltas** Gold de marzo quedó en 747 filas / 3.036.554 viajes: sin duplicados ni pérdidas.
- Detalle: el scheduler no relanza ejecuciones de tipo backfill; se relanzan con el mismo comando `backfill`.

## 4. Decisiones técnicas

### Polars para transformar, pandas solo para cargar
Medido sobre enero 2024 (2.724.160 viajes limpios), 2 corridas cada uno:

| Etapa | pandas | Polars | Mejora |
|---|---|---|---|
| Silver (transformar y guardar) | 6,21 s / 5,66 s | 4,45 s / 4,44 s | ~25 % |
| Gold transformación | 1,80 s / 1,82 s | 1,24 s / 1,16 s | ~35 % |
| Gold carga (MinIO + PostgreSQL) | 2,09 s / 1,08 s | 1,64 s / 1,48 s | sin diferencia clara |

- Memoria pico en Silver: ~800 MB (Polars) contra ~1.150 MB (pandas). En Gold se midió el proceso completo, así que no es comparable.
- La carga sigue con pandas `to_sql`: las tablas Gold son chicas y prioricé la simplicidad. `COPY` (ejemplo en `nivel-1/etl_pipeline-v1/load.py`) conviene recién con tablas grandes.
- Silver en Polars usa enteros más chicos (Int8 contra Int32) en `pickup_hour` y `pickup_day_of_week`; los valores son iguales.

### Bug de la zona "N/A"
`gold_route_analysis` daba 23.528 filas con Polars y 23.259 con pandas. Causa: existe una zona llamada literalmente "N/A"; `pd.read_csv` la convierte en nulo (9.101 viajes afectados), Polars la conserva. Polars es lo correcto; la versión pandas se retiró.

### Secretos
`.env` fuera de Git (`.gitignore`) y `.env.example` sin valores. Decisión: no se rotan las contraseñas (son de contenedores locales de práctica) y los `config/*.env` siguen versionados.

### Entorno
- **`localhost` dentro de un contenedor:** dentro del worker de Airflow, `localhost` es el propio contenedor. El config usa los nombres de servicio: `minio:9000` y `postgres-2`.
- **MinIO:** la imagen oficial ya no se puede descargar; se usa `bitnamilegacy/minio:latest` (mayo 2025, congelada). Datos en `/bitnami/minio/data`; la consola web (9001) no arranca, los buckets se revisan con `mc` dentro del contenedor.

## 5. Registro de ejecuciones: `pipeline_runs` (Fase 5)

Una fila por etapa, salga bien o mal (`run_log.py`, llamado desde `run_pipeline`):

| Columna | Contenido |
|---|---|
| `year`, `month`, `stage` | Período y etapa (extract, silver, gold) |
| `airflow_run_id`, `try_number` | Ejecución e intento de Airflow (vacíos si se corre desde la terminal) |
| `status` | `success` o `failed` |
| `rows_in`, `rows_out`, `rows_dropped` | Filas que entran y salen; descartadas solo en silver |
| `duration_seconds`, `error_message`, `started_at`, `finished_at` | Duración, error y horarios |

- Se escribe en una conexión propia, **fuera de la transacción de Gold**: si la carga se deshace, la fila de la falla queda.
- Si registrar falla, solo se avisa en el log: nunca tapa el error real de la etapa.
- La tabla se crea sola (`CREATE TABLE IF NOT EXISTS`).
- **Probado:** marzo en verde (extract 3.582.628 → silver 3.036.554, **546.074 descartados = 15,2 %**, contra 8,1 % en enero; gold 26.511 filas) y con MinIO apagado 30 s (fila `failed` con el error, seguida por la del reintento `success`).

## 6. Cómo ejecutarlo

1. `cp .env.example .env` y completar las contraseñas.
2. Si la imagen no existe (Codespace nuevo): `docker build -t airflow-polars:latest -f nivel-2/airflow-image/Dockerfile nivel-2/airflow-image/`.
3. Levantar solo lo necesario: `docker compose up -d postgres postgres-2 redis minio airflow-init airflow-scheduler airflow-worker airflow-webserver airflow-triggerer`.
4. Airflow en el puerto `7777`. Backfill de 2024: `docker exec student-lakehouse-airflow-scheduler-1 airflow dags backfill -s 2024-01-01 -e 2024-12-01 etl_pipeline_polars`.
5. **Antes de apagar el Codespace:** `scripts/lakehouse.sh down`. **Al prenderlo:** `scripts/lakehouse.sh up`. El Codespace corre Docker dentro de un contenedor (docker-in-docker): si se apaga sin detener los servicios, Docker muere de golpe y al volver algunos contenedores pueden no arrancar (código 128, visto en MinIO y en el worker el 2026-12-02, con errores `layer not mounted` en `/tmp/dockerd.log`). Con el apagado prolijo, el arranque siguiente quedó limpio. `up` es idempotente.
6. Revisar el registro: `docker exec postgres-container psql -U postgres -c "SELECT * FROM pipeline_runs ORDER BY id DESC LIMIT 10;"`.

## 7. Mapa de carpetas

| Ruta | Contenido |
|---|---|
| `dags/dag_etl_pipeline_polars.py` | DAG vivo (mensual, 3 tareas) |
| `dags/etl_pipeline_polars/` | Código del pipeline que corre en Airflow |
| `nivel-0/` | Las mismas capas en SQL (raw/curated, vistas, índices) |
| `nivel-1/` | Primera versión en Python + pandas |
| `nivel-2/etl_pipeline-polars/` | Pipeline Polars para correr desde la terminal (apunta a `localhost`) |
| `nivel-2/pandas_vs_polars/` | Benchmarks de Silver pandas contra Polars |
| `nivel-2/airflow-image/` | Dockerfile y requirements de la imagen de Airflow |
| `config/` | Variables de entorno de los servicios |

## 8. Pendientes

- **Rango hasta diciembre de 2024.** Para meses nuevos: ampliar `end_date` y, idealmente, un sensor que espere el archivo (la fuente publica con ~2 meses de demora).
- **Investigar el 15,2 % de descartes de marzo** (contra 8,1 % en enero) con `pipeline_runs` sobre los 12 meses.
- **Versiones sin fijar** en `nivel-2/airflow-image/requirements.txt`.
- **Sin tests automatizados** del pipeline.
- **Servicios sin usar** en `docker-compose.yml` (Kafka, Flink, Spark, dbt), de otros niveles del curso.
