# Estado del proyecto — Student Lakehouse

*Actualizado: 2026-12-21. Pipeline Polars en Airflow, mensual, con backfill de 2024, prueba de falla real y registro de ejecuciones (nivel-2). Regla de período en Silver y análisis OLAP con DuckDB y Arrow, con benchmark contra PostgreSQL (nivel-3). Modelos y tests con dbt encima de Gold (nivel-4). Streaming con Kafka y Flink (nivel-5).*

Bitácora técnica: qué hay hoy, qué se decidió y qué se midió. Para una vista general del proyecto, ver el `README.md`.

## 1. Estado actual

- **DAG vivo:** `etl_pipeline_polars` (`dags/dag_etl_pipeline_polars.py`), 3 tareas: `extract_bronze → process_silver → process_gold`.
  - `@monthly`, `start_date` 2024-01-01, `end_date` 2024-12-31, `catchup=True`, `max_active_runs=1`, `retries=1`, `retry_delay` 2 min.
  - Cada tarea toma año y mes de `data_interval_start` y llama a `run_pipeline(cfg, stages=[...], year, month, run_context)`.
- **Código:** `dags/etl_pipeline_polars/` (`config.yml`, `extract.py`, `silver/`, `gold.py`, `load.py`, `run_log.py`, `utils.py`, `main.py`).
- **Imagen de Airflow:** `airflow-polars:latest`, construida desde `nivel-2/airflow-image/` (Airflow 2.11.2, Python 3.12, Polars 2.2), con todas las versiones fijas en `requirements.txt`.
- **Datos cargados:** todo 2024 (12 meses, 35.634.338 viajes válidos) en Bronze, Silver y Gold (MinIO) y en las 6 tablas Gold de PostgreSQL, con columnas `year` y `month`. Reprocesado el 2026-12-03 con la regla de período de Silver (sección 6).
- **Registro de ejecuciones:** tabla `pipeline_runs` en PostgreSQL, una fila por etapa (sección 5).
- **Capa dbt:** `nivel-4/dbt_project/`, 11 modelos sobre las 6 tablas Gold y 21 tests en verde (sección 7).
- **Streaming:** `nivel-5/`, una semana de `gold_hourly_demand` por Kafka hasta `stream_sink`, con sumas por ventana en Flink (sección 8). Se prende a mano, no corre siempre.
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
| Viajes válidos 2024 | 35.634.338 (de 2.604.392 en agosto a 3.302.956 en octubre) |
| Tiempo medio por mes | extract ~3,6 s · silver ~7,1 s · gold + carga ~4,8 s |
| `gold_hourly_demand` | 8.783 filas (366 días × 24 − 1 por el cambio de horario de marzo); enero 744 filas / 2.724.143 viajes |
| `gold_daily_summary` | 366 filas: exactamente los días de 2024 |
| `gold_route_analysis` | 306.230 filas en 12 meses |

*Cifras tras la regla de período de Silver (2026-12-03). Antes del reprocesado eran 35.634.752 viajes, ~8.900 horas y 419 días, por 414 viajes con fechas fuera de su mes.*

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

## 6. Nivel-3: análisis OLAP con DuckDB y Arrow

Todo en `nivel-3/` (entorno propio en `nivel-3/venv`; credenciales leídas de `config/minio.env` y `config/postgres.env`). Se corre desde la terminal del Codespace: MinIO en `localhost:9000`, PostgreSQL en `localhost:5432`.

### Lab 1 — DuckDB sobre MinIO (`olap_duckdb/queries.py`)
- DuckDB lee el Gold particionado con `hive_partitioning=true` y `hive_types={'year': INTEGER, 'month': INTEGER}` (sin tipos, `month=03` se detecta como texto).
- 6 consultas sobre los 12 meses en ~0,7 s. Una consulta solo de marzo lee 1 de 12 archivos (`Scanning Files: 1/12`): poda de particiones.
- Las 6 tablas Gold coinciden mes a mes entre MinIO y PostgreSQL.
- Se borraron 8 Parquet sin particionar del diseño anterior (6 Gold, 1 Silver, 1 Bronze): con un comodín amplio, enero se contaba dos veces.

### Regla de período en Silver (hallazgo del Lab 1)
- 414 viajes cuyo inicio caía fuera del mes del archivo (fechas de 2002 a 2026) pasaban Silver; 2024 tenía 419 días en Gold.
- `filter_outside_period` en `silver/transform_silver.py` conserva solo los viajes que empiezan en [1.º del mes, 1.º del mes siguiente). Probado con datos chicos (falla antes, pasa después, incluido diciembre), luego en marzo (−23 viajes) y después backfill de 2024 con `--reset-dagruns`: 12/12 en verde.

### Lab 2 — Puente DuckDB → Polars por Arrow (`olap_duckdb/duckdb_polars_bridge.py`, `arrow_memory_test.py`)
- DuckDB entrega una tabla Arrow y Polars la toma sin copiar con `pl.from_arrow(..., rechunk=False)` (0,1–0,5 ms). Con el `rechunk=True` por defecto, Polars junta los 4 bloques de DuckDB copiando (82–522 ms).
- Con marzo de Silver (3 M de viajes, 3 columnas): Arrow 0,15 s / 120 MB contra filas de Python 2,32 s / 1.037 MB. Memoria medida con el pico del proceso, en procesos separados, porque `tracemalloc` no ve la memoria de DuckDB ni de Arrow.

### Lab 3 — Benchmark DuckDB contra PostgreSQL (`benchmark_duckdb_vs_postgres/`)
- Las 5 consultas del curso, reescritas sobre las columnas propias, en `bench_queries.py`: los dos motores corren el mismo SQL. Calentamiento + mediana de 5.
- Antes de medir se verificó que devolvieran las mismas filas. `numeric` sin precisión en DuckDB es `DECIMAL(18,3)` y redondeaba dos veces (1 centavo de más en 24 filas); con `numeric(24, 10)` coinciden.

| Consulta Gold (12 meses) | PostgreSQL | DuckDB + MinIO |
|---|---|---|
| Top 10 zonas (3.023 filas) | 1–2 ms | 10–25 ms |
| Hora × fin de semana (8.783) | 4–8 ms | 9–27 ms |
| Destino top por zona, ranking (306.230) | 880–1.560 ms | 45–91 ms |
| Pago, CTE + JOIN (48 + 48) | 0,4–0,5 ms | 20–40 ms |
| Serie diaria (366) | 1–2 ms | 12–16 ms |

- Silver de todo 2024 (35,6 M de viajes, solo DuckDB): 5 consultas en ~3 s.
- **Desglose** (`bench_overhead_desglose.py`, con una fase extra de DuckDB con las tablas en memoria): en tablas chicas lo que más pesa es la red hasta MinIO (8–20 ms por consulta) y los dos motores tardan 1–4 ms. En el ranking, el motor de DuckDB tarda 45–66 ms contra 860–1.000 ms de PostgreSQL, que ordena en disco (`work_mem` = 4 MB, `external merge`).
- Ruido alto entre corridas (2 núcleos, Airflow al lado): las conclusiones se toman por orden de magnitud.

## 7. Nivel-4: modelos y tests con dbt

Todo en `nivel-4/`. dbt corre en el contenedor `dbt` (perfil `level-4` de `docker-compose.yml`, imagen `Dockerfile.dbt` con `dbt-core==1.12.8` y `dbt-postgres==1.10.1`), con las credenciales de `config/postgres.env` leídas con `env_var()`. Lee las tablas `gold_*` de la base `postgres` y escribe en tres esquemas propios.

| Capa | Esquema | Qué hay | Tipo |
|---|---|---|---|
| staging | `dbt_dev_staging` | 6 `stg_gold_*`, una por tabla Gold; `day_type` (semana o fin de semana) | Vistas |
| intermediate | `dbt_dev_intermediate` | `int_monthly_payment_tips` (48 filas), `int_monthly_zone_share` (3.023) | Vistas |
| marts | `dbt_dev_marts` | `dim_zones` (261), `fct_zone_performance` (261), `fct_daily_summary` (366) | Tablas |

- **Tests (21 en verde):** 9 sobre las fuentes, 11 sobre intermediate y marts (`not_null`, `unique`, `accepted_values`, `relationships`) y uno propio, `assert_same_total_trips`: los dos marts suman los mismos viajes (35.634.338).
- **Hallazgos:** aeropuertos = 8,7 % de los viajes y 23,1 % de los ingresos (~77 USD por viaje contra ~24 en la ciudad). Unos 99 mil viajes por día en la semana contra 93 mil el fin de semana. Las propinas en efectivo no se registran en la fuente: el 0 % de `cash` quiere decir que no se sabe, y así está en la descripción de la columna.
- **Día con más viajes:** jueves 12 de diciembre de 2024, 138.207 (`nivel-4/labs/project_final.sql`).
- **Documentación y linaje:** `docker exec dbt dbt docs generate` y, desde `nivel-4/dbt_project`, `python3 -m http.server 9090 --bind 127.0.0.1 --directory target`, con el puerto reenviado como privado.
- Decisiones: DEC-024 a DEC-028.

## 8. Nivel-5: streaming con Kafka y Flink

Todo en `nivel-5/`. Los servicios usan el perfil `level-5` de `docker-compose.yml`.

| Pieza | Qué es | Detalle |
|---|---|---|
| Kafka | `apache/kafka:4.2.0`, sin Zookeeper | `localhost:9092` desde la terminal, `kafka:29092` desde los contenedores |
| Topic | `taxi-trips` | 1 partición; key = fecha del viaje |
| Producer | `streaming/producer.py` | Lee la semana del 1 al 7 de enero de 2024: 168 filas, 559.615 viajes. Sale con error si falta entregar algún evento |
| Consumer | `streaming/consumer.py` | Guarda en `stream_sink` y después anota el offset en Kafka (sin anotación automática) |
| Flink | `flink:2.2.0` + conector de Kafka `5.0.0-2.2` | `flink/trips_per_window.sql`: ventanas de 30 segundos por hora de llegada, no por hora del viaje |

- **Sin perder ni duplicar:** la clave de `stream_sink` es topic + partición + offset, con `ON CONFLICT DO NOTHING`.
- **Prueba de corte:** consumer frenado después del offset 18; al volver siguió en el 19. También se probó matándolo de golpe y haciéndole releer 3 eventos: los descartó por repetidos.
- **Prueba completa (2026-12-21):** Flink, consumer y producer a la vez. 168 eventos guardados, 168 sumados en Flink y 0 horas distintas contra `gold_hourly_demand` (`labs/project_final.sql`).
- **Reinicio sin explicar:** en esa prueba Kafka recibió un `SIGTERM` que no vino de Docker y se reinició solo, justo antes de que el producer empezara a mandar. El producer reintentó y entregó todo. La causa no se encontró.
- **Para repetir la prueba** hay que vaciar el topic **y** `stream_sink`: al recrear el topic los offsets vuelven a 0, y la tabla tomaría los eventos nuevos por repetidos.
- **Memoria:** con Airflow, Kafka y Flink prendidos quedan entre 1 y 2 GB libres de 8.
- Decisión: DEC-029.

## 9. Cómo ejecutarlo

1. `cp .env.example .env` y completar las contraseñas.
2. Si la imagen no existe (Codespace nuevo): `docker build -t airflow-polars:latest -f nivel-2/airflow-image/Dockerfile nivel-2/airflow-image/`.
3. Levantar solo lo necesario: `docker compose up -d postgres postgres-2 redis minio airflow-init airflow-scheduler airflow-worker airflow-webserver airflow-triggerer`.
4. Airflow en el puerto `7777`. Backfill de 2024: `docker exec student-lakehouse-airflow-scheduler-1 airflow dags backfill -s 2024-01-01 -e 2024-12-01 etl_pipeline_polars`.
5. **Antes de apagar el Codespace:** `scripts/lakehouse.sh down`. **Al prenderlo:** `scripts/lakehouse.sh up`. El Codespace corre Docker dentro de un contenedor (docker-in-docker): si se apaga sin detener los servicios, Docker muere de golpe y al volver algunos contenedores pueden no arrancar (código 128, visto en MinIO y en el worker el 2026-12-02, con errores `layer not mounted` en `/tmp/dockerd.log`). Con el apagado prolijo, el arranque siguiente quedó limpio. `up` es idempotente.
6. Revisar el registro: `docker exec postgres-container psql -U postgres -c "SELECT * FROM pipeline_runs ORDER BY id DESC LIMIT 10;"`.
7. dbt (no lo incluye `lakehouse.sh`): `docker compose --profile level-4 up -d dbt`, después `docker exec dbt dbt build`; para apagarlo, `docker stop dbt`.
8. Streaming (tampoco lo incluye `lakehouse.sh`): pasos en el `README.md`. Antes de `lakehouse.sh down`: `docker stop flink-taskmanager flink-jobmanager kafka`. Kafka no tiene volumen: si se recrea el contenedor, volver a correr `bash nivel-5/init_kafka_topics.sh`.

## 10. Mapa de carpetas

| Ruta | Contenido |
|---|---|
| `dags/dag_etl_pipeline_polars.py` | DAG vivo (mensual, 3 tareas) |
| `dags/etl_pipeline_polars/` | Código del pipeline que corre en Airflow |
| `nivel-0/` | Las mismas capas en SQL (raw/curated, vistas, índices) |
| `nivel-1/` | Primera versión en Python + pandas |
| `nivel-2/etl_pipeline-polars/` | Pipeline Polars para correr desde la terminal (apunta a `localhost`) |
| `nivel-2/pandas_vs_polars/` | Benchmarks de Silver pandas contra Polars |
| `nivel-2/airflow-image/` | Dockerfile y requirements de la imagen de Airflow |
| `nivel-3/olap_duckdb/` | Consultas DuckDB sobre MinIO, puente a Polars y prueba de memoria de Arrow |
| `nivel-3/benchmark_duckdb_vs_postgres/` | Benchmark de los dos motores y desglose red / lectura / motor |
| `nivel-4/dbt_project/` | Proyecto dbt: modelos, tests y descripciones |
| `nivel-4/labs/project_final.sql` | Tres consultas de negocio sobre los marts |
| `nivel-5/streaming/` | Producer y consumer de Kafka |
| `nivel-5/flink/` | Consulta de Flink por ventanas |
| `nivel-5/labs/project_final.sql` | Comparación de `stream_sink` con la tabla original |
| `decisions.md`, `decisions_detalle.md` | Registro de decisiones técnicas (resumen y detalle) |
| `config/` | Variables de entorno de los servicios |

## 11. Pendientes

- **Rango hasta diciembre de 2024.** Para meses nuevos: ampliar `end_date` y, idealmente, un sensor que espere el archivo (la fuente publica con ~2 meses de demora).
- **Investigar el 15,2 % de descartes de marzo** (contra 8,1 % en enero) con `pipeline_runs` sobre los 12 meses.
- **Sin tests automatizados** del pipeline de Python (los datos Gold sí tienen tests de dbt).
- **dbt no corre después de Airflow:** si se recarga un mes, hay que correr `dbt build` a mano. Tampoco está en `lakehouse.sh`.
- **Servicios sin usar** en `docker-compose.yml` (Zookeeper, Spark), del material del curso.
- **Kafka sin volumen y con un solo broker:** alcanza para practicar, no para producción.
