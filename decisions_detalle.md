# Registro de Decisiones Técnicas — detalle completo

**Este es el archivo de detalle.** `decisions.md` tiene el índice, el resumen
corto de cada decisión y la lista de pendientes reales — es el que conviene
leer primero. Acá está el razonamiento completo de cada una: alternativa
descartada, cifras exactas, lección aprendida y código afectado. Mismos IDs que
`decisions.md`, en el mismo orden. Las decisiones superadas NO se borran.

> Registro creado el 2026-12-03 a partir de `ESTADO_PROYECTO.md`, `README.md`,
> el historial de Git y las bitácoras de los labs. **Fecha** es el día en que se
> registró; **Fase** indica cuándo se tomó la decisión originalmente.

---

## DEC-001: Capas Bronze/Silver/Gold con MinIO para archivos y PostgreSQL para Gold

**Área:** transversal | **Fase:** nivel-1/2, diseño base | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Pipeline por capas (medallion). Bronze (crudo, intacto) y Silver (limpio) se guardan como Parquet en MinIO, un almacenamiento compatible con S3; Gold (6 tablas agregadas) se guarda en MinIO y además se carga a PostgreSQL para consultarlo con SQL.

**Alternativa descartada:** Un script único que descarga, limpia y resume todo de una vez, guardando todo en PostgreSQL.

**Por qué la descartamos:**
- Si falla el último paso hay que repetir todo; con capas se reprocesa desde la capa anterior.
- Bronze intacto permitió probar el bug de la zona "N/A" (DEC-003) comparando capas, sin volver a descargar.
- Bronze y Silver son archivos grandes que se escriben una vez y se leen enteros: un object storage es más barato y simple que una base. MinIO es además el canal entre las tareas de Airflow, que corren en procesos separados.
- Gold son tablas chicas (40 MB en todo 2024) que consultan analistas: ahí importan el SQL y las transacciones (DEC-008).
- Pasar a S3 real es cambiar el endpoint en la configuración.

**Conclusión:** Siempre guardar la fuente cruda sin modificar antes de transformarla. Usar object storage (Parquet) para capas grandes que se escriben una vez, y una base relacional solo para lo que se sirve con SQL y necesita transacciones.

**Código afectado:** `dags/etl_pipeline_polars/` (`extract.py`, `silver/`, `gold.py`, `load.py`), `docker-compose.yml`.

---

## DEC-002: Polars para transformar, pandas solo para cargar a PostgreSQL

**Área:** transversal | **Fase:** nivel-2 (medido sobre enero 2024) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** La transformación (Silver y Gold) se hace con Polars; la carga de Gold a PostgreSQL sigue con pandas `to_sql`.

**Alternativa descartada:** (a) Todo en pandas, como en nivel-1. (b) Migrar también la carga y usar `COPY`.

**Por qué la descartamos:** Medido sobre 2.724.160 viajes limpios, 2 corridas cada uno:

| Etapa | pandas | Polars | Mejora |
|---|---|---|---|
| Silver (transformar y guardar) | 6,21 s / 5,66 s | 4,45 s / 4,44 s | ~25 % |
| Gold transformación | 1,80 s / 1,82 s | 1,24 s / 1,16 s | ~35 % |
| Gold carga (MinIO + PostgreSQL) | 2,09 s / 1,08 s | 1,64 s / 1,48 s | sin diferencia clara |

- Memoria pico en Silver: ~800 MB (Polars) contra ~1.150 MB (pandas), ~30 % menos.
- En la carga no hubo diferencia medible y las tablas Gold son chicas: `to_sql` es más simple. `COPY` conviene con tablas grandes (ejemplo en `nivel-1/etl_pipeline-v1/load.py`).

**Conclusión:** Elegir la librería por tramo y con mediciones propias, no por moda. Si un tramo no muestra diferencia medible, preferir la opción más simple. Reconsiderar `COPY` solo si las tablas cargadas pasan a ser grandes.

**Lección aprendida:** En Gold se midió la memoria del proceso completo, no de la etapa: ese número no es comparable. Medir siempre lo que corresponde a la etapa.

---

## DEC-003: Polars conserva la zona "N/A"; la versión pandas se retira

**Área:** calidad-datos | **Fase:** nivel-2 | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Se toma como correcta la salida de Polars (23.528 rutas en `gold_route_analysis`, enero 2024) y no se corrige la versión pandas, que se retira (DEC-012).

**Alternativa descartada:** Corregir la lectura en pandas (`keep_default_na=False`) y mantener las dos versiones.

**Por qué la descartamos:** El CSV de zonas tiene una zona llamada literalmente "N/A". `pd.read_csv` la convierte en nulo por defecto: 9.101 viajes afectados y 269 rutas de diferencia (23.259 contra 23.528). Polars conserva el texto. Mantener dos versiones del mismo pipeline duplica el trabajo sin aportar nada una vez elegido Polars.

**Conclusión:** Al leer datos, nunca confiar en los valores por defecto de conversión a nulo; revisar qué textos se interpretan como faltantes. Comparar dos implementaciones del mismo pipeline es una forma barata de encontrar bugs silenciosos.

**Bug evitado:** Pérdida silenciosa de 9.101 viajes en el análisis de rutas.

---

## DEC-004: Secretos fuera de Git, sin rotar contraseñas

**Área:** transversal | **Fase:** nivel-2, lab Fase 1 (2026-11-24) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** `.env` sale de Git (`.gitignore`) y queda `.env.example` sin valores; si falta una credencial, el pipeline frena con un mensaje claro. No se rotan las contraseñas ya publicadas y los `config/*.env` siguen versionados.

**Alternativa descartada:** (a) Rotar todas las contraseñas. (b) Reescribir el historial de Git para borrar las credenciales viejas.

**Por qué la descartamos:** Son credenciales de contenedores locales de práctica, sin datos reales detrás; rotarlas o reescribir el historial es trabajo extra sin un riesgo real que cubrir. Decisión del dueño del repo.

**Conclusión:** Nunca versionar un `.env` con valores; siempre dejar un `.env.example` y fallar con un mensaje claro si falta una variable. Si el proyecto pasa a usar credenciales reales (nube, datos de terceros), rotar todo y sacar también los `config/*.env` del repo.

---

## DEC-005: Dentro de Docker, nombres de servicio en lugar de `localhost`

**Área:** despliegue | **Fase:** nivel-2, lab Fase 2 (2026-11-25) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** El config del pipeline que corre en Airflow apunta a `minio:9000` y `postgres-2`. Los scripts que corren en la terminal del Codespace (nivel-2 de terminal, nivel-3) usan `localhost` y los puertos publicados.

**Alternativa descartada:** Usar `localhost` en todos lados, como el pipeline pensado para la terminal.

**Por qué la descartamos:** Dentro del contenedor del worker, `localhost` es el propio worker: no hay ningún MinIO ni PostgreSQL escuchando ahí y la conexión falla en cada intento. En la red de Docker, el nombre del servicio funciona como dirección y sobrevive a que el contenedor cambie de IP.

**Conclusión:** Siempre elegir el endpoint según dónde corre el código: dentro de la red de Docker, nombre del servicio y puerto interno; desde afuera, `localhost` y puerto publicado. Nunca usar `localhost` en código que corre dentro de un contenedor para llegar a otro.

---

## DEC-006: Imagen propia `airflow-polars` y MinIO de `bitnamilegacy`

**Área:** despliegue | **Fase:** nivel-2, lab Fase 2 (2026-11-25) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Las tareas de Airflow corren sobre una imagen propia, `airflow-polars:latest` (Airflow 2.11.2 + Polars), construida desde `nivel-2/airflow-image/`. MinIO usa `bitnamilegacy/minio:latest`.

**Alternativa descartada:** (a) La imagen oficial de Airflow instalando librerías al arrancar. (b) La imagen oficial de MinIO.

**Por qué la descartamos:**
- La imagen oficial de Airflow no trae Polars; instalarlo en cada arranque es lento y no reproducible. Una imagen propia se construye una vez y la comparten scheduler, worker y webserver.
- La imagen oficial de MinIO ya no se puede descargar. La de `bitnamilegacy` está congelada (mayo 2025), guarda los datos en `/bitnami/minio/data` y no trae consola web (9001): los buckets se revisan con `mc` dentro del contenedor.

**Conclusión:** Si las tareas necesitan librerías que la imagen base no trae, construir una imagen propia en vez de instalar en el arranque. Agregar una librería exige reconstruir la imagen.

**Código afectado:** `nivel-2/airflow-image/Dockerfile`, `nivel-2/airflow-image/requirements.txt`, `docker-compose.yml`.

---

## DEC-007: Un mes por ejecución, con marcadores y particionado `year=/month=`

**Área:** transversal | **Fase:** nivel-2, lab Fase 3 (2026-11-25/27) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** El DAG es `@monthly` (de 2024-01 a 2024-12, `max_active_runs=1`). Cada tarea toma año y mes de `data_interval_start`; el config tiene marcadores `{year}` y `{month}` que completa `resolve_period`. MinIO guarda cada capa en carpetas estilo Hive `year=YYYY/month=MM/`; Gold en PostgreSQL lleva columnas `year` y `month`.

**Alternativa descartada:** (a) DAG diario. (b) Procesar el año completo de una vez. (c) Solo el mes, sin año explícito.

**Por qué la descartamos:**
- La fuente (NYC TLC) publica un archivo por mes, con ~2 meses de demora: no hay archivos diarios.
- La memoria necesaria es la de un mes (~3 M de viajes), no la de un año (~35,6 M), en una máquina de 2 núcleos y 8 GB.
- Reprocesar un mes no toca los demás.
- Año y mes explícitos permiten sumar otros años sin cambiar el diseño (pedido del dueño del repo).
- El particionado Hive después permitió a DuckDB leer solo la carpeta pedida (`Scanning Files: 1/12` para marzo, DEC-016).

**Conclusión:** Alinear la unidad de procesamiento con la unidad en que publica la fuente. Siempre derivar el período del intervalo de la ejecución (`data_interval_start`), nunca de la fecha actual, y nunca armar rutas a mano: completar marcadores del config.

**Código afectado:** `dags/dag_etl_pipeline_polars.py`, `dags/etl_pipeline_polars/config.yml`, `utils.py` (`resolve_period`).

---

## DEC-008: Carga de Gold por período (DELETE + INSERT en una transacción), sin particionamiento nativo de PostgreSQL

**Área:** transversal | **Fase:** nivel-2, lab Fase 3 (2026-11-25/27) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Cada carga Gold hace `BEGIN → DELETE del año y mes → INSERT del año y mes → COMMIT` (`load_period_to_postgres`). Si la tabla existe sin `year`/`month`, frena con un mensaje claro. No se usa el particionamiento nativo de PostgreSQL.

**Alternativa descartada:** (a) Reemplazar la tabla entera en cada carga (diseño anterior). (b) Tablas particionadas nativas de PostgreSQL por mes.

**Por qué la descartamos:**
- Con carga mensual, reemplazar la tabla entera borraría los meses anteriores en cada ejecución.
- La transacción da atomicidad (si el INSERT falla, el mes anterior queda intacto) y aislamiento (quien consulta ve el mes viejo hasta el COMMIT). Eso hace seguros los reintentos: probado con una falla real, marzo quedó en 747 filas / 3.036.554 viajes en todas las vueltas (DEC-011).
- Las 6 tablas Gold suman 40 MB en todo 2024: el particionamiento nativo agrega complejidad sin beneficio medible.

**Conclusión:** Siempre que una ejecución procesa un período, cargar reemplazando solo ese período dentro de una transacción. Reconsiderar el particionamiento nativo solo si las tablas crecen al punto de que borrar un período sea lento.

---

## DEC-009: Backfill explícito en vez de borrar el historial de Airflow

**Área:** despliegue | **Fase:** nivel-2, lab Fase 3 (2026-11-27) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Recuperar 2024 con `airflow dags backfill -s 2024-01-01 -e 2024-12-01 etl_pipeline_polars`.

**Alternativa descartada:** Borrar las ejecuciones registradas del DAG para que `catchup=True` las creara solo.

**Por qué la descartamos:** El catchup arranca desde la última ejecución registrada, no desde `start_date`. La versión diaria anterior (mismo `dag_id`) ya había corrido el 2026-11-26, después del `end_date`: para Airflow no faltaba nada. El backfill explícito resolvió sin perder historial: 12/12 ejecuciones en verde, 36 tareas, ~5 minutos.

**Conclusión:** Si se cambia el horario de un DAG que ya tiene historia, usar backfill explícito en vez de borrar ejecuciones. Recordar que las ejecuciones de tipo backfill no las relanza el scheduler: se relanzan con el mismo comando `backfill` (`--reset-dagruns` o `--rerun-failed-tasks`).

---

## DEC-010: `pipeline_runs` en conexión propia, fuera de la transacción de Gold

**Área:** transversal | **Fase:** nivel-2, lab Fase 5 (2026-11-30) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Cada etapa escribe una fila en `pipeline_runs` (período, etapa, run id e intento de Airflow, estado, filas de entrada/salida/descartadas, duración, error), salga bien o mal, en una conexión propia. Si registrar falla, solo se avisa en el log.

**Alternativa descartada:** (a) Registrar dentro de la misma transacción de la carga Gold. (b) Depender solo de los logs de Airflow.

**Por qué la descartamos:**
- Dentro de la transacción, una carga deshecha borraría también la fila que dice "falló": el registro desaparecería justo cuando más se necesita.
- Si registrar pudiera lanzar errores, taparía el error real de la etapa.
- Con los logs, "¿qué falló anoche?" exige entrar a Airflow; con la tabla es un `SELECT`. En su primera prueba mostró la fila `failed` con su error y, debajo, el reintento `success`, y que marzo descartó el 15,2 % de los viajes contra el 8,1 % de enero.

**Conclusión:** Nunca registrar el resultado de una operación dentro de la misma transacción que esa operación. El registro nunca debe poder romper ni tapar el error de la tarea.

**Código afectado:** `dags/etl_pipeline_polars/run_log.py`, `main.py`, `dags/dag_etl_pipeline_polars.py`.

---

## DEC-011: Reintentos (1, a los 2 minutos) probados con una falla real

**Área:** despliegue | **Fase:** nivel-2, lab Fase 4 (2026-11-30) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** `retries=1` con `retry_delay` de 2 minutos, validado apagando MinIO a mitad de una ejecución de marzo.

**Alternativa descartada:** Dejar los reintentos configurados sin probarlos.

**Por qué la descartamos:** Configurar no es comprobar. La prueba mostró los dos casos: con MinIO apagado ~30 s, Silver falló y el reintento automático salió bien; con MinIO apagado más que la espera, el reintento también falló, la ejecución quedó en rojo y se recuperó relanzando solo las tareas fallidas (Bronze no se repitió). En todas las vueltas Gold de marzo quedó en 747 filas / 3.036.554 viajes, sin duplicados.

**Conclusión:** Siempre probar la recuperación con una falla provocada antes de confiar en los reintentos. Los reintentos solo son seguros si la tarea es idempotente (DEC-008); para fallas más largas que la espera, relanzar solo lo fallido.

---

## DEC-012: Retirar los DAGs y el código pandas viejos

**Área:** trazabilidad | **Fase:** nivel-2, lab Fase 6 (2026-11-30) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Se borraron `etl_pipeline_v2`, `etl_pipeline` y `etl_fase2_monolith` junto con `dags/etl_pipeline_v2/` (1.130 líneas, commit `41d2b90`). El pipeline pandas original queda en `nivel-1/`.

**Alternativa descartada:** Dejarlos en `dags/`, pausados.

**Por qué la descartamos:** El scheduler los seguía leyendo en cada ciclo, la interfaz mostraba cuatro DAGs para el mismo trabajo sin dejar claro cuál era el vivo, y el código pandas tenía el bug "N/A" sin corregir (DEC-003). Siguen disponibles en el historial de Git.

**Conclusión:** Cuando un pipeline reemplaza a otro, retirar el viejo de la carpeta que lee el orquestador; el historial de Git alcanza como respaldo.

---

## DEC-013: Arranque y apagado prolijos con `scripts/lakehouse.sh`

**Área:** setup | **Fase:** 2026-12-02 | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Al prender el Codespace, `scripts/lakehouse.sh up` (levanta lo que falte y espera a que todo esté sano, idempotente); antes de apagarlo, `scripts/lakehouse.sh down`.

**Alternativa descartada:** Confiar en `restart: always` y apagar el Codespace directamente.

**Por qué la descartamos:** El Codespace corre Docker dentro de un contenedor: si se apaga sin detener los servicios, Docker muere de golpe y al volver algunos contenedores no arrancan (código 128, visto en MinIO y en el worker, con errores `layer not mounted`). Con el apagado prolijo, el arranque siguiente quedó limpio.

**Conclusión:** Nunca apagar el Codespace con los servicios corriendo: siempre `lakehouse.sh down` antes y `lakehouse.sh up` al volver.

**Código afectado:** `scripts/lakehouse.sh` (commit `813b751`).

---

## DEC-014: Versiones fijas en la imagen de Airflow

**Área:** setup | **Fase:** 2026-12-02 | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** `nivel-2/airflow-image/requirements.txt` fija cada librería a la versión que corrió el backfill de 2024 y la prueba de falla (por ejemplo `polars[pyarrow]==2.2.0`, `pandas==2.1.4`, `sqlalchemy==1.4.54`), y el Dockerfile fija `apache-airflow` a la versión de la imagen base para que pip no la cambie al resolver dependencias.

**Alternativa descartada:** Versiones sin fijar.

**Por qué la descartamos:** Sin versiones fijas, reconstruir la imagen otro día puede traer versiones distintas a las que se probaron, y romper el pipeline sin ningún cambio de código.

**Conclusión:** Siempre fijar las versiones de una imagen que ya está validada. Para actualizar una librería: cambiar el número, reconstruir la imagen y volver a probar.

**Código afectado:** `nivel-2/airflow-image/Dockerfile`, `nivel-2/airflow-image/requirements.txt` (commit `ed718f9`).

---

## DEC-015: Borrar los Parquet sin particionar del diseño viejo

**Área:** trazabilidad | **Fase:** nivel-3, Lab 1 (2026-12-02) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Se borraron de MinIO 8 archivos de enero 2024 del diseño anterior al particionado: 6 en `gold/yellow_taxi/*.parquet`, 1 en Silver (81 MB) y 1 en Bronze (48 MB). Quedaron gold 72, silver 12 y bronze 13 objetos.

**Alternativa descartada:** Dejarlos y usar siempre un comodín preciso (`year=*/month=*/`).

**Por qué la descartamos:** El DAG no los lee (los escribieron los pipelines de terminal de `nivel-1/` y `nivel-2/`). Con un comodín amplio como `**/*.parquet`, DuckDB los mezclaba y enero se contaba dos veces (~2,7 M de viajes de más en Silver). Depender de que todos recuerden el comodín correcto es frágil.

**Conclusión:** Cuando cambia el diseño de rutas, borrar los archivos del diseño viejo en vez de esquivarlos con filtros. Ojo: correr `nivel-2/etl_pipeline-polars` desde la terminal los vuelve a crear.

---

## DEC-016: DuckDB para analizar los Parquet de MinIO; PostgreSQL sigue para servir y registrar

**Área:** transversal | **Fase:** nivel-3, Lab 1 (2026-12-02) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Las consultas de análisis se hacen con DuckDB (base embebida, sin servidor) leyendo directo los Parquet particionados de MinIO con `hive_partitioning`. PostgreSQL sigue sirviendo Gold y guardando `pipeline_runs`.

**Alternativa descartada:** (a) Cargar Silver a PostgreSQL para analizarlo con SQL. (b) Reemplazar PostgreSQL por DuckDB.

**Por qué la descartamos:**
- DuckDB consulta los archivos donde están, sin carga previa: `queries.py` responde 6 consultas sobre los 12 meses de Gold en 0,7 s, y para marzo lee 1 archivo de 12 (`Scanning Files: 1/12`). Cargar los 35,6 M de viajes de Silver a PostgreSQL solo para analizarlos sería un paso de carga entero.
- PostgreSQL es OLTP: es mejor para escrituras chicas con transacciones (la carga por período de DEC-008 y `pipeline_runs`), que DuckDB no reemplaza.
- Validado: las dos copias de Gold (MinIO vía DuckDB y PostgreSQL) coinciden mes a mes en las 6 tablas.

**Conclusión:** Para analizar datos que ya están en Parquet, consultarlos en su lugar con DuckDB antes de cargarlos a una base. Usar PostgreSQL para lo transaccional y para servir tablas chicas.

**Código afectado:** `nivel-3/olap_duckdb/queries.py` (commit `0ba6f24`).

---

## DEC-017: Scripts del nivel-3 leen las credenciales de `config/*.env`

**Área:** setup | **Fase:** nivel-3, Lab 1 (2026-12-02) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Los scripts de `nivel-3/` leen `config/minio.env` y `config/postgres.env` con python-dotenv (los mismos archivos que usan los contenedores) y nunca imprimen los valores. No se crea `nivel-3/.env`.

**Alternativa descartada:** Un `nivel-3/.env` propio con las contraseñas escritas, como propone el material del curso.

**Por qué la descartamos:** Una sola fuente de credenciales: si cambia una contraseña, cambia en un lugar. El nivel-3 no agrega ningún secreto nuevo al repo.

**Conclusión:** Nunca duplicar credenciales en un archivo nuevo si ya existe uno que las define; leerlas del existente y nunca imprimirlas. Si DEC-004 cambia (credenciales reales), esto se revisa junto con él.

---

## DEC-018: Tipar `year` y `month` al leer particiones Hive

**Área:** importacion | **Fase:** nivel-3, Lab 1 (2026-12-02) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Leer las particiones con `hive_types = {'year': INTEGER, 'month': INTEGER}`.

**Alternativa descartada:** Dejar que DuckDB detecte los tipos solo.

**Por qué la descartamos:** DuckDB detectaba `year` como número pero `month` como texto (`'03'`), por el cero adelante. Ordenar y comparar meses como texto da resultados frágiles (filtrar por `month = 1` funcionaba solo por conversión implícita).

**Conclusión:** Siempre declarar el tipo de las columnas de partición al leer carpetas Hive; nunca confiar en la autodetección cuando los valores tienen ceros adelante.

---

## DEC-019: Pasar de DuckDB a Polars con Arrow y `rechunk=False`

**Área:** transversal | **Fase:** nivel-3, Lab 2 (2026-12-03) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** El traspaso DuckDB → Polars usa una tabla Arrow (`to_arrow_table()`) y `pl.from_arrow(..., rechunk=False)`.

**Alternativa descartada:** (a) Pasar los datos como filas de Python (`fetchall()` + `pl.DataFrame`). (b) `pl.from_arrow` con su valor por defecto (`rechunk=True`).

**Por qué la descartamos:** Sobre 3.036.554 viajes de marzo (3 columnas), mediana de 3 repeticiones en procesos separados:

| Método | Tiempo | RAM extra |
|---|---|---|
| Arrow | 0,15 s | 120 MB |
| Filas de Python | 2,32 s | 1.037 MB |

Filas de Python es 15× más lento y usa 9× más RAM; con el año completo necesitaría ~12 GB y no entra en la máquina de 8 GB. Además, DuckDB entrega cada columna en 4 bloques y `rechunk=True` los junta copiando (82–522 ms); con `rechunk=False` el paso tarda 0,1–0,5 ms y la columna de Polars apunta a la misma memoria que la de DuckDB (verificado por dirección de memoria).

**Conclusión:** Siempre pasar datos entre librerías por Arrow, nunca por filas de Python. Usar `rechunk=False` cuando el objetivo es no copiar, y verificar el "cero copias" midiendo en vez de darlo por hecho.

**Código afectado:** `nivel-3/olap_duckdb/duckdb_polars_bridge.py`, `arrow_memory_test.py` (commit `bcca586`).

---

## DEC-020: Medir la memoria con el pico del proceso, sobre Silver, en procesos separados

**Área:** evaluacion | **Fase:** nivel-3, Lab 2 (2026-12-03) | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** La comparación de memoria usa el pico de RAM de todo el proceso (`ru_maxrss`), cada medición en un proceso nuevo, 3 repeticiones (mediana), sobre un mes de Silver (~3 M de filas).

**Alternativa descartada:** El método del material del curso: `tracemalloc` sobre una tabla Gold de 253 filas, en el mismo proceso.

**Por qué la descartamos:**
- `tracemalloc` solo ve la memoria que reserva Python, no la de DuckDB ni la de Arrow: subestima justo el método que se quiere medir.
- Con 253 filas la diferencia no se nota (el material incluso mostró a Arrow usando más memoria).
- Medir en el mismo proceso deja memoria de una medición a la siguiente.
- Un mes y no el año: el Codespace tiene ~3–4,7 GB libres con el stack arriba, y el método por filas no entraría con 35,6 M de viajes.

**Conclusión:** Siempre medir memoria con una herramienta que vea toda la memoria del proceso, en procesos separados y con varias repeticiones, sobre un volumen representativo que entre en la máquina.

---

## DEC-021: Descartar en Silver los viajes que empiezan fuera del mes procesado

**Área:** calidad-datos | **Fase:** nivel-3, hallazgo del Lab 1 (2026-12-02), corregido 2026-12-03 | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Nueva regla `filter_outside_period` en Silver: solo se conservan los viajes cuyo inicio cae en [1.º del mes, 1.º del mes siguiente). Se reprocesó todo 2024 con backfill (12/12 en verde, 17–23 s por mes).

**Alternativa descartada:** (a) Dejarlos (son el 0,001 %). (b) Filtrarlos solo al consultar, en cada análisis.

**Por qué la descartamos:** Los archivos de la fuente traían 414 viajes con fechas imposibles (2002, 2008, 2009, hasta 2026-06). En Gold aparecían como días y horas que no pertenecen al período: `daily_summary` de 2024 tenía 419 días. Filtrar en cada consulta obliga a que todos lo recuerden. Resultado después de la regla: 35.634.338 viajes (−414), 0 fuera de su mes, 366 días en `daily_summary`, 8.783 horas en `hourly_demand` (366 × 24 − 1 por el cambio de horario), y MinIO = PostgreSQL mes a mes en las 6 tablas.

**Conclusión:** Si un archivo representa un período, validar en Silver que cada registro pertenezca a ese período. Siempre buscar errores de la fuente con consultas de control (fechas, rangos) en vez de suponer que vienen limpios. Probar una regla nueva primero en un mes y después reprocesar el resto.

**Bug evitado:** Gold con días y horas fuera del año, que un gráfico por fecha mostraría como datos reales.

**Código afectado:** `dags/etl_pipeline_polars/silver/transform_silver.py`, `dags/etl_pipeline_polars/main.py` (commit `1040b9a`).

---

## DEC-022: Comparar motores con el mismo SQL, mismas filas verificadas y desglose del tiempo

**Área:** evaluacion | **Fase:** nivel-3, Lab 3 | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** El benchmark DuckDB contra PostgreSQL usa un único archivo de consultas (`bench_queries.py`) que los dos motores ejecutan con el mismo texto SQL; antes de medir se comprueba que devuelvan exactamente las mismas filas, con precisión explícita en los redondeos (`numeric(24, 10)`). Cada consulta: 1 vuelta de calentamiento + mediana de 5. El tiempo se separa en red, lectura del archivo y motor, con una fase extra (DuckDB con las tablas en memoria) para comparar los motores en igualdad.

**Alternativa descartada:** (a) Copiar las consultas del curso en dos scripts y comparar tiempos directamente. (b) Promediar 3 corridas. (c) Desglosar solo en red y "lectura + motor", como el material.

**Por qué la descartamos:** Sin verificar las filas, DuckDB daba 1 centavo de más en 24 filas: `numeric` sin precisión es `DECIMAL(18,3)` y redondeaba dos veces (18,5349 → 18,535 → 18,54). Con números de 1 ms, una corrida lenta suelta arruina un promedio (la misma consulta dio 2 y 38 ms de red en dos corridas). Sin la fase de motor en igualdad, la conclusión del material ("el motor no es el diferenciador") parecía cierta; con ella, en el ranking de 306.230 filas el motor de DuckDB tardó 45–66 ms contra 860–1.000 ms de PostgreSQL (ordena en disco con `work_mem` = 4 MB), mientras que en tablas chicas los dos tardan 1–4 ms y DuckDB pierde por la red (8–20 ms por consulta).

**Conclusión:** Nunca comparar tiempos de dos motores sin comprobar antes que devuelvan las mismas filas; siempre declarar la precisión de los `numeric`. Medir con calentamiento y mediana, y concluir por orden de magnitud. Si se quiere comparar motores, ponerlos en igualdad de condiciones (datos en memoria en los dos) en vez de comparar caminos completos.

**Lección aprendida:** Con poco dato manda el viaje (red); con mucho dato manda el motor.

**Código afectado:** `nivel-3/benchmark_duckdb_vs_postgres/` (`bench_queries.py`, `bench_postgres.py`, `bench_duckdb.py`, `bench_overhead_desglose.py`; commit `eb470ad`).

---

## DEC-023: README y ESTADO actualizados en el cierre de cada nivel con cifras verificadas

**Área:** trazabilidad | **Fase:** cierre del nivel-3 | **Fecha:** 2026-12-03 | **Estado:** Vigente

**Decisión:** Al cerrar el nivel-3 se actualizaron `README.md` y `ESTADO_PROYECTO.md` con cifras consultadas en ese momento a PostgreSQL: 35.634.338 viajes, 366 días, 8.783 horas, 306.230 rutas, enero 2.724.143. Se agregó la sección del nivel-3 y se quitó "versiones sin fijar".

**Alternativa descartada:** Dejar los documentos como estaban hasta un cambio grande, o actualizarlos con las cifras anteriores.

**Por qué la descartamos:** Seguían diciendo ~35,6 M sin la corrección de DEC-021, 306.231 rutas, enero 749 filas / 2.724.160 viajes y "versiones sin fijar" pese a DEC-014. Un lector (o una entrevista) habría encontrado números que ya no coinciden con la base.

**Conclusión:** Siempre que un cambio altere una cifra publicada, actualizar README y ESTADO en el mismo cierre, con números consultados a la base en ese momento, nunca copiados de una sesión anterior. Si una cifra vieja tiene valor histórico, dejarla marcada como "antes de" en vez de borrarla.

**Código afectado:** `README.md`, `ESTADO_PROYECTO.md`.

---

## DEC-024: Fijar `dbt-core` en la imagen de dbt

**Área:** setup | **Fase:** nivel-4, Lab 1 | **Fecha:** 2026-12-06 | **Estado:** Vigente

**Decisión:** `Dockerfile.dbt` instala `dbt-core==1.12.8` (la última estable de la rama v1 ese día) junto con `dbt-postgres==1.10.1`.

**Alternativa descartada:** (a) Dejar fijo solo `dbt-postgres==1.10.1`, como venía en el material del curso. (b) Pasar a dbt v2.

**Por qué la descartamos:** Con solo el adaptador fijo, pip eligió por su cuenta la versión de dbt e instaló una beta (1.13.0-b1). Reconstruir la imagen otro día podía traer una versión distinta sin ningún cambio en el repo. dbt v2 queda afuera porque el material del curso usa la v1. Con 1.12.8 se verificó la conexión (`dbt debug`), 2 modelos y 2 tests de prueba.

**Conclusión:** Siempre fijar el paquete principal además de su adaptador, y mirar la versión instalada después de construir la imagen. Para actualizar: cambiar el número, reconstruir y volver a correr `dbt debug`, `dbt run` y `dbt test`. Es la misma regla de DEC-014 aplicada a dbt.

**Código afectado:** `Dockerfile.dbt` (commit `3387b40`).

---

## DEC-025: dbt lee las tablas Gold reales, sin los datos semilla del curso

**Área:** transversal | **Fase:** nivel-4, Lab 1 | **Fecha:** 2026-12-06 | **Estado:** Vigente

**Decisión:** El servicio `dbt` se conecta a la base `postgres`, donde el pipeline ya carga las 6 tablas `gold_*` de 2024. Crea sus objetos en esquemas aparte (`dbt_dev*`) y no carga datos al arrancar: el contenedor queda prendido esperando comandos.

**Alternativa descartada:** El camino del material: una base `ny_taxi` con 4 tablas Gold inventadas, cargadas por un script de inicio.

**Por qué la descartamos:** La semilla tiene 7 días y 12 zonas, y columnas que este proyecto no tiene (`pickup_borough`, `total_passengers`, `avg_speed_mph`). Las tablas reales cubren los 366 días de 2024 (35.634.338 viajes, cifra de DEC-023), así que los tests revisan datos de verdad y los totales se pueden comparar con los ya verificados. El costo es reescribir los modelos del curso sobre las columnas propias.

**Conclusión:** Si ya hay datos propios validados, adaptar los modelos a ellos en vez de cargar datos de ejemplo. Nunca escribir en las tablas fuente desde dbt, ni siquiera para ver fallar un test: romper la regla, no los datos.

**Código afectado:** `docker-compose.yml` (servicio `dbt`), `nivel-4/dbt_project/profiles.yml` (commit `3387b40`).

---

## DEC-026: Modelos dbt por mes y tipo de zona, en vez del cruce día × zona del curso

**Área:** modelado | **Fase:** nivel-4, Lab 2 | **Fecha:** 2026-12-07 | **Estado:** Vigente

**Decisión:** `int_monthly_zone_share` compara cada zona con el total de su mes (porcentaje y puesto), `int_monthly_payment_tips` cruza ingresos y propinas por forma de pago, año y mes, y `dim_zones` describe cada zona con `zone_type` (`Airport`, `City`, `Other`).

**Alternativa descartada:** (a) El `CROSS JOIN` del material entre cada día y las zonas top. (b) Agrupar por `borough`, como el material.

**Por qué la descartamos:** Las zonas top del `CROSS JOIN` no dependen del día: se repetirían iguales en los 366 días sin agregar información. Las tablas Gold no traen `borough`, y sumarlo exigía cambiar el pipeline. `zone_type` sale del nombre de la zona y ya responde algo útil: los aeropuertos son el 8,7 % de los viajes y el 23,1 % de los ingresos. Los marts conservan los 35.634.338 viajes y `dim_zones` tiene 261 zonas sin repetir.

**Conclusión:** Siempre llevar las dos tablas al mismo nivel de detalle antes de cruzarlas, y cruzar por todas las columnas que definen la fila (incluido el año, aunque hoy haya uno solo). Después de cada cruce, comprobar que el total de viajes no cambie.

**Código afectado:** `nivel-4/dbt_project/models/intermediate/`, `nivel-4/dbt_project/models/marts/` (commit `22c001f`).

---

## DEC-027: Test propio que compara los totales de viajes de los dos marts

**Área:** calidad-datos | **Fase:** nivel-4, Lab 3 | **Fecha:** 2026-12-09 | **Estado:** Vigente

**Decisión:** El test propio `tests/assert_same_total_trips.sql` devuelve una fila, y por lo tanto falla, si `fct_zone_performance` y `fct_daily_summary` no suman la misma cantidad de viajes. Hoy pasa: los dos suman 35.634.338.

**Alternativa descartada:** El test del material, `assert_positive_trips.sql`, que busca días con `total_trips <= 0`.

**Por qué la descartamos:** En este proyecto, un día sin viajes o con viajes negativos no aparece: Silver ya filtra los viajes fuera de su período y `fct_daily_summary` tiene los 366 días. El error que sí puede pasar es repetir filas al cruzar tablas de distinto nivel de detalle (DEC-026): no da error, da un total inflado. Ningún test de una sola columna lo detecta, y comparar dos tablas que cuentan los mismos viajes por caminos distintos (por zona y por día) sí. En el mismo lab se rompió a propósito otra regla (`accepted_values` de `zone_type`, sin `Airport`) para ver cómo avisa dbt: 1 error, y 4 de 4 en verde al arreglarla.

**Conclusión:** Si dos tablas cuentan lo mismo por caminos distintos, escribir un test que compare sus totales. Cuando un test falla, decidir primero si está mal el dato o la regla, y nunca aflojar una regla solo para que pase.

**Código afectado:** `nivel-4/dbt_project/tests/assert_same_total_trips.sql` (commit `6bda19a`).

---

## DEC-028: Documentación dbt servida desde el Codespace, sin publicar puertos

**Área:** transversal | **Fase:** nivel-4, Lab 3 | **Fecha:** 2026-12-09 | **Estado:** Vigente

**Decisión:** Generar la página con `docker exec dbt dbt docs generate` y servirla desde la terminal del Codespace con `python3 -m http.server 9090 --bind 127.0.0.1 --directory target`. El puerto 9090 se reenvía como privado y se cierra con `Ctrl + C`.

**Alternativa descartada:** Publicar un puerto del contenedor `dbt` en `docker-compose.yml` y usar `dbt docs serve`, como el material (`localhost:9090`).

**Por qué la descartamos:** El servicio `dbt` no publica puertos y queda prendido con `sleep infinity`; publicar uno exige recrear el contenedor y cambiar la infraestructura para una página que se mira de vez en cuando. La carpeta `target/` está montada en el Codespace, así que alcanza con servirla desde ahí. Con `127.0.0.1` y el puerto privado, la página no queda abierta a internet.

**Conclusión:** Servir la documentación solo mientras se la mira, en `127.0.0.1` y con el puerto reenviado como privado. Volver a correr `dbt docs generate` después de cambiar modelos o descripciones.

---

## DEC-029: Kafka con versión fija y sin Zookeeper

**Área:** despliegue | **Fase:** nivel-5, Lab 1 | **Fecha:** 2026-12-21 | **Estado:** Vigente

**Decisión:** El servicio `kafka` usa `apache/kafka:4.2.0`, no depende de `zookeeper` y anuncia dos direcciones: `localhost:9092` para los scripts de la terminal y `kafka:29092` para los contenedores (Flink).

**Alternativa descartada:** Dejar `apache/kafka:latest` con Zookeeper prendido y una sola dirección, como venía en `docker-compose.yml`.

**Por qué la descartamos:** `latest` puede traer otra versión sin aviso (mismo riesgo que DEC-024). Kafka 4 se coordina solo, así que Zookeeper ocuparía memoria sin que nadie lo use. Y con una sola dirección `localhost`, un contenedor que quisiera leer eventos se conectaría a sí mismo (misma lógica que DEC-005).

**Conclusión:** Fijar la versión, no levantar servicios que nadie usa y dar a los contenedores una dirección propia. El servicio `zookeeper` sigue definido en `docker-compose.yml`, por eso se prende solo Kafka: `docker compose --profile level-5 up -d kafka`.

**Código afectado:** `docker-compose.yml`, `nivel-5/init_kafka_topics.sh`.

---
