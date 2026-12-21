# Pipeline de datos de taxis de NYC

Pipeline batch que convierte los viajes crudos de taxis amarillos de Nueva York en tablas listas para responder preguntas de negocio: **¿en qué horarios se concentra la demanda?, ¿qué zonas y rutas mueven más viajes e ingresos?, ¿cómo cambian las propinas según la forma de pago?**, etc.

Cada mes de datos llega solo a esas tablas, de forma **automática, verificable y repetible**. Si algo falla en cualquier punto, se reintenta sin perder ni duplicar nada, y cada etapa deja registro de cómo le fue. Hoy tiene cargado **todo 2024: 35.634.338 viajes**, procesados mes a mes con **Polars**, guardados en **MinIO** y **PostgreSQL** y orquestados con **Airflow**. Para analizarlos sin cargarlos en ninguna base, se consultan los Parquet directo con **DuckDB**. Encima de las tablas Gold, **dbt** arma las tablas que se consultan, con 21 tests que avisan si un dato o un cruce sale mal. Además, una parte de práctica en **streaming** pasa una semana de viajes por **Kafka** y **Flink**.

## Hallazgos clave

- **Todo 2024 en ~5 minutos:** 12 ejecuciones mensuales, **36 de 36 tareas en verde**.
- **Polars contra pandas, medido:** en la limpieza, **~25 % más rápido y ~30 % menos memoria** sobre 2,7 M de viajes.
- **Un bug silencioso, encontrado comparando versiones:** pandas convertía en nulo una zona llamada literalmente **"N/A"** y perdía **9.101 viajes** en el análisis de rutas.
- **Probado con una falla real:** apagué el almacenamiento a mitad de una ejecución; Airflow reintentó solo a los 2 minutos y los conteos quedaron idénticos (**747 filas / 3.036.554 viajes** en marzo, en ese momento), sin duplicados.
- **414 viajes fuera de su mes, encontrados analizando:** el archivo de cada mes traía viajes con fechas de 2002 a 2026, y por eso 2024 tenía **419 días** en Gold. Una regla nueva en Silver los descarta; tras reprocesar el año quedan **366 días**.
- **Analizar sin cargar, medido:** DuckDB responde 5 preguntas sobre los 35,6 M de viajes en **~3 s**, leyendo los Parquet donde están. En un ranking de 306 mil filas fue **~20 veces más rápido** que PostgreSQL, que se quedaba sin memoria para ordenar y usaba el disco.
- **Los aeropuertos: 9 % de los viajes, 23 % de los ingresos.** Con dbt clasifiqué cada zona y crucé: un viaje desde un aeropuerto deja **~77 USD**, contra **~24 USD** en la ciudad. Son viajes más largos, no más caros por milla.
- **Streaming sin perder ni duplicar, probado:** frené el consumer de Kafka a mitad de camino y retomó donde iba. En la prueba completa, los **559.615 viajes** de la semana coincidieron con la tabla original, **hora por hora**.

## El problema

Un script que descarga, limpia y resume todo de una vez se rompe en cuanto algo sale mal. Si falla el último paso, hay que repetir todo. Si cambia una regla de limpieza, ya no está el dato original. Si se relanza por error, duplica datos. Y un año entero no entra en la memoria de una máquina chica.

---

## Cómo funciona

```
 NYC TLC (internet)        MinIO (archivos)                         PostgreSQL (tablas)
 ┌──────────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌─────────────────────┐
 │ Parquet del  │──►│  BRONZE  │──►│  SILVER  │──►│   GOLD   │──►│ 6 tablas gold_*     │
 │ mes + zonas  │   │  crudo   │   │  limpio  │   │ agregado │   │ con year y month    │
 └──────────────┘   └──────────┘   └──────────┘   └──────────┘   └─────────────────────┘
   Airflow: una ejecución por mes → extract_bronze ──► process_silver ──► process_gold
```

1. **Bronze:** descarga el Parquet del mes y el CSV de 265 zonas, y los guarda **sin tocarlos**. Si ya están, no los vuelve a bajar.
2. **Silver:** descarta los viajes imposibles (sin pasajeros, distancia 0, tarifa negativa, llegada antes de la salida) y los que no empiezan en el mes procesado (414 en todo 2024). En enero fueron 240.481 de 2.964.624. Agrega duración, velocidad, hora y % de propina, y procesa **de a un bloque por vez** para no cargar el archivo entero en memoria.
3. **Gold:** calcula 6 tablas de negocio (demanda por hora, zonas, propinas, resumen diario, ingresos por forma de pago y rutas) y las carga a PostgreSQL.

**¿Por qué MinIO para Bronze y Silver?** MinIO es un almacenamiento de objetos compatible con Amazon S3: un "S3 propio" que corre en local. Bronze y Silver son archivos grandes que se escriben una vez y se leen enteros, y para eso es más barato y simple que una base de datos. Además es el **canal entre las tareas de Airflow**: cada una corre en un proceso separado, deja su resultado ahí y la siguiente lo lee. Pasarlo a S3 en la nube es cambiar una dirección en la configuración.

**¿Por qué PostgreSQL para Gold?** Es una base de datos relacional: tablas con tipos, SQL y transacciones. Gold son tablas chicas que consultan analistas y dashboards, así que lo importante es responder rápido con SQL. Las **transacciones** permiten reemplazar un mes "todo o nada", y en eso se apoya la idempotencia.

**¿Qué hace Airflow?** Es el orquestador: decide qué se corre, cuándo y en qué orden, reintenta lo que falla y guarda el historial. No procesa datos.

| Opción | Valor | Para qué |
|---|---|---|
| Tareas | `extract_bronze → process_silver → process_gold` | Si falla Gold, se reintenta solo Gold |
| Horario | `@monthly`, de 2024-01 a 2024-12 | Una ejecución por mes, igual que la fuente |
| Período | `data_interval_start` | La ejecución de marzo siempre procesa marzo, aunque se reintente meses después |
| Concurrencia | `max_active_runs=1` | Un mes por vez, para no pasarse de memoria |
| Reintentos | 1, a los 2 minutos | Recuperarse de fallos transitorios |

Corre con CeleryExecutor (scheduler, worker y Redis) sobre una imagen propia, `airflow-polars:latest`, porque la oficial no trae Polars.

**¿Cómo se sabe qué pasó en cada ejecución?** Cada etapa escribe una fila en la tabla `pipeline_runs` de PostgreSQL: mes, etapa, intento, estado, filas que entraron y salieron, descartes, duración y error. "¿Qué falló anoche?" se responde con un `SELECT`, sin entrar a los logs.

---

## Decisiones técnicas

### 1. Cinco piezas, cada una con un solo trabajo
| Pieza | Responsabilidad |
|---|---|
| `extract.py` | Descargar a Bronze y validar |
| `silver/` | Limpiar y enriquecer |
| `gold.py` + `load.py` | Agregar las 6 tablas y cargarlas a PostgreSQL |
| `utils.py` + `run_log.py` | Configuración, secretos, período, métricas y registro de ejecuciones |
| `main.py` | Elegir qué etapas correr y para qué año y mes |

**Por qué:** cada etapa se corrige y se prueba sola, y `main.py` permite correr etapas sueltas (`--stages gold --year 2024 --month 3`). Eso es lo que hace posible un DAG de 3 tareas reintentables. Los errores **se propagan** en vez de esconderse, así Airflow marca la tarea en rojo y reintenta.

### 2. Idempotencia: correrlo dos veces da lo mismo que una
No vuelve a descargar lo que ya está en Bronze, cada mes escribe solo en su carpeta y en PostgreSQL cada carga hace **`BEGIN → DELETE del mes → INSERT del mes → COMMIT`**. Si el INSERT falla, se deshace todo y el mes anterior queda intacto.
**Por qué:** los pipelines se reintentan todo el tiempo. Antes, Gold reemplazaba la tabla entera: con un solo mes andaba, pero con carga mensual cada ejecución habría borrado los meses anteriores.

### 3. Particionado por fecha
La configuración tiene marcadores `{year}` y `{month}` que se completan en cada ejecución. MinIO usa carpetas `year=2024/month=03/` y las tablas Gold, columnas `year` y `month`.
**Por qué:** reprocesar un mes no toca los demás y la memoria necesaria es la de un mes, no la de un año. No usé el particionamiento nativo de PostgreSQL porque, con este tamaño de tablas, no se justifica la complejidad.

### 4. Polars para transformar, pandas solo para cargar
Migré la transformación a Polars midiendo las dos versiones. La carga sigue con pandas `to_sql`.
**Por qué:** ahí no hubo diferencia medible, las tablas Gold son chicas y prioricé la simplicidad. `COPY` queda como opción si algún día se cargan tablas grandes.

### 5. Backfill explícito en vez de borrar historial
Al pasar el DAG a mensual, Airflow no creó ninguna ejecución de 2024. El catchup arranca desde la **última ejecución registrada**, y la versión diaria anterior ya había corrido después del fin del rango.
**Por qué:** en vez de borrar el historial de Airflow, lancé un backfill explícito de los 12 meses.

### 6. Secretos fuera del repo
El `.env` sale de Git y queda un `.env.example` sin valores. Si falta una credencial, el pipeline frena con un mensaje claro.
**Por qué:** las credenciales no se versionan. Las versiones viejas siguen en el historial; como son de contenedores locales de práctica, no las roté.

### 7. Registro de ejecuciones (observabilidad)
Cada etapa escribe su fila en `pipeline_runs` **siempre**, salga bien o mal, en una conexión propia, fuera de la transacción de Gold. Si registrar falla, solo se avisa en el log.
**Por qué:** el registro sirve justamente cuando algo sale mal. Si estuviera dentro de la transacción, una carga deshecha borraría también la fila que dice "falló". Y registrar nunca debe tapar el error real. En su primera prueba mostró el intento fallido con su error y, debajo, el reintento exitoso; y que marzo descartó el **15,2 %** de los viajes, contra el 8,1 % de enero.

### 8. DuckDB para analizar, PostgreSQL para servir
El análisis consulta los Parquet de MinIO con **DuckDB**, una base analítica que corre dentro del script, sin servidor. PostgreSQL sigue sirviendo las tablas Gold y `pipeline_runs`.
**Por qué:** lo medí con las mismas 5 consultas en los dos motores, comprobando antes que devolvieran exactamente las mismas filas:

| Caso | PostgreSQL | DuckDB | Qué pesa |
|---|---|---|---|
| Tablas chicas, ya cargadas | ~1 ms | ~20 ms | El viaje por la red hasta MinIO |
| Ranking de 306 mil filas | ~1 s | ~50 ms | El motor: PostgreSQL ordena en disco (`work_mem` = 4 MB) |
| 35,6 M de viajes de Silver | habría que cargarlos | ~3 s las 5 consultas | Leer el Parquet donde está |

Para pasar resultados a Polars se usa **Arrow** con `rechunk=False`, sin copiar los datos: con 3 M de viajes, 0,15 s y 120 MB contra 2,32 s y 1.037 MB pasándolos como filas de Python.

### 9. dbt encima de Gold, con tests
dbt lee las 6 tablas `gold_*` y arma tres capas: **staging** ordena cada tabla, **intermediate** cruza y **marts** entrega `dim_zones`, `fct_zone_performance` y `fct_daily_summary`. Las dos primeras son vistas y los marts, tablas.
**Por qué:** cruzar tablas de distinto nivel de detalle repite filas sin dar error. Por eso, además de las reglas por columna, hay un test propio que exige que los marts sumen los mismos viajes por zona y por día (35.634.338). La versión de dbt está fija, porque sin fijarla se instaló una beta.

### 10. Streaming: primero guardar, después marcar como leído
Una semana de `gold_hourly_demand` viaja como eventos por **Kafka**. Un consumer en Python la guarda en la tabla `stream_sink` y **Flink** suma los viajes en ventanas de 30 segundos mientras llegan.

```
 gold_hourly_demand ──► producer ──► Kafka (taxi-trips) ──┬──► consumer ──► stream_sink
                                                          └──► Flink SQL ──► totales cada 30 s
```

El consumer guarda cada evento en PostgreSQL y recién después le avisa a Kafka que lo leyó. La tabla identifica cada evento por topic, partición y offset, y descarta los repetidos.
**Por qué:** si el consumer se cae en el medio, Kafka le vuelve a entregar el evento: no se pierde, y si ya estaba guardado no se duplica. Es una práctica con datos históricos, no una fuente en vivo: los marts siguen en batch porque se miran una vez por día.

---

## Resultados

| Área | Hallazgo | Interpretación |
|---|---|---|
| Volumen 2024 | 35.634.338 viajes; de 2,60 M (agosto) a 3,30 M (octubre) por mes | El diseño mensual escala a un año en una máquina de 2 núcleos |
| Tiempo por mes | Bronze ~3,6 s · Silver ~7,1 s · Gold + carga ~4,8 s | Silver es el tramo dominante |
| Silver: pandas contra Polars | ~5,9 s → ~4,4 s · ~1.150 MB → ~800 MB | Ejecución en paralelo y menos copias en memoria |
| Calidad (enero) | 240.464 de 2.964.624 viajes descartados (8,1 %) | Se filtran registros físicamente imposibles |
| Consistencia | 23.259 contra 23.528 rutas | Bug de pandas con "N/A"; Bronze intacto permitió probarlo |
| Falla real (marzo) | MinIO apagado 30 s: intento fallido + reintento automático OK; Gold sin cambios | Reintentos seguros gracias a la carga idempotente |
| Fechas fuera de período | 414 viajes; 419 días en 2024 → 366 tras la regla en Silver | Validar que cada registro pertenezca al período del archivo |
| DuckDB contra PostgreSQL | Tablas chicas: PostgreSQL ~1 ms vs ~20 ms · 306 mil filas: DuckDB ~50 ms vs ~1 s | Con poco dato pesa la red; con mucho, el motor |
| Modelado con dbt | 11 modelos en 3 capas, 21 tests en verde; 35.634.338 viajes por zona y por día | Los cruces no duplican filas, y un test lo vigila |
| Aeropuertos | 8,7 % de los viajes y 23,1 % de los ingresos; ~77 USD por viaje contra ~24 en la ciudad | Pocos viajes, pero largos |
| Streaming (Kafka + Flink) | 168 eventos y 559.615 viajes en los dos lados; 0 horas distintas | Un corte del consumer no pierde ni repite eventos |

## Estructura

```
student-lakehouse/
├── dags/
│   ├── dag_etl_pipeline_polars.py   # DAG mensual de 3 tareas
│   └── etl_pipeline_polars/         # Pipeline: config.yml, extract, silver/, gold, load, run_log, utils, main
├── nivel-0/                         # Las mismas capas en SQL (raw/curated, vistas, índices)
├── nivel-1/                         # Primera versión en Python + pandas
├── nivel-2/
│   ├── airflow-image/               # Dockerfile de airflow-polars
│   └── pandas_vs_polars/            # Benchmarks de la comparación
├── nivel-3/
│   ├── olap_duckdb/                 # Consultas DuckDB sobre MinIO y puente DuckDB → Polars por Arrow
│   └── benchmark_duckdb_vs_postgres/ # Mismas consultas en los dos motores y desglose red / lectura / motor
├── nivel-4/
│   ├── dbt_project/                 # Modelos dbt (staging, intermediate, marts), tests y descripciones
│   └── labs/project_final.sql       # Tres consultas de negocio sobre los marts
├── nivel-5/
│   ├── init_kafka_topics.sh         # Crea el topic taxi-trips
│   ├── streaming/                   # Producer y consumer en Python
│   ├── flink/                       # Suma por ventanas de 30 segundos en Flink SQL
│   └── labs/project_final.sql       # Compara stream_sink con la tabla original
├── docker-compose.yml               # Airflow, PostgreSQL, MinIO, Redis y otros servicios
├── .env.example                     # Plantilla de credenciales
├── ESTADO_PROYECTO.md               # Bitácora técnica con decisiones y mediciones
├── decisions.md                     # Decisiones técnicas: índice y resumen
└── decisions_detalle.md             # Decisiones técnicas: razonamiento completo
```

## Cómo correrlo

**Requisitos:** Docker con Compose, unos 8 GB de RAM y 2 núcleos (GitHub Codespaces anda bien).

```bash
cp .env.example .env    # completá las contraseñas
docker build -t airflow-polars:latest -f nivel-2/airflow-image/Dockerfile nivel-2/airflow-image/
docker compose up -d postgres postgres-2 redis minio airflow-init airflow-scheduler airflow-worker airflow-webserver airflow-triggerer
```

Al prender el Codespace, y antes de apagarlo:

```bash
scripts/lakehouse.sh up      # levanta lo que falte y espera a que todo esté sano
scripts/lakehouse.sh down    # detiene todo prolijo, sin borrar datos
```

Para dbt, que va aparte:

```bash
docker compose --profile level-4 up -d dbt   # prender
docker exec dbt dbt build                    # construir los modelos y correr los tests
docker stop dbt                              # apagar
```

Para el streaming, que también va aparte. La preparación se hace una sola vez:

```bash
JAR=flink-sql-connector-kafka-5.0.0-2.2.jar    # lo que Flink necesita para leer Kafka
mkdir -p nivel-5/jars
curl -fL -o nivel-5/jars/$JAR https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/$JAR
python3 -m venv nivel-5/venv && nivel-5/venv/bin/pip install -r nivel-5/requirements.txt
```

```bash
docker compose --profile level-5 up -d kafka flink-jobmanager flink-taskmanager
bash nivel-5/init_kafka_topics.sh
```

Después, cada uno en su terminal y en este orden:

```bash
# 1. Flink
docker cp nivel-5/flink/trips_per_window.sql flink-jobmanager:/tmp/
docker exec -it flink-jobmanager ./bin/sql-client.sh -f /tmp/trips_per_window.sql

# 2. Consumer
nivel-5/venv/bin/python nivel-5/streaming/consumer.py

# 3. Producer
nivel-5/venv/bin/python nivel-5/streaming/producer.py
```

Flink y el consumer no terminan solos: se frenan con `Ctrl + C`. Para repetir la prueba hay que vaciar el topic y también `stream_sink`. Para apagar: `docker stop flink-taskmanager flink-jobmanager kafka`.

Abrí Airflow en el puerto `7777` y activá `etl_pipeline_polars`. Para recuperar todo 2024:

```bash
docker exec student-lakehouse-airflow-scheduler-1 airflow dags backfill -s 2024-01-01 -e 2024-12-01 etl_pipeline_polars
```

Para ver el registro de ejecuciones:

```bash
docker exec postgres-container psql -U postgres -c "SELECT * FROM pipeline_runs ORDER BY id DESC LIMIT 10;"
```

> La imagen oficial de MinIO ya no se puede descargar; se usa `bitnamilegacy/minio`, que no trae la consola web.

## Limitaciones y próximos pasos

- **Sin alertas:** `pipeline_runs` registra las fallas, pero nadie recibe un aviso. Próximo paso natural: un mail o mensaje cuando una etapa queda en `failed`.
- **El rango termina en diciembre de 2024.** Para datos nuevos haría falta un sensor que espere el archivo, porque la fuente publica con ~2 meses de demora.
- **Sin tests automatizados del pipeline de Python:** el código se valida por conteos y comparación entre versiones. Los datos que entrega sí tienen 21 tests de dbt, pero se corren a mano.
- **dbt no se dispara solo:** si Airflow recarga un mes, los marts muestran los números viejos hasta el próximo `dbt build`.
- **Streaming de práctica:** un solo Kafka, sin copias ni volumen. Si se borra el contenedor, se pierden los eventos que guardaba.
- **El producer no es idempotente:** si se corre dos veces, manda los mismos viajes como eventos nuevos.
- El `docker-compose.yml` trae servicios que este pipeline no usa (Zookeeper, Spark).
- La lista completa de pendientes, con su área, está en `decisions.md`.
