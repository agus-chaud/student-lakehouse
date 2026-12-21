# Registro de Decisiones Técnicas

Por qué se tomó cada decisión, el código ya explica qué se hizo.
Formato corto: decisión → por qué (con la cifra clave) → regla a futuro.

**El razonamiento completo, con todas las cifras, alternativas descartadas y
código afectado, está en [`decisions_detalle.md`](decisions_detalle.md)** —
mismos IDs, mismo orden. Las decisiones superadas no se borran de ninguno de
los dos archivos.

---

## Índice

| ID | Área | Decisión |
|----|------|----------|
| DEC-001 | transversal | Capas Bronze/Silver/Gold: Parquet en MinIO, Gold también en PostgreSQL (40 MB) |
| DEC-002 | transversal | Polars para transformar (~25 % más rápido, ~30 % menos RAM), pandas solo para cargar |
| DEC-003 | calidad-datos | Polars conserva la zona "N/A" (9.101 viajes); la versión pandas se retira |
| DEC-004 | transversal | `.env` fuera de Git con `.env.example`; contraseñas de práctica sin rotar |
| DEC-005 | despliegue | Dentro de Docker, `minio:9000` y `postgres-2`; `localhost` solo desde afuera |
| DEC-006 | despliegue | Imagen propia `airflow-polars` y MinIO de `bitnamilegacy` |
| DEC-007 | transversal | Un mes por ejecución, marcadores `{year}`/`{month}`, carpetas `year=/month=` |
| DEC-008 | transversal | Gold por período: DELETE + INSERT en una transacción, sin particionamiento nativo |
| DEC-009 | despliegue | Backfill explícito de 2024 (12/12 en verde) en vez de borrar historial |
| DEC-010 | transversal | `pipeline_runs` en conexión propia, fuera de la transacción de Gold |
| DEC-011 | despliegue | Reintento a los 2 min, probado apagando MinIO: Gold igual (747 / 3.036.554) |
| DEC-012 | trazabilidad | Retirar los 3 DAGs y el código pandas viejos (1.130 líneas) |
| DEC-013 | setup | `scripts/lakehouse.sh up/down` para evitar contenedores caídos (código 128) |
| DEC-014 | setup | Versiones fijas en la imagen de Airflow (`polars==2.2.0`, ...) |
| DEC-015 | trazabilidad | Borrar los 8 Parquet sin particionar del diseño viejo (enero contado dos veces) |
| DEC-016 | transversal | DuckDB para analizar Parquet en MinIO (0,7 s, 1/12 archivos); PostgreSQL para servir |
| DEC-017 | setup | El nivel-3 lee credenciales de `config/*.env`, sin `.env` nuevo |
| DEC-018 | importacion | Tipar `year`/`month` al leer particiones Hive (`month` venía como texto) |
| DEC-019 | transversal | DuckDB → Polars por Arrow con `rechunk=False` (15× más rápido, 9× menos RAM) |
| DEC-020 | evaluacion | Medir memoria con el pico del proceso, sobre Silver, en procesos separados |
| DEC-021 | calidad-datos | Descartar en Silver los viajes fuera de su mes (414; 366 días en 2024) |
| DEC-022 | evaluacion | Benchmark con el mismo SQL, mismas filas verificadas y desglose red / lectura / motor |
| DEC-023 | trazabilidad | README y ESTADO al día en cada cierre, con cifras consultadas (35.634.338 viajes) |
| DEC-024 | setup | `dbt-core==1.12.8` fijo en la imagen de dbt (sin fijar, se instaló la beta 1.13.0-b1) |
| DEC-025 | transversal | dbt lee las 6 tablas `gold_*` reales de la base `postgres`, sin los datos semilla del curso |
| DEC-026 | modelado | Modelos dbt por mes y `zone_type` (aeropuerto, ciudad, otro) en vez del cruce día × zona y el borough del curso |
| DEC-027 | calidad-datos | Test propio que exige que los dos marts sumen los mismos viajes (35.634.338), en vez del de viajes <= 0 del curso |
| DEC-028 | transversal | Documentación dbt servida desde el Codespace en el puerto privado 9090, sin publicar puertos en `docker-compose.yml` |
| DEC-029 | despliegue | Kafka con versión fija (`apache/kafka:4.2.0`), sin Zookeeper y con dos direcciones |

---

## Pendientes reales

| Decisión | Área |
|---|---|
| Datos posteriores a diciembre de 2024: ampliar `end_date` y decidir si agregar un sensor que espere el archivo (la fuente publica con ~2 meses de demora) | despliegue |
| Explicar por qué marzo descarta el 15,2 % de los viajes contra el 8,1 % de enero (revisar `pipeline_runs` en los 12 meses) | calidad-datos |
| Alertas cuando una etapa queda en `failed` (hoy solo se registra en `pipeline_runs`) | despliegue |
| Tests automatizados del pipeline (hoy se valida por conteos y comparación entre versiones) | transversal |
| Servicios sin usar en `docker-compose.yml` (Kafka, Flink, Spark): quitarlos o dejarlos para los niveles siguientes | setup |

---

## Decisiones

**DEC-001 — Capas con MinIO y PostgreSQL.** Bronze (crudo, intacto) y Silver se guardan como Parquet en MinIO; Gold se guarda ahí y además se carga a PostgreSQL, donde las 6 tablas de 2024 ocupan 40 MB. **Por qué:** con capas se reprocesa desde la anterior en vez de repetir todo, y Bronze intacto permitió probar el bug "N/A" sin volver a descargar. **Regla:** siempre guardar la fuente cruda sin tocar; object storage para lo grande, base relacional solo para lo que se sirve con SQL.

**DEC-002 — Polars para transformar, pandas para cargar.** La transformación usa Polars y la carga a PostgreSQL sigue con `to_sql`. **Por qué:** medido sobre 2,7 M de viajes, Silver fue ~25 % más rápido con ~30 % menos memoria (800 contra 1.150 MB); en la carga no hubo diferencia y las tablas son chicas. **Regla:** elegir librería por tramo con mediciones propias; si no hay diferencia medible, la opción más simple.

**DEC-003 — La zona "N/A".** Se toma como correcta la salida de Polars (23.528 rutas) y la versión pandas se retira. **Por qué:** `pd.read_csv` convertía en nulo una zona llamada literalmente "N/A" y perdía 9.101 viajes. **Regla:** nunca confiar en la conversión a nulo por defecto al leer; comparar implementaciones encuentra bugs silenciosos.

**DEC-004 — Secretos.** `.env` fuera de Git con `.env.example` sin valores; las contraseñas ya publicadas no se rotan y `config/*.env` sigue versionado. **Por qué:** son credenciales de contenedores locales de práctica, sin datos reales detrás. **Regla:** nunca versionar un `.env` con valores; si aparecen credenciales reales, rotar todo y sacar `config/*.env` del repo.

**DEC-005 — Nombres de servicio dentro de Docker.** El pipeline en Airflow usa `minio:9000` y `postgres-2`; los scripts de terminal, `localhost`. **Por qué:** dentro del worker, `localhost` es el propio worker y la conexión fallaba en cada intento. **Regla:** elegir el endpoint según dónde corre el código; nunca `localhost` desde un contenedor hacia otro.

**DEC-006 — Imágenes.** Airflow corre sobre `airflow-polars:latest` (2.11.2 + Polars) y MinIO sobre `bitnamilegacy/minio`. **Por qué:** la imagen oficial de Airflow no trae Polars y la oficial de MinIO ya no se descarga. **Regla:** si las tareas necesitan librerías extra, imagen propia en vez de instalar al arrancar.

**DEC-007 — Un mes por ejecución.** DAG `@monthly` con el período tomado de `data_interval_start`, marcadores `{year}`/`{month}` en el config y carpetas `year=YYYY/month=MM`. **Por qué:** la fuente publica por mes, la memoria necesaria es la de ~3 M de viajes y no la de 35,6 M, y reprocesar un mes no toca los demás. **Regla:** alinear la unidad de procesamiento con la de la fuente; el período sale del intervalo de la ejecución, nunca de la fecha actual.

**DEC-008 — Carga por período.** Cada carga Gold hace DELETE + INSERT de su mes en una sola transacción, sin particionamiento nativo de PostgreSQL. **Por qué:** reemplazar la tabla entera borraba los otros meses; con la transacción, una falla deja el mes intacto (marzo siguió en 747 / 3.036.554 en todas las pruebas), y 40 MB no justifican particionar. **Regla:** si una ejecución procesa un período, reemplazar solo ese período dentro de una transacción.

**DEC-009 — Backfill explícito.** 2024 se recuperó con `airflow dags backfill`: 12/12 en verde, ~5 minutos. **Por qué:** el catchup arranca desde la última ejecución registrada, y una ejecución diaria anterior ya estaba después del `end_date`. **Regla:** al cambiar el horario de un DAG con historia, backfill explícito en vez de borrar ejecuciones; los backfills se relanzan con `backfill`, no con el scheduler.

**DEC-010 — `pipeline_runs` aparte.** Cada etapa registra su fila en una conexión propia, salga bien o mal; si registrar falla, solo avisa. **Por qué:** dentro de la transacción de Gold, una carga deshecha borraría la fila que dice "falló"; así mostró el 15,2 % de descartes de marzo contra 8,1 % de enero. **Regla:** nunca registrar una operación dentro de su propia transacción, y que el registro nunca tape el error real.

**DEC-011 — Reintentos probados.** `retries=1` a los 2 minutos, validado apagando MinIO a mitad de una ejecución. **Por qué:** con una caída corta el reintento salió bien; con una larga, se relanzó solo lo fallido; Gold quedó en 747 / 3.036.554 en todas las vueltas. **Regla:** probar la recuperación con una falla provocada antes de confiar en los reintentos.

**DEC-012 — DAGs viejos retirados.** Se borraron los 3 DAGs pandas y su código (1.130 líneas); el original queda en `nivel-1/`. **Por qué:** el scheduler los seguía leyendo, no quedaba claro cuál era el vivo y el código tenía el bug "N/A". **Regla:** al reemplazar un pipeline, sacar el viejo de la carpeta del orquestador; Git alcanza como respaldo.

**DEC-013 — `lakehouse.sh`.** `up` al prender el Codespace y `down` antes de apagarlo. **Por qué:** apagar con Docker corriendo dejaba contenedores que no arrancaban (código 128 en MinIO y el worker). **Regla:** nunca apagar el Codespace con los servicios arriba.

**DEC-014 — Versiones fijas.** La imagen de Airflow fija cada librería (por ejemplo `polars[pyarrow]==2.2.0`) y Airflow a la versión base. **Por qué:** sin fijar, reconstruir otro día puede traer versiones no probadas y romper sin cambios de código. **Regla:** fijar versiones de toda imagen validada; para actualizar, cambiar, reconstruir y volver a probar.

**DEC-015 — Parquet viejos borrados.** Se borraron 8 archivos de enero sin particionar (6 Gold, 1 Silver de 81 MB, 1 Bronze de 48 MB). **Por qué:** con un comodín amplio, enero se contaba dos veces (~2,7 M de viajes de más en Silver). **Regla:** al cambiar el diseño de rutas, borrar los archivos viejos en vez de esquivarlos con filtros.

**DEC-016 — DuckDB para analizar.** El análisis consulta los Parquet de MinIO con DuckDB; PostgreSQL sigue sirviendo Gold y `pipeline_runs`. **Por qué:** 6 consultas sobre los 12 meses en 0,7 s, leyendo 1 archivo de 12 para marzo y sin cargar nada; PostgreSQL sigue siendo mejor para escrituras con transacciones. **Regla:** analizar Parquet en su lugar antes de cargarlo a una base; PostgreSQL para lo transaccional.

**DEC-017 — Credenciales del nivel-3.** Los scripts leen `config/minio.env` y `config/postgres.env`, sin `nivel-3/.env`. **Por qué:** una sola fuente de credenciales y ningún secreto nuevo en el repo. **Regla:** nunca duplicar credenciales en un archivo nuevo; leerlas del existente sin imprimirlas.

**DEC-018 — Tipos de partición.** Las particiones se leen con `hive_types` (`year` y `month` enteros). **Por qué:** DuckDB detectaba `month` como texto (`'03'`) por el cero adelante. **Regla:** siempre declarar el tipo de las columnas de partición.

**DEC-019 — Arrow con `rechunk=False`.** DuckDB → Polars por tabla Arrow, sin juntar bloques. **Por qué:** con 3 M de viajes, Arrow tardó 0,15 s y 120 MB contra 2,32 s y 1.037 MB con filas de Python; y `rechunk=True` copiaba (hasta 522 ms) contra 0,1–0,5 ms sin copia. **Regla:** pasar datos entre librerías por Arrow, con `rechunk=False` si se quiere cero copias, y verificarlo midiendo.

**DEC-020 — Cómo medir memoria.** Pico de RAM del proceso, en procesos separados, 3 repeticiones, sobre un mes de Silver. **Por qué:** `tracemalloc` no ve la memoria de DuckDB ni de Arrow, y con 253 filas la diferencia no se nota. **Regla:** medir memoria con algo que vea todo el proceso, con repeticiones y un volumen representativo que entre en la máquina.

**DEC-021 — Viajes fuera de su mes.** Silver descarta los viajes que no empiezan en el mes procesado; se reprocesó 2024 (12/12 en verde). **Por qué:** 414 viajes con fechas de 2002 a 2026 hacían que 2024 tuviera 419 días en Gold; ahora 35.634.338 viajes, 366 días y MinIO = PostgreSQL. **Regla:** si un archivo representa un período, validar en Silver que cada registro pertenezca a él; probar en un mes antes de reprocesar todo.

**DEC-022 — Benchmark bien medido.** Las dos bases corren el mismo SQL desde un solo archivo, se verifica que den las mismas filas y el tiempo se separa en red, lectura y motor. **Por qué:** sin verificar, DuckDB daba 1 centavo de más en 24 filas por redondear dos veces; y con los motores en igualdad, en un ranking de 306 mil filas DuckDB tardó ~50 ms contra ~1 s de PostgreSQL, mientras que en tablas chicas los dos tardan 1–4 ms. **Regla:** nunca comparar tiempos sin comprobar antes que las respuestas coincidan; declarar la precisión de los `numeric` y concluir por orden de magnitud.

**DEC-023 — Documentos al día.** En el cierre del nivel-3 se actualizaron README y ESTADO con cifras consultadas a la base (35.634.338 viajes, 366 días). **Por qué:** seguían con ~35,6 M de antes de DEC-021 y "versiones sin fijar" pese a DEC-014. **Regla:** si un cambio altera una cifra publicada, actualizar los documentos en el mismo cierre, con números consultados en ese momento.

**DEC-024 — Versión de dbt fija.** `Dockerfile.dbt` fija `dbt-core==1.12.8` además de `dbt-postgres==1.10.1`. **Por qué:** con solo el adaptador fijo, pip instaló la beta 1.13.0-b1; cada reconstrucción podía traer otro dbt. **Regla:** fijar siempre el paquete principal además de su adaptador, y mirar la versión instalada después de construir la imagen.

**DEC-025 — dbt sobre datos reales.** dbt lee las 6 tablas `gold_*` de la base `postgres` y crea lo suyo en esquemas `dbt_dev*`; no se usan los datos semilla del curso. **Por qué:** la semilla trae 4 tablas inventadas con 7 días y 12 zonas, con columnas que este proyecto no tiene; las reales cubren los 366 días de 2024. **Regla:** si ya hay datos propios validados, adaptar los modelos a ellos; nunca escribir en las tablas fuente desde dbt ni para probar un test.

**DEC-026 — Modelos dbt adaptados a las preguntas propias.** Los intermediate cruzan por mes y `dim_zones` clasifica cada zona en aeropuerto, ciudad u otro. **Por qué:** el cruce del curso repetía las mismas zonas top en los 366 días, y Gold no tiene borough; con `zone_type` se ve que los aeropuertos son el 8,7 % de los viajes y el 23,1 % de los ingresos. **Regla:** antes de cruzar, llevar las dos tablas al mismo nivel de detalle, cruzar por todas las columnas que definen la fila y comprobar que el total no cambie.

---

**DEC-027 — Test propio: los marts suman lo mismo.** `assert_same_total_trips` falla si `fct_zone_performance` y `fct_daily_summary` no suman los mismos viajes (hoy, 35.634.338 en los dos). **Por qué:** una fila repetida en un cruce no da error, da un número inflado; el test del curso (días con viajes <= 0) no lo detecta. **Regla:** si dos tablas cuentan lo mismo de distinta forma, escribir un test que compare sus totales.

**DEC-028 — Documentación dbt sin publicar puertos.** La página se genera con `dbt docs generate` y se sirve desde el Codespace con `python3 -m http.server 9090 --bind 127.0.0.1 --directory target`, en un puerto privado. **Por qué:** el contenedor `dbt` no publica puertos; publicar uno en `docker-compose.yml` cambia la infraestructura para algo que se mira de vez en cuando. **Regla:** servir la documentación solo cuando se la mira, en `127.0.0.1` y con el puerto reenviado como privado.

**DEC-029 — Kafka con versión fija y sin Zookeeper.** Se usa `apache/kafka:4.2.0`, con una dirección para la terminal (`localhost:9092`) y otra para los contenedores (`kafka:29092`). **Por qué:** `latest` puede cambiar sin aviso, y Kafka 4 ya no usa Zookeeper. **Regla:** no levantar servicios que nadie usa.

---
