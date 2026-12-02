# Mapa del bootcamp → proyecto

Dónde se aplica en este repo cada tema del bootcamp Data Engineering Foundations (Luciano Argolo).

| Semana | Tema | Dónde está en el proyecto |
|---|---|---|
| 1 | Rol del Data Engineer, Databricks, SQL base | Todo el proyecto corre en Databricks (serverless). Agregaciones, `GROUP BY` / `HAVING`: [`exploracion/02`](../exploracion/02_sql_joins_ctes_windows.sql) §1 |
| 1 | JOINs | Todos los tipos (`INNER`, `LEFT`, `FULL`, `SEMI`, `ANTI`, `SELF`, `CROSS`) con una pregunta de negocio cada uno: [`exploracion/02`](../exploracion/02_sql_joins_ctes_windows.sql) §2. `LEFT ANTI JOIN` para detectar FKs huérfanas: [`60_data_quality.sql`](../src/calidad/60_data_quality.sql) |
| 2 | Git, GitHub y GitFlow | Repo en GitHub con CI en GitHub Actions ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)). Los cambios posteriores a la primera versión van por rama y pull request |
| 2 | CTEs | CTEs encadenadas en Silver ([`30_silver.sql`](../src/etl/30_silver.sql)) y en las vistas ([`50_semantica.sql`](../src/vistas/50_semantica.sql)) |
| 2 | Window Functions | `ROW_NUMBER` para deduplicar (Silver), `LAG` para variaciones (Gold), suma de logaritmos en ventana de 12 filas para la inflación interanual compuesta, `RANK`/`DENSE_RANK`/`NTILE`/`FIRST_VALUE`/`LAST_VALUE`: [`exploracion/02`](../exploracion/02_sql_joins_ctes_windows.sql) §4 |
| 2 | Unity Catalog | Catálogo `pulso_ar` con 7 esquemas y un volumen: [`00_catalogo.sql`](../src/ddl/00_catalogo.sql) |
| 2 | EDA | Nulos, cardinalidad, duplicados, percentiles, outliers → decisiones del pipeline: [`exploracion/01_eda.sql`](../exploracion/01_eda.sql) |
| 3 | OLTP vs OLAP, Lakehouse | Las APIs son la fuente operacional; el lakehouse es la capa analítica |
| 3 | Arquitectura Medallion | `landing` (volumen) → `bronze` → `silver` → `gold` → `semantica` |
| 3 | Bronze: preservar la fuente | Payload como `STRING` + auditoría (`_archivo`, `_payload_md5`, `_ingesta_ts`): [`02_bronze.sql`](../src/ddl/02_bronze.sql) |
| 3 | Silver: limpieza, casteo, normalización | `from_json`, `DECIMAL`, zona horaria, nombres sin tildes, `NULLIF`: [`30_silver.sql`](../src/etl/30_silver.sql) |
| 3 | Delta Lake | Time travel, `RESTORE` y `DESCRIBE HISTORY`: [`exploracion/05`](../exploracion/05_idempotencia_time_travel.sql). Change Data Feed habilitado en Bronze ([`02_bronze.sql`](../src/ddl/02_bronze.sql)), todavía sin un consumidor que lo lea |
| 3 | Nomenclatura y entornos | Targets `dev` / `prod` del bundle ([`databricks.yml`](../databricks.yml)), convenciones en [`CLAUDE.md`](../CLAUDE.md) |
| 4 | PK, FK, Surrogate y Business Keys | Constraints informativas en todas las tablas, `IDENTITY` para las SK: [`04_gold.sql`](../src/ddl/04_gold.sql) |
| 4 | Star, Snowflake, OBT, Galaxy | Galaxy productivo (3 facts + `dim_fecha` conformada); Snowflake y OBT construidos y comparados: [`exploracion/04`](../exploracion/04_modelado_comparado.sql) |
| 4 | Granularidad, degenerate dimension, row hash | Una fila = día × dólar / mes × indicador / día × banco; `fuente` como degenerate dimension; `_row_hash` en facts |
| 5 | `INSERT INTO` vs `INSERT OVERWRITE` vs `MERGE` | Las tres estrategias en producción ([`41_gold_hechos.sql`](../src/etl/41_gold_hechos.sql)) y la demostración de por qué `INSERT INTO` no es idempotente ([`exploracion/05`](../exploracion/05_idempotencia_time_travel.sql)) |
| 5 | Hashing MD5 | `_payload_md5` (Bronze), `_row_hash` (Silver/Gold), `_attr_hash` (SCD2) |
| 5 | Idempotencia | Landing con rutas determinísticas, `MERGE` en todas las capas, `REPLACE WHERE` por partición, prueba de huellas |
| 5 | SCD Tipo 1, 2 y 3 | `dim_tipo_cambio`/`dim_indicador` (1), `dim_entidad_bancaria` (2, con MERGE de un solo paso), `dim_entidad_bancaria_scd3` (3): [`40_gold_dimensiones.sql`](../src/etl/40_gold_dimensiones.sql) |
| 5 | Orden Kimball | Tareas del Workflow: dimensiones antes que hechos |
| 6 | Python esencial | Módulo [`api_client.py`](../src/comun/api_client.py) (dataclasses, type hints, funciones puras) con 20 tests en [`tests/`](../tests/test_api_client.py) |
| 6 | Spark: lazy evaluation, Catalyst, `explain()` | [`exploracion/03`](../exploracion/03_python_pyspark.py) §1-2 y [`20_bronze.py`](../src/etl/20_bronze.py) |
| 6 | Narrow vs Wide, shuffle | [`exploracion/03`](../exploracion/03_python_pyspark.py) §2: `Exchange` en el plan, filtrar antes del shuffle |
| 6 | `spark.sql()` + f-strings | Queries parametrizadas con marcadores (`:casa`) para evitar SQL injection: [`exploracion/03`](../exploracion/03_python_pyspark.py) §3 |
| 7 | Marca personal | [`docs/post_linkedin.md`](post_linkedin.md) y este README como portfolio |
| 8 | APIs: métodos, status codes, JSON anidado | 5 endpoints, reintentos con backoff solo para códigos transitorios (429/5xx), validación del "200 OK disfrazado", JSON anidado de plazo fijo |
| 8 | Patrón de ingesta reutilizable | Una función para todas las fuentes, configurada desde la tabla `ops.catalogo_indicadores` |
| 8 | Capa semántica | 6 vistas de negocio: [`50_semantica.sql`](../src/vistas/50_semantica.sql) |
| 8 | Particionamiento, OPTIMIZE, Z-ORDER, VACUUM, Liquid Clustering | Una técnica distinta por tabla, con su justificación: [`70_optimizacion.sql`](../src/mantenimiento/70_optimizacion.sql) |
| 8 | Gobernanza | `GRANT`/`REVOKE` a grupos, mínimo privilegio, tags, `information_schema`: [`80_gobernanza.sql`](../src/gobernanza/80_gobernanza.sql) |
| 9 | Workflows: orquestación, dependencias, parámetros | Job maestro con 14 tareas, DDLs en paralelo, `taskValues`: [`pulso_ar_pipeline.job.yml`](../resources/pulso_ar_pipeline.job.yml) |
| 9 | Scheduling con cron, alertas, reintentos | Cron diario 20:00 ART y mail en falla (ambos solo en prod), `max_retries` en la ingesta, condition task para el mantenimiento de los domingos |
| 9 | Backfill seguro | Parámetros `fecha_proceso` y `modo=full` |
| 9 | Data Quality | 19 checks con severidad `ERROR`/`WARN` e historial en `ops.dq_resultados`: [`60_data_quality.sql`](../src/calidad/60_data_quality.sql) |
| 9 | Dashboards | Dashboard AI/BI versionado en el bundle: KPIs, series temporales, ranking ([`generar_dashboard.py`](../scripts/generar_dashboard.py)). No tiene filtros: todas las vistas muestran el último dato |
| 10 | Context Engineering, Spec-Driven Development, Rules | [`CLAUDE.md`](../CLAUDE.md) (reglas para asistentes de IA) y [`docs/spec.md`](spec.md) (requisitos y criterios de aceptación) |
| 11 | Estructura de repo: DDLs, ETLs, Views, Jobs | `src/ddl`, `src/etl`, `src/vistas`, `resources/` |
| 11 | Pipeline end-to-end + dashboard + GitHub + LinkedIn | Este repositorio |
