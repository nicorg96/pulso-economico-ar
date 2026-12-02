# Contexto del proyecto para asistentes de IA

> Context Engineering: este archivo le da a cualquier asistente de código (Claude Code, Cursor, Copilot) las reglas
> y decisiones del proyecto, para que el código que genere sea coherente con lo que ya existe.
> La especificación funcional está en [`docs/spec.md`](docs/spec.md).

## Qué es
Lakehouse Medallion en Databricks con datos públicos de la economía argentina (dólar, inflación, IPC, salarios,
plazo fijo). Se despliega como Declarative Automation Bundle (`databricks.yml`) y corre en cómputo serverless.

## Estructura
- `src/ddl/` → solo `CREATE ... IF NOT EXISTS` y seeds con `MERGE`. Nada de lógica de transformación.
- `src/ingesta/` + `src/comun/api_client.py` → llamadas HTTP. El módulo no importa Spark (se testea con pytest).
- `src/etl/` → transformaciones por capa: `20_bronze.py`, `30_silver.sql`, `40_gold_dimensiones.sql`, `41_gold_hechos.sql`.
- `src/vistas/` → capa semántica (vistas en el esquema `semantica`). El dashboard solo lee de acá.
- `src/calidad/`, `src/mantenimiento/`, `src/gobernanza/` → checks, OPTIMIZE/VACUUM, GRANTs.
- `exploracion/` → notebooks didácticos; no forman parte del Workflow.
- `resources/` → job y dashboard del bundle.

## Reglas
1. **Todo es idempotente.** Prohibido `INSERT INTO` en tablas de Silver/Gold: usar `MERGE` con `_row_hash` o `INSERT ... REPLACE WHERE`.
2. **Bronze no interpreta.** El payload se guarda como `STRING`; el parseo empieza en Silver.
3. **Dinero en `DECIMAL`**, nunca `FLOAT`/`DOUBLE`. Tasas en proporción (`0.20` = 20%).
4. **Fechas en hora Argentina:** `from_utc_timestamp(ts, 'America/Argentina/Buenos_Aires')` antes de `to_date`.
5. **Notebooks parametrizados:** widgets `catalog`, `fecha_proceso` (vacío = hoy), `modo` (`incremental` | `full`), `pipeline_run_id`. En SQL: `USE CATALOG IDENTIFIER(:catalog)`; nunca hardcodear el catálogo.
6. **Sin UDFs de Python** en transformaciones: expresiones nativas de Spark.
7. **Config-driven:** una serie nueva del INDEC se agrega en el seed de `ops.catalogo_indicadores` (`src/ddl/01_ops.sql`), no en el código.
8. **Cada carga deja rastro** en `ops.auditoria_cargas`; cada check nuevo va a `src/calidad/60_data_quality.sql` con severidad `ERROR` o `WARN`.
9. Nombres en español, `snake_case`. Columnas técnicas con prefijo `_` (`_row_hash`, `_ingesta_ts`). Surrogate keys `*_sk`, business keys con su nombre natural.
10. Antes de terminar un cambio: `pytest -q tests` y `databricks bundle validate --strict`.

## Comandos
```powershell
pytest -q tests
databricks bundle validate --strict -t dev
databricks bundle deploy -t dev
databricks bundle run pulso_ar_pipeline -t dev                     # incremental (hoy)
databricks bundle run pulso_ar_pipeline -t dev --params modo=full  # backfill completo
```
