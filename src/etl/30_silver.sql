-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 30 · Bronze → Silver (SQL)
-- MAGIC
-- MAGIC Para cada fuente:
-- MAGIC 1. **Parsear** el string JSON de Bronze con `from_json` + `explode` (incluye JSON anidado en plazo fijo).
-- MAGIC 2. **Castear y normalizar**: fechas a `DATE` con zona horaria de Argentina, montos a `DECIMAL`, nombres sin tildes.
-- MAGIC 3. **Deduplicar** con `ROW_NUMBER()`: si dos fuentes o dos corridas traen la misma clave, gana la de mayor prioridad / la más nueva.
-- MAGIC 4. **MERGE con hash** (`_row_hash`): inserta lo nuevo, actualiza solo lo que cambió y no toca el resto → idempotente.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';
CREATE WIDGET TEXT fecha_proceso DEFAULT '';
CREATE WIDGET DROPDOWN modo DEFAULT 'incremental' CHOICES SELECT * FROM (VALUES ('incremental'), ('full'));
CREATE WIDGET TEXT pipeline_run_id DEFAULT 'manual';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- Variables de sesión: se calculan una vez y se reutilizan en todo el notebook
DECLARE OR REPLACE VARIABLE v_fecha DATE DEFAULT coalesce(
  try_to_date(nullif(:fecha_proceso, '')),
  to_date(from_utc_timestamp(current_timestamp(), 'America/Argentina/Buenos_Aires')));
DECLARE OR REPLACE VARIABLE v_full BOOLEAN DEFAULT (:modo = 'full');
DECLARE OR REPLACE VARIABLE v_run_ts TIMESTAMP DEFAULT current_timestamp();

-- Qué filas de Bronze procesar: las del día (incremental) o todas (full / backfill)
CREATE OR REPLACE TEMP VIEW bronze_a_procesar AS
SELECT * FROM bronze.api_respuestas
WHERE v_full OR fecha_proceso = v_fecha;

SELECT fuente, count(*) AS archivos, sum(_bytes) AS bytes FROM bronze_a_procesar GROUP BY fuente ORDER BY fuente;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Cotizaciones del dólar
-- MAGIC Dos fuentes para la misma clave `(fecha, casa)`: el histórico de cierre (ArgentinaDatos) tiene prioridad;
-- MAGIC el snapshot en vivo (DolarAPI) completa el día de hoy si el histórico todavía no lo publicó.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW src_cotizaciones AS
WITH historico AS (
  SELECT
    to_date(r.fecha)  AS fecha,
    lower(r.casa)     AS casa,
    r.compra, r.venta,
    'argentinadatos'  AS fuente,
    1                 AS prioridad,
    b._ingesta_ts
  FROM bronze_a_procesar b
  LATERAL VIEW explode(from_json(b.payload,
    'array<struct<casa:string, compra:decimal(18,4), venta:decimal(18,4), fecha:string>>')) x AS r
  WHERE b.fuente = 'dolar_historico'
),
en_vivo AS (
  SELECT
    -- la API informa en UTC: lo paso a hora argentina antes de quedarme con la fecha
    to_date(from_utc_timestamp(to_timestamp(r.fechaActualizacion), 'America/Argentina/Buenos_Aires')) AS fecha,
    lower(r.casa) AS casa,
    r.compra, r.venta,
    'dolarapi'    AS fuente,
    2             AS prioridad,
    b._ingesta_ts
  FROM bronze_a_procesar b
  LATERAL VIEW explode(from_json(b.payload,
    'array<struct<moneda:string, casa:string, compra:decimal(18,4), venta:decimal(18,4), fechaActualizacion:string>>')) x AS r
  WHERE b.fuente = 'dolar_hoy' AND r.moneda = 'USD'
),
unificado AS (
  SELECT * FROM historico
  UNION ALL
  SELECT * FROM en_vivo
),
deduplicado AS (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY fecha, casa ORDER BY prioridad, _ingesta_ts DESC) AS rn
  FROM unificado
  WHERE fecha IS NOT NULL AND casa IS NOT NULL
    AND venta > 0                                   -- descarta cotizaciones inválidas
)
SELECT fecha, casa, compra, venta, fuente,
       md5(concat_ws('|', compra, venta, fuente)) AS _row_hash
FROM deduplicado
WHERE rn = 1;

-- COMMAND ----------

MERGE INTO silver.cotizaciones_dolar AS t
USING src_cotizaciones AS s
ON t.fecha = s.fecha AND t.casa = s.casa
-- Actualiza solo si cambió algo, y nunca deja que el dato en vivo pise un cierre oficial ya cargado
WHEN MATCHED AND t._row_hash <> s._row_hash
             AND NOT (t.fuente = 'argentinadatos' AND s.fuente = 'dolarapi') THEN
  UPDATE SET compra = s.compra, venta = s.venta, fuente = s.fuente, _row_hash = s._row_hash, _actualizado_ts = v_run_ts
WHEN NOT MATCHED THEN
  INSERT (fecha, casa, compra, venta, fuente, _row_hash, _actualizado_ts)
  VALUES (s.fecha, s.casa, s.compra, s.venta, s.fuente, s._row_hash, v_run_ts);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Indicadores mensuales
-- MAGIC - **Inflación** (ArgentinaDatos): array de `{fecha, valor}` con fecha de fin de mes → se normaliza al primer día del mes.
-- MAGIC - **Series INDEC** (datos.gob.ar): `{"data": [["2026-10-01", 12785.9], ...]}` → array de arrays; el id de la serie viene de la columna `recurso` de Bronze.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW src_indicadores AS
WITH inflacion AS (
  SELECT 'INFLACION_MENSUAL' AS indicador_id,
         trunc(to_date(r.fecha), 'MM') AS mes,
         r.valor,
         b._ingesta_ts
  FROM bronze_a_procesar b
  LATERAL VIEW explode(from_json(b.payload, 'array<struct<fecha:string, valor:decimal(20,6)>>')) x AS r
  WHERE b.fuente = 'inflacion'
),
indec AS (
  SELECT b.recurso AS indicador_id,
         trunc(to_date(p[0]), 'MM') AS mes,
         try_cast(p[1] AS DECIMAL(20,6)) AS valor,
         b._ingesta_ts
  FROM bronze_a_procesar b
  LATERAL VIEW explode(from_json(b.payload, 'struct<data:array<array<string>>>').data) x AS p
  WHERE b.fuente = 'series_indec'
),
unificado AS (
  SELECT * FROM inflacion UNION ALL SELECT * FROM indec
)
SELECT indicador_id, mes, valor, md5(string(valor)) AS _row_hash
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY indicador_id, mes ORDER BY _ingesta_ts DESC) AS rn
  FROM unificado
  WHERE valor IS NOT NULL AND mes IS NOT NULL       -- el INDEC publica null en meses sin dato
)
WHERE rn = 1;

-- COMMAND ----------

MERGE INTO silver.indicadores_mensuales AS t
USING src_indicadores AS s
ON t.indicador_id = s.indicador_id AND t.mes = s.mes
WHEN MATCHED AND t._row_hash <> s._row_hash THEN     -- el INDEC a veces revisa meses anteriores
  UPDATE SET valor = s.valor, _row_hash = s._row_hash, _actualizado_ts = v_run_ts
WHEN NOT MATCHED THEN
  INSERT (indicador_id, mes, valor, _row_hash, _actualizado_ts)
  VALUES (s.indicador_id, s.mes, s.valor, s._row_hash, v_run_ts);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Tasas de plazo fijo (JSON anidado)
-- MAGIC Cada entidad trae un array `tasas` con tramos por plazo y monto. En Silver se resume con funciones de orden superior
-- MAGIC (`size`, `transform`, `array_max`) sin necesidad de un segundo `explode`.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW src_tasas AS
WITH parseado AS (
  SELECT
    b.fecha_proceso AS fecha_snapshot,
    upper(trim(regexp_replace(
      translate(r.entidad, 'ÁÉÍÓÚÜáéíóúüÑñ', 'AEIOUUaeiouuNn'),
      '\\s+', ' '))) AS entidad,
    r.tnaClientes,
    nullif(r.tnaNoClientes, 0) AS tnaNoClientes,     -- 0 = "no ofrece a no clientes"
    coalesce(r.tasas, array()) AS tramos,
    b._ingesta_ts
  FROM bronze_a_procesar b
  LATERAL VIEW explode(from_json(b.payload,
    'array<struct<entidad:string, tnaClientes:decimal(9,6), tnaNoClientes:decimal(9,6),
                  tasas:array<struct<plazoMinDias:int, plazoMaxDias:int, montoMinimo:double, tna:decimal(9,6)>>>>')) x AS r
  WHERE b.fuente = 'plazo_fijo'
)
SELECT fecha_snapshot, entidad,
       tnaClientes   AS tna_clientes,
       tnaNoClientes AS tna_no_clientes,
       size(tramos)  AS cantidad_tramos,
       array_max(transform(tramos, t -> t.tna)) AS tna_max_tramos,
       md5(concat_ws('|', tnaClientes, tnaNoClientes, size(tramos), array_max(transform(tramos, t -> t.tna)))) AS _row_hash
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY fecha_snapshot, entidad ORDER BY _ingesta_ts DESC) AS rn
  FROM parseado
  WHERE entidad IS NOT NULL AND entidad <> ''
)
WHERE rn = 1;

-- COMMAND ----------

MERGE INTO silver.tasas_plazo_fijo AS t
USING src_tasas AS s
ON t.fecha_snapshot = s.fecha_snapshot AND t.entidad = s.entidad
WHEN MATCHED AND t._row_hash <> s._row_hash THEN
  UPDATE SET tna_clientes = s.tna_clientes, tna_no_clientes = s.tna_no_clientes,
             cantidad_tramos = s.cantidad_tramos, tna_max_tramos = s.tna_max_tramos,
             _row_hash = s._row_hash, _actualizado_ts = v_run_ts
WHEN NOT MATCHED THEN
  INSERT (fecha_snapshot, entidad, tna_clientes, tna_no_clientes, cantidad_tramos, tna_max_tramos, _row_hash, _actualizado_ts)
  VALUES (s.fecha_snapshot, s.entidad, s.tna_clientes, s.tna_no_clientes, s.cantidad_tramos, s.tna_max_tramos, s._row_hash, v_run_ts);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Auditoría
-- MAGIC Las filas tocadas en esta corrida son las que tienen `_actualizado_ts = v_run_ts`.

-- COMMAND ----------

INSERT INTO ops.auditoria_cargas
SELECT :pipeline_run_id, 'silver', tabla, v_fecha, filas, concat('modo=', :modo), current_timestamp()
FROM (
  SELECT 'silver.cotizaciones_dolar' AS tabla, count_if(_actualizado_ts = v_run_ts) AS filas FROM silver.cotizaciones_dolar
  UNION ALL
  SELECT 'silver.indicadores_mensuales', count_if(_actualizado_ts = v_run_ts) FROM silver.indicadores_mensuales
  UNION ALL
  SELECT 'silver.tasas_plazo_fijo', count_if(_actualizado_ts = v_run_ts) FROM silver.tasas_plazo_fijo
);

SELECT * FROM ops.auditoria_cargas WHERE registrado_ts >= v_run_ts;
