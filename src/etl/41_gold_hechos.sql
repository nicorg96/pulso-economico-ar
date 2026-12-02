-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 41 · Gold: tablas de hechos
-- MAGIC
-- MAGIC Cada fact usa una estrategia de escritura distinta, elegida según su naturaleza:
-- MAGIC
-- MAGIC | Fact | Estrategia | Por qué |
-- MAGIC |---|---|---|
-- MAGIC | `fact_cotizacion_diaria` | `MERGE` con `_row_hash` | Llegan días nuevos y a veces correcciones de días viejos: upsert fila a fila |
-- MAGIC | `fact_indicador_mensual` | `INSERT INTO ... REPLACE WHERE anio >= X` | Las variaciones (LAG) dependen de meses anteriores: se recalcula el tramo completo y se reemplaza la partición |
-- MAGIC | `fact_tasa_plazo_fijo` | `MERGE` + join *point-in-time* con la SCD2 | Cada día se asocia a la versión de la entidad vigente ese día |
-- MAGIC
-- MAGIC Las tres son **idempotentes**: correr dos veces el mismo día deja exactamente el mismo resultado (ver notebook de exploración 05).

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';
CREATE WIDGET TEXT fecha_proceso DEFAULT '';
CREATE WIDGET DROPDOWN modo DEFAULT 'incremental' CHOICES SELECT * FROM (VALUES ('incremental'), ('full'));
CREATE WIDGET TEXT pipeline_run_id DEFAULT 'manual';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

DECLARE OR REPLACE VARIABLE v_fecha DATE DEFAULT coalesce(
  try_to_date(nullif(:fecha_proceso, '')),
  to_date(from_utc_timestamp(current_timestamp(), 'America/Argentina/Buenos_Aires')));
DECLARE OR REPLACE VARIABLE v_run_ts TIMESTAMP DEFAULT current_timestamp();
-- Ventana incremental. Si es modo full o la tabla está vacía (primera corrida), se procesa todo el histórico.
-- (el DEFAULT de una variable no admite subconsultas: se declara y después se asigna con SET VAR)
DECLARE OR REPLACE VARIABLE v_desde_cotiz DATE;
DECLARE OR REPLACE VARIABLE v_anio_desde INT;
SET VAR v_desde_cotiz = (
  SELECT CASE WHEN :modo = 'full' OR count(*) = 0 THEN DATE'1900-01-01' ELSE date_sub(v_fecha, 30) END
  FROM gold.fact_cotizacion_diaria);
SET VAR v_anio_desde = (
  SELECT CASE WHEN :modo = 'full' OR count(*) = 0 THEN 1900 ELSE year(v_fecha) - 1 END
  FROM gold.fact_indicador_mensual);

SELECT v_fecha AS fecha_proceso, v_desde_cotiz AS cotizaciones_desde, v_anio_desde AS indicadores_desde_anio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## fact_cotizacion_diaria — MERGE con hash

-- COMMAND ----------

MERGE INTO gold.fact_cotizacion_diaria AS t
USING (
  SELECT
    CAST(date_format(s.fecha, 'yyyyMMdd') AS INT) AS fecha_key,
    d.tipo_cambio_sk,
    s.compra,
    s.venta,
    round((s.venta - s.compra) / s.venta * 100, 4) AS spread_pct,
    s.fuente,
    s._row_hash
  FROM silver.cotizaciones_dolar s
  JOIN gold.dim_tipo_cambio d ON d.casa = s.casa
  WHERE s.fecha >= v_desde_cotiz
) AS s
ON t.fecha_key = s.fecha_key AND t.tipo_cambio_sk = s.tipo_cambio_sk
WHEN MATCHED AND t._row_hash <> s._row_hash THEN
  UPDATE SET compra = s.compra, venta = s.venta, spread_pct = s.spread_pct,
             fuente = s.fuente, _row_hash = s._row_hash, _actualizado_ts = v_run_ts
WHEN NOT MATCHED THEN
  INSERT (fecha_key, tipo_cambio_sk, compra, venta, spread_pct, fuente, _row_hash, _actualizado_ts)
  VALUES (s.fecha_key, s.tipo_cambio_sk, s.compra, s.venta, s.spread_pct, s.fuente, s._row_hash, v_run_ts);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## fact_indicador_mensual — reemplazo por partición
-- MAGIC
-- MAGIC - Índices (IPC, salarios): variación mensual e interanual con `LAG(1)` y `LAG(12)`.
-- MAGIC - Inflación (ya viene en %): la interanual se **compone** con los últimos 12 meses:
-- MAGIC   `(∏(1 + i/100) − 1) × 100`, calculado como `exp(Σ ln(1 + i/100))` con una ventana de 12 filas.
-- MAGIC
-- MAGIC Las ventanas se calculan sobre **todo** el histórico de Silver (para que el primer mes del tramo tenga su mes anterior),
-- MAGIC pero solo se escriben las particiones `anio >= v_anio_desde`.

-- COMMAND ----------

INSERT INTO gold.fact_indicador_mensual
REPLACE WHERE anio >= v_anio_desde
SELECT fecha_key, indicador_sk, anio, valor, var_mensual_pct, var_interanual_pct, v_run_ts
FROM (
  SELECT
    CAST(date_format(s.mes, 'yyyyMMdd') AS INT) AS fecha_key,
    d.indicador_sk,
    year(s.mes) AS anio,
    s.valor,
    CASE WHEN d.unidad = 'porcentaje' THEN s.valor
         ELSE round((s.valor / LAG(s.valor, 1) OVER w - 1) * 100, 4) END AS var_mensual_pct,
    CASE WHEN d.unidad = 'porcentaje' THEN
           CASE WHEN count(*) OVER w12 = 12   -- solo con 12 meses completos
                THEN round((exp(sum(ln(1 + s.valor / 100)) OVER w12) - 1) * 100, 4) END
         ELSE round((s.valor / LAG(s.valor, 12) OVER w - 1) * 100, 4) END AS var_interanual_pct
  FROM silver.indicadores_mensuales s
  JOIN gold.dim_indicador d ON d.indicador_id = s.indicador_id
  WINDOW w   AS (PARTITION BY s.indicador_id ORDER BY s.mes),
         w12 AS (PARTITION BY s.indicador_id ORDER BY s.mes ROWS BETWEEN 11 PRECEDING AND CURRENT ROW)
)
WHERE anio >= v_anio_desde;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## fact_tasa_plazo_fijo — join point-in-time con la SCD2
-- MAGIC La condición `fecha BETWEEN valido_desde AND valido_hasta` asegura que cada día apunte a la versión de la entidad
-- MAGIC que estaba vigente ese día (no a la actual). Es el motivo de existir de una SCD Tipo 2.

-- COMMAND ----------

MERGE INTO gold.fact_tasa_plazo_fijo AS t
USING (
  SELECT
    CAST(date_format(s.fecha_snapshot, 'yyyyMMdd') AS INT) AS fecha_key,
    d.entidad_sk,
    s.tna_clientes, s.tna_no_clientes, s.tna_max_tramos
  FROM silver.tasas_plazo_fijo s
  JOIN gold.dim_entidad_bancaria d
    ON d.entidad = s.entidad
   AND s.fecha_snapshot BETWEEN d.valido_desde AND d.valido_hasta
  WHERE s.fecha_snapshot >= date_sub(v_fecha, 7) AND s.fecha_snapshot <= v_fecha
) AS s
ON t.fecha_key = s.fecha_key AND t.entidad_sk = s.entidad_sk
WHEN MATCHED AND (t.tna_clientes   IS DISTINCT FROM s.tna_clientes
               OR t.tna_no_clientes IS DISTINCT FROM s.tna_no_clientes
               OR t.tna_max_tramos  IS DISTINCT FROM s.tna_max_tramos) THEN
  UPDATE SET tna_clientes = s.tna_clientes, tna_no_clientes = s.tna_no_clientes,
             tna_max_tramos = s.tna_max_tramos, _actualizado_ts = v_run_ts
WHEN NOT MATCHED THEN
  INSERT (fecha_key, entidad_sk, tna_clientes, tna_no_clientes, tna_max_tramos, _actualizado_ts)
  VALUES (s.fecha_key, s.entidad_sk, s.tna_clientes, s.tna_no_clientes, s.tna_max_tramos, v_run_ts);

-- COMMAND ----------

INSERT INTO ops.auditoria_cargas
SELECT :pipeline_run_id, 'gold_hechos', tabla, v_fecha, filas, concat('modo=', :modo), current_timestamp()
FROM (
  SELECT 'gold.fact_cotizacion_diaria' AS tabla, count_if(_actualizado_ts = v_run_ts) AS filas FROM gold.fact_cotizacion_diaria
  UNION ALL SELECT 'gold.fact_indicador_mensual', count_if(_actualizado_ts = v_run_ts) FROM gold.fact_indicador_mensual
  UNION ALL SELECT 'gold.fact_tasa_plazo_fijo', count_if(_actualizado_ts = v_run_ts) FROM gold.fact_tasa_plazo_fijo
);

SELECT * FROM ops.auditoria_cargas WHERE registrado_ts >= v_run_ts;
