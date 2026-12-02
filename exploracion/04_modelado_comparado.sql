-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Exploración 04 · Star vs Snowflake vs OBT vs Galaxy
-- MAGIC
-- MAGIC El modelo productivo es un **Galaxy Schema** (3 facts que comparten `dim_fecha`). Acá se construyen las otras
-- MAGIC variantes en `sandbox` para responder la misma pregunta con cada una y comparar.
-- MAGIC
-- MAGIC **Pregunta:** venta promedio por categoría de dólar y año.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Star Schema (el que usa el proyecto): 1 JOIN por dimensión

-- COMMAND ----------

SELECT t.categoria, f.anio, round(avg(h.venta), 2) AS venta_promedio
FROM gold.fact_cotizacion_diaria h
JOIN gold.dim_tipo_cambio t ON t.tipo_cambio_sk = h.tipo_cambio_sk
JOIN gold.dim_fecha f       ON f.fecha_key = h.fecha_key
WHERE f.anio >= 2024
GROUP BY ALL ORDER BY categoria, anio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Snowflake Schema: la categoría se normaliza en su propia subdimensión
-- MAGIC Menos redundancia (la descripción de cada categoría se guarda una vez) a cambio de **un JOIN más**.

-- COMMAND ----------

CREATE OR REPLACE TABLE sandbox.dim_categoria_cambio AS
SELECT ROW_NUMBER() OVER (ORDER BY categoria) AS categoria_sk, categoria
FROM (SELECT DISTINCT categoria FROM gold.dim_tipo_cambio);

CREATE OR REPLACE TABLE sandbox.dim_tipo_cambio_snowflake AS
SELECT t.tipo_cambio_sk, t.casa, t.nombre, c.categoria_sk
FROM gold.dim_tipo_cambio t
JOIN sandbox.dim_categoria_cambio c ON c.categoria = t.categoria;

SELECT c.categoria, f.anio, round(avg(h.venta), 2) AS venta_promedio
FROM gold.fact_cotizacion_diaria h
JOIN sandbox.dim_tipo_cambio_snowflake t ON t.tipo_cambio_sk = h.tipo_cambio_sk
JOIN sandbox.dim_categoria_cambio c      ON c.categoria_sk = t.categoria_sk   -- el JOIN extra
JOIN gold.dim_fecha f                    ON f.fecha_key = h.fecha_key
WHERE f.anio >= 2024
GROUP BY ALL ORDER BY categoria, anio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## One Big Table (OBT): todo desnormalizado, cero JOINs al consultar

-- COMMAND ----------

CREATE OR REPLACE TABLE sandbox.obt_cotizaciones
CLUSTER BY (anio, categoria)
AS
SELECT f.fecha, f.anio, f.mes, f.nombre_mes, f.nombre_dia,
       t.casa, t.nombre AS tipo_dolar, t.categoria, t.descripcion,
       h.compra, h.venta, h.spread_pct
FROM gold.fact_cotizacion_diaria h
JOIN gold.dim_tipo_cambio t ON t.tipo_cambio_sk = h.tipo_cambio_sk
JOIN gold.dim_fecha f       ON f.fecha_key = h.fecha_key;

SELECT categoria, anio, round(avg(venta), 2) AS venta_promedio
FROM sandbox.obt_cotizaciones
WHERE anio >= 2024
GROUP BY ALL ORDER BY categoria, anio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Comparación

-- COMMAND ----------

SELECT 'Star'      AS modelo, 3 AS tablas_en_query, 2 AS joins,
       (SELECT count(*) FROM gold.fact_cotizacion_diaria) AS filas_fact
UNION ALL
SELECT 'Snowflake', 4, 3, (SELECT count(*) FROM gold.fact_cotizacion_diaria)
UNION ALL
SELECT 'OBT',       1, 0, (SELECT count(*) FROM sandbox.obt_cotizaciones);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC | | Star | Snowflake | OBT | Galaxy |
-- MAGIC |---|---|---|---|---|
-- MAGIC | JOINs para consultar | 1 por dimensión | más (subdimensiones) | ninguno | 1 por dimensión |
-- MAGIC | Redundancia | media | baja | alta (cada fila repite todo) | media |
-- MAGIC | Cambiar una descripción | 1 fila en la dim | 1 fila en la subdim | reescribir millones de filas | 1 fila en la dim |
-- MAGIC | Ideal para | BI general | dims enormes y jerárquicas | un dashboard puntual, máxima velocidad | varios procesos de negocio con dims compartidas |
-- MAGIC
-- MAGIC **Por qué Galaxy acá:** hay tres procesos con granularidad distinta (dólar diario, indicadores mensuales, tasas diarias por banco).
-- MAGIC Meterlos en una sola fact mezclaría granos; separarlos y compartir `dim_fecha` permite cruzarlos ("drill-across") sin duplicar el calendario.
-- MAGIC
-- MAGIC **En un lakehouse** (columnar, Photon, broadcast de dims chicas) los JOINs extra del Snowflake cuestan poco; en un DW relacional
-- MAGIC orientado a filas pesan más. La OBT existe igual en el proyecto, pero como **vista** (`semantica.v_dolar_diario`), no como tabla.
