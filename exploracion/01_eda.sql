-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Exploración 01 · EDA para Data Engineering
-- MAGIC
-- MAGIC Antes de diseñar Silver hay que conocer los datos: **nulos, cardinalidad, distribución y outliers**.
-- MAGIC Cada hallazgo de este notebook se convirtió en una decisión del pipeline (ver la última celda).

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- Vista de trabajo: el histórico del dólar parseado desde Bronze, SIN limpiar
CREATE OR REPLACE TEMP VIEW dolar_crudo AS
SELECT r.*
FROM bronze.api_respuestas b
LATERAL VIEW explode(from_json(b.payload,
  'array<struct<casa:string, compra:double, venta:double, fecha:string>>')) x AS r
WHERE b.fuente = 'dolar_historico'
  AND b.fecha_proceso = (SELECT max(fecha_proceso) FROM bronze.api_respuestas WHERE fuente = 'dolar_historico');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Volumen y estructura

-- COMMAND ----------

SELECT count(*) AS filas, count(DISTINCT casa) AS tipos_de_dolar,
       min(fecha) AS desde, max(fecha) AS hasta
FROM dolar_crudo;

-- COMMAND ----------

DESCRIBE TABLE silver.cotizaciones_dolar;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Nulos por columna (cantidad y porcentaje)

-- COMMAND ----------

SELECT
  count(*)                                              AS total,
  count_if(compra IS NULL)                              AS compra_nulos,
  round(count_if(compra IS NULL) * 100.0 / count(*), 2) AS compra_nulos_pct,
  count_if(venta IS NULL)                               AS venta_nulos,
  round(count_if(venta IS NULL) * 100.0 / count(*), 2)  AS venta_nulos_pct,
  count_if(fecha IS NULL)                               AS fecha_nulos,
  count_if(venta <= 0)                                  AS venta_no_positiva
FROM dolar_crudo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Cardinalidad y cobertura por tipo de dólar
-- MAGIC No todos los dólares existen desde 2011: el solidario y la tarjeta aparecen con los cepos, el cripto más tarde.

-- COMMAND ----------

SELECT casa,
       count(*)                                    AS dias_con_dato,
       min(fecha)                                  AS primer_dato,
       max(fecha)                                  AS ultimo_dato,
       round(count(*) * 100.0 / sum(count(*)) OVER (), 2) AS pct_del_total
FROM dolar_crudo
GROUP BY casa
ORDER BY dias_con_dato DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Duplicados de la clave de negocio
-- MAGIC Si `(fecha, casa)` se repite, Silver necesita una regla de desempate (→ `ROW_NUMBER()`).

-- COMMAND ----------

SELECT fecha, casa, count(*) AS repeticiones
FROM dolar_crudo
GROUP BY fecha, casa
HAVING count(*) > 1
ORDER BY repeticiones DESC
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Distribución y percentiles por año (dólar blue)

-- COMMAND ----------

SELECT year(to_date(fecha)) AS anio,
       round(min(venta), 2)                         AS minimo,
       round(percentile_approx(venta, 0.25), 2)     AS p25,
       round(percentile_approx(venta, 0.5), 2)      AS mediana,
       round(avg(venta), 2)                         AS promedio,
       round(percentile_approx(venta, 0.75), 2)     AS p75,
       round(max(venta), 2)                         AS maximo
FROM dolar_crudo
WHERE casa = 'blue'
GROUP BY ALL
ORDER BY anio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Outliers: saltos diarios extremos
-- MAGIC Un salto del 50% en un día puede ser un error de carga... o una devaluación real (dic-2023). Por eso el check de
-- MAGIC calidad es `WARN` y no `ERROR`: alerta, pero no frena el pipeline.

-- COMMAND ----------

SELECT casa, fecha, venta_anterior, venta, round((venta / venta_anterior - 1) * 100, 1) AS salto_pct
FROM (
  SELECT casa, fecha, venta, LAG(venta) OVER (PARTITION BY casa ORDER BY fecha) AS venta_anterior
  FROM dolar_crudo
)
WHERE abs(venta / venta_anterior - 1) > 0.15
ORDER BY abs(venta / venta_anterior - 1) DESC
LIMIT 15;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Plazo fijo: el JSON anidado
-- MAGIC ¿Cuántas entidades publican tramos? ¿Cuántas no tienen tasa para no clientes (viene `0`)?

-- COMMAND ----------

SELECT
  count(*)                                   AS entidades,
  count_if(size(r.tasas) > 0)                AS con_tramos,
  count_if(r.tnaNoClientes = 0)              AS no_clientes_en_cero,
  max(size(r.tasas))                         AS max_tramos
FROM bronze.api_respuestas b
LATERAL VIEW explode(from_json(b.payload,
  'array<struct<entidad:string, tnaClientes:double, tnaNoClientes:double, tasas:array<struct<tna:double>>>>')) x AS r
WHERE b.fuente = 'plazo_fijo'
  AND b.fecha_proceso = (SELECT max(fecha_proceso) FROM bronze.api_respuestas WHERE fuente = 'plazo_fijo');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Del hallazgo a la decisión
-- MAGIC
-- MAGIC | Hallazgo | Decisión en el pipeline |
-- MAGIC |---|---|
-- MAGIC | La misma `(fecha, casa)` puede venir de dos APIs | `ROW_NUMBER()` con prioridad de fuente en Silver |
-- MAGIC | Hay cotizaciones con `venta` nula o ≤ 0 | Se filtran en Silver (`venta > 0`) |
-- MAGIC | Los montos tienen decimales | `DECIMAL(18,4)`, nunca `FLOAT` |
-- MAGIC | Saltos diarios grandes que son reales | Check de calidad `WARN`, no `ERROR` |
-- MAGIC | `tnaNoClientes = 0` significa "no ofrece" | `NULLIF(…, 0)` en Silver |
-- MAGIC | Las fechas de DolarAPI vienen en UTC | `from_utc_timestamp(…, 'America/Argentina/Buenos_Aires')` |
-- MAGIC | Nombres de bancos con tildes y espacios dobles | `translate` + `regexp_replace` + `upper` |
