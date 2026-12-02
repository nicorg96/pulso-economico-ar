-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Exploración 02 · SQL analítico: agregaciones, JOINs, CTEs y Window Functions
-- MAGIC
-- MAGIC Preguntas de negocio reales respondidas sobre el modelo Gold y la capa semántica.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Agregaciones y GROUP BY / HAVING
-- MAGIC **¿En qué años el blue subió más de 50% punta a punta?**

-- COMMAND ----------

SELECT anio,
       min_by(venta, fecha) AS primer_valor,
       max_by(venta, fecha) AS ultimo_valor,
       round((max_by(venta, fecha) / min_by(venta, fecha) - 1) * 100, 1) AS suba_anual_pct,
       count(*) AS dias_operados
FROM semantica.v_dolar_diario
WHERE casa = 'blue'
GROUP BY anio
HAVING (max_by(venta, fecha) / min_by(venta, fecha) - 1) > 0.5
ORDER BY anio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Los tipos de JOIN, cada uno con una pregunta
-- MAGIC Base: `dim_tipo_cambio` (8 tipos catalogados) y los hechos del último mes.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW ultimo_mes AS
SELECT h.* FROM gold.fact_cotizacion_diaria h
JOIN gold.dim_fecha f ON f.fecha_key = h.fecha_key
WHERE f.fecha >= add_months((SELECT max(fecha) FROM gold.dim_fecha f2 JOIN gold.fact_cotizacion_diaria x USING (fecha_key)), -1);

-- INNER JOIN: solo los tipos que cotizaron en el último mes
SELECT 'INNER' AS tipo_join, count(DISTINCT t.casa) AS tipos
FROM gold.dim_tipo_cambio t INNER JOIN ultimo_mes h ON h.tipo_cambio_sk = t.tipo_cambio_sk
UNION ALL
-- LEFT JOIN: todos los tipos, hayan cotizado o no
SELECT 'LEFT', count(DISTINCT t.casa)
FROM gold.dim_tipo_cambio t LEFT JOIN ultimo_mes h ON h.tipo_cambio_sk = t.tipo_cambio_sk
UNION ALL
-- LEFT ANTI JOIN: tipos que NO cotizaron (ej. el solidario, que ya no existe)
SELECT 'LEFT ANTI', count(*)
FROM gold.dim_tipo_cambio t LEFT ANTI JOIN ultimo_mes h ON h.tipo_cambio_sk = t.tipo_cambio_sk
UNION ALL
-- LEFT SEMI JOIN: tipos que sí cotizaron (como un EXISTS, sin duplicar filas)
SELECT 'LEFT SEMI', count(*)
FROM gold.dim_tipo_cambio t LEFT SEMI JOIN ultimo_mes h ON h.tipo_cambio_sk = t.tipo_cambio_sk;

-- COMMAND ----------

-- ¿Qué tipos de dólar dejaron de cotizar? (LEFT JOIN + IS NULL = mismo resultado que el ANTI JOIN)
SELECT t.casa, t.nombre, t.categoria
FROM gold.dim_tipo_cambio t
LEFT JOIN ultimo_mes h ON h.tipo_cambio_sk = t.tipo_cambio_sk
WHERE h.tipo_cambio_sk IS NULL;

-- COMMAND ----------

-- FULL OUTER JOIN: meses con dato de inflación, de dólar, o de ambos
SELECT coalesce(i.mes, d.mes) AS mes,
       i.mes IS NOT NULL AS hay_inflacion,
       d.mes IS NOT NULL AS hay_dolar
FROM (SELECT DISTINCT mes FROM semantica.v_inflacion_vs_dolar WHERE inflacion_mensual_pct IS NOT NULL) i
FULL OUTER JOIN (SELECT DISTINCT trunc(fecha, 'MM') AS mes FROM semantica.v_dolar_diario) d ON i.mes = d.mes
WHERE i.mes IS NULL OR d.mes IS NULL
ORDER BY mes DESC
LIMIT 10;

-- COMMAND ----------

-- SELF JOIN: comparar el blue con el oficial del MISMO día (la misma tabla dos veces)
SELECT b.fecha, b.venta AS blue, o.venta AS oficial, round(b.venta - o.venta, 2) AS diferencia
FROM semantica.v_dolar_diario b
JOIN semantica.v_dolar_diario o ON o.fecha = b.fecha AND o.casa = 'oficial'
WHERE b.casa = 'blue'
ORDER BY b.fecha DESC
LIMIT 10;

-- COMMAND ----------

-- CROSS JOIN: todas las combinaciones tipo de dólar × trimestre (base para detectar huecos)
SELECT t.casa, q.trimestre, count(h.fecha_key) AS dias_con_dato
FROM gold.dim_tipo_cambio t
CROSS JOIN (SELECT DISTINCT trimestre FROM gold.dim_fecha) q
LEFT JOIN (
  SELECT h.*, f.trimestre FROM gold.fact_cotizacion_diaria h
  JOIN gold.dim_fecha f ON f.fecha_key = h.fecha_key WHERE f.anio = year(current_date()) - 1
) h ON h.tipo_cambio_sk = t.tipo_cambio_sk AND h.trimestre = q.trimestre
GROUP BY ALL
ORDER BY t.casa, q.trimestre;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. CTEs encadenadas
-- MAGIC **¿Cuál fue el mes con más volatilidad del blue de cada año?** (volatilidad = desvío estándar de la variación diaria)

-- COMMAND ----------

WITH variaciones AS (
  SELECT fecha, anio, anio_mes, var_diaria_pct
  FROM semantica.v_dolar_diario
  WHERE casa = 'blue' AND var_diaria_pct IS NOT NULL
),
volatilidad_mensual AS (
  SELECT anio, anio_mes, round(stddev(var_diaria_pct), 3) AS volatilidad, count(*) AS dias
  FROM variaciones
  GROUP BY anio, anio_mes
),
ranking AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY anio ORDER BY volatilidad DESC) AS rn
  FROM volatilidad_mensual
)
SELECT anio, anio_mes AS mes_mas_volatil, volatilidad, dias
FROM ranking
WHERE rn = 1
ORDER BY anio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Window Functions: el toolkit completo

-- COMMAND ----------

-- ROW_NUMBER vs RANK vs DENSE_RANK: ranking de bancos por tasa (los empates muestran la diferencia)
SELECT entidad, tna_pct,
       ROW_NUMBER() OVER (ORDER BY tna_pct DESC) AS row_number,
       RANK()       OVER (ORDER BY tna_pct DESC) AS rank,
       DENSE_RANK() OVER (ORDER BY tna_pct DESC) AS dense_rank,
       NTILE(4)     OVER (ORDER BY tna_pct DESC) AS cuartil
FROM semantica.v_plazo_fijo_ranking
ORDER BY tna_pct DESC;

-- COMMAND ----------

-- LAG / LEAD + SUM acumulado: inflación del año en curso mes a mes
SELECT mes,
       inflacion_mensual_pct,
       LAG(inflacion_mensual_pct)  OVER w AS mes_anterior,
       LEAD(inflacion_mensual_pct) OVER w AS mes_siguiente,
       -- acumulada compuesta en el año: ∏(1 + i) − 1
       round((exp(sum(ln(1 + inflacion_mensual_pct / 100)) OVER (PARTITION BY year(mes) ORDER BY mes)) - 1) * 100, 2) AS acumulada_anio_pct,
       -- suma simple, para comparar: subestima la inflación real
       sum(inflacion_mensual_pct) OVER (PARTITION BY year(mes) ORDER BY mes) AS suma_simple_pct
FROM semantica.v_inflacion_vs_dolar
WHERE inflacion_mensual_pct IS NOT NULL AND mes >= add_months(current_date(), -24)
WINDOW w AS (ORDER BY mes)
ORDER BY mes;

-- COMMAND ----------

-- Comparar con el promedio de la partición: ¿el blue de hoy está arriba o abajo del promedio de su mes?
SELECT fecha, venta,
       round(avg(venta) OVER (PARTITION BY anio_mes), 2)          AS promedio_del_mes,
       round(venta - avg(venta) OVER (PARTITION BY anio_mes), 2)  AS desvio_vs_promedio,
       first_value(venta) OVER (PARTITION BY anio_mes ORDER BY fecha) AS apertura_mes,
       last_value(venta)  OVER (PARTITION BY anio_mes ORDER BY fecha
                                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS cierre_mes
FROM semantica.v_dolar_diario
WHERE casa = 'blue' AND fecha >= add_months(current_date(), -2)
ORDER BY fecha DESC;
