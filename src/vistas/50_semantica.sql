-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 50 · Capa semántica
-- MAGIC
-- MAGIC Las vistas son el **contrato** con quien consume los datos (dashboard, analistas, Genie): esconden los JOINs del
-- MAGIC modelo estrella, las surrogate keys y las reglas de negocio (cómo se calcula la brecha, el salario real, la TEA...).
-- MAGIC Si mañana cambia el modelo Gold, se ajusta la vista y el dashboard no se entera.
-- MAGIC
-- MAGIC Son **vistas** (no tablas) porque el volumen es chico y así siempre muestran el último dato sin otro paso de carga.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### v_dolar_diario — One Big Table del dólar (lista para graficar)

-- COMMAND ----------

CREATE OR REPLACE VIEW semantica.v_dolar_diario
COMMENT 'Una fila por día y tipo de dólar, con variación diaria, media móvil y brecha contra el oficial'
AS
WITH base AS (
  SELECT f.fecha, f.anio, f.anio_mes, f.nombre_dia,
         t.casa, t.nombre AS tipo_dolar, t.categoria,
         h.compra, h.venta, h.spread_pct
  FROM gold.fact_cotizacion_diaria h
  JOIN gold.dim_fecha f       ON f.fecha_key = h.fecha_key
  JOIN gold.dim_tipo_cambio t ON t.tipo_cambio_sk = h.tipo_cambio_sk
)
SELECT
  b.*,
  round((b.venta / LAG(b.venta) OVER (PARTITION BY b.casa ORDER BY b.fecha) - 1) * 100, 2) AS var_diaria_pct,
  round(AVG(b.venta) OVER (PARTITION BY b.casa ORDER BY b.fecha
                           ROWS BETWEEN 29 PRECEDING AND CURRENT ROW), 2)                AS media_movil_30,
  round((b.venta / o.venta - 1) * 100, 2)                                                 AS brecha_vs_oficial_pct
FROM base b
LEFT JOIN base o ON o.fecha = b.fecha AND o.casa = 'oficial';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### v_brecha_cambiaria — pivot de los dólares principales (agregación condicional)

-- COMMAND ----------

CREATE OR REPLACE VIEW semantica.v_brecha_cambiaria
COMMENT 'Una fila por día con oficial, blue, MEP y CCL lado a lado y sus brechas'
AS
SELECT
  fecha,
  max(CASE WHEN casa = 'oficial'         THEN venta END) AS oficial,
  max(CASE WHEN casa = 'blue'            THEN venta END) AS blue,
  max(CASE WHEN casa = 'bolsa'           THEN venta END) AS mep,
  max(CASE WHEN casa = 'contadoconliqui' THEN venta END) AS ccl,
  round((max(CASE WHEN casa = 'blue'            THEN venta END) / max(CASE WHEN casa = 'oficial' THEN venta END) - 1) * 100, 2) AS brecha_blue_pct,
  round((max(CASE WHEN casa = 'bolsa'           THEN venta END) / max(CASE WHEN casa = 'oficial' THEN venta END) - 1) * 100, 2) AS brecha_mep_pct,
  round((max(CASE WHEN casa = 'contadoconliqui' THEN venta END) / max(CASE WHEN casa = 'oficial' THEN venta END) - 1) * 100, 2) AS brecha_ccl_pct
FROM semantica.v_dolar_diario
GROUP BY fecha;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### v_inflacion_vs_dolar — ¿el dólar le ganó a la inflación?
-- MAGIC Toma el último dato de cada mes (`MAX_BY`) y lo deflacta con el IPC para expresarlo en pesos de hoy (**dólar real**).

-- COMMAND ----------

CREATE OR REPLACE VIEW semantica.v_inflacion_vs_dolar
COMMENT 'Mensual: inflación, devaluación del oficial y blue, y dólar real a precios del último IPC'
AS
WITH dolar_mes AS (
  SELECT trunc(fecha, 'MM') AS mes,
         max_by(venta, fecha) FILTER (WHERE casa = 'oficial') AS oficial_cierre,
         max_by(venta, fecha) FILTER (WHERE casa = 'blue')    AS blue_cierre
  FROM semantica.v_dolar_diario
  GROUP BY trunc(fecha, 'MM')
),
indicadores AS (
  SELECT f.mes_inicio AS mes,
         max(CASE WHEN i.indicador_id = 'INFLACION_MENSUAL'         THEN h.valor END)              AS inflacion_mensual_pct,
         max(CASE WHEN i.indicador_id = 'INFLACION_MENSUAL'         THEN h.var_interanual_pct END) AS inflacion_interanual_pct,
         max(CASE WHEN i.indicador_id = '148.3_INIVELNAL_DICI_M_26' THEN h.valor END)              AS ipc
  FROM gold.fact_indicador_mensual h
  JOIN gold.dim_indicador i ON i.indicador_sk = h.indicador_sk
  JOIN gold.dim_fecha f     ON f.fecha_key = h.fecha_key
  GROUP BY f.mes_inicio
),
ultimo_ipc AS (
  SELECT max_by(ipc, mes) AS ipc_hoy FROM indicadores WHERE ipc IS NOT NULL
)
SELECT
  d.mes,
  i.inflacion_mensual_pct,
  i.inflacion_interanual_pct,
  d.oficial_cierre,
  d.blue_cierre,
  round((d.oficial_cierre / LAG(d.oficial_cierre) OVER (ORDER BY d.mes) - 1) * 100, 2) AS devaluacion_oficial_pct,
  round((d.blue_cierre    / LAG(d.blue_cierre)    OVER (ORDER BY d.mes) - 1) * 100, 2) AS variacion_blue_pct,
  round(d.oficial_cierre * u.ipc_hoy / i.ipc, 2) AS oficial_real_pesos_de_hoy,
  round(d.blue_cierre    * u.ipc_hoy / i.ipc, 2) AS blue_real_pesos_de_hoy
FROM dolar_mes d
LEFT JOIN indicadores i ON i.mes = d.mes
CROSS JOIN ultimo_ipc u;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### v_poder_adquisitivo — salarios vs. precios
-- MAGIC Salario real = índice de salarios / IPC, ambos rebasados a enero 2017 = 100.

-- COMMAND ----------

CREATE OR REPLACE VIEW semantica.v_poder_adquisitivo
COMMENT 'Mensual: índice de salarios, IPC y salario real (base ene-2017 = 100)'
AS
WITH series AS (
  SELECT f.mes_inicio AS mes,
         max(CASE WHEN i.indicador_id = '149.1_TL_INDIIOS_OCTU_0_21' THEN h.valor END) AS salarios,
         max(CASE WHEN i.indicador_id = '148.3_INIVELNAL_DICI_M_26'  THEN h.valor END) AS ipc,
         max(CASE WHEN i.indicador_id = '149.1_TL_INDIIOS_OCTU_0_21' THEN h.var_interanual_pct END) AS salarios_interanual_pct,
         max(CASE WHEN i.indicador_id = '148.3_INIVELNAL_DICI_M_26'  THEN h.var_interanual_pct END) AS ipc_interanual_pct
  FROM gold.fact_indicador_mensual h
  JOIN gold.dim_indicador i ON i.indicador_sk = h.indicador_sk
  JOIN gold.dim_fecha f     ON f.fecha_key = h.fecha_key
  GROUP BY f.mes_inicio
),
base AS (
  SELECT salarios AS salarios_base, ipc AS ipc_base FROM series WHERE mes = DATE'2017-01-01'
)
SELECT s.mes,
       round(s.salarios / b.salarios_base * 100, 2) AS salarios_base100,
       round(s.ipc      / b.ipc_base      * 100, 2) AS ipc_base100,
       round((s.salarios / b.salarios_base) / (s.ipc / b.ipc_base) * 100, 2) AS salario_real_base100,
       s.salarios_interanual_pct,
       s.ipc_interanual_pct,
       round(s.salarios_interanual_pct - s.ipc_interanual_pct, 2) AS diferencia_pp
FROM series s CROSS JOIN base b
WHERE s.salarios IS NOT NULL AND s.ipc IS NOT NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### v_plazo_fijo_ranking — ¿dónde conviene hacer un plazo fijo hoy?
-- MAGIC TEA a 30 días: `(1 + TNA × 30/365)^(365/30) − 1`. Tasa real: rendimiento mensual menos la última inflación mensual.

-- COMMAND ----------

CREATE OR REPLACE VIEW semantica.v_plazo_fijo_ranking
COMMENT 'Última foto de tasas por entidad con TEA, tasa real mensual y ranking'
AS
WITH ultima AS (
  SELECT max(fecha_key) AS fecha_key FROM gold.fact_tasa_plazo_fijo
),
inflacion AS (
  SELECT max_by(h.valor, h.fecha_key) AS inflacion_ultimo_mes
  FROM gold.fact_indicador_mensual h
  JOIN gold.dim_indicador i ON i.indicador_sk = h.indicador_sk
  WHERE i.indicador_id = 'INFLACION_MENSUAL'
)
SELECT
  f.fecha,
  e.entidad,
  e.tipo_entidad,
  round(h.tna_clientes * 100, 2)                                       AS tna_pct,
  round((pow(1 + h.tna_clientes * 30 / 365, 365 / 30) - 1) * 100, 2)  AS tea_pct,
  round(h.tna_clientes * 30 / 365 * 100, 2)                            AS rendimiento_mensual_pct,
  round(h.tna_clientes * 30 / 365 * 100 - i.inflacion_ultimo_mes, 2)   AS tasa_real_mensual_pct,
  round(s3.tna_clientes_anterior * 100, 2)                             AS tna_anterior_pct,
  s3.fecha_ultimo_cambio,
  RANK()       OVER (ORDER BY h.tna_clientes DESC)                     AS ranking,
  DENSE_RANK() OVER (PARTITION BY e.tipo_entidad ORDER BY h.tna_clientes DESC) AS ranking_en_su_tipo
FROM gold.fact_tasa_plazo_fijo h
JOIN ultima u                     ON h.fecha_key = u.fecha_key
JOIN gold.dim_fecha f             ON f.fecha_key = h.fecha_key
JOIN gold.dim_entidad_bancaria e  ON e.entidad_sk = h.entidad_sk
LEFT JOIN gold.dim_entidad_bancaria_scd3 s3 ON s3.entidad = e.entidad
CROSS JOIN inflacion i
WHERE h.tna_clientes IS NOT NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### v_kpis — una fila con los números del día (para los contadores del dashboard)

-- COMMAND ----------

CREATE OR REPLACE VIEW semantica.v_kpis
COMMENT 'KPIs del último dato disponible de cada serie'
AS
WITH ult_brecha AS (
  SELECT * FROM semantica.v_brecha_cambiaria
  WHERE oficial IS NOT NULL AND blue IS NOT NULL
  ORDER BY fecha DESC LIMIT 1
),
ult_infl AS (
  SELECT mes, inflacion_mensual_pct, inflacion_interanual_pct
  FROM semantica.v_inflacion_vs_dolar
  WHERE inflacion_mensual_pct IS NOT NULL
  ORDER BY mes DESC LIMIT 1
),
mejor_pf AS (
  SELECT entidad, tna_pct, tasa_real_mensual_pct FROM semantica.v_plazo_fijo_ranking
  ORDER BY tna_pct DESC LIMIT 1
)
SELECT
  b.fecha                         AS fecha_dolar,
  b.oficial                       AS dolar_oficial,
  b.blue                          AS dolar_blue,
  b.mep                           AS dolar_mep,
  b.brecha_blue_pct,
  i.mes                           AS mes_inflacion,
  i.inflacion_mensual_pct,
  i.inflacion_interanual_pct,
  p.entidad                       AS mejor_plazo_fijo,
  p.tna_pct                       AS mejor_tna_pct,
  p.tasa_real_mensual_pct         AS mejor_tasa_real_mensual_pct
FROM ult_brecha b
LEFT JOIN ult_infl i ON true      -- LEFT: si una serie no tiene dato, el resto de los KPIs igual se muestra
LEFT JOIN mejor_pf p ON true;

-- COMMAND ----------

SHOW VIEWS IN semantica;
