-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 60 · Data Quality
-- MAGIC
-- MAGIC Cada check es una query que **cuenta filas que violan una regla**. 0 = aprobado.
-- MAGIC
-- MAGIC - Severidad `ERROR`: el notebook falla al final → el Workflow marca la corrida como fallida y manda la alerta por mail.
-- MAGIC - Severidad `WARN`: se registra pero no corta.
-- MAGIC
-- MAGIC Todos los resultados quedan en `ops.dq_resultados` (historial para ver tendencias de calidad).
-- MAGIC
-- MAGIC Tipos de check: volumen por capa, unicidad de PK, integridad referencial (FK huérfanas), rangos de negocio,
-- MAGIC frescura del dato y consistencia de la SCD2.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';
CREATE WIDGET TEXT fecha_proceso DEFAULT '';
CREATE WIDGET TEXT pipeline_run_id DEFAULT 'manual';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

DECLARE OR REPLACE VARIABLE v_fecha DATE DEFAULT coalesce(
  try_to_date(nullif(:fecha_proceso, '')),
  to_date(from_utc_timestamp(current_timestamp(), 'America/Argentina/Buenos_Aires')));
DECLARE OR REPLACE VARIABLE v_run_ts TIMESTAMP DEFAULT current_timestamp();

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW checks AS
-- 1. Volumen: ninguna capa puede estar vacía
SELECT 'volumen_bronze' AS check_nombre, 'bronze' AS capa, 'ERROR' AS severidad,
       CASE WHEN count(*) = 0 THEN 1 ELSE 0 END AS filas_fallidas FROM bronze.api_respuestas
UNION ALL
SELECT 'volumen_silver_cotizaciones', 'silver', 'ERROR', CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM silver.cotizaciones_dolar
UNION ALL
SELECT 'volumen_gold_cotizaciones', 'gold', 'ERROR', CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM gold.fact_cotizacion_diaria

-- 2. Unicidad de claves primarias (Databricks no las fuerza: hay que validarlas)
UNION ALL
SELECT 'pk_unica_silver_cotizaciones', 'silver', 'ERROR', count(*) FROM (
  SELECT fecha, casa FROM silver.cotizaciones_dolar GROUP BY ALL HAVING count(*) > 1)
UNION ALL
SELECT 'pk_unica_fact_cotizacion', 'gold', 'ERROR', count(*) FROM (
  SELECT fecha_key, tipo_cambio_sk FROM gold.fact_cotizacion_diaria GROUP BY ALL HAVING count(*) > 1)
UNION ALL
SELECT 'pk_unica_fact_indicador', 'gold', 'ERROR', count(*) FROM (
  SELECT fecha_key, indicador_sk FROM gold.fact_indicador_mensual GROUP BY ALL HAVING count(*) > 1)

-- 3. Integridad referencial: hechos sin dimensión (LEFT ANTI JOIN)
UNION ALL
SELECT 'fk_cotizacion_fecha', 'gold', 'ERROR', count(*)
FROM gold.fact_cotizacion_diaria h LEFT ANTI JOIN gold.dim_fecha d ON d.fecha_key = h.fecha_key
UNION ALL
SELECT 'fk_cotizacion_tipo_cambio', 'gold', 'ERROR', count(*)
FROM gold.fact_cotizacion_diaria h LEFT ANTI JOIN gold.dim_tipo_cambio d ON d.tipo_cambio_sk = h.tipo_cambio_sk
UNION ALL
SELECT 'fk_indicador_dim', 'gold', 'ERROR', count(*)
FROM gold.fact_indicador_mensual h LEFT ANTI JOIN gold.dim_indicador d ON d.indicador_sk = h.indicador_sk
UNION ALL
SELECT 'fk_tasa_entidad', 'gold', 'ERROR', count(*)
FROM gold.fact_tasa_plazo_fijo h LEFT ANTI JOIN gold.dim_entidad_bancaria d ON d.entidad_sk = h.entidad_sk

-- 4. Rangos de negocio
UNION ALL
SELECT 'venta_mayor_o_igual_compra', 'silver', 'WARN', count(*)
FROM silver.cotizaciones_dolar WHERE compra IS NOT NULL AND venta < compra
UNION ALL
SELECT 'salto_diario_mayor_50pct', 'silver', 'WARN', count(*) FROM (
  SELECT venta / LAG(venta) OVER (PARTITION BY casa ORDER BY fecha) AS ratio
  FROM silver.cotizaciones_dolar)
WHERE ratio > 1.5 OR ratio < 0.5
UNION ALL
-- Valor congelado: el mismo precio más de 10 días seguidos suele ser un dato "arrastrado" por la fuente
-- (ej. mayorista fijo en 366,45 del 12/12/2023 al 10/01/2024). Técnica gaps-and-islands: la resta de dos
-- ROW_NUMBER es constante mientras el valor se repite, así que agrupa cada racha.
SELECT 'valor_congelado_mas_de_10_dias', 'silver', 'WARN', count(*) FROM (
  SELECT casa, venta, racha
  FROM (
    SELECT casa, venta,
           ROW_NUMBER() OVER (PARTITION BY casa ORDER BY fecha)
         - ROW_NUMBER() OVER (PARTITION BY casa, venta ORDER BY fecha) AS racha
    FROM silver.cotizaciones_dolar
    WHERE fecha >= add_months(v_fecha, -36)        -- solo los últimos 3 años
  )
  GROUP BY casa, venta, racha
  HAVING count(*) > 10)
UNION ALL
SELECT 'inflacion_mensual_fuera_de_rango', 'silver', 'WARN', count(*)
FROM silver.indicadores_mensuales WHERE indicador_id = 'INFLACION_MENSUAL' AND (valor < -10 OR valor > 100)
UNION ALL
SELECT 'tna_fuera_de_rango', 'silver', 'ERROR', count(*)
FROM silver.tasas_plazo_fijo WHERE tna_clientes < 0 OR tna_clientes > 3

-- 5. Frescura: el último dólar oficial no puede tener más de 5 días (fines de semana y feriados largos)
UNION ALL
SELECT 'frescura_dolar_oficial', 'silver', 'ERROR',
       CASE WHEN datediff(v_fecha, max(fecha)) > 5 THEN 1 ELSE 0 END
FROM silver.cotizaciones_dolar WHERE casa = 'oficial'

-- 6. SCD2: exactamente una versión vigente por entidad y vigencias coherentes
UNION ALL
SELECT 'scd2_una_version_vigente', 'gold', 'ERROR', count(*) FROM (
  SELECT entidad FROM gold.dim_entidad_bancaria GROUP BY entidad HAVING count_if(es_actual) <> 1)
UNION ALL
SELECT 'scd2_vigencias_validas', 'gold', 'ERROR', count(*)
FROM gold.dim_entidad_bancaria WHERE valido_hasta < valido_desde

-- 7. Tipos de dólar sin catalogar (entraron como "Sin clasificar")
UNION ALL
SELECT 'tipo_cambio_sin_catalogar', 'gold', 'WARN', count(*)
FROM gold.dim_tipo_cambio WHERE categoria = 'Sin clasificar';

-- COMMAND ----------

INSERT INTO ops.dq_resultados
SELECT :pipeline_run_id, v_fecha, check_nombre, capa, severidad, filas_fallidas, filas_fallidas = 0, v_run_ts
FROM checks;

SELECT check_nombre, capa, severidad, filas_fallidas, aprobado
FROM ops.dq_resultados
WHERE ejecutado_ts = v_run_ts
ORDER BY aprobado, severidad, check_nombre;

-- COMMAND ----------

-- Si algún check ERROR falló, el notebook termina con error → falla la tarea → alerta del Workflow
SELECT CASE
  WHEN count(*) > 0 THEN raise_error(concat('Data Quality: ', count(*), ' check(s) ERROR fallaron: ',
                                            array_join(collect_list(check_nombre), ', ')))
  ELSE 'Todos los checks ERROR aprobados'
END AS resultado
FROM ops.dq_resultados
WHERE ejecutado_ts = v_run_ts AND severidad = 'ERROR' AND NOT aprobado;
