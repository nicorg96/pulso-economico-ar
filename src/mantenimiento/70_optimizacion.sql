-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 70 · Mantenimiento de tablas Delta (semanal)
-- MAGIC
-- MAGIC El Workflow corre este notebook solo los **domingos** (condition task), porque compactar todos los días no aporta.
-- MAGIC
-- MAGIC | Tabla | Organización física | Por qué |
-- MAGIC |---|---|---|
-- MAGIC | `bronze.api_respuestas`, `silver.cotizaciones_dolar`, `gold.fact_cotizacion_diaria` | **Liquid Clustering** (`CLUSTER BY`) | Es la opción recomendada hoy: se puede cambiar la clave sin reescribir y `OPTIMIZE` es incremental |
-- MAGIC | `gold.fact_indicador_mensual` | **Particionada** por `anio` | Permite reemplazar particiones enteras (`REPLACE WHERE`). Con este volumen no hace falta para performance: está para mostrar la técnica |
-- MAGIC | `gold.fact_tasa_plazo_fijo` | **Z-ORDER** por `entidad_sk` | Técnica clásica: co-ubica en los mismos archivos las filas de la misma entidad |
-- MAGIC
-- MAGIC Reglas: Liquid Clustering y Z-ORDER/particiones **no se combinan** en la misma tabla.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- Liquid clustering: OPTIMIZE reorganiza según las claves de CLUSTER BY
OPTIMIZE bronze.api_respuestas;
OPTIMIZE silver.cotizaciones_dolar;
OPTIMIZE gold.fact_cotizacion_diaria;

-- Z-ORDER sobre la columna más filtrada / joineada
OPTIMIZE gold.fact_tasa_plazo_fijo ZORDER BY (entidad_sk);

-- Particionada: compacta archivos chicos dentro de cada partición
OPTIMIZE gold.fact_indicador_mensual;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Estadísticas para el optimizador
-- MAGIC Catalyst / Photon usan estas estadísticas para elegir el tipo de JOIN (por ejemplo, broadcast de dimensiones chicas).

-- COMMAND ----------

ANALYZE TABLE gold.fact_cotizacion_diaria COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE gold.fact_indicador_mensual COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE gold.fact_tasa_plazo_fijo   COMPUTE STATISTICS FOR ALL COLUMNS;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### VACUUM
-- MAGIC Borra archivos que ya no referencia ninguna versión dentro de la retención. **Trade-off:** con 168 horas (7 días)
-- MAGIC se puede hacer *time travel* hasta una semana atrás; más allá, las versiones viejas ya no se pueden leer.

-- COMMAND ----------

VACUUM bronze.api_respuestas         RETAIN 168 HOURS;
VACUUM silver.cotizaciones_dolar     RETAIN 168 HOURS;
VACUUM silver.indicadores_mensuales  RETAIN 168 HOURS;
VACUUM silver.tasas_plazo_fijo       RETAIN 168 HOURS;
VACUUM gold.fact_cotizacion_diaria   RETAIN 168 HOURS;
VACUUM gold.fact_indicador_mensual   RETAIN 168 HOURS;
VACUUM gold.fact_tasa_plazo_fijo     RETAIN 168 HOURS;

-- COMMAND ----------

-- Linaje de operaciones: cada MERGE / OPTIMIZE / VACUUM queda registrado en el log de Delta
DESCRIBE HISTORY gold.fact_cotizacion_diaria LIMIT 10;
