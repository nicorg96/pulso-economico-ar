-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 · Catálogo, esquemas y volumen
-- MAGIC
-- MAGIC Crea la estructura de Unity Catalog del lakehouse. Es **idempotente**: se puede correr N veces y el resultado es el mismo.
-- MAGIC
-- MAGIC | Esquema | Capa | Qué guarda |
-- MAGIC |---|---|---|
-- MAGIC | `landing` | Landing | Volumen con los JSON crudos tal cual los devuelve cada API |
-- MAGIC | `bronze` | Bronze | Respuestas de las APIs como string + columnas de auditoría |
-- MAGIC | `silver` | Silver | Datos tipados, limpios, deduplicados (una fila por clave de negocio) |
-- MAGIC | `gold` | Gold | Modelo dimensional (Galaxy Schema: 3 facts que comparten `dim_fecha`) |
-- MAGIC | `semantica` | Consumo | Vistas de negocio para dashboard y analistas |
-- MAGIC | `ops` | Operación | Configuración, auditoría de cargas y resultados de calidad |
-- MAGIC | `sandbox` | Práctica | Comparativas de modelado (Snowflake, OBT) y ejercicios |

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS IDENTIFIER(:catalog)
COMMENT 'Pulso Económico AR: dólar, inflación, salarios y tasas. Fuentes: DolarAPI, ArgentinaDatos, datos.gob.ar.';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

CREATE SCHEMA IF NOT EXISTS landing   COMMENT 'Landing: archivos crudos de las APIs';
CREATE SCHEMA IF NOT EXISTS bronze    COMMENT 'Bronze: copia fiel de la fuente + auditoría';
CREATE SCHEMA IF NOT EXISTS silver    COMMENT 'Silver: datos limpios y tipados';
CREATE SCHEMA IF NOT EXISTS gold      COMMENT 'Gold: modelo dimensional';
CREATE SCHEMA IF NOT EXISTS semantica COMMENT 'Capa semántica: vistas de negocio';
CREATE SCHEMA IF NOT EXISTS ops       COMMENT 'Operación: config, auditoría y data quality';
CREATE SCHEMA IF NOT EXISTS sandbox   COMMENT 'Ejercicios y comparativas de modelado';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS landing.raw
COMMENT 'JSON crudos por fuente: /<fuente>/fecha=YYYY-MM-DD/<archivo>.json';

-- COMMAND ----------

SHOW SCHEMAS;
