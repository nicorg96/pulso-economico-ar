-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Silver
-- MAGIC
-- MAGIC Silver = **una fila por clave de negocio**, con tipos correctos, nombres normalizados y sin duplicados.
-- MAGIC
-- MAGIC - Montos en `DECIMAL` (nunca `FLOAT` para dinero: evita errores de redondeo).
-- MAGIC - Cada tabla tiene `_row_hash` (MD5 de las columnas de negocio) para que el `MERGE` solo actualice lo que de verdad cambió.
-- MAGIC - Las PK son *informativas* en Databricks (no se fuerzan), por eso el pipeline las valida en el paso de Data Quality.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

CREATE TABLE IF NOT EXISTS silver.cotizaciones_dolar (
  fecha          DATE          NOT NULL,
  casa           STRING        NOT NULL COMMENT 'Tipo de dólar (oficial, blue, bolsa, ...)',
  compra         DECIMAL(18,4),
  venta          DECIMAL(18,4),
  fuente         STRING        COMMENT 'Fuente que ganó la deduplicación',
  _row_hash      STRING,
  _actualizado_ts TIMESTAMP,
  CONSTRAINT pk_cotizaciones_dolar PRIMARY KEY (fecha, casa)
)
CLUSTER BY (fecha, casa)
COMMENT 'Cotización diaria por tipo de dólar (histórico 2011+ y snapshot del día)';

CREATE TABLE IF NOT EXISTS silver.indicadores_mensuales (
  indicador_id   STRING        NOT NULL,
  mes            DATE          NOT NULL COMMENT 'Primer día del mes',
  valor          DECIMAL(20,6),
  _row_hash      STRING,
  _actualizado_ts TIMESTAMP,
  CONSTRAINT pk_indicadores_mensuales PRIMARY KEY (indicador_id, mes)
)
COMMENT 'Series mensuales: inflación, IPC por rubro e índice de salarios';

CREATE TABLE IF NOT EXISTS silver.tasas_plazo_fijo (
  fecha_snapshot      DATE   NOT NULL COMMENT 'Día en que se tomó la foto de tasas',
  entidad             STRING NOT NULL COMMENT 'Nombre normalizado (mayúsculas, sin tildes)',
  tna_clientes        DECIMAL(9,6) COMMENT 'TNA 30 días para clientes (0.20 = 20%)',
  tna_no_clientes     DECIMAL(9,6),
  cantidad_tramos     INT          COMMENT 'Tramos de plazo/monto publicados (JSON anidado)',
  tna_max_tramos      DECIMAL(9,6) COMMENT 'Mejor TNA entre los tramos publicados',
  _row_hash           STRING,
  _actualizado_ts     TIMESTAMP,
  CONSTRAINT pk_tasas_plazo_fijo PRIMARY KEY (fecha_snapshot, entidad)
)
COMMENT 'Foto diaria de tasas de plazo fijo por entidad (BCRA vía ArgentinaDatos)';
