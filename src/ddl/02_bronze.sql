-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 02 · Bronze
-- MAGIC
-- MAGIC **Principio:** Bronze guarda la respuesta de la API *tal cual* (como `STRING`), sin interpretar nada.
-- MAGIC Si mañana la API cambia el formato o descubrimos un bug en Silver, reprocesamos desde acá sin volver a llamar a la API.
-- MAGIC
-- MAGIC Una sola tabla genérica para todas las fuentes (patrón de ingesta reutilizable): la columna `fuente` dice de dónde vino cada fila.
-- MAGIC Las columnas que empiezan con `_` son de **auditoría** (linaje: qué archivo, cuándo, con qué hash).

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

CREATE TABLE IF NOT EXISTS bronze.api_respuestas (
  fuente          STRING  NOT NULL COMMENT 'dolar_historico | dolar_hoy | inflacion | series_indec | plazo_fijo',
  recurso         STRING           COMMENT 'Sub-recurso pedido (ej. id de serie INDEC)',
  url             STRING           COMMENT 'Endpoint consultado',
  fecha_proceso   DATE    NOT NULL COMMENT 'Fecha lógica de la corrida (permite backfill)',
  payload         STRING           COMMENT 'Cuerpo de la respuesta JSON sin modificar',
  _archivo        STRING  NOT NULL COMMENT 'Ruta del archivo en landing (business key de bronze)',
  _payload_md5    STRING           COMMENT 'Hash del payload: detecta si la fuente cambió algo',
  _bytes          BIGINT,
  _ingesta_ts     TIMESTAMP        COMMENT 'Cuándo entró a Bronze'
)
CLUSTER BY (fuente, fecha_proceso)
COMMENT 'Respuestas crudas de las APIs públicas (una fila por archivo de landing)'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
