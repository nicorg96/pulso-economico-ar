-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 01 · Tablas de operación (config, auditoría y calidad)
-- MAGIC
-- MAGIC El pipeline es **config-driven**: qué series del INDEC se ingieren y cómo se clasifica cada tipo de dólar
-- MAGIC vive en tablas, no en el código. Agregar una serie nueva = un `INSERT` en `ops.catalogo_indicadores`.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

CREATE TABLE IF NOT EXISTS ops.catalogo_indicadores (
  indicador_id STRING NOT NULL COMMENT 'Business key: id de la serie en la API de origen',
  nombre       STRING NOT NULL,
  rubro        STRING          COMMENT 'Agrupador para el dashboard (Precios, Salarios)',
  unidad       STRING          COMMENT 'indice | porcentaje',
  frecuencia   STRING,
  fuente       STRING,
  endpoint     STRING          COMMENT 'Qué API lo trae: series_indec | inflacion',
  activo       BOOLEAN         COMMENT 'Si es false, la ingesta lo saltea',
  CONSTRAINT pk_catalogo_indicadores PRIMARY KEY (indicador_id)
) COMMENT 'Configuración de indicadores a ingerir (seed)';

CREATE TABLE IF NOT EXISTS ops.catalogo_tipos_cambio (
  casa        STRING NOT NULL COMMENT 'Business key tal como viene de la API',
  nombre      STRING NOT NULL,
  categoria   STRING          COMMENT 'Oficial | Financiero | Paralelo | Con impuestos | Cripto',
  descripcion STRING,
  CONSTRAINT pk_catalogo_tipos_cambio PRIMARY KEY (casa)
) COMMENT 'Clasificación de los tipos de dólar (seed)';

CREATE TABLE IF NOT EXISTS ops.auditoria_cargas (
  pipeline_run_id STRING,
  tarea           STRING,
  tabla_destino   STRING,
  fecha_proceso   DATE,
  filas_afectadas BIGINT,
  detalle         STRING,
  registrado_ts   TIMESTAMP
) COMMENT 'Log de cada carga: qué tarea escribió cuántas filas y cuándo';

CREATE TABLE IF NOT EXISTS ops.dq_resultados (
  pipeline_run_id STRING,
  fecha_proceso   DATE,
  check_nombre    STRING,
  capa            STRING,
  severidad       STRING  COMMENT 'ERROR corta el pipeline; WARN solo avisa',
  filas_fallidas  BIGINT,
  aprobado        BOOLEAN,
  ejecutado_ts    TIMESTAMP
) COMMENT 'Resultado histórico de los checks de calidad de datos';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Seeds con MERGE (idempotente)
-- MAGIC Usar `INSERT INTO` acá duplicaría filas en cada corrida. `MERGE` inserta lo nuevo y actualiza lo que cambió.

-- COMMAND ----------

MERGE INTO ops.catalogo_indicadores AS t
USING (
  SELECT * FROM VALUES
    ('INFLACION_MENSUAL',           'Inflación mensual (IPC)',          'Precios',  'porcentaje', 'mensual', 'INDEC vía ArgentinaDatos', 'inflacion',    true),
    ('148.3_INIVELNAL_DICI_M_26',   'IPC Nivel General Nacional',       'Precios',  'indice',     'mensual', 'INDEC vía datos.gob.ar',   'series_indec', true),
    ('148.3_INUCLEONAL_DICI_M_19',  'IPC Núcleo Nacional',              'Precios',  'indice',     'mensual', 'INDEC vía datos.gob.ar',   'series_indec', true),
    ('148.3_IREGULANAL_DICI_M_22',  'IPC Regulados Nacional',           'Precios',  'indice',     'mensual', 'INDEC vía datos.gob.ar',   'series_indec', true),
    ('147.3_IBIENESNAL_DICI_T_19',  'IPC Bienes Nacional',              'Precios',  'indice',     'mensual', 'INDEC vía datos.gob.ar',   'series_indec', true),
    ('147.3_ISERVICNAL_DICI_T_22',  'IPC Servicios Nacional',           'Precios',  'indice',     'mensual', 'INDEC vía datos.gob.ar',   'series_indec', true),
    ('146.3_IEDUCACNAL_DICI_M_22',  'IPC Educación Nacional',           'Precios',  'indice',     'mensual', 'INDEC vía datos.gob.ar',   'series_indec', true),
    ('146.3_ITRANSPNAL_DICI_M_23',  'IPC Transporte Nacional',          'Precios',  'indice',     'mensual', 'INDEC vía datos.gob.ar',   'series_indec', true),
    ('149.1_TL_INDIIOS_OCTU_0_21',  'Índice de Salarios (total)',       'Salarios', 'indice',     'mensual', 'INDEC vía datos.gob.ar',   'series_indec', true)
  AS s(indicador_id, nombre, rubro, unidad, frecuencia, fuente, endpoint, activo)
) AS s
ON t.indicador_id = s.indicador_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

MERGE INTO ops.catalogo_tipos_cambio AS t
USING (
  SELECT * FROM VALUES
    ('oficial',         'Oficial',                 'Oficial',       'Cotización minorista del BNA'),
    ('mayorista',       'Mayorista',               'Oficial',       'Mercado de cambios entre bancos (MLC)'),
    ('bolsa',           'MEP / Bolsa',             'Financiero',    'Compra de bonos en pesos y venta en dólares'),
    ('contadoconliqui', 'Contado con liquidación', 'Financiero',    'Como el MEP, pero con liquidación en el exterior'),
    ('blue',            'Blue',                    'Paralelo',      'Mercado informal'),
    ('tarjeta',         'Tarjeta',                 'Con impuestos', 'Oficial + percepciones para consumos en el exterior'),
    ('solidario',       'Solidario',               'Con impuestos', 'Oficial + impuesto PAIS y percepciones (histórico)'),
    ('cripto',          'Cripto',                  'Cripto',        'Precio implícito en stablecoins (USDT/USDC)')
  AS s(casa, nombre, categoria, descripcion)
) AS s
ON t.casa = s.casa
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
