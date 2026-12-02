-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Gold: modelo dimensional (Galaxy Schema)
-- MAGIC
-- MAGIC Tres tablas de hechos con **granularidad distinta** que comparten la dimensión conformada `dim_fecha`:
-- MAGIC
-- MAGIC | Fact | Grano (una fila = ...) | Dimensiones | Estrategia de carga |
-- MAGIC |---|---|---|---|
-- MAGIC | `fact_cotizacion_diaria` | un tipo de dólar en un día | fecha, tipo_cambio | `MERGE` con hash + liquid clustering |
-- MAGIC | `fact_indicador_mensual` | un indicador en un mes | fecha, indicador | `INSERT ... REPLACE WHERE` por partición (año) |
-- MAGIC | `fact_tasa_plazo_fijo` | una entidad en un día | fecha, entidad (SCD2) | `MERGE` + `ZORDER` |
-- MAGIC
-- MAGIC Dimensiones y su tipo de SCD:
-- MAGIC - `dim_fecha`: generada (no viene de una fuente), se reescribe con `INSERT OVERWRITE`.
-- MAGIC - `dim_tipo_cambio`, `dim_indicador`: **SCD Tipo 1** (si cambia la descripción, se pisa; el histórico no importa).
-- MAGIC - `dim_entidad_bancaria`: **SCD Tipo 2** (cada cambio de tasa de pizarra abre una versión nueva con vigencia).
-- MAGIC - `dim_entidad_bancaria_scd3`: **SCD Tipo 3** (solo valor actual + anterior), para comparar contra la SCD2.
-- MAGIC
-- MAGIC Surrogate keys (`*_sk`) con `IDENTITY`; business keys (`casa`, `indicador_id`, `entidad`) se conservan para trazabilidad.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

CREATE TABLE IF NOT EXISTS gold.dim_fecha (
  fecha_key        INT     NOT NULL COMMENT 'yyyymmdd',
  fecha            DATE    NOT NULL,
  anio             INT,
  trimestre        INT,
  mes              INT,
  nombre_mes       STRING,
  anio_mes         STRING  COMMENT 'yyyy-MM',
  mes_inicio       DATE,
  dia              INT,
  dia_semana       INT     COMMENT '1 = lunes ... 7 = domingo',
  nombre_dia       STRING,
  es_fin_de_semana BOOLEAN,
  es_fin_de_mes    BOOLEAN,
  CONSTRAINT pk_dim_fecha PRIMARY KEY (fecha_key)
) COMMENT 'Dimensión calendario conformada (2010 → fin del año próximo)';

CREATE TABLE IF NOT EXISTS gold.dim_tipo_cambio (
  tipo_cambio_sk  BIGINT GENERATED ALWAYS AS IDENTITY,
  casa            STRING NOT NULL COMMENT 'Business key',
  nombre          STRING,
  categoria       STRING,
  descripcion     STRING,
  _actualizado_ts TIMESTAMP,
  CONSTRAINT pk_dim_tipo_cambio PRIMARY KEY (tipo_cambio_sk)
) COMMENT 'SCD Tipo 1: tipos de dólar';

CREATE TABLE IF NOT EXISTS gold.dim_indicador (
  indicador_sk    BIGINT GENERATED ALWAYS AS IDENTITY,
  indicador_id    STRING NOT NULL COMMENT 'Business key',
  nombre          STRING,
  rubro           STRING,
  unidad          STRING,
  frecuencia      STRING,
  fuente          STRING,
  _actualizado_ts TIMESTAMP,
  CONSTRAINT pk_dim_indicador PRIMARY KEY (indicador_sk)
) COMMENT 'SCD Tipo 1: indicadores macro';

CREATE TABLE IF NOT EXISTS gold.dim_entidad_bancaria (
  entidad_sk      BIGINT GENERATED ALWAYS AS IDENTITY,
  entidad         STRING NOT NULL COMMENT 'Business key',
  tipo_entidad    STRING COMMENT 'Banco público | Banco privado | Digital / Fintech | Compañía financiera',
  tna_clientes    DECIMAL(9,6) COMMENT 'Atributo versionado: tasa de pizarra vigente',
  tna_no_clientes DECIMAL(9,6) COMMENT 'Atributo versionado',
  _attr_hash      STRING  COMMENT 'MD5 de los atributos versionados: si cambia, nueva versión',
  valido_desde    DATE    NOT NULL,
  valido_hasta    DATE    NOT NULL COMMENT '9999-12-31 = versión vigente',
  es_actual       BOOLEAN NOT NULL,
  CONSTRAINT pk_dim_entidad_bancaria PRIMARY KEY (entidad_sk)
) COMMENT 'SCD Tipo 2: entidades bancarias con historial de tasas de pizarra';

CREATE TABLE IF NOT EXISTS gold.dim_entidad_bancaria_scd3 (
  entidad               STRING NOT NULL,
  tna_clientes_actual   DECIMAL(9,6),
  tna_clientes_anterior DECIMAL(9,6) COMMENT 'Solo un nivel de historia: el valor previo',
  fecha_ultimo_cambio   DATE,
  CONSTRAINT pk_dim_entidad_bancaria_scd3 PRIMARY KEY (entidad)
) COMMENT 'SCD Tipo 3 (didáctica): valor actual y anterior en columnas';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS gold.fact_cotizacion_diaria (
  fecha_key       INT    NOT NULL,
  tipo_cambio_sk  BIGINT NOT NULL,
  compra          DECIMAL(18,4),
  venta           DECIMAL(18,4),
  spread_pct      DECIMAL(9,4) COMMENT '(venta - compra) / venta * 100',
  fuente          STRING       COMMENT 'Degenerate dimension',
  _row_hash       STRING,
  _actualizado_ts TIMESTAMP,
  CONSTRAINT pk_fact_cotizacion_diaria PRIMARY KEY (fecha_key, tipo_cambio_sk),
  CONSTRAINT fk_fcd_fecha       FOREIGN KEY (fecha_key)      REFERENCES gold.dim_fecha,
  CONSTRAINT fk_fcd_tipo_cambio FOREIGN KEY (tipo_cambio_sk) REFERENCES gold.dim_tipo_cambio
)
CLUSTER BY (fecha_key, tipo_cambio_sk)
COMMENT 'Hechos: cotización diaria por tipo de dólar';

CREATE TABLE IF NOT EXISTS gold.fact_indicador_mensual (
  fecha_key          INT    NOT NULL COMMENT 'Primer día del mes',
  indicador_sk       BIGINT NOT NULL,
  anio               INT    NOT NULL COMMENT 'Columna de partición',
  valor              DECIMAL(20,6),
  var_mensual_pct    DECIMAL(12,4) COMMENT 'Para índices: variación vs mes anterior. Para inflación: el propio valor',
  var_interanual_pct DECIMAL(12,4),
  _actualizado_ts    TIMESTAMP,
  CONSTRAINT pk_fact_indicador_mensual PRIMARY KEY (fecha_key, indicador_sk),
  CONSTRAINT fk_fim_fecha     FOREIGN KEY (fecha_key)    REFERENCES gold.dim_fecha,
  CONSTRAINT fk_fim_indicador FOREIGN KEY (indicador_sk) REFERENCES gold.dim_indicador
)
PARTITIONED BY (anio)
COMMENT 'Hechos: valor mensual de cada indicador macro';

CREATE TABLE IF NOT EXISTS gold.fact_tasa_plazo_fijo (
  fecha_key       INT    NOT NULL,
  entidad_sk      BIGINT NOT NULL COMMENT 'Versión de la entidad vigente ese día (SCD2)',
  tna_clientes    DECIMAL(9,6),
  tna_no_clientes DECIMAL(9,6),
  tna_max_tramos  DECIMAL(9,6),
  _actualizado_ts TIMESTAMP,
  CONSTRAINT pk_fact_tasa_plazo_fijo PRIMARY KEY (fecha_key, entidad_sk),
  CONSTRAINT fk_ftp_fecha   FOREIGN KEY (fecha_key)  REFERENCES gold.dim_fecha,
  CONSTRAINT fk_ftp_entidad FOREIGN KEY (entidad_sk) REFERENCES gold.dim_entidad_bancaria
)
COMMENT 'Hechos (snapshot diario): tasas de plazo fijo por entidad';
