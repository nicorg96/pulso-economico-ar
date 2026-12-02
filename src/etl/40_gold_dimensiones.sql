-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 40 · Gold: dimensiones
-- MAGIC
-- MAGIC Orden Kimball: **primero las dimensiones, después los hechos** (los hechos necesitan las surrogate keys).
-- MAGIC
-- MAGIC | Dimensión | Técnica | Por qué |
-- MAGIC |---|---|---|
-- MAGIC | `dim_fecha` | `INSERT OVERWRITE` | Es determinística (se genera, no viene de una fuente): reescribirla entera es simple e idempotente |
-- MAGIC | `dim_tipo_cambio`, `dim_indicador` | SCD 1 (`MERGE` update) | Si cambia una descripción no hace falta saber cómo era antes |
-- MAGIC | `dim_entidad_bancaria` | SCD 2 | Queremos saber qué tasa de pizarra tenía cada banco **en cada fecha** |
-- MAGIC | `dim_entidad_bancaria_scd3` | SCD 3 | Comparativa: solo "actual vs. anterior", sin filas nuevas |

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

-- MAGIC %md
-- MAGIC ## dim_fecha (calendario generado)

-- COMMAND ----------

INSERT OVERWRITE gold.dim_fecha
SELECT
  CAST(date_format(d, 'yyyyMMdd') AS INT)                         AS fecha_key,
  d                                                               AS fecha,
  year(d)                                                         AS anio,
  quarter(d)                                                      AS trimestre,
  month(d)                                                        AS mes,
  element_at(array('Enero','Febrero','Marzo','Abril','Mayo','Junio','Julio',
                   'Agosto','Septiembre','Octubre','Noviembre','Diciembre'), month(d)) AS nombre_mes,
  date_format(d, 'yyyy-MM')                                       AS anio_mes,
  trunc(d, 'MM')                                                  AS mes_inicio,
  day(d)                                                          AS dia,
  weekday(d) + 1                                                  AS dia_semana,   -- weekday(): 0 = lunes
  element_at(array('Lunes','Martes','Miércoles','Jueves','Viernes','Sábado','Domingo'), weekday(d) + 1) AS nombre_dia,
  weekday(d) >= 5                                                 AS es_fin_de_semana,
  d = last_day(d)                                                 AS es_fin_de_mes
FROM (
  SELECT explode(sequence(DATE'2010-01-01', last_day(add_months(v_fecha, 12)), INTERVAL 1 DAY)) AS d
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## SCD Tipo 1: tipos de cambio e indicadores
-- MAGIC Si aparece en Silver un tipo de dólar que no está en el catálogo, igual entra (como "Sin clasificar")
-- MAGIC para que ningún hecho quede huérfano. El check de calidad lo marca como WARN.

-- COMMAND ----------

MERGE INTO gold.dim_tipo_cambio AS t
USING (
  SELECT c.casa, c.nombre, c.categoria, c.descripcion
  FROM ops.catalogo_tipos_cambio c
  UNION ALL
  SELECT DISTINCT s.casa, initcap(s.casa), 'Sin clasificar', 'Tipo de cambio nuevo, no catalogado'
  FROM silver.cotizaciones_dolar s
  LEFT ANTI JOIN ops.catalogo_tipos_cambio c ON s.casa = c.casa
) AS s
ON t.casa = s.casa
WHEN MATCHED AND md5(concat_ws('|', t.nombre, t.categoria, t.descripcion))
              <> md5(concat_ws('|', s.nombre, s.categoria, s.descripcion)) THEN
  UPDATE SET nombre = s.nombre, categoria = s.categoria, descripcion = s.descripcion, _actualizado_ts = v_run_ts
WHEN NOT MATCHED THEN
  INSERT (casa, nombre, categoria, descripcion, _actualizado_ts)
  VALUES (s.casa, s.nombre, s.categoria, s.descripcion, v_run_ts);

-- COMMAND ----------

MERGE INTO gold.dim_indicador AS t
USING ops.catalogo_indicadores AS s
ON t.indicador_id = s.indicador_id
WHEN MATCHED AND md5(concat_ws('|', t.nombre, t.rubro, t.unidad, t.frecuencia, t.fuente))
              <> md5(concat_ws('|', s.nombre, s.rubro, s.unidad, s.frecuencia, s.fuente)) THEN
  UPDATE SET nombre = s.nombre, rubro = s.rubro, unidad = s.unidad,
             frecuencia = s.frecuencia, fuente = s.fuente, _actualizado_ts = v_run_ts
WHEN NOT MATCHED THEN
  INSERT (indicador_id, nombre, rubro, unidad, frecuencia, fuente, _actualizado_ts)
  VALUES (s.indicador_id, s.nombre, s.rubro, s.unidad, s.frecuencia, s.fuente, v_run_ts);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## SCD Tipo 2: entidades bancarias
-- MAGIC
-- MAGIC Patrón clásico de **un solo MERGE**: cada entidad que cambió entra dos veces en el `USING`:
-- MAGIC - con `merge_key = entidad` → hace *match* con la versión vigente y la **cierra** (`valido_hasta`, `es_actual = false`);
-- MAGIC - con `merge_key = NULL` → nunca hace match, así que **inserta** la versión nueva.
-- MAGIC
-- MAGIC Si el cambio llega el mismo día en que se abrió la versión (re-ejecución con datos corregidos), se pisa en lugar
-- MAGIC de abrir otra versión, para no generar vigencias de cero días.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW src_entidades AS
SELECT
  entidad,
  CASE
    WHEN entidad RLIKE 'NACION ARGENTINA|PROVINCIA DE BUENOS AIRES|CIUDAD DE BUENOS AIRES|PROVINCIA DE CORDOBA|CHUBUT|TIERRA DEL FUEGO' THEN 'Banco público'
    WHEN entidad RLIKE '^(BRUBANK|UALA|COCOS|BIBANK|BANCO DINO|BANCO VOII)' THEN 'Digital / Fintech'
    WHEN entidad RLIKE 'COMPA.IA FINANCIERA|FINANCIERA' THEN 'Compañía financiera'
    ELSE 'Banco privado'
  END AS tipo_entidad,
  tna_clientes,
  tna_no_clientes,
  md5(concat_ws('|', tna_clientes, tna_no_clientes)) AS _attr_hash,
  fecha_snapshot
FROM silver.tasas_plazo_fijo
-- la foto más reciente disponible hasta la fecha de proceso
WHERE fecha_snapshot = (SELECT max(fecha_snapshot) FROM silver.tasas_plazo_fijo WHERE fecha_snapshot <= v_fecha);

-- COMMAND ----------

MERGE INTO gold.dim_entidad_bancaria AS t
USING (
  SELECT entidad AS merge_key, * FROM src_entidades
  UNION ALL
  SELECT NULL AS merge_key, s.*
  FROM src_entidades s
  JOIN gold.dim_entidad_bancaria d
    ON d.entidad = s.entidad AND d.es_actual
   AND d._attr_hash <> s._attr_hash
   AND d.valido_desde < s.fecha_snapshot           -- cambio en un día posterior → versión nueva
) AS s
ON t.entidad = s.merge_key AND t.es_actual
-- mismo día: corrección en el lugar
WHEN MATCHED AND t._attr_hash <> s._attr_hash AND t.valido_desde >= s.fecha_snapshot THEN
  UPDATE SET tipo_entidad = s.tipo_entidad, tna_clientes = s.tna_clientes,
             tna_no_clientes = s.tna_no_clientes, _attr_hash = s._attr_hash
-- día posterior: cerrar la versión vigente
WHEN MATCHED AND t._attr_hash <> s._attr_hash THEN
  UPDATE SET valido_hasta = date_sub(s.fecha_snapshot, 1), es_actual = false
-- entidad nueva o versión nueva
WHEN NOT MATCHED THEN
  INSERT (entidad, tipo_entidad, tna_clientes, tna_no_clientes, _attr_hash, valido_desde, valido_hasta, es_actual)
  VALUES (s.entidad, s.tipo_entidad, s.tna_clientes, s.tna_no_clientes, s._attr_hash,
          s.fecha_snapshot, DATE'9999-12-31', true);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## SCD Tipo 3: actual vs. anterior

-- COMMAND ----------

MERGE INTO gold.dim_entidad_bancaria_scd3 AS t
USING src_entidades AS s
ON t.entidad = s.entidad
WHEN MATCHED AND t.tna_clientes_actual IS DISTINCT FROM s.tna_clientes THEN
  UPDATE SET tna_clientes_anterior = t.tna_clientes_actual,
             tna_clientes_actual   = s.tna_clientes,
             fecha_ultimo_cambio   = s.fecha_snapshot
WHEN NOT MATCHED THEN
  INSERT (entidad, tna_clientes_actual, tna_clientes_anterior, fecha_ultimo_cambio)
  VALUES (s.entidad, s.tna_clientes, NULL, s.fecha_snapshot);

-- COMMAND ----------

INSERT INTO ops.auditoria_cargas
SELECT :pipeline_run_id, 'gold_dimensiones', tabla, v_fecha, filas, NULL, current_timestamp()
FROM (
  SELECT 'gold.dim_fecha' AS tabla, count(*) AS filas FROM gold.dim_fecha
  UNION ALL SELECT 'gold.dim_tipo_cambio', count(*) FROM gold.dim_tipo_cambio
  UNION ALL SELECT 'gold.dim_indicador', count(*) FROM gold.dim_indicador
  UNION ALL SELECT 'gold.dim_entidad_bancaria', count(*) FROM gold.dim_entidad_bancaria
);

SELECT es_actual, count(*) AS versiones FROM gold.dim_entidad_bancaria GROUP BY es_actual;
