-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Exploración 05 · Idempotencia, estrategias de escritura y Time Travel
-- MAGIC
-- MAGIC Un pipeline **se va a re-ejecutar** (reintentos, fallas a mitad de camino, backfills). Idempotente = correrlo
-- MAGIC N veces deja el mismo resultado que correrlo una. Acá se demuestra con datos reales en `sandbox`.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

CREATE OR REPLACE TEMP VIEW lote AS
SELECT fecha, casa, venta FROM silver.cotizaciones_dolar
WHERE fecha >= date_sub(current_date(), 10);

SELECT count(*) AS filas_del_lote FROM lote;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. INSERT INTO: NO idempotente
-- MAGIC Correr el mismo lote dos veces **duplica** las filas.

-- COMMAND ----------

CREATE OR REPLACE TABLE sandbox.demo_insert (fecha DATE, casa STRING, venta DECIMAL(18,4));
INSERT INTO sandbox.demo_insert SELECT * FROM lote;
INSERT INTO sandbox.demo_insert SELECT * FROM lote;   -- "reintento"

SELECT count(*) AS filas, count(DISTINCT fecha, casa) AS claves_unicas,
       count(*) - count(DISTINCT fecha, casa) AS duplicados
FROM sandbox.demo_insert;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. INSERT OVERWRITE: idempotente, pero reescribe todo
-- MAGIC Sirve para tablas chicas o derivadas (como `dim_fecha`). Riesgo: si el lote viene incompleto, se pierde lo que no vino.

-- COMMAND ----------

CREATE OR REPLACE TABLE sandbox.demo_overwrite (fecha DATE, casa STRING, venta DECIMAL(18,4));
INSERT OVERWRITE sandbox.demo_overwrite SELECT * FROM lote;
INSERT OVERWRITE sandbox.demo_overwrite SELECT * FROM lote;

SELECT count(*) AS filas, count(*) - count(DISTINCT fecha, casa) AS duplicados FROM sandbox.demo_overwrite;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. MERGE con hash: idempotente y quirúrgico
-- MAGIC Solo inserta claves nuevas y solo actualiza filas cuyo contenido cambió (el hash evita reescrituras innecesarias).

-- COMMAND ----------

CREATE OR REPLACE TABLE sandbox.demo_merge (fecha DATE, casa STRING, venta DECIMAL(18,4), _row_hash STRING);

-- Se ejecuta dos veces el mismo MERGE
MERGE INTO sandbox.demo_merge t
USING (SELECT *, md5(string(venta)) AS _row_hash FROM lote) s
ON t.fecha = s.fecha AND t.casa = s.casa
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET venta = s.venta, _row_hash = s._row_hash
WHEN NOT MATCHED THEN INSERT *;

MERGE INTO sandbox.demo_merge t
USING (SELECT *, md5(string(venta)) AS _row_hash FROM lote) s
ON t.fecha = s.fecha AND t.casa = s.casa
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET venta = s.venta, _row_hash = s._row_hash
WHEN NOT MATCHED THEN INSERT *;

SELECT count(*) AS filas, count(*) - count(DISTINCT fecha, casa) AS duplicados FROM sandbox.demo_merge;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # El segundo MERGE no tocó ninguna fila: lo muestra el log de Delta
-- MAGIC cat = dbutils.widgets.get("catalog")
-- MAGIC display(
-- MAGIC     spark.sql(f"DESCRIBE HISTORY {cat}.sandbox.demo_merge")
-- MAGIC     .where("operation = 'MERGE'")
-- MAGIC     .selectExpr("version", "operation",
-- MAGIC                 "operationMetrics['numTargetRowsInserted'] AS insertadas",
-- MAGIC                 "operationMetrics['numTargetRowsUpdated'] AS actualizadas")
-- MAGIC     .orderBy("version")
-- MAGIC )

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Prueba de idempotencia sobre el pipeline real
-- MAGIC Huella (hash de todo el contenido) de cada fact. Si se corre el Workflow de nuevo con la misma `fecha_proceso`
-- MAGIC y se vuelve a ejecutar esta celda, las huellas deben ser idénticas.

-- COMMAND ----------

SELECT 'fact_cotizacion_diaria' AS tabla, count(*) AS filas,
       md5(string(sum(hash(fecha_key, tipo_cambio_sk, compra, venta)))) AS huella
FROM gold.fact_cotizacion_diaria
UNION ALL
SELECT 'fact_indicador_mensual', count(*), md5(string(sum(hash(fecha_key, indicador_sk, valor, var_mensual_pct))))
FROM gold.fact_indicador_mensual
UNION ALL
SELECT 'fact_tasa_plazo_fijo', count(*), md5(string(sum(hash(fecha_key, entidad_sk, tna_clientes))))
FROM gold.fact_tasa_plazo_fijo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Time Travel y RESTORE
-- MAGIC Cada escritura en Delta crea una versión. Se puede consultar una versión vieja o volver a ella si una carga salió mal.

-- COMMAND ----------

-- Simulo un error: una carga que pisa los precios con 0
UPDATE sandbox.demo_merge SET venta = 0;

SELECT 'actual (rota)' AS estado, sum(venta) AS suma_venta FROM sandbox.demo_merge
UNION ALL
SELECT 'versión 1 (sana)', sum(venta) FROM sandbox.demo_merge VERSION AS OF 1;

-- COMMAND ----------

RESTORE TABLE sandbox.demo_merge TO VERSION AS OF 1;

SELECT 'después del RESTORE' AS estado, sum(venta) AS suma_venta FROM sandbox.demo_merge;

-- COMMAND ----------

DESCRIBE HISTORY sandbox.demo_merge;
