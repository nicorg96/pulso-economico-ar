# Databricks notebook source
# MAGIC %md
# MAGIC # 20 · Landing → Bronze (PySpark)
# MAGIC
# MAGIC Lee los JSON del volumen y los guarda en `bronze.api_respuestas` **como string**, agregando columnas de auditoría.
# MAGIC
# MAGIC Conceptos de la semana 6 aplicados:
# MAGIC - **Lazy evaluation:** nada se ejecuta hasta el `MERGE` (una acción). El `explain()` muestra el plan que armó Catalyst.
# MAGIC - **Narrow transformations** solamente (`withColumn`, `select`): cada archivo se procesa sin shuffle.
# MAGIC - Sin UDFs: la URL se arma con expresiones nativas (`when` + `replace`), que Catalyst puede optimizar.
# MAGIC
# MAGIC **Idempotencia:** `MERGE` por `_archivo`. Re-ejecutar no duplica; si el archivo cambió (otro hash), se actualiza.

# COMMAND ----------

from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import functions as F

import sys, os
sys.path.append(os.path.abspath("../comun"))  # módulo compartido entre notebooks
from api_client import URLS  # misma fuente de verdad que la ingesta

dbutils.widgets.text("catalog", "pulso_ar")
dbutils.widgets.text("fecha_proceso", "")
dbutils.widgets.dropdown("modo", "incremental", ["incremental", "full"])
dbutils.widgets.text("pipeline_run_id", "manual")

catalog = dbutils.widgets.get("catalog")
modo = dbutils.widgets.get("modo")
run_id = dbutils.widgets.get("pipeline_run_id")
fecha_proceso = dbutils.widgets.get("fecha_proceso").strip() or spark.sql(
    "SELECT string(to_date(from_utc_timestamp(current_timestamp(), 'America/Argentina/Buenos_Aires')))"
).first()[0]

volumen = f"/Volumes/{catalog}/landing/raw"
# incremental: solo la carpeta del día | full: re-procesa todo el landing (backfill)
patron = f"{volumen}/*/fecha={fecha_proceso}/*.json" if modo == "incremental" else f"{volumen}/*/fecha=*/*.json"
print(f"modo={modo} | leyendo {patron}")

# COMMAND ----------

# URL de cada fuente como expresión CASE (en vez de una UDF de Python)
url_expr = reduce(
    lambda acc, kv: acc.when(F.col("fuente") == kv[0], F.replace(F.lit(kv[1]), F.lit("{recurso}"), F.coalesce(F.col("recurso"), F.lit("")))),
    list(URLS.items())[1:],
    F.when(F.col("fuente") == list(URLS)[0], F.lit(list(URLS.values())[0])),
)

df = (
    # binaryFile: 1 fila = 1 archivo completo (el lector de texto parte los JSON multilínea en una fila por línea)
    spark.read.format("binaryFile").load(patron)
    .select(
        F.col("content").cast("string").alias("payload"),
        F.col("path").alias("_archivo"),
        F.col("length").alias("_bytes"),
    )
    .withColumn("fuente", F.regexp_extract("_archivo", r"/raw/([^/]+)/fecha=", 1))
    .withColumn("recurso", F.nullif(F.regexp_extract("_archivo", r"__(.+)\.json$", 1), F.lit("")))
    .withColumn("fecha_proceso", F.to_date(F.regexp_extract("_archivo", r"fecha=(\d{4}-\d{2}-\d{2})", 1)))
    .withColumn("url", url_expr)
    .withColumn("_payload_md5", F.md5("payload"))
    .withColumn("_ingesta_ts", F.current_timestamp())
    .select("fuente", "recurso", "url", "fecha_proceso", "payload", "_archivo", "_payload_md5", "_bytes", "_ingesta_ts")
)

df.explain()  # plan físico: solo Scan + Project, sin Exchange (shuffle)

# COMMAND ----------

destino = DeltaTable.forName(spark, f"{catalog}.bronze.api_respuestas")

(
    destino.alias("t")
    .merge(df.alias("s"), "t._archivo = s._archivo")
    .whenMatchedUpdateAll(condition="t._payload_md5 <> s._payload_md5")  # solo si el contenido cambió
    .whenNotMatchedInsertAll()
    .execute()
)

metricas = destino.history(1).select("operationMetrics").first()[0]
afectadas = int(metricas.get("numTargetRowsInserted", 0)) + int(metricas.get("numTargetRowsUpdated", 0))
print(f"Bronze: {metricas.get('numTargetRowsInserted')} insertadas, {metricas.get('numTargetRowsUpdated')} actualizadas")

# COMMAND ----------

spark.createDataFrame(
    [(run_id, "bronze", "bronze.api_respuestas", fecha_proceso, afectadas, f"modo={modo}")],
    "pipeline_run_id string, tarea string, tabla_destino string, fecha_proceso string, filas_afectadas bigint, detalle string",
).selectExpr(
    "pipeline_run_id", "tarea", "tabla_destino", "to_date(fecha_proceso) AS fecha_proceso",
    "filas_afectadas", "detalle", "current_timestamp() AS registrado_ts",
).write.mode("append").saveAsTable(f"{catalog}.ops.auditoria_cargas")
