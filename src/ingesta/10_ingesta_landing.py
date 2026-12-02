# Databricks notebook source
# MAGIC %md
# MAGIC # 10 · Ingesta: APIs → Landing
# MAGIC
# MAGIC Llama a cada API pública y guarda la respuesta **sin tocarla** como archivo JSON en el volumen `landing.raw`.
# MAGIC
# MAGIC - **Config-driven:** las series del INDEC a bajar salen de `ops.catalogo_indicadores` (no están hardcodeadas).
# MAGIC - **Resiliente:** cada fuente se intenta por separado con reintentos; si una falla, las demás se guardan igual
# MAGIC   y al final la tarea falla (para que salte la alerta del Workflow).
# MAGIC - **Idempotente:** la ruta del archivo depende solo de fuente + recurso + fecha, así que re-ejecutar el mismo día pisa el mismo archivo.
# MAGIC - Pasa a las tareas siguientes cuántos archivos escribió (`taskValues`).

# COMMAND ----------

from datetime import date
import os

dbutils.widgets.text("catalog", "pulso_ar")
dbutils.widgets.text("fecha_proceso", "")  # vacío = hoy (zona horaria Argentina)
dbutils.widgets.text("pipeline_run_id", "manual")

catalog = dbutils.widgets.get("catalog")
fecha_txt = dbutils.widgets.get("fecha_proceso").strip()
run_id = dbutils.widgets.get("pipeline_run_id")

if fecha_txt:
    fecha_proceso = date.fromisoformat(fecha_txt)
else:
    fecha_proceso = spark.sql("SELECT to_date(from_utc_timestamp(current_timestamp(), 'America/Argentina/Buenos_Aires'))").first()[0]

volumen = f"/Volumes/{catalog}/landing/raw"
print(f"catalog={catalog} | fecha_proceso={fecha_proceso} | volumen={volumen}")

# COMMAND ----------

import sys, os
sys.path.append(os.path.abspath("../comun"))  # módulo compartido entre notebooks
from api_client import construir_fuentes, descargar, ruta_landing, ErrorDeIngesta

series = [
    r.indicador_id
    for r in spark.table(f"{catalog}.ops.catalogo_indicadores")
    .where("activo AND endpoint = 'series_indec'")
    .select("indicador_id")
    .collect()
]
fuentes = construir_fuentes(series)
print(f"{len(fuentes)} pedidos a realizar ({len(series)} series INDEC activas)")

# COMMAND ----------

escritos, errores = [], []

for fuente in fuentes:
    try:
        texto = descargar(fuente.url)
    except ErrorDeIngesta as e:
        errores.append(f"{fuente.nombre}/{fuente.recurso or '-'}: {e}")
        print(f"  ✗ {fuente.nombre} {fuente.recurso or ''} → {e}")
        continue
    ruta = ruta_landing(volumen, fuente, fecha_proceso)
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    with open(ruta, "w", encoding="utf-8") as f:
        f.write(texto)
    escritos.append((fuente.nombre, fuente.recurso, ruta, len(texto.encode("utf-8"))))
    print(f"  ✓ {fuente.nombre:<16} {fuente.recurso or '':<28} {len(texto):>9,} bytes")

# COMMAND ----------

# Auditoría de la carga + valor para las tareas siguientes del Workflow
spark.createDataFrame(
    [(run_id, "ingesta_landing", "landing.raw", fecha_proceso, len(escritos), f"errores={len(errores)}")],
    "pipeline_run_id string, tarea string, tabla_destino string, fecha_proceso date, filas_afectadas bigint, detalle string",
).selectExpr("*", "current_timestamp() AS registrado_ts").write.mode("append").saveAsTable(f"{catalog}.ops.auditoria_cargas")

dbutils.jobs.taskValues.set(key="archivos_escritos", value=len(escritos))
dbutils.jobs.taskValues.set(key="fecha_proceso", value=fecha_proceso.isoformat())

if errores:
    raise ErrorDeIngesta(f"{len(errores)} fuente(s) fallaron (el resto se guardó):\n" + "\n".join(errores))

print(f"OK: {len(escritos)} archivos en {volumen}")
