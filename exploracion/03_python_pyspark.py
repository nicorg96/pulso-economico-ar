# Databricks notebook source
# MAGIC %md
# MAGIC # Exploración 03 · Python y PySpark
# MAGIC
# MAGIC 1. Python esencial para Data Engineering (lo que usa el módulo `api_client`)
# MAGIC 2. Spark: lazy evaluation, transformaciones vs acciones, `explain()`
# MAGIC 3. Narrow vs Wide transformations (shuffle)
# MAGIC 4. La misma consulta en SQL, DataFrame API y `spark.sql()` + f-strings
# MAGIC 5. Framework de decisión: ¿SQL o PySpark?

# COMMAND ----------

dbutils.widgets.text("catalog", "pulso_ar")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Python esencial

# COMMAND ----------

# Tipos básicos y f-strings
casa: str = "blue"
venta: float = 1670.0
oficial: float = 1640.0
brecha = (venta / oficial - 1) * 100
print(f"Dólar {casa}: ${venta:,.2f} | brecha {brecha:.2f}%")

# Listas, sets y diccionarios
casas = ["oficial", "blue", "bolsa", "blue", "contadoconliqui"]
print(f"{len(casas)} elementos, {len(set(casas))} únicos: {sorted(set(casas))}")

categorias = {"oficial": "Oficial", "blue": "Paralelo", "bolsa": "Financiero"}
for c in sorted(set(casas)):
    print(f"  {c:<16} → {categorias.get(c, 'Sin clasificar')}")

# COMMAND ----------

# Funciones: la lógica de negocio testeable vive en funciones puras
def tea_desde_tna(tna: float, dias: int = 30) -> float:
    """Tasa efectiva anual de un plazo fijo que se renueva cada `dias` días."""
    return (1 + tna * dias / 365) ** (365 / dias) - 1

for tna in [0.20, 0.24, 0.30]:
    print(f"TNA {tna:.0%} → TEA {tea_desde_tna(tna):.2%}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Lazy evaluation: transformaciones vs acciones
# MAGIC Las transformaciones (`filter`, `select`, `withColumn`) solo **arman un plan**. Nada se ejecuta hasta una
# MAGIC **acción** (`count`, `show`, `collect`, `write`). Así Catalyst puede optimizar el plan completo antes de correrlo.

# COMMAND ----------

import time
from pyspark.sql import functions as F
from pyspark.sql.window import Window

print(f"Spark {spark.version}")

t0 = time.time()
df = (
    spark.table(f"{catalog}.silver.cotizaciones_dolar")
    .filter(F.col("casa") == "blue")
    .withColumn("anio", F.year("fecha"))
    .select("fecha", "anio", "venta")
)
print(f"Transformaciones definidas en {time.time() - t0:.3f}s (no se leyó nada todavía)")

t0 = time.time()
n = df.count()  # ← acción: recién acá se ejecuta
print(f"count() = {n:,} filas en {time.time() - t0:.2f}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Narrow vs Wide
# MAGIC - **Narrow** (`filter`, `select`, `withColumn`): cada partición se procesa sola. Sin movimiento de datos.
# MAGIC - **Wide** (`groupBy`, `join`, `orderBy`, ventanas): necesita juntar filas de distintas particiones → **shuffle** (`Exchange` en el plan).

# COMMAND ----------

narrow = df.filter(F.col("venta") > 1000).withColumn("venta_k", F.col("venta") / 1000)
narrow.explain()  # sin Exchange

# COMMAND ----------

wide = df.groupBy("anio").agg(F.avg("venta").alias("promedio"), F.max("venta").alias("maximo"))
wide.explain()  # aparece Exchange hashpartitioning(anio): eso es el shuffle

# COMMAND ----------

# MAGIC %md
# MAGIC **Anti-patrón vs. eficiente:** filtrar *antes* del shuffle reduce los datos que viajan por la red.
# MAGIC Catalyst suele empujar el filtro solo (*predicate pushdown*), pero no puede hacerlo si el filtro depende del resultado de la agregación.

# COMMAND ----------

base = spark.table(f"{catalog}.silver.cotizaciones_dolar")

anti_patron = base.groupBy("casa", F.year("fecha").alias("anio")).agg(F.avg("venta").alias("prom")).filter("anio >= 2024")
eficiente = base.filter(F.col("fecha") >= "2024-01-01").groupBy("casa", F.year("fecha").alias("anio")).agg(F.avg("venta").alias("prom"))

print("Mismo resultado:", anti_patron.exceptAll(eficiente).count() == 0 and eficiente.exceptAll(anti_patron).count() == 0)
eficiente.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. La misma consulta de tres formas
# MAGIC **Brecha promedio del blue contra el oficial, por año.**

# COMMAND ----------

# (a) DataFrame API: join + ventana + agregación
cot = spark.table(f"{catalog}.silver.cotizaciones_dolar")
blue = cot.filter("casa = 'blue'").select("fecha", F.col("venta").alias("blue"))
oficial = cot.filter("casa = 'oficial'").select("fecha", F.col("venta").alias("oficial"))

brecha_df = (
    blue.join(oficial, "fecha")                                     # wide: join
    .withColumn("brecha_pct", (F.col("blue") / F.col("oficial") - 1) * 100)
    .withColumn("anio", F.year("fecha"))
    .groupBy("anio")                                                # wide: agregación
    .agg(F.round(F.avg("brecha_pct"), 2).alias("brecha_promedio_pct"),
         F.round(F.max("brecha_pct"), 2).alias("brecha_maxima_pct"))
    .orderBy("anio")
)

# Ventana: variación de la brecha contra el año anterior
w = Window.orderBy("anio")
brecha_df = brecha_df.withColumn("cambio_vs_anio_anterior", F.round(F.col("brecha_promedio_pct") - F.lag("brecha_promedio_pct").over(w), 2))
display(brecha_df)

# COMMAND ----------

# (b) spark.sql(): mismo resultado, mismo plan físico (Catalyst los compila igual)
brecha_sql = spark.sql(f"""
    SELECT year(b.fecha) AS anio,
           round(avg((b.venta / o.venta - 1) * 100), 2) AS brecha_promedio_pct,
           round(max((b.venta / o.venta - 1) * 100), 2) AS brecha_maxima_pct
    FROM {catalog}.silver.cotizaciones_dolar b
    JOIN {catalog}.silver.cotizaciones_dolar o ON o.fecha = b.fecha AND o.casa = 'oficial'
    WHERE b.casa = 'blue'
    GROUP BY 1 ORDER BY 1
""")
print("Mismo resultado:", brecha_sql.exceptAll(brecha_df.drop("cambio_vs_anio_anterior")).count() == 0)

# COMMAND ----------

# (c) spark.sql() + f-strings: lo que %sql solo no puede hacer → iterar y parametrizar
for casa in ["blue", "bolsa", "contadoconliqui"]:
    fila = spark.sql(f"""
        SELECT round(avg((x.venta / o.venta - 1) * 100), 2) AS brecha
        FROM {catalog}.silver.cotizaciones_dolar x
        JOIN {catalog}.silver.cotizaciones_dolar o ON o.fecha = x.fecha AND o.casa = 'oficial'
        WHERE x.casa = :casa AND x.fecha >= add_months(current_date(), -12)
    """, args={"casa": casa}).first()   # parámetro con marcador (:casa): evita SQL injection
    print(f"Brecha promedio últimos 12 meses — {casa:<16}: {fila.brecha}%")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Persistir el resultado como tabla Delta

# COMMAND ----------

brecha_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.sandbox.brecha_anual")
display(spark.table(f"{catalog}.sandbox.brecha_anual"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Framework de decisión: ¿SQL o PySpark?
# MAGIC
# MAGIC | Situación | Elijo | Ejemplo en este proyecto |
# MAGIC |---|---|---|
# MAGIC | Transformaciones de conjuntos, MERGE, modelado | **SQL** | Silver, Gold, vistas, data quality |
# MAGIC | Llamar APIs, loops, manejo de errores, archivos | **Python** | `10_ingesta_landing.py` |
# MAGIC | Lógica reutilizable y testeable | **Python** (módulo + pytest) | `src/comun/api_client.py` |
# MAGIC | Leer archivos con metadatos, construir expresiones dinámicas | **PySpark** | `20_bronze.py` |
# MAGIC | Parametrizar/iterar queries | **`spark.sql()` + parámetros** | celda (c) de arriba |
# MAGIC
# MAGIC Rendimiento: SQL y DataFrame API compilan al **mismo plan**. La diferencia la hacen las UDFs de Python (Catalyst no las puede optimizar).
