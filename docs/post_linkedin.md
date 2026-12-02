# Borrador de post para LinkedIn

> Estructura de la semana 7: **hook → historia → qué construí → aprendizaje → CTA**.
> Números del corte 02/12/2026. Antes de publicar: adjuntar una captura del dashboard o un video corto de 60-90 s.

---

¿El dólar le ganó a la inflación en los últimos 10 años? ¿Y los salarios?

Para responderlo no armé un Excel: armé un pipeline de datos que se actualiza solo todos los días. 👇

Terminé el bootcamp de Data Engineering de Luciano Argolo y quise llevar todo lo aprendido a un proyecto real, con datos públicos de Argentina:

📥 3 APIs públicas (DolarAPI, ArgentinaDatos y las series del INDEC en datos.gob.ar): 8 tipos de dólar desde 2011, inflación, IPC por rubro, salarios y las tasas de plazo fijo de 33 bancos.

🏗️ Arquitectura Medallion en Databricks: Bronze (el dato crudo, intacto) → Silver (limpio y tipado) → Gold (modelo dimensional con 3 tablas de hechos).

🔁 Idempotente de punta a punta: si el pipeline se corre dos veces, el resultado es el mismo. MERGE con hash, SCD Tipo 2 para no perder el historial de tasas y backfill con un parámetro.

✅ 19 controles de calidad en cada corrida. Si algo grave falla, el pipeline se frena y me llega un mail.

⏰ Orquestado con Workflows (14 tareas, cron diario) y desplegado como código con Databricks Asset Bundles.

Algunas cosas que me mostraron los datos:
• El salario real cayó 37% entre 2017 y enero de 2024. Hoy recuperó parte, pero sigue 21% abajo.
• Ajustado por inflación, el dólar oficial cuesta hoy 23% menos que en 2017.
• El mejor plazo fijo (24% TNA) rinde menos que la inflación: −0,23% real por mes.

Lo que más me sirvió del bootcamp no fue una herramienta: fue aprender a pensar en qué pasa cuando algo falla (y siempre falla). En la primera corrida, un JSON se leyó línea por línea y tres tablas quedaron vacías. Y los controles de calidad encontraron que una de las fuentes repite el dólar mayorista congelado durante 71 días. Si no lo medís, no lo ves.

El código está en GitHub, con un mapa de qué tema del bootcamp se aplica en cada archivo: https://github.com/nicorg96/pulso-economico-ar

¿Qué otra pregunta sobre la economía argentina le harían a estos datos? 👇

#DataEngineering #Databricks #SQL #PySpark #DeltaLake #Argentina
