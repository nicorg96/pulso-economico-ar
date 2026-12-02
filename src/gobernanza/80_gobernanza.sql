-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 80 · Gobernanza con Unity Catalog
-- MAGIC
-- MAGIC Se corre una vez (o cuando cambia el modelo de accesos), no en el pipeline diario.
-- MAGIC
-- MAGIC **Modelo de accesos (mínimo privilegio):**
-- MAGIC
-- MAGIC | Perfil | Ve | No ve |
-- MAGIC |---|---|---|
-- MAGIC | Consumidores (analistas, dashboard) | `semantica` (solo vistas) | landing, bronze, silver, gold, ops |
-- MAGIC | Data Engineers (owner) | todo | — |
-- MAGIC
-- MAGIC Los permisos se dan a **grupos**, nunca a personas: cuando alguien entra o sale del equipo, se lo mueve de grupo
-- MAGIC y no hay que tocar ningún GRANT. Los privilegios se heredan: `catálogo → esquema → tabla`.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'pulso_ar';
-- En un workspace corporativo sería un grupo propio (ej. 'analistas_finanzas'). 'account users' existe en cualquier cuenta.
CREATE WIDGET TEXT grupo_consumidores DEFAULT 'account users';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- Para leer una vista hacen falta los tres niveles: USE CATALOG + USE SCHEMA + SELECT
GRANT USE CATALOG ON CATALOG IDENTIFIER(:catalog) TO IDENTIFIER(:grupo_consumidores);
GRANT USE SCHEMA, SELECT ON SCHEMA semantica TO IDENTIFIER(:grupo_consumidores);

-- Defensa en profundidad: aunque nunca se otorgó, se revoca explícitamente cualquier acceso a capas internas
REVOKE ALL PRIVILEGES ON SCHEMA gold   FROM IDENTIFIER(:grupo_consumidores);
REVOKE ALL PRIVILEGES ON SCHEMA silver FROM IDENTIFIER(:grupo_consumidores);
REVOKE ALL PRIVILEGES ON SCHEMA bronze FROM IDENTIFIER(:grupo_consumidores);

-- COMMAND ----------

SHOW GRANTS ON SCHEMA semantica;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Metadatos: tags y comentarios
-- MAGIC Los tags permiten buscar y auditar el catálogo (ej. "¿qué tablas tienen PII?"). Este proyecto usa solo datos públicos
-- MAGIC agregados, así que se marca explícitamente `pii = no`.

-- COMMAND ----------

ALTER SCHEMA bronze    SET TAGS ('capa' = 'bronze',    'pii' = 'no');
ALTER SCHEMA silver    SET TAGS ('capa' = 'silver',    'pii' = 'no');
ALTER SCHEMA gold      SET TAGS ('capa' = 'gold',      'pii' = 'no');
ALTER SCHEMA semantica SET TAGS ('capa' = 'consumo',   'pii' = 'no');

ALTER TABLE gold.fact_cotizacion_diaria SET TAGS ('dominio' = 'cambiario',  'frecuencia' = 'diaria');
ALTER TABLE gold.fact_indicador_mensual SET TAGS ('dominio' = 'precios',    'frecuencia' = 'mensual');
ALTER TABLE gold.fact_tasa_plazo_fijo   SET TAGS ('dominio' = 'financiero', 'frecuencia' = 'diaria');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Auditar el catálogo con `information_schema`

-- COMMAND ----------

SELECT table_schema, table_name, table_type, comment
FROM information_schema.tables
WHERE table_schema NOT IN ('information_schema')
ORDER BY table_schema, table_name;

-- COMMAND ----------

SELECT grantee, table_schema, table_name, privilege_type
FROM information_schema.table_privileges
WHERE table_schema = 'semantica'
ORDER BY table_name, grantee;
