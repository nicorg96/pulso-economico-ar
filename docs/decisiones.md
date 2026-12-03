# Decisiones de arquitectura

Registro breve de las decisiones no obvias y sus trade-offs (formato ADR simplificado).

### 1. Una tabla Bronze genérica para todas las APIs
**Decisión:** `bronze.api_respuestas` guarda todas las fuentes, con la columna `fuente`.
**Por qué:** los 5 endpoints (de 3 APIs) comparten la misma forma "archivo JSON + metadatos"; una tabla por fuente duplicaría DDL y código.
**Costo:** el esquema real de cada fuente recién aparece en Silver.

### 2. El payload se guarda como STRING en Bronze
**Por qué:** si una API cambia el formato o hay un bug de parseo, se re-procesa desde Bronze (`modo=full`) sin volver a llamar a la API, que además solo devuelve la foto actual en el caso de plazo fijo.

### 3. Lectura con `binaryFile` en lugar de `text`
**Contexto:** en la primera corrida, el lector `text` partió los JSON multilínea en una fila por línea: Bronze terminó con 190.025 filas en vez de una por archivo. Las series del INDEC pasaron solo porque vienen en una sola línea.
**Decisión:** `spark.read.format("binaryFile")` + `cast("string")`: siempre un archivo = una fila. El check `volumen_*` y el conteo por fuente en Silver hacen visible este tipo de error.

### 4. Prioridad de fuentes para el dólar
El histórico de ArgentinaDatos (cierre) gana sobre DolarAPI (en vivo). DolarAPI solo completa el día si el cierre todavía no se publicó, y nunca pisa un cierre ya cargado.

### 5. SCD Tipo 2 sobre la tasa de pizarra
**Discusión:** una tasa es un valor que cambia seguido, más típico de un hecho que de un atributo.
**Decisión:** se modela **las dos cosas**: `fact_tasa_plazo_fijo` (snapshot diario, para series de tiempo) y `dim_entidad_bancaria` SCD2 (para responder "¿qué condiciones tenía el banco X cuando...?" y practicar el patrón). La API solo da la foto actual: sin la SCD2 el histórico se perdería.
**Límite conocido:** la SCD2 asume que las fechas se procesan en orden. Un backfill de una fecha anterior a la última versión no reescribe la historia; se documenta y se valida con el check `scd2_vigencias_validas`.

### 6. Vistas (no tablas) en la capa semántica
Con este volumen las vistas responden en segundos y siempre muestran el último dato. Si el volumen creciera, las vistas pesadas pasarían a tablas materializadas o *metric views*.

### 7. Una técnica de organización física distinta por tabla
Liquid clustering (recomendado hoy), particionado por año (para `REPLACE WHERE`) y Z-ORDER. Con decenas de miles de filas ninguna es necesaria para la performance; están para mostrar cuándo conviene cada una.

### 8. DDLs dentro del Workflow
Las DDLs son `IF NOT EXISTS` y corren al principio de cada ejecución (en paralelo). Cuestan segundos y garantizan que un entorno nuevo (otro catálogo, otro workspace) se levante solo con `bundle deploy` + `bundle run`.

### 9. Serverless
Sin clusters que configurar ni apagar; se paga solo el tiempo de cada tarea.

### 10. Hallazgos de calidad en las fuentes (se alertan, no se corrigen)
Los checks `WARN` de la primera carga completa encontraron problemas reales de las fuentes, no del pipeline:
- **Valores congelados:** el histórico repite el mayorista sin cambios durante 30 días tras la devaluación de dic-2023 (366,45 hasta el 10/01/2024) y 71 días en 2024. Check `valor_congelado_mas_de_10_dias` (técnica *gaps and islands*).
- **Compra > venta:** 220 filas: oficial y blue en 2012-2014 (hasta $1 de diferencia), CCL en 2023-2025 (hasta $46) y casos aislados de mayorista y MEP.
- **Saltos > 50% en un día:** la devaluación del 13/12/2023 (real) y el mayorista "descongelándose" el 11/01/2024 (artefacto de la fuente).
- **Inflación mensual > 100%:** junio y julio de 1989 (hiperinflación, real).

**Decisión:** Silver no "arregla" estos valores (no hay una fuente mejor para reemplazarlos). Quedan marcados por los checks y documentados; el dashboard arranca en 2019 y usa oficial/blue/MEP/CCL, que no tienen el problema del mayorista.
