# 📈 Pulso Económico AR

**Lakehouse en Databricks que cada día responde, con datos públicos, cuatro preguntas de la economía argentina:**

1. ¿Cuánto vale cada dólar y cuánta brecha hay con el oficial?
2. ¿El dólar le ganó a la inflación?
3. ¿Los salarios le ganan a los precios?
4. ¿Dónde conviene hacer un plazo fijo hoy, y rinde más que la inflación?

Proyecto integrador del bootcamp **Data Engineering Foundations** de [Luciano Argolo](https://lucianoargolo.com).
El [mapa del bootcamp](docs/mapa_bootcamp.md) muestra en qué archivo se aplica cada tema de las 11 semanas.

![Databricks](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-Spark%20SQL-4479A1)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![CI](https://img.shields.io/badge/tests-pytest-0A9EDC?logo=pytest&logoColor=white)

![Dashboard: indicadores del día y cotizaciones](docs/img/dashboard_dolar.png)

---

## Arquitectura

```mermaid
flowchart LR
    subgraph APIs["APIs públicas"]
        A1[DolarAPI<br/>dólar en vivo]
        A2[ArgentinaDatos<br/>dólar histórico · inflación · plazo fijo]
        A3[datos.gob.ar<br/>IPC por rubro · salarios]
    end

    subgraph DBX["Databricks · Unity Catalog: pulso_ar"]
        L[(landing<br/>volumen JSON)]
        B[(bronze<br/>payload STRING<br/>+ auditoría)]
        S[(silver<br/>tipado · deduplicado)]
        G[(gold<br/>Galaxy Schema)]
        V[[semantica<br/>6 vistas]]
        Q{{data quality<br/>19 checks}}
        O[(ops<br/>config · auditoría)]
    end

    D[📊 Dashboard AI/BI]

    A1 & A2 & A3 -->|Python + reintentos| L
    L -->|PySpark · MERGE| B
    B -->|SQL · from_json · ROW_NUMBER · MERGE hash| S
    S -->|SCD 1/2/3 · MERGE · REPLACE WHERE| G
    G --> V --> D
    G -.-> Q
    O -.config.-> L
```

**Workflow** (`resources/pulso_ar_pipeline.job.yml`): 14 tareas en serverless, todos los días a las 20:00 (hora Argentina).

```
ddl_catalogo ─┬─ ddl_ops ── ingesta_landing ─┐
              ├─ ddl_bronze ─────────────────┴─ bronze ─┐
              ├─ ddl_silver ────────────────────────────┴─ silver ─┐
              └─ ddl_gold ─────────────────────────────────────────┴─ gold_dimensiones ─ gold_hechos ─ semantica ─ data_quality ─ ¿domingo? ─ mantenimiento
```

## Modelo dimensional (Galaxy Schema)

```mermaid
erDiagram
    dim_fecha ||--o{ fact_cotizacion_diaria : fecha_key
    dim_fecha ||--o{ fact_indicador_mensual : fecha_key
    dim_fecha ||--o{ fact_tasa_plazo_fijo : fecha_key
    dim_tipo_cambio ||--o{ fact_cotizacion_diaria : "tipo_cambio_sk (SCD1)"
    dim_indicador ||--o{ fact_indicador_mensual : "indicador_sk (SCD1)"
    dim_entidad_bancaria ||--o{ fact_tasa_plazo_fijo : "entidad_sk (SCD2)"

    fact_cotizacion_diaria { int fecha_key bigint tipo_cambio_sk decimal compra decimal venta decimal spread_pct string fuente }
    fact_indicador_mensual { int fecha_key bigint indicador_sk int anio decimal valor decimal var_mensual_pct decimal var_interanual_pct }
    fact_tasa_plazo_fijo { int fecha_key bigint entidad_sk decimal tna_clientes decimal tna_no_clientes decimal tna_max_tramos }
    dim_entidad_bancaria { bigint entidad_sk string entidad decimal tna_clientes date valido_desde date valido_hasta boolean es_actual }
```

| Fact | Grano | Estrategia de carga | Organización física |
|---|---|---|---|
| `fact_cotizacion_diaria` | día × tipo de dólar | `MERGE` con `_row_hash` | Liquid Clustering |
| `fact_indicador_mensual` | mes × indicador | `INSERT ... REPLACE WHERE` por año | Particionada por `anio` |
| `fact_tasa_plazo_fijo` | día × entidad | `MERGE` + join *point-in-time* con la SCD2 | Z-ORDER |

## Qué muestran los datos (corte 02/12/2026)

| Pregunta | Respuesta |
|---|---|
| ¿Brecha cambiaria? | Prácticamente cerrada: blue $1.670 vs. oficial $1.645 (**1,5%**) |
| ¿El dólar le ganó a la inflación? | No: en pesos de hoy, el oficial cuesta **~23% menos** que en enero 2017 ($1.560 vs. $2.014) |
| ¿Los salarios le ganan a los precios? | El salario real cayó de 100 (ene-2017) a **62,5** (ene-2024) y se recuperó a **79,1** (ago-2026) |
| ¿Conviene el plazo fijo? | La mejor TNA (24%) rinde **−0,23% real por mes** contra la inflación de octubre (2,2%) |

**Prueba de idempotencia:** después de la carga completa se corrió el pipeline de nuevo en modo incremental. Las huellas (hash del contenido) de las 3 facts y de la SCD2 quedaron idénticas, y la auditoría registró 0 filas tocadas por los `MERGE`.

<details>
<summary>Más capturas del dashboard</summary>

![Inflación y salarios](docs/img/dashboard_inflacion_salarios.png)
![Dólar real](docs/img/dashboard_dolar_real.png)
![Plazo fijo](docs/img/dashboard_plazo_fijo.png)

</details>

Primera carga: **30.853** cotizaciones diarias (8 tipos de dólar desde 2011), **1.956** valores mensuales (9 indicadores, la inflación desde 1943) y las tasas de **33** entidades.

## Lo que tiene de interesante

- **Idempotente de punta a punta.** Landing con rutas determinísticas, `MERGE` con hash en todas las capas y reemplazo por partición. Correr el pipeline dos veces deja Gold idéntico ([prueba](exploracion/05_idempotencia_time_travel.sql)).
- **Backfill con un parámetro.** `modo=full` reconstruye todo desde landing sin volver a llamar a las APIs.
- **SCD Tipo 2 con un solo `MERGE`.** La API de plazo fijo solo devuelve la foto actual; la SCD2 construye el historial de tasas de cada banco ([código](src/etl/40_gold_dimensiones.sql)).
- **Ingesta resiliente y testeada.** Reintentos con backoff solo para errores transitorios (429/5xx), detección del "200 OK disfrazado" (HTML o JSON vacío con status 200) y 20 tests con pytest que corren en GitHub Actions.
- **Config-driven.** Las series del INDEC se agregan con un `INSERT` en `ops.catalogo_indicadores`, sin tocar código.
- **Calidad con consecuencias.** 19 checks (PK, FK huérfanas, rangos, frescura, consistencia SCD2). Un `ERROR` frena el pipeline y dispara la alerta por mail; el historial queda en `ops.dq_resultados`.
- **Todo es código.** Job, dashboard y entornos `dev`/`prod` en un Databricks Asset Bundle.
- **Preparado para IA.** [`CLAUDE.md`](CLAUDE.md) con las reglas del proyecto y [`docs/spec.md`](docs/spec.md) con requisitos y criterios de aceptación (Context Engineering + Spec-Driven Development).

## Estructura del repositorio

```
├── databricks.yml                 # Bundle: variables y targets dev / prod
├── resources/
│   ├── pulso_ar_pipeline.job.yml  # Workflow (14 tareas, cron, reintentos, condition task)
│   └── pulso_ar.dashboard.yml     # Dashboard AI/BI
├── src/
│   ├── ddl/                       # 00 catálogo · 01 ops · 02 bronze · 03 silver · 04 gold
│   ├── comun/api_client.py        # Cliente HTTP reutilizable (sin Spark, testeable)
│   ├── ingesta/                   # 10 APIs → landing
│   ├── etl/                       # 20 bronze (PySpark) · 30 silver · 40 dims · 41 facts (SQL)
│   ├── vistas/                    # 50 capa semántica
│   ├── calidad/                   # 60 data quality
│   ├── mantenimiento/             # 70 OPTIMIZE · ZORDER · VACUUM · ANALYZE
│   ├── gobernanza/                # 80 GRANT / REVOKE · tags · information_schema
│   └── dashboards/                # JSON del dashboard (generado por scripts/)
├── exploracion/                   # EDA · JOINs/CTEs/Windows · PySpark · modelado · idempotencia
├── tests/                         # pytest del cliente de APIs
└── docs/                          # spec · decisiones · mapa del bootcamp · post LinkedIn
```

## Cómo correrlo

Requisitos: un workspace de Databricks (sirve la [Free Edition](https://www.databricks.com/learn/free-edition)) y el [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) autenticado.

```powershell
pytest -q tests                                                     # tests locales
databricks bundle validate --strict -t dev
databricks bundle deploy -t dev                                     # sube código, job y dashboard
databricks bundle run pulso_ar_pipeline -t dev --params modo=full   # primera carga (histórico completo)
databricks bundle run pulso_ar_pipeline -t dev                      # corrida incremental del día
```

Producción (schedule activo y alertas por mail):

```powershell
$env:BUNDLE_VAR_alert_email = "tu@mail.com"
databricks bundle deploy -t prod
```

El catálogo se puede cambiar con `--var catalog=otro_catalogo`. La gobernanza (`src/gobernanza/80_gobernanza.sql`) se corre aparte, una vez.

## Fuentes

| Fuente | Datos | Licencia / uso |
|---|---|---|
| [DolarAPI](https://dolarapi.com) | Cotizaciones del día | API pública |
| [ArgentinaDatos](https://argentinadatos.com) | Dólar histórico, inflación, tasas de plazo fijo (BCRA) | API pública |
| [Series de tiempo de datos.gob.ar](https://datosgobar.github.io/series-tiempo-ar-api/) | IPC por categoría e índice de salarios (INDEC) | Datos abiertos del Estado argentino |

Proyecto educativo: los datos se muestran tal como los publican las fuentes y no constituyen recomendación financiera.
