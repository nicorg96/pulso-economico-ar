# Especificación — Pulso Económico AR

> Spec-Driven Development: primero se escribe qué tiene que hacer el sistema y cómo se verifica; después el código.

## Objetivo
Responder con datos públicos, actualizados todos los días, cuatro preguntas de la economía argentina:

| # | Pregunta | Vista que la responde |
|---|---|---|
| 1 | ¿Cuánto vale cada dólar y cuánta brecha hay con el oficial? | `semantica.v_dolar_diario`, `v_brecha_cambiaria` |
| 2 | ¿El dólar le ganó a la inflación? | `semantica.v_inflacion_vs_dolar` |
| 3 | ¿Los salarios le ganan a los precios? | `semantica.v_poder_adquisitivo` |
| 4 | ¿Dónde conviene hacer un plazo fijo hoy, y rinde más que la inflación? | `semantica.v_plazo_fijo_ranking` |

## Fuentes
| Fuente | Endpoint | Frecuencia | Notas |
|---|---|---|---|
| ArgentinaDatos | `/v1/cotizaciones/dolares` | diaria | Histórico desde 2011 de 8 tipos de dólar |
| DolarAPI | `/v1/dolares` | intradiaria | Snapshot del día; fechas en UTC |
| ArgentinaDatos | `/v1/finanzas/indices/inflacion` | mensual | % mensual (INDEC) |
| datos.gob.ar | `/series/api/series/?ids=...` | mensual | IPC por categoría e índice de salarios (INDEC) |
| ArgentinaDatos | `/v1/finanzas/tasas/plazoFijo` | diaria | Tasas por entidad (BCRA), JSON anidado. Solo da la foto actual → el histórico se construye con la SCD2 |

## Requisitos funcionales
- **RF1** El pipeline corre todos los días a las 20:00 (hora Argentina) y se puede ejecutar a mano para cualquier fecha (`fecha_proceso`).
- **RF2** Se puede reconstruir todo desde landing sin volver a llamar a las APIs (`modo=full`).
- **RF3** Si una API falla, las demás fuentes se cargan igual y la corrida termina en error (y en `prod` manda una alerta por mail).
- **RF4** El histórico de tasas por banco se conserva aunque la API solo devuelva la foto actual (SCD Tipo 2).
- **RF5** El dashboard lee solo de la capa semántica.

## Requisitos no funcionales
- **RNF1 Idempotencia:** ejecutar dos veces la misma `fecha_proceso` deja Gold idéntico (verificable con `exploracion/05`).
- **RNF2 Calidad:** unicidad de PK, integridad referencial, rangos y frescura se validan en cada corrida; un `ERROR` corta el pipeline.
- **RNF3 Trazabilidad:** cada fila de Bronze conoce su archivo de origen y su hash; cada carga queda en `ops.auditoria_cargas`.
- **RNF4 Costo:** cómputo 100% serverless, sin clusters encendidos fuera de la corrida.
- **RNF5 Seguridad:** los consumidores solo tienen `SELECT` sobre `semantica`; no hay credenciales en el repo.

## Criterios de aceptación (verificados el 02/12/2026)
- [x] `pytest -q tests` pasa.
- [x] `databricks bundle validate --strict` pasa.
- [x] Una corrida `modo=full` termina en verde con todos los checks `ERROR` aprobados.
- [x] Una segunda corrida con la misma fecha no cambia las huellas de las facts.
- [x] El dashboard muestra los KPIs del día y las 4 preguntas.
