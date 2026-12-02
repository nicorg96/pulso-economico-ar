"""Genera src/dashboards/pulso_ar.lvdash.json (dashboard AI/BI de Databricks).

El JSON de un dashboard es largo y fácil de romper a mano: se genera desde acá y se versiona el resultado.
Uso:  python scripts/generar_dashboard.py
Las queries usan nombres de vista sin catálogo ni esquema: el bundle los completa (dataset_catalog / dataset_schema).
"""
import json
from pathlib import Path

DESTINO = Path(__file__).resolve().parents[1] / "src" / "dashboards" / "pulso_ar.lvdash.json"

# decimalPlaces "max" (con "exact" el renderer descartaba el formato completo y mostraba "1.65 K" / "1.52")
PCT = {"type": "number-plain", "decimalPlaces": {"type": "max", "places": 1}, "formatTemplate": "{{ @formatted }}%"}
ARS = {"type": "number", "decimalPlaces": {"type": "max", "places": 0}, "formatTemplate": "$ {{ @formatted }}"}
SIN_TITULO = {"hideTitle": True}


def dataset(name, display, sql):
    return {"name": name, "displayName": display, "queryLines": [l + "\n" for l in sql.strip().split("\n")]}


def texto(name, lines, x, y, w, h):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": lines}},
            "position": {"x": x, "y": y, "width": w, "height": h}}


def frame(title, desc=None):
    f = {"showTitle": True, "title": title}
    if desc:
        f.update({"showDescription": True, "description": desc})
    return f


def contador(name, title, field, fmt, x, y, desc=None, w=2):
    return {"widget": {"name": name,
                       "queries": [{"name": "main_query", "query": {
                           "datasetName": "ds_kpis",
                           "fields": [{"name": field, "expression": f"`{field}`"}],
                           "disaggregated": True}}],
                       "spec": {"version": 2, "widgetType": "counter",
                                "encodings": {"value": {"fieldName": field, "displayName": title}},
                                "frame": frame(title, desc)}},
            "position": {"x": x, "y": y, "width": w, "height": 3}}


def linea_horizontal(valor, etiqueta):
    return {"type": "horizontal-line",
            "encodings": {"y": {"dataValue": str(valor), "dataType": "INTEGER"},
                          "label": {"value": etiqueta}, "color": {"value": "#8C8C8C"}}}


def serie(name, title, ds, xfield, yfields, x, y, w, h, yfmt=None, desc=None, anotaciones=None):
    yenc = {"scale": {"type": "quantitative"}, "axis": SIN_TITULO,
            "fields": [{"fieldName": f, "displayName": d} for f, d in yfields]}
    if yfmt:
        yenc["format"] = yfmt
    spec = {"version": 3, "widgetType": "line",
            "encodings": {"x": {"fieldName": xfield, "scale": {"type": "temporal"}, "axis": SIN_TITULO}, "y": yenc},
            "frame": frame(title, desc)}
    if anotaciones:
        spec["annotations"] = anotaciones
    campos = [{"name": xfield, "expression": f"`{xfield}`"}] + [{"name": f, "expression": f"`{f}`"} for f, _ in yfields]
    return {"widget": {"name": name,
                       "queries": [{"name": "main_query", "query": {"datasetName": ds, "fields": campos, "disaggregated": True}}],
                       "spec": spec},
            "position": {"x": x, "y": y, "width": w, "height": h}}


def dbl(*cols):
    """Las vistas devuelven DECIMAL; el renderer solo aplica formatos ($, %) a DOUBLE."""
    return ", ".join(f"CAST({c} AS DOUBLE) AS {c}" for c in cols)


def ars_txt(c):
    return f"concat('$ ', translate(format_number({c}, 0), ',.', '.,'))"


def pct_txt(c):
    return f"concat(translate(format_number({c}, 1), ',.', '.,'), '%')"


datasets = [
    # Los contadores reciben texto ya formateado al estilo argentino ($ 1.645 / 33,2%):
    # el renderer no aplicaba prefijo, sufijo ni decimales del "format" del widget.
    dataset("ds_kpis", "KPIs del día", f"""
SELECT fecha_dolar, mes_inflacion, mejor_plazo_fijo,
       {', '.join(f"{ars_txt(c)} AS {c}" for c in ['dolar_oficial', 'dolar_blue', 'dolar_mep'])},
       {', '.join(f"{pct_txt(c)} AS {c}" for c in ['brecha_blue_pct', 'inflacion_mensual_pct',
                                                     'inflacion_interanual_pct', 'mejor_tna_pct',
                                                     'mejor_tasa_real_mensual_pct'])}
FROM v_kpis"""),
    dataset("ds_brecha", "Dólares y brecha", f"""
SELECT fecha, {dbl('oficial', 'blue', 'mep', 'ccl', 'brecha_blue_pct', 'brecha_mep_pct')}
FROM v_brecha_cambiaria
WHERE fecha >= DATE'2019-01-01' AND oficial IS NOT NULL
ORDER BY fecha"""),
    dataset("ds_inflacion", "Inflación vs dólar", f"""
SELECT mes, {dbl('inflacion_mensual_pct', 'inflacion_interanual_pct', 'devaluacion_oficial_pct', 'variacion_blue_pct',
                 'oficial_real_pesos_de_hoy', 'blue_real_pesos_de_hoy')}
FROM v_inflacion_vs_dolar
WHERE mes >= DATE'2019-01-01'
ORDER BY mes"""),
    dataset("ds_salarios", "Poder adquisitivo", f"""
SELECT mes, {dbl('salario_real_base100', 'salarios_interanual_pct', 'ipc_interanual_pct')}
FROM v_poder_adquisitivo
ORDER BY mes"""),
    dataset("ds_plazo_fijo", "Ranking plazo fijo", f"""
SELECT ranking, entidad, tipo_entidad, {dbl('tna_pct', 'tea_pct', 'rendimiento_mensual_pct', 'tasa_real_mensual_pct')}
FROM v_plazo_fijo_ranking
ORDER BY ranking"""),
]

columnas_pf = ["ranking", "entidad", "tipo_entidad", "tna_pct", "tea_pct", "rendimiento_mensual_pct", "tasa_real_mensual_pct"]

layout = [
    texto("titulo", ["# Pulso Económico AR\n", "\n",
                     "Dólar, inflación, salarios y plazo fijo con datos públicos (DolarAPI, ArgentinaDatos, INDEC). "
                     "Se actualiza todos los días a las 20 h."], 0, 0, 12, 2),
    contador("kpi_oficial", "Dólar oficial", "dolar_oficial", ARS, 0, 2, "Venta, último dato"),
    contador("kpi_blue", "Dólar blue", "dolar_blue", ARS, 2, 2, "Venta, último dato"),
    contador("kpi_brecha", "Brecha blue", "brecha_blue_pct", PCT, 4, 2, "Contra el oficial"),
    contador("kpi_inflacion", "Inflación mensual", "inflacion_mensual_pct", PCT, 6, 2, "Último mes publicado"),
    contador("kpi_interanual", "Inflación interanual", "inflacion_interanual_pct", PCT, 8, 2, "Últimos 12 meses, compuesta"),
    contador("kpi_tna", "Mejor TNA plazo fijo", "mejor_tna_pct", PCT, 10, 2, "30 días, clientes"),

    texto("sec_dolar", ["## ¿Cuánto vale cada dólar?"], 0, 5, 12, 1),
    serie("chart_dolares", "Cotización de venta desde 2019 (pesos)", "ds_brecha", "fecha",
          [("oficial", "Oficial"), ("blue", "Blue"), ("mep", "MEP"), ("ccl", "CCL")], 0, 6, 8, 6, ARS),
    serie("chart_brecha", "Brecha contra el oficial (%)", "ds_brecha", "fecha",
          [("brecha_blue_pct", "Blue"), ("brecha_mep_pct", "MEP")], 8, 6, 4, 6, PCT,
          anotaciones=[linea_horizontal(0, "Sin brecha")]),

    texto("sec_inflacion", ["## ¿El dólar le ganó a la inflación? ¿Y los salarios?"], 0, 12, 12, 1),
    serie("chart_infl_vs_dev", "Inflación mensual vs. devaluación del oficial (%)", "ds_inflacion", "mes",
          [("inflacion_mensual_pct", "Inflación"), ("devaluacion_oficial_pct", "Devaluación oficial")], 0, 13, 6, 6, PCT,
          "Si la devaluación queda por debajo de la inflación, el dólar se abarata en términos reales"),
    serie("chart_salario_real", "Salario real (base enero 2017 = 100)", "ds_salarios", "mes",
          [("salario_real_base100", "Salario real")], 6, 13, 6, 6, None,
          "Índice de salarios del INDEC dividido por el IPC", anotaciones=[linea_horizontal(100, "Enero 2017")]),
    serie("chart_dolar_real", "Dólar real: cotización ajustada por inflación, en pesos de hoy", "ds_inflacion", "mes",
          [("oficial_real_pesos_de_hoy", "Oficial real"), ("blue_real_pesos_de_hoy", "Blue real")], 0, 19, 12, 5, ARS,
          "Cierre de cada mes multiplicado por (IPC del último mes / IPC de ese mes)"),

    texto("sec_pf", ["## ¿Dónde conviene hacer un plazo fijo hoy?"], 0, 24, 12, 1),
    {"widget": {"name": "chart_tna",
                "queries": [{"name": "main_query", "query": {
                    "datasetName": "ds_plazo_fijo",
                    "fields": [{"name": c, "expression": f"`{c}`"} for c in ["entidad", "tna_pct", "tipo_entidad"]],
                    "disaggregated": True}}],
                "spec": {"version": 3, "widgetType": "bar",
                         "encodings": {
                             "x": {"fieldName": "tna_pct", "scale": {"type": "quantitative"}, "axis": SIN_TITULO, "format": PCT},
                             "y": {"fieldName": "entidad", "scale": {"type": "categorical", "sort": {"by": "x-reversed"}},
                                   "axis": SIN_TITULO},
                             "color": {"fieldName": "tipo_entidad", "scale": {"type": "categorical"}, "displayName": "Tipo"}},
                         "frame": frame("TNA a 30 días por entidad (%)")}},
     "position": {"x": 0, "y": 25, "width": 6, "height": 9}},
    {"widget": {"name": "tabla_pf",
                "queries": [{"name": "main_query", "query": {
                    "datasetName": "ds_plazo_fijo",
                    "fields": [{"name": c, "expression": f"`{c}`"} for c in columnas_pf],
                    "disaggregated": True}}],
                "spec": {"version": 2, "widgetType": "table",
                         "encodings": {"columns": [
                             {"fieldName": "ranking", "displayName": "#"},
                             {"fieldName": "entidad", "displayName": "Entidad"},
                             {"fieldName": "tipo_entidad", "displayName": "Tipo"},
                             {"fieldName": "tna_pct", "displayName": "TNA %", "format": PCT},
                             {"fieldName": "tea_pct", "displayName": "TEA %", "format": PCT},
                             {"fieldName": "rendimiento_mensual_pct", "displayName": "Rinde por mes %", "format": PCT},
                             {"fieldName": "tasa_real_mensual_pct", "displayName": "Real vs. inflación %", "format": PCT}]},
                         "frame": frame("Ranking completo",
                                        "Tasa real = rendimiento mensual menos la última inflación mensual")}},
     "position": {"x": 6, "y": 25, "width": 6, "height": 9}},
]

dashboard = {
    "datasets": datasets,
    "pages": [{"name": "pulso", "displayName": "Pulso Económico AR", "pageType": "PAGE_TYPE_CANVAS",
               "layoutVersion": "GRID_V1", "layout": layout}],
    "uiSettings": {"theme": {
        "canvasBackgroundColor": {"light": "#F7F8FA", "dark": "#1F272D"},
        "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "widgetBorderColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "fontColor": {"light": "#1B2A41", "dark": "#E8ECF0"},
        "selectionColor": {"light": "#2272B4", "dark": "#8ACAFF"},
        # Okabe-Ito: paleta apta para daltonismo
        "visualizationColors": ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00", "#F0E442"],
        "widgetHeaderAlignment": "LEFT",
        "widgetCornerRadius": 10}},
}

if __name__ == "__main__":
    DESTINO.parent.mkdir(parents=True, exist_ok=True)
    DESTINO.write_text(json.dumps(dashboard, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"{DESTINO.name}: {len(datasets)} datasets, {len(layout)} widgets")
