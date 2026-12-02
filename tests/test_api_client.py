"""Tests del cliente de APIs: corren localmente, sin red ni Spark (pytest)."""
import sys
from datetime import date
from pathlib import Path

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "comun"))

from api_client import (  # noqa: E402
    ErrorDeIngesta,
    Fuente,
    construir_fuentes,
    descargar,
    md5,
    ruta_landing,
    url_de,
    validar_payload,
)


class RespuestaFalsa:
    def __init__(self, status_code: int, text: str):
        self.status_code = status_code
        self.text = text


def get_secuencia(*respuestas):
    """Devuelve una función `get` que responde en orden lo que se le pase (o levanta la excepción)."""
    cola = list(respuestas)
    llamadas = []

    def _get(url, **kwargs):
        llamadas.append(url)
        r = cola.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    _get.llamadas = llamadas
    return _get


def sin_espera(_segundos):
    pass


# ---------- URLs y fuentes ----------

def test_url_de_fuente_fija():
    assert url_de("dolar_hoy") == "https://dolarapi.com/v1/dolares"


def test_url_de_serie_indec_reemplaza_recurso():
    assert "ids=148.3_INUCLEONAL_DICI_M_19" in url_de("series_indec", "148.3_INUCLEONAL_DICI_M_19")


def test_url_de_serie_sin_recurso_falla():
    with pytest.raises(ValueError):
        url_de("series_indec")


def test_url_de_fuente_desconocida_falla():
    with pytest.raises(KeyError):
        url_de("bitcoin")


def test_construir_fuentes_deduplica_y_ordena_series():
    fuentes = construir_fuentes(["B", "A", "B"])
    indec = [f.recurso for f in fuentes if f.nombre == "series_indec"]
    assert indec == ["A", "B"]
    assert {f.nombre for f in fuentes} == {"dolar_historico", "dolar_hoy", "inflacion", "plazo_fijo", "series_indec"}


# ---------- Landing idempotente ----------

def test_ruta_landing_es_deterministica():
    f = Fuente("series_indec", "X_1")
    r1 = ruta_landing("/Volumes/c/landing/raw/", f, date(2026, 12, 2))
    r2 = ruta_landing("/Volumes/c/landing/raw", f, date(2026, 12, 2))
    assert r1 == r2 == "/Volumes/c/landing/raw/series_indec/fecha=2026-12-02/series_indec__X_1.json"


def test_ruta_landing_sin_recurso():
    assert ruta_landing("/v", Fuente("dolar_hoy"), date(2026, 1, 5)) == "/v/dolar_hoy/fecha=2026-01-05/dolar_hoy.json"


def test_md5_estable():
    assert md5("hola") == md5("hola") != md5("chau")


# ---------- Validación del payload ("200 OK disfrazado") ----------

@pytest.mark.parametrize("texto", ["<html>captcha</html>", "", "[]", "{}", "null", '{"errors": ["Serie inexistente"]}'])
def test_validar_payload_rechaza_respuestas_invalidas(texto):
    with pytest.raises(ValueError):
        validar_payload(texto)


def test_validar_payload_acepta_json_con_datos():
    validar_payload('[{"casa": "blue", "venta": 1670}]')


# ---------- Reintentos ----------

def test_descargar_ok_a_la_primera():
    get = get_secuencia(RespuestaFalsa(200, '[{"a": 1}]'))
    assert descargar("u", get=get, dormir=sin_espera) == '[{"a": 1}]'
    assert len(get.llamadas) == 1


def test_descargar_reintenta_errores_transitorios():
    get = get_secuencia(
        RespuestaFalsa(503, ""),
        requests.Timeout("lento"),
        RespuestaFalsa(200, '{"data": [1]}'),
    )
    assert descargar("u", reintentos=3, get=get, dormir=sin_espera) == '{"data": [1]}'
    assert len(get.llamadas) == 3


def test_descargar_reintenta_200_disfrazado():
    get = get_secuencia(RespuestaFalsa(200, "<html>bloqueado</html>"), RespuestaFalsa(200, "[1]"))
    assert descargar("u", get=get, dormir=sin_espera) == "[1]"


def test_descargar_no_reintenta_404():
    get = get_secuencia(RespuestaFalsa(404, "no existe"))
    with pytest.raises(ErrorDeIngesta, match="no reintentable"):
        descargar("u", get=get, dormir=sin_espera)
    assert len(get.llamadas) == 1


def test_descargar_agota_reintentos():
    esperas = []
    get = get_secuencia(*[RespuestaFalsa(500, "")] * 3)
    with pytest.raises(ErrorDeIngesta, match="3 intentos"):
        descargar("u", reintentos=3, espera_base=2, get=get, dormir=esperas.append)
    assert esperas == [2, 4]  # backoff exponencial, sin esperar después del último intento
