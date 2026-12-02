"""Cliente HTTP reutilizable para las APIs públicas del proyecto.

Patrón de ingesta reutilizable: todas las fuentes pasan por las mismas funciones
(`construir_fuentes` -> `descargar` -> `ruta_landing`). Sumar una API nueva es
agregar una entrada en `URLS`, no escribir otro script.

No depende de Spark, así que se puede testear localmente con pytest.
"""
from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from datetime import date
from typing import Callable, Iterable, Optional

import requests

USER_AGENT = "pulso-economico-ar/1.0 (+https://github.com/nicorg96/pulso-economico-ar)"
CODIGOS_REINTENTABLES = {429, 500, 502, 503, 504}

# Una entrada por fuente. {recurso} se reemplaza por el id de la serie (INDEC).
URLS: dict[str, str] = {
    "dolar_historico": "https://api.argentinadatos.com/v1/cotizaciones/dolares",
    "dolar_hoy": "https://dolarapi.com/v1/dolares",
    "inflacion": "https://api.argentinadatos.com/v1/finanzas/indices/inflacion",
    "plazo_fijo": "https://api.argentinadatos.com/v1/finanzas/tasas/plazoFijo",
    "series_indec": "https://apis.datos.gob.ar/series/api/series/?ids={recurso}&limit=5000&format=json",
}


@dataclass(frozen=True)
class Fuente:
    """Un pedido a una API: qué fuente, qué sub-recurso (opcional) y a qué URL."""

    nombre: str
    recurso: Optional[str] = None

    @property
    def url(self) -> str:
        return url_de(self.nombre, self.recurso)


class ErrorDeIngesta(RuntimeError):
    """La API no devolvió datos válidos después de todos los reintentos."""


def url_de(fuente: str, recurso: Optional[str] = None) -> str:
    if fuente not in URLS:
        raise KeyError(f"Fuente desconocida: {fuente!r}. Opciones: {sorted(URLS)}")
    plantilla = URLS[fuente]
    if "{recurso}" in plantilla:
        if not recurso:
            raise ValueError(f"La fuente {fuente!r} necesita un recurso (id de serie)")
        return plantilla.format(recurso=recurso)
    return plantilla


def construir_fuentes(series_indec: Iterable[str]) -> list[Fuente]:
    """Lista de pedidos del día: las fuentes fijas + una por cada serie INDEC activa."""
    fijas = [Fuente("dolar_historico"), Fuente("dolar_hoy"), Fuente("inflacion"), Fuente("plazo_fijo")]
    return fijas + [Fuente("series_indec", s) for s in sorted(set(series_indec))]


def validar_payload(texto: str) -> None:
    """Rechaza el "200 OK disfrazado": un 200 cuyo cuerpo es HTML, está vacío o no es JSON.

    Algunos servidores devuelven 200 con una página de captcha o de error cuando
    bloquean bots. Si eso entrara a Bronze, Silver fallaría al parsear.
    """
    try:
        datos = json.loads(texto)
    except json.JSONDecodeError as e:
        raise ValueError(f"La respuesta no es JSON válido: {texto[:80]!r}") from e
    if datos in (None, [], {}):
        raise ValueError("La respuesta JSON está vacía")
    if isinstance(datos, dict) and datos.get("errors"):
        raise ValueError(f"La API informó errores: {datos['errors']}")


def descargar(
    url: str,
    reintentos: int = 3,
    espera_base: float = 2.0,
    timeout: int = 30,
    get: Callable[..., requests.Response] = requests.get,
    dormir: Callable[[float], None] = time.sleep,
) -> str:
    """GET con reintentos y backoff exponencial. Devuelve el cuerpo como texto (para Bronze).

    `get` y `dormir` se inyectan para poder testear sin red ni esperas.
    """
    ultimo_error = "sin intentos"
    for intento in range(1, reintentos + 1):
        try:
            resp = get(url, timeout=timeout, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
            if resp.status_code == 200:
                validar_payload(resp.text)
                return resp.text
            if resp.status_code not in CODIGOS_REINTENTABLES:
                # 400/401/403/404: reintentar no lo arregla.
                raise ErrorDeIngesta(f"HTTP {resp.status_code} no reintentable en {url}")
            ultimo_error = f"HTTP {resp.status_code}"
        except (requests.Timeout, requests.ConnectionError, ValueError) as e:
            ultimo_error = f"{type(e).__name__}: {e}"
        if intento < reintentos:
            dormir(espera_base ** intento)
    raise ErrorDeIngesta(f"{reintentos} intentos fallidos para {url}. Último error: {ultimo_error}")


def ruta_landing(volumen: str, fuente: Fuente, fecha_proceso: date) -> str:
    """Ruta determinística: re-ejecutar el mismo día pisa el mismo archivo (landing idempotente)."""
    recurso = f"__{fuente.recurso}" if fuente.recurso else ""
    return f"{volumen.rstrip('/')}/{fuente.nombre}/fecha={fecha_proceso.isoformat()}/{fuente.nombre}{recurso}.json"


def md5(texto: str) -> str:
    return hashlib.md5(texto.encode("utf-8")).hexdigest()
