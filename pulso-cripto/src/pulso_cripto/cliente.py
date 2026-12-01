"""Cliente de CoinGecko.

Reintenta solo 429, 5xx y errores de red (un 4xx falla rápido), obedece Retry-After con un techo
y lleva la key en una cabecera, nunca en la URL.
"""

from __future__ import annotations
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any
import requests
from tenacity import (
    RetryCallState,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

from pulso_cripto import config

log = logging.getLogger(__name__)

TIMEOUT = (3.05, 20)  # (conexión, lectura) en segundos
REINTENTABLES = {429, 500, 502, 503, 504}


class ErrorReintentable(Exception):
    """Respuesta que puede salir bien si se repite (429 o 5xx)."""

    def __init__(self, respuesta: requests.Response) -> None:
        super().__init__(
            f"HTTP {respuesta.status_code} en {respuesta.url.split('?')[0]}"
        )
        self.respuesta = respuesta


class ErrorDeContrato(Exception):
    """La API respondió 200 pero no con lo que esperábamos (otro Content-Type, cuerpo vacío)."""


def segundos_retry_after(
    valor: str | None, ahora: datetime | None = None
) -> float | None:
    """Retry-After puede venir en segundos o como fecha HTTP."""
    if not valor:
        return None
    valor = valor.strip()
    if valor.isdigit():
        return float(valor)
    try:
        fecha = parsedate_to_datetime(valor)
    except (TypeError, ValueError):
        return None
    ahora = ahora or datetime.now(UTC)
    return max(0.0, (fecha - ahora).total_seconds())


_espera_base = wait_exponential_jitter(initial=1, max=30, jitter=1)


def _espera(estado: RetryCallState) -> float:
    error = estado.outcome.exception() if estado.outcome else None
    if isinstance(error, ErrorReintentable):
        ra = segundos_retry_after(error.respuesta.headers.get("Retry-After"))
        if ra is not None:
            espera = min(ra, config.TECHO_RETRY_AFTER_S)
            log.warning(
                "Retry-After %.0f s (techo %.0f s): espero %.0f s",
                ra,
                config.TECHO_RETRY_AFTER_S,
                espera,
            )
            return espera
    return _espera_base(estado)


def _es_reintentable(error: BaseException) -> bool:
    return isinstance(
        error, (ErrorReintentable, requests.ConnectionError, requests.Timeout)
    )


class LimiteDeRitmo:
    """Token bucket: una ráfaga corta y después un ritmo constante. Compartible entre hilos."""

    def __init__(self, por_segundo: float, capacidad: float = 3) -> None:
        self.por_segundo = por_segundo
        self.capacidad = capacidad
        self.fichas = capacidad
        self.ultimo = time.monotonic()
        self._candado = threading.Lock()

    def esperar_turno(self) -> None:
        with self._candado:
            ahora = time.monotonic()
            self.fichas = min(
                self.capacidad, self.fichas + (ahora - self.ultimo) * self.por_segundo
            )
            self.ultimo = ahora
            if self.fichas < 1:
                time.sleep((1 - self.fichas) / self.por_segundo)
                self.fichas, self.ultimo = 1.0, time.monotonic()
            self.fichas -= 1


@dataclass(frozen=True)
class Respuesta:
    """Lo necesario para aterrizar: el cuerpo tal cual y de dónde salió."""

    endpoint: str
    params: dict[str, Any]
    status: int
    cuerpo: bytes
    datos: Any
    extraido_en: datetime


class ClienteCoinGecko:
    def __init__(
        self,
        api_key: str | None = None,
        sesion: requests.Session | None = None,
        limite: LimiteDeRitmo | None = None,
        intentos: int = 5,
        dormir: Callable[[float], None] = time.sleep,
    ) -> None:
        self.sesion = sesion or requests.Session()
        self.sesion.headers["User-Agent"] = config.USER_AGENT
        self.sesion.headers["Accept"] = "application/json"
        if api_key:
            self.sesion.headers[config.CABECERA_KEY_DEMO] = api_key
        else:
            log.warning(
                "Sin COINGECKO_API_KEY: uso la API pública, con menos cupo por minuto"
            )
        por_segundo = (
            config.LLAMADAS_POR_SEGUNDO_CON_KEY
            if api_key
            else config.LLAMADAS_POR_SEGUNDO_SIN_KEY
        )
        self.limite = limite or LimiteDeRitmo(por_segundo)
        self._get = retry(
            retry=retry_if_exception(_es_reintentable),
            wait=_espera,
            stop=stop_after_attempt(intentos),
            sleep=dormir,
            reraise=True,
        )(self._get_una_vez)

    def _get_una_vez(self, ruta: str, params: dict[str, Any]) -> Respuesta:
        self.limite.esperar_turno()
        extraido_en = datetime.now(UTC)
        r = self.sesion.get(f"{config.API_BASE}{ruta}", params=params, timeout=TIMEOUT)
        if r.status_code in REINTENTABLES:
            raise ErrorReintentable(r)
        r.raise_for_status()  # 4xx: error nuestro (key mala, moneda inexistente): no se reintenta
        tipo = r.headers.get("Content-Type", "")
        if "json" not in tipo:
            raise ErrorDeContrato(f"{ruta}: Content-Type {tipo!r}, se esperaba JSON")
        try:
            datos = r.json()
        except ValueError as e:
            raise ErrorDeContrato(f"{ruta}: el cuerpo no es JSON") from e
        return Respuesta(
            ruta, dict(params), r.status_code, r.content, datos, extraido_en
        )

    def mercados(
        self, por_pagina: int = config.MONEDAS_POR_FOTO, pagina: int = 1
    ) -> Respuesta:
        """Foto del momento de las primeras monedas por capitalización. No se puede repetir para una hora pasada."""
        params = {
            "vs_currency": config.MONEDA_REFERENCIA,
            "order": "market_cap_desc",
            "per_page": por_pagina,
            "page": pagina,
            "price_change_percentage": "1h,24h",
        }
        resp = self._get("/coins/markets", params)
        if not isinstance(resp.datos, list) or not resp.datos:
            raise ErrorDeContrato(
                "/coins/markets devolvió una lista vacía o no es lista"
            )
        return resp

    def grafico_rango(
        self, moneda_id: str, desde: datetime, hasta: datetime
    ) -> Respuesta:
        """Serie histórica [desde, hasta). Entre 2 y 90 días la granularidad es horaria. Sirve para backfill."""
        params = {
            "vs_currency": config.MONEDA_REFERENCIA,
            "from": int(desde.timestamp()),
            "to": int(hasta.timestamp()),
        }
        resp = self._get(f"/coins/{moneda_id}/market_chart/range", params)
        if not isinstance(resp.datos, dict) or "prices" not in resp.datos:
            raise ErrorDeContrato(f"market_chart/range de {moneda_id} sin 'prices'")
        return resp
