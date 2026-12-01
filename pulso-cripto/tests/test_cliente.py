"""El cliente reintenta lo transitorio, falla rápido en lo demás y nunca pone la key en la URL."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
import requests

from pulso_cripto.cliente import (
    ErrorDeContrato,
    ErrorReintentable,
    segundos_retry_after,
)
from tests.conftest import RESPALDO

URL = "https://api.coingecko.com/api/v3/coins/markets"
MERCADOS = json.loads((RESPALDO / "coins_markets.json").read_text(encoding="utf-8"))[
    "datos"
]


def test_foto_ok_y_key_en_cabecera(cliente, api):
    api.get(URL, json=MERCADOS)
    resp = cliente.mercados()
    assert len(resp.datos) == 50
    llamada = api.calls[0].request
    assert llamada.headers["x-cg-demo-api-key"] == "CG-prueba-no-real"
    assert "CG-" not in llamada.url, "la key nunca va en la URL"
    assert "per_page=50" in llamada.url


def test_429_obedece_retry_after(cliente, api, esperas):
    api.get(
        URL,
        status=429,
        headers={"Retry-After": "7"},
        json={"status": {"error_code": 429}},
    )
    api.get(URL, json=MERCADOS)
    resp = cliente.mercados()
    assert resp.status == 200
    assert esperas == [7.0]


def test_retry_after_tiene_techo(cliente, api, esperas):
    api.get(URL, status=429, headers={"Retry-After": "3600"})
    api.get(URL, json=MERCADOS)
    cliente.mercados()
    assert esperas == [
        90.0
    ], "una espera sin techo bloquearía un worker de Airflow una hora"


def test_503_permanente_agota_intentos(cliente, api):
    api.get(URL, status=503)
    with pytest.raises(ErrorReintentable):
        cliente.mercados()
    assert len(api.calls) == 4


def test_4xx_falla_rapido_sin_reintentar(cliente, api):
    api.get(
        URL,
        status=401,
        json={"status": {"error_code": 10002, "error_message": "API Key Missing"}},
    )
    with pytest.raises(requests.HTTPError):
        cliente.mercados()
    assert len(api.calls) == 1


def test_html_con_200_no_se_toma_por_dato(cliente, api):
    api.get(URL, body="<html>mantenimiento</html>", content_type="text/html")
    with pytest.raises(ErrorDeContrato):
        cliente.mercados()


def test_lista_vacia_es_error_de_contrato(cliente, api):
    api.get(URL, json=[])
    with pytest.raises(ErrorDeContrato):
        cliente.mercados()


def test_retry_after_como_fecha_http():
    ahora = datetime(2026, 11, 27, 12, 0, 0, tzinfo=UTC)
    assert segundos_retry_after("Fri, 27 Nov 2026 12:00:30 GMT", ahora) == 30
    assert segundos_retry_after(None) is None
    assert segundos_retry_after("basura") is None
