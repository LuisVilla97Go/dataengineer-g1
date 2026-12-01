"""Cambios de esquema, foto vencida y el plan B con los datos de respaldo."""

from __future__ import annotations

import copy
import json
from datetime import UTC, datetime

import pytest

from pulso_cripto import esquema
from pulso_cripto.aterrizaje import DestinoLocal, Ventana
from pulso_cripto.ingesta import (
    ErrorDeEsquema,
    FotoVencida,
    aterrizar_backfill,
    aterrizar_foto,
)
from tests.conftest import RESPALDO

MERCADOS = json.loads((RESPALDO / "coins_markets.json").read_text(encoding="utf-8"))[
    "datos"
]
GRAFICO = json.loads(
    (RESPALDO / "coins_market_chart_bitcoin.json").read_text(encoding="utf-8")
)["datos"]
URL = "https://api.coingecko.com/api/v3/coins/markets"
V = Ventana(
    datetime(2026, 11, 27, 14, tzinfo=UTC), datetime(2026, 11, 27, 15, tzinfo=UTC)
)
JUSTO_DESPUES = datetime(2026, 11, 27, 15, 2, tzinfo=UTC)


def test_respuesta_real_cumple_el_esquema():
    dif = esquema.comparar(esquema.REQUERIDOS_MERCADOS, MERCADOS)
    assert not dif.rompe, dif


def test_entero_o_decimal_no_es_cambio():
    filas = [
        {**MERCADOS[0], "current_price": 61350},
        {**MERCADOS[1], "current_price": 3012.5},
    ]
    assert not esquema.comparar(esquema.REQUERIDOS_MERCADOS, filas).rompe


def test_campo_que_falta_o_tipo_que_cambia_rompe():
    sin_fecha = [{k: v for k, v in f.items() if k != "last_updated"} for f in MERCADOS]
    assert esquema.comparar(esquema.REQUERIDOS_MERCADOS, sin_fecha).faltan == [
        "last_updated"
    ]
    texto = copy.deepcopy(MERCADOS)
    texto[0]["current_price"] = "61350"
    assert (
        "current_price"
        in esquema.comparar(esquema.REQUERIDOS_MERCADOS, texto).cambian_tipo
    )


def test_campo_nuevo_solo_avisa():
    filas = [{**f, "campo_nuevo": 1} for f in MERCADOS]
    dif = esquema.comparar(esquema.REQUERIDOS_MERCADOS, filas)
    assert not dif.rompe and "campo_nuevo" in dif.nuevos


def test_foto_por_api(cliente, api, tmp_path):
    api.get(URL, json=MERCADOS)
    m = aterrizar_foto(
        cliente, DestinoLocal(tmp_path), V, modo="api", ahora=JUSTO_DESPUES
    )
    assert m["registros"] == 50 and m["escrito"] and m["modo"] == "api"
    assert m["ruta"].startswith(
        "bronze/fuente=coingecko/endpoint=coins_markets/dt=2026-11-27/hora=14/"
    )


def test_foto_repetida_no_duplica(cliente, api, tmp_path):
    api.get(URL, json=MERCADOS)
    destino = DestinoLocal(tmp_path)
    primero = aterrizar_foto(cliente, destino, V, modo="api", ahora=JUSTO_DESPUES)
    segundo = aterrizar_foto(cliente, destino, V, modo="api", ahora=JUSTO_DESPUES)
    assert primero["escrito"] and not segundo["escrito"]
    assert len(list(tmp_path.rglob("*.jsonl.gz"))) == 1


def test_foto_vencida_no_se_hace_pasar_por_otra_hora(cliente, tmp_path):
    with pytest.raises(FotoVencida):
        aterrizar_foto(
            cliente,
            DestinoLocal(tmp_path),
            V,
            modo="api",
            ahora=datetime(2026, 11, 27, 18, tzinfo=UTC),
        )


def test_auto_cae_al_respaldo_si_la_api_no_responde(cliente, api, tmp_path):
    api.get(URL, status=503)
    m = aterrizar_foto(
        cliente,
        DestinoLocal(tmp_path),
        V,
        modo="auto",
        carpeta_respaldo=RESPALDO,
        ahora=JUSTO_DESPUES,
    )
    assert m["modo"] == "respaldo" and m["registros"] == 50


def test_esquema_roto_no_aterriza(cliente, api, tmp_path):
    api.get(
        URL,
        json=[{k: v for k, v in f.items() if k != "current_price"} for f in MERCADOS],
    )
    with pytest.raises(ErrorDeEsquema):
        aterrizar_foto(
            cliente, DestinoLocal(tmp_path), V, modo="api", ahora=JUSTO_DESPUES
        )
    assert not list(tmp_path.rglob("*.jsonl.gz"))


def test_backfill_una_respuesta_por_moneda(cliente, api, tmp_path):
    api.get(
        "https://api.coingecko.com/api/v3/coins/bitcoin/market_chart/range",
        json=GRAFICO,
    )
    api.get(
        "https://api.coingecko.com/api/v3/coins/ethereum/market_chart/range",
        json=GRAFICO,
    )
    m = aterrizar_backfill(
        cliente, DestinoLocal(tmp_path), V, monedas=("bitcoin", "ethereum"), dias=3
    )
    assert (
        m["archivos"] == 2
        and m["escritos"] == 2
        and m["puntos"] == 2 * len(GRAFICO["prices"])
    )
    with pytest.raises(ValueError):
        aterrizar_backfill(cliente, DestinoLocal(tmp_path), V, dias=365)
