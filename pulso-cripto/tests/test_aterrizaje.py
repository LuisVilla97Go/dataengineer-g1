"""Bronze guarda el dato tal cual, con clave determinista, y repetir no duplica ni sobrescribe."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, date, datetime

import boto3
import pytest
from botocore.stub import Stubber

from pulso_cripto.aterrizaje import (
    DestinoLocal,
    DestinoS3,
    Ventana,
    clave_lote,
    dias_sin_bronze,
    lineas_jsonl,
    ruta_bronze,
)
from pulso_cripto.cliente import Respuesta

V = Ventana(
    datetime(2026, 11, 27, 14, tzinfo=UTC), datetime(2026, 11, 27, 15, tzinfo=UTC)
)
REGISTROS = [
    {"id": "bitcoin", "current_price": 61350},
    {"id": "ethereum", "current_price": 3012.5},
]


def _respuesta() -> Respuesta:
    cuerpo = json.dumps(REGISTROS).encode()
    extraido = datetime(2026, 11, 27, 15, 0, 4, tzinfo=UTC)
    return Respuesta(
        "/coins/markets", {"vs_currency": "usd"}, 200, cuerpo, REGISTROS, extraido
    )


def test_ventana_rechaza_vacia_y_sin_zona():
    with pytest.raises(ValueError):
        Ventana(V.fin, V.fin)
    with pytest.raises(ValueError):
        Ventana(datetime(2026, 11, 27, 14), datetime(2026, 11, 27, 15))


def test_clave_determinista_y_sensible_a_la_ventana():
    otra = Ventana(V.fin, datetime(2026, 11, 27, 16, tzinfo=UTC))
    assert clave_lote("e", {"a": 1, "b": 2}, V) == clave_lote("e", {"b": 2, "a": 1}, V)
    assert clave_lote("e", {"a": 1}, V) != clave_lote("e", {"a": 1}, otra)


def test_key_en_params_se_rechaza():
    with pytest.raises(ValueError, match="cabecera"):
        clave_lote("e", {"x_cg_demo_api_key": "CG-x"}, V)


def test_registro_tal_cual_con_metadatos():
    clave, contenido, n = lineas_jsonl(_respuesta(), "coins_markets", V, "api")
    lineas = [
        json.loads(linea) for linea in gzip.decompress(contenido).decode().splitlines()
    ]
    assert n == 2 and len(lineas) == 2
    assert lineas[0]["registro"] == REGISTROS[0], "el registro no se transforma"
    assert lineas[0]["_clave_lote"] == clave
    assert lineas[0]["_ventana_inicio"] == "2026-11-27T14:00:00+00:00"
    assert lineas[0]["_modo"] == "api"


def test_ruta_usa_la_ventana_no_el_reloj():
    assert ruta_bronze("coins_markets", V, "abc") == (
        "bronze/fuente=coingecko/endpoint=coins_markets/dt=2026-11-27/hora=14/abc.jsonl.gz"
    )


def test_repetir_deja_un_solo_archivo(tmp_path):
    destino = DestinoLocal(tmp_path / "carpeta con tilde ñ")
    clave, contenido, _ = lineas_jsonl(_respuesta(), "coins_markets", V, "api")
    ruta = ruta_bronze("coins_markets", V, clave)
    assert destino.escribir_si_no_existe(ruta, contenido) is True
    assert destino.escribir_si_no_existe(ruta, b"otro contenido") is False
    archivos = list((tmp_path / "carpeta con tilde ñ").rglob("*.jsonl.gz"))
    assert len(archivos) == 1
    assert archivos[0].read_bytes() == contenido, "bronze no se sobrescribe"


def test_gzip_es_reproducible():
    _, a, _ = lineas_jsonl(_respuesta(), "coins_markets", V, "api")
    _, b, _ = lineas_jsonl(_respuesta(), "coins_markets", V, "api")
    assert a == b


def test_s3_412_es_ya_estaba():
    # Credenciales falsas a propósito: el Stubber intercepta todo y nada sale a AWS.
    s3 = boto3.client(
        "s3", region_name="us-east-2", aws_access_key_id="x", aws_secret_access_key="x"
    )
    with Stubber(s3) as stub:
        stub.add_response(
            "put_object",
            {},
            {
                "Bucket": "b",
                "Key": "k",
                "Body": b"1",
                "ContentType": "application/x-ndjson",
                "ContentEncoding": "gzip",
                "IfNoneMatch": "*",
            },
        )
        stub.add_client_error(
            "put_object", service_error_code="PreconditionFailed", http_status_code=412
        )
        destino = DestinoS3(s3, "b")
        assert destino.escribir_si_no_existe("k", b"1") is True
        assert destino.escribir_si_no_existe("k", b"1") is False


def test_dias_sin_bronze_mira_foto_y_backfill():
    # 27/11: hay foto. 28/11: no hay foto pero sí backfill. 29/11: nada (Airflow apagado ese día).
    s3 = boto3.client(
        "s3", region_name="us-east-2", aws_access_key_id="x", aws_secret_access_key="x"
    )
    raiz = "bronze/fuente=coingecko/endpoint="
    with Stubber(s3) as stub:
        stub.add_response(
            "list_objects_v2",
            {"KeyCount": 1},
            {
                "Bucket": "b",
                "Prefix": f"{raiz}coins_markets/dt=2026-11-27/",
                "MaxKeys": 1,
            },
        )
        stub.add_response(
            "list_objects_v2",
            {"KeyCount": 0},
            {
                "Bucket": "b",
                "Prefix": f"{raiz}coins_markets/dt=2026-11-28/",
                "MaxKeys": 1,
            },
        )
        stub.add_response(
            "list_objects_v2",
            {"KeyCount": 1},
            {
                "Bucket": "b",
                "Prefix": f"{raiz}coins_market_chart/dt=2026-11-28/",
                "MaxKeys": 1,
            },
        )
        stub.add_response(
            "list_objects_v2",
            {"KeyCount": 0},
            {
                "Bucket": "b",
                "Prefix": f"{raiz}coins_markets/dt=2026-11-29/",
                "MaxKeys": 1,
            },
        )
        stub.add_response(
            "list_objects_v2",
            {"KeyCount": 0},
            {
                "Bucket": "b",
                "Prefix": f"{raiz}coins_market_chart/dt=2026-11-29/",
                "MaxKeys": 1,
            },
        )
        assert dias_sin_bronze(s3, "b", date(2026, 11, 27), date(2026, 11, 29)) == [
            date(2026, 11, 29)
        ]
        stub.assert_no_pending_responses()
