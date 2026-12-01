"""Guarda respuestas reales de la API en datos_respaldo/ para la demo sin internet (plan B) y para las pruebas.

Uso:  uv run python -m pulso_cripto.respaldo
Cada archivo es un "sobre": qué se pidió, cuándo y la respuesta tal cual. Nunca guarda la key.
"""

from __future__ import annotations
import json
import logging
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from pulso_cripto import config
from pulso_cripto.cliente import ClienteCoinGecko, Respuesta

CARPETA = Path(__file__).resolve().parents[2] / "datos_respaldo"


def guardar(respuesta: Respuesta, nombre: str) -> Path:
    sobre = {
        "endpoint": respuesta.endpoint,
        "params": respuesta.params,
        "extraido_en": respuesta.extraido_en.isoformat(),
        "datos": respuesta.datos,
    }
    CARPETA.mkdir(exist_ok=True)
    destino = CARPETA / nombre
    destino.write_text(
        json.dumps(sobre, ensure_ascii=False, indent=1), encoding="utf-8"
    )
    return destino


def main() -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    cliente = ClienteCoinGecko(api_key=config.api_key())
    print(guardar(cliente.mercados(), "coins_markets.json"))
    hasta = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    grafico = cliente.grafico_rango("bitcoin", hasta - timedelta(days=3), hasta)
    print(guardar(grafico, "coins_market_chart_bitcoin.json"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
