"""Correr la ingesta a mano (pruebas, notebooks, demo). En producción la corre Airflow con la misma función.

uv run --env-file .env python -m pulso_cripto.cli foto               # la hora que acaba de terminar
uv run --env-file .env python -m pulso_cripto.cli backfill --dias 30
uv run --env-file .env python -m pulso_cripto.cli foto --local lago_local --modo respaldo   # sin AWS ni internet
"""

from __future__ import annotations
import argparse
import json
import logging
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
import boto3
from pulso_cripto import config
from pulso_cripto.aterrizaje import Destino, DestinoLocal, DestinoS3, Ventana
from pulso_cripto.cliente import ClienteCoinGecko
from pulso_cripto.ingesta import aterrizar_backfill, aterrizar_foto

RESPALDO = Path(__file__).resolve().parents[2] / "datos_respaldo"


def ventana_hora_terminada(ahora: datetime | None = None) -> Ventana:
    fin = (ahora or datetime.now(UTC)).replace(minute=0, second=0, microsecond=0)
    return Ventana(fin - timedelta(hours=1), fin)


def destino(local: str | None) -> Destino:
    if local:
        return DestinoLocal(Path(local))
    return DestinoS3(boto3.client("s3"), config.bucket())


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("accion", choices=["foto", "backfill"])
    p.add_argument("--local", help="carpeta local en vez de S3")
    p.add_argument("--modo", default="auto", choices=["api", "auto", "respaldo"])
    p.add_argument("--dias", type=int, default=30)
    a = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )

    cliente = ClienteCoinGecko(api_key=config.api_key())
    v = ventana_hora_terminada()
    if a.accion == "foto":
        m = aterrizar_foto(
            cliente, destino(a.local), v, modo=a.modo, carpeta_respaldo=RESPALDO
        )
    else:
        m = aterrizar_backfill(cliente, destino(a.local), v, dias=a.dias)
    print(json.dumps(m, indent=1, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
