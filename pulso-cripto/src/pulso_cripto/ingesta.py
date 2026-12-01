"""La foto horaria y el backfill histórico. Devuelven métricas pequeñas (van por XCom), nunca datos."""

from __future__ import annotations
import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
import requests
from pulso_cripto import config, esquema
from pulso_cripto.aterrizaje import Destino, Ventana, lineas_jsonl, ruta_bronze
from pulso_cripto.cliente import (
    ClienteCoinGecko,
    ErrorDeContrato,
    ErrorReintentable,
    Respuesta,
)

log = logging.getLogger(__name__)

TOLERANCIA_FOTO = timedelta(minutes=45)


class FotoVencida(Exception):
    """La ventana ya pasó: una foto de ahora no representa esa hora. Se rellena con backfill."""


class ErrorDeEsquema(Exception):
    """La API cambió un campo que silver usa: se para antes de ensuciar el lago."""


def leer_respaldo(carpeta: Path, nombre: str) -> Respuesta:
    """Plan B de la demo: un "sobre" con una respuesta real guardada (datos_respaldo/)."""
    sobre = json.loads((carpeta / nombre).read_text(encoding="utf-8"))
    cuerpo = json.dumps(sobre["datos"], ensure_ascii=False).encode("utf-8")
    return Respuesta(
        endpoint=sobre["endpoint"],
        params=sobre["params"],
        status=200,
        cuerpo=cuerpo,
        datos=sobre["datos"],
        extraido_en=datetime.fromisoformat(sobre["extraido_en"]),
    )


def _revisar_esquema(
    requeridos: dict[str, set[str]], filas: list[dict[str, Any]]
) -> list[str]:
    dif = esquema.comparar(requeridos, filas)
    if dif.rompe:
        raise ErrorDeEsquema(f"faltan={dif.faltan} cambian_tipo={dif.cambian_tipo}")
    if dif.nuevos:
        log.info("Campos nuevos en la API (bronze ya los guarda): %s", dif.nuevos)
    return dif.nuevos


def aterrizar_foto(
    cliente: ClienteCoinGecko | None,
    destino: Destino,
    ventana: Ventana,
    modo: str = "auto",
    carpeta_respaldo: Path | None = None,
    ahora: datetime | None = None,
) -> dict[str, Any]:
    """Foto de /coins/markets para la ventana del run.

    modo: "api" (falla si la API falla), "respaldo" (usa datos_respaldo/) o "auto" (API y, si cae, respaldo).
    """
    ahora = ahora or datetime.now(UTC)
    if modo != "respaldo" and ahora - ventana.fin > TOLERANCIA_FOTO:
        raise FotoVencida(
            f"La ventana {ventana.inicio:%Y-%m-%d %H}h terminó hace {ahora - ventana.fin}; "
            "una foto de ahora no es de esa hora. Usa el DAG de backfill."
        )

    modo_usado = modo
    respuesta: Respuesta | None = None
    if modo in {"api", "auto"}:
        if cliente is None:
            raise ValueError("modo api/auto necesita un cliente")
        try:
            respuesta = cliente.mercados()
            modo_usado = "api"
        except (requests.RequestException, ErrorReintentable, ErrorDeContrato) as e:
            if modo == "api" or carpeta_respaldo is None:
                raise
            log.warning("La API no respondió (%s): uso el respaldo", type(e).__name__)
    if respuesta is None:
        if carpeta_respaldo is None:
            raise ValueError("modo respaldo necesita carpeta_respaldo")
        respuesta = leer_respaldo(carpeta_respaldo, "coins_markets.json")
        modo_usado = "respaldo"

    nuevos = _revisar_esquema(esquema.REQUERIDOS_MERCADOS, respuesta.datos)
    clave, contenido, n = lineas_jsonl(
        respuesta, config.ENDPOINT_MERCADOS, ventana, modo_usado
    )
    ruta = ruta_bronze(config.ENDPOINT_MERCADOS, ventana, clave)
    escrito = destino.escribir_si_no_existe(ruta, contenido)
    log.info(
        "%s %s (%d monedas, modo %s)",
        "Escrito" if escrito else "Ya estaba",
        ruta,
        n,
        modo_usado,
    )
    return {
        "ruta": ruta,
        "clave_lote": clave,
        "registros": n,
        "escrito": escrito,
        "modo": modo_usado,
        "bytes": len(contenido),
        "campos_nuevos": nuevos,
    }


def aterrizar_backfill(
    cliente: ClienteCoinGecko,
    destino: Destino,
    ventana_run: Ventana,
    monedas: tuple[str, ...] = config.MONEDAS_BACKFILL,
    dias: int = 30,
) -> dict[str, Any]:
    """Serie horaria de los últimos `dias` para cada moneda, aterrizada en la partición del run.

    Una respuesta por moneda, tal cual llegó. Los puntos llevan su propio instante: silver los ubica en su hora.
    """
    if not 2 <= dias <= config.DIAS_BACKFILL_MAX:
        raise ValueError(
            f"dias debe estar entre 2 y {config.DIAS_BACKFILL_MAX} (granularidad horaria)"
        )
    hasta = ventana_run.fin
    desde = hasta - timedelta(days=dias)
    archivos, puntos, escritos = [], 0, 0
    for moneda in monedas:
        respuesta = cliente.grafico_rango(moneda, desde, hasta)
        _revisar_esquema(esquema.REQUERIDOS_GRAFICO, [respuesta.datos])
        clave, contenido, _ = lineas_jsonl(
            respuesta, config.ENDPOINT_GRAFICO, ventana_run, "api", recurso=moneda
        )
        ruta = ruta_bronze(config.ENDPOINT_GRAFICO, ventana_run, clave)
        escritos += destino.escribir_si_no_existe(ruta, contenido)
        puntos += len(respuesta.datos["prices"])
        archivos.append(ruta)
    log.info(
        "Backfill de %d monedas, %d puntos, %d archivos nuevos",
        len(monedas),
        puntos,
        escritos,
    )
    return {
        "archivos": len(archivos),
        "escritos": escritos,
        "puntos": puntos,
        "desde": desde.isoformat(),
    }
