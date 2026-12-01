"""Aterrizaje en bronze: el registro tal cual, en JSON Lines .gz, con metadatos `_` y clave determinista.

La ruta sale de la ventana del run, y S3 no sobrescribe (IfNoneMatch): repetir un run no duplica.
"""

from __future__ import annotations
import gzip
import hashlib
import json
import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol
from botocore.exceptions import ClientError
from pulso_cripto import config
from pulso_cripto.cliente import Respuesta

PARAMS_PROHIBIDOS = {"x_cg_demo_api_key", "x_cg_pro_api_key", "api_key", "key"}


@dataclass(frozen=True)
class Ventana:
    """Intervalo [inicio, fin) en UTC que procesa un run."""

    inicio: datetime
    fin: datetime

    def __post_init__(self) -> None:
        if self.inicio.tzinfo is None or self.fin.tzinfo is None:
            raise ValueError("La ventana debe tener zona horaria (UTC)")
        if self.fin <= self.inicio:
            raise ValueError(f"Ventana vacía o invertida: {self.inicio} → {self.fin}")

    @property
    def particion(self) -> str:
        return f"dt={self.inicio:%Y-%m-%d}/hora={self.inicio:%H}"


def clave_lote(
    endpoint: str, params: dict[str, Any], ventana: Ventana, recurso: str = ""
) -> str:
    """Fuente + endpoint + params canónicos + ventana (+ recurso). Mismo pedido → misma clave."""
    if PARAMS_PROHIBIDOS & {k.lower() for k in params}:
        raise ValueError("Una key de la API llegó a los params: debe ir en la cabecera")
    canonico = json.dumps(
        {
            "fuente": "coingecko",
            "endpoint": endpoint,
            "recurso": recurso,
            "params": params,
            "inicio": ventana.inicio.isoformat(),
            "fin": ventana.fin.isoformat(),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonico.encode()).hexdigest()[:16]


def lineas_jsonl(
    respuesta: Respuesta,
    endpoint: str,
    ventana: Ventana,
    modo: str,
    recurso: str = "",
) -> tuple[str, bytes, int]:
    """Devuelve (clave, contenido .jsonl.gz, número de líneas)."""
    clave = clave_lote(endpoint, respuesta.params, ventana, recurso)
    meta = {
        "_extraido_en": respuesta.extraido_en.isoformat(),
        "_endpoint": respuesta.endpoint,
        "_params": json.dumps(respuesta.params, sort_keys=True),
        "_status": respuesta.status,
        "_sha256_cuerpo": hashlib.sha256(respuesta.cuerpo).hexdigest(),
        "_clave_lote": clave,
        "_ventana_inicio": ventana.inicio.isoformat(),
        "_ventana_fin": ventana.fin.isoformat(),
        "_modo": modo,  # api | respaldo (plan B sin internet)
        "_recurso": recurso,
    }
    registros = (
        respuesta.datos if isinstance(respuesta.datos, list) else [respuesta.datos]
    )
    texto = "".join(
        json.dumps({**meta, "registro": r}, ensure_ascii=False) + "\n"
        for r in registros
    )
    # mtime=0: el mismo contenido produce los mismos bytes comprimidos
    return clave, gzip.compress(texto.encode("utf-8"), mtime=0), len(registros)


def ruta_bronze(endpoint: str, ventana: Ventana, clave: str) -> str:
    return (
        f"{config.PREFIJO_BRONZE}/endpoint={endpoint}/{ventana.particion}/{clave}.jsonl.gz"
    )


def dias_sin_bronze(
    cliente_s3: Any, bucket: str, desde: date, hasta: date
) -> list[date]:
    """Días del rango sin ningún archivo en bronze. Se revisa antes de lanzar (y pagar) Glue."""
    faltan = []
    dia = desde
    while dia <= hasta:
        hay = False
        for endpoint in (config.ENDPOINT_MERCADOS, config.ENDPOINT_GRAFICO):
            prefijo = f"{config.PREFIJO_BRONZE}/endpoint={endpoint}/dt={dia:%Y-%m-%d}/"
            if cliente_s3.list_objects_v2(Bucket=bucket, Prefix=prefijo, MaxKeys=1).get(
                "KeyCount", 0
            ):
                hay = True
                break
        if not hay:
            faltan.append(dia)
        dia += timedelta(days=1)
    return faltan


class Destino(Protocol):
    def escribir_si_no_existe(self, ruta: str, contenido: bytes) -> bool:
        """True si escribió; False si el objeto ya existía (no se toca)."""
        ...


class DestinoLocal:
    """Para pruebas y para la demo sin AWS: una carpeta hace de bucket."""

    def __init__(self, raiz: Path) -> None:
        self.raiz = Path(raiz)

    def escribir_si_no_existe(self, ruta: str, contenido: bytes) -> bool:
        destino = self.raiz / ruta
        if destino.exists():
            return False
        destino.parent.mkdir(parents=True, exist_ok=True)
        temporal = destino.with_suffix(destino.suffix + ".tmp")
        temporal.write_bytes(contenido)
        os.replace(temporal, destino)  # atómico: nadie ve un archivo a medias
        return True


class DestinoS3:
    def __init__(self, cliente_s3: Any, bucket: str) -> None:
        self.s3 = cliente_s3
        self.bucket = bucket

    def escribir_si_no_existe(self, ruta: str, contenido: bytes) -> bool:
        try:
            self.s3.put_object(
                Bucket=self.bucket,
                Key=ruta,
                Body=contenido,
                ContentType="application/x-ndjson",
                ContentEncoding="gzip",
                IfNoneMatch="*",
            )
        except ClientError as e:
            codigo = e.response.get("Error", {}).get("Code", "")
            estado = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if estado == 412 or codigo in {
                "PreconditionFailed",
                "ConditionalRequestConflict",
            }:
                return False
            raise
        return True
