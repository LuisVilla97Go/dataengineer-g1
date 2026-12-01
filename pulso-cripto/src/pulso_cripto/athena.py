"""Athena desde Python: ejecutar, esperar y paginar, siempre en el workgroup del proyecto.

Los valores que vienen de un run van por ExecutionParameters, nunca interpolados en el SQL.
"""

from __future__ import annotations
import time
from pathlib import Path
from typing import Any

RAIZ = Path(__file__).resolve().parents[2]


class ErrorAthena(RuntimeError):
    pass


Filas = list[dict[str, str | None]]


def ejecutar(
    athena: Any,
    sql: str,
    workgroup: str,
    parametros: list[str] | None = None,
    espera_max_s: int = 300,
) -> str:
    kwargs: dict[str, Any] = {"QueryString": sql, "WorkGroup": workgroup}
    if parametros:
        kwargs["ExecutionParameters"] = parametros
    qid = athena.start_query_execution(**kwargs)["QueryExecutionId"]
    inicio = time.monotonic()
    pausa = 0.5
    while True:
        estado = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"][
            "Status"
        ]
        if estado["State"] == "SUCCEEDED":
            return qid
        if estado["State"] in {"FAILED", "CANCELLED"}:
            raise ErrorAthena(
                f"{estado['State']}: {estado.get('StateChangeReason', '')[:500]}"
            )
        if time.monotonic() - inicio > espera_max_s:
            athena.stop_query_execution(QueryExecutionId=qid)
            raise ErrorAthena(f"La consulta pasó de {espera_max_s} s y se canceló")
        time.sleep(pausa)
        pausa = min(pausa * 1.5, 5)


def filas(athena: Any, qid: str) -> list[dict[str, str | None]]:
    """Todas las filas (pagina: get_query_results devuelve 1 000 por página)."""
    paginas = athena.get_paginator("get_query_results").paginate(QueryExecutionId=qid)
    salida, columnas = [], None
    for pagina in paginas:
        for fila in pagina["ResultSet"]["Rows"]:
            valores = [d.get("VarCharValue") for d in fila["Data"]]
            if columnas is None:
                columnas = valores
                continue
            salida.append(dict(zip(columnas, valores, strict=True)))
    return salida


def consultar(
    athena: Any, sql: str, workgroup: str, parametros: list[str] | None = None
) -> Filas:
    return filas(athena, ejecutar(athena, sql, workgroup, parametros))


def preparar_catalogo(athena: Any, workgroup: str, bucket: str) -> int:
    """Crea (si no existen) las tablas de bronze y silver. Devuelve cuántas sentencias corrió."""
    plantilla = (RAIZ / "sql" / "ddl_catalogo.sql").read_text(encoding="utf-8")
    sql = (
        plantilla.replace("{bucket}", bucket)
        .replace("{bronze}", "pulso_cripto_bronze")
        .replace("{silver}", "pulso_cripto_silver")
    )
    sin_comentarios = "\n".join(
        linea for linea in sql.splitlines() if not linea.lstrip().startswith("--")
    )
    sentencias = [s.strip() for s in sin_comentarios.split(";") if s.strip()]
    for s in sentencias:
        ejecutar(athena, s, workgroup)
    return len(sentencias)
