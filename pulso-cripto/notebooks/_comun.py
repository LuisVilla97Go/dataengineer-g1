"""Arranque de los notebooks: lee el .env y da clientes de AWS y consultas a Athena."""

from __future__ import annotations

import os
from pathlib import Path

import boto3
import pandas as pd

from pulso_cripto.athena import consultar

RAIZ = Path(__file__).resolve().parents[1]


def cargar_env(archivo: Path = RAIZ / ".env") -> list[str]:
    """Carga el .env sin imprimir valores. Devuelve solo los nombres de las variables."""
    nombres = []
    for linea in archivo.read_text(encoding="utf-8").splitlines():
        linea = linea.strip()
        if not linea or linea.startswith("#") or "=" not in linea:
            continue
        clave, valor = linea.split("=", 1)
        os.environ.setdefault(clave.strip(), valor.strip())
        nombres.append(clave.strip())
    return nombres


def aws():
    sesion = boto3.Session(profile_name=os.environ["AWS_PROFILE"], region_name=os.environ["AWS_REGION"])
    return sesion.client("s3"), sesion.client("athena"), sesion.client("glue")


def sql(athena, consulta: str):
    """Consulta Athena en el workgroup del proyecto y devuelve un DataFrame."""
    df = pd.DataFrame(consultar(athena, consulta, os.environ["PULSO_WORKGROUP"]))
    # Athena devuelve todo como texto: se convierten las columnas que son números de verdad
    for col in df.columns:
        convertida = pd.to_numeric(df[col], errors="coerce")
        if convertida.notna().sum() == df[col].notna().sum() and df[col].notna().any():
            df[col] = convertida
    return df
