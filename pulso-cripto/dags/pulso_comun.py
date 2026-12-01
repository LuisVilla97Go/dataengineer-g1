"""Piezas compartidas por los DAGs: conexión, rutas, aviso de fallo y argumentos por defecto."""

from __future__ import annotations

import json
import logging
import os
from datetime import timedelta
from urllib.request import Request, urlopen

from airflow.sdk import BaseNotifier

AWS_CONN = "aws_pulso"  # AIRFLOW_CONN_AWS_PULSO en docker-compose: perfil de ~/.aws montado en solo lectura
POOL_COINGECKO = "coingecko"  # 1 hueco: la cuota de la API es por key, no por tarea
DBT = "/home/airflow/dbtvenv/bin/dbt"  # venv propio: dbt y Airflow chocan en dependencias
DBT_PROYECTO = "/opt/airflow/dbt"
DBT_OPCIONES = (
    f"--project-dir {DBT_PROYECTO} --profiles-dir {DBT_PROYECTO} "
    "--target-path /tmp/dbt_target --log-path /tmp/dbt_logs"
)
RESPALDO = "/opt/airflow/datos_respaldo"

log = logging.getLogger(__name__)


def bucket() -> str:
    return os.environ["PULSO_BUCKET"]


def workgroup() -> str:
    return os.environ.get("PULSO_WORKGROUP", "pulso-cripto-wg")


class AvisoFallo(BaseNotifier):
    """Escribe el fallo en el log y, si hay PULSO_WEBHOOK_URL, lo publica (Slack, Teams).

    Sin {{ ds }}: en Airflow 3 un run manual no tiene fecha lógica y el aviso se perdería.
    """

    template_fields = ("mensaje",)

    def __init__(self, mensaje: str = "Falló {{ ti.task_id }} en {{ dag.dag_id }} ({{ run_id }})") -> None:
        super().__init__()
        self.mensaje = mensaje

    def notify(self, context) -> None:
        log.error("[AVISO] %s", self.mensaje)
        url = os.environ.get("PULSO_WEBHOOK_URL", "").strip()
        if not url.startswith("https://"):
            return
        cuerpo = json.dumps({"text": self.mensaje}).encode()
        try:
            with urlopen(Request(url, cuerpo, {"Content-Type": "application/json"}), timeout=10):
                pass
        except OSError as e:  # el aviso nunca debe tumbar nada: se registra y sigue
            log.error("[AVISO] no se pudo enviar al webhook: %s", type(e).__name__)


def argumentos(reintentos: int = 2) -> dict:
    return {
        "owner": "pulso-cripto",
        "retries": reintentos,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=10),
        "on_failure_callback": [AvisoFallo()],
    }
