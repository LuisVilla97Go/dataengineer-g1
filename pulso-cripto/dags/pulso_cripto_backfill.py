"""DAG pulso_cripto_backfill (manual): historia horaria de los últimos N días (2 a 90) y reproceso.

    aterrizar_historia  →  procesar (dispara pulso_cripto_diario)

Correrlo dos veces no duplica: gold hace MERGE, y una foto horaria gana a un punto de backfill.
"""

from __future__ import annotations

from datetime import datetime, timedelta

import requests
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, dag, task
from airflow.sdk.exceptions import AirflowFailException
from pulso_comun import AWS_CONN, POOL_COINGECKO, argumentos, bucket

from pulso_cripto import config
from pulso_cripto.aterrizaje import DestinoS3, Ventana
from pulso_cripto.cliente import ClienteCoinGecko
from pulso_cripto.ingesta import ErrorDeEsquema, aterrizar_backfill


@dag(
    dag_id="pulso_cripto_backfill",
    schedule=None,
    start_date=datetime(2026, 11, 27),
    catchup=False,
    max_active_runs=1,
    default_args=argumentos(reintentos=1),
    params={"dias": Param(30, type="integer", minimum=2, maximum=90, description="Días hacia atrás (horario)")},
    tags=["pulso-cripto", "backfill"],
    doc_md=__doc__,
)
def pulso_cripto_backfill():
    @task(pool=POOL_COINGECKO, execution_timeout=timedelta(minutes=10))
    def aterrizar_historia(params=None, dag_run=None) -> dict:
        # Un run manual no tiene fecha lógica en Airflow 3: la ventana sale de run_after (la hora en que corre)
        fin = dag_run.run_after.replace(minute=0, second=0, microsecond=0)
        ventana = Ventana(fin - timedelta(hours=1), fin)
        destino = DestinoS3(S3Hook(aws_conn_id=AWS_CONN).get_conn(), bucket())
        cliente = ClienteCoinGecko(api_key=config.api_key())
        try:
            metricas = aterrizar_backfill(cliente, destino, ventana, dias=params["dias"])
        except ErrorDeEsquema as e:
            raise AirflowFailException(f"La API cambió su esquema: {e}") from e
        except requests.HTTPError as e:
            raise AirflowFailException(f"CoinGecko rechazó la llamada: {e}") from e
        return {**metricas, "dt": ventana.inicio.date().isoformat()}

    historia = aterrizar_historia()

    procesar = TriggerDagRunOperator(
        task_id="procesar",
        trigger_dag_id="pulso_cripto_diario",
        conf={
            "desde": "{{ ti.xcom_pull(task_ids='aterrizar_historia')['dt'] }}",
            "hasta": "{{ ti.xcom_pull(task_ids='aterrizar_historia')['dt'] }}",
        },
        wait_for_completion=True,
        poke_interval=30,
        retries=0,
        execution_timeout=timedelta(minutes=45),
    )

    historia >> procesar


pulso_cripto_backfill()
