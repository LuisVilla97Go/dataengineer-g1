"""DAG pulso_cripto_horario: la foto de CoinGecko de la hora que terminó, tal cual en S3 (bronze).

- CronDataIntervalTimetable: en Airflow 3 un "@hourly" deja el intervalo vacío y la partición saldría mal.
- Una hora vieja queda en "skipped" (FotoVencida): la foto de ahora no representa esa hora; la rellena el backfill.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Asset, Param, dag, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.timetables.interval import CronDataIntervalTimetable
from pulso_comun import AWS_CONN, POOL_COINGECKO, RESPALDO, argumentos, bucket

from pulso_cripto import config, ingesta
from pulso_cripto.aterrizaje import DestinoS3, Ventana
from pulso_cripto.cliente import ClienteCoinGecko

BRONZE_MERCADOS = Asset("s3://pulso-cripto/bronze/coins_markets")


@dag(
    dag_id="pulso_cripto_horario",
    schedule=CronDataIntervalTimetable("0 * * * *", timezone="UTC"),
    start_date=datetime(2026, 11, 27),
    catchup=False,  # una foto pasada no se puede tomar: el hueco se rellena con el backfill
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=argumentos(reintentos=2),
    # Por defecto "api": si la API falla, la tarea falla y el reintento puede escribir la foto real.
    # Con "auto" el respaldo ocuparía la ruta de esa hora y la foto real ya no se podría guardar.
    params={"modo": Param("api", enum=["api", "auto", "respaldo"], description="respaldo = demo sin la API")},
    tags=["pulso-cripto", "ingesta"],
    doc_md=__doc__,
)
def pulso_cripto_horario():
    @task(pool=POOL_COINGECKO, outlets=[BRONZE_MERCADOS], execution_timeout=timedelta(minutes=5))
    def aterrizar_foto(data_interval_start=None, data_interval_end=None, params=None, dag_run=None) -> dict:
        if data_interval_start is None or data_interval_start == data_interval_end:
            # Run manual (Airflow 3: sin fecha lógica): la hora que terminó antes de run_after
            fin = dag_run.run_after.replace(minute=0, second=0, microsecond=0)
            ventana = Ventana(fin - timedelta(hours=1), fin)
        else:
            ventana = Ventana(data_interval_start, data_interval_end)
        destino = DestinoS3(S3Hook(aws_conn_id=AWS_CONN).get_conn(), bucket())
        cliente = ClienteCoinGecko(api_key=config.api_key())
        try:
            return ingesta.aterrizar_foto(
                cliente, destino, ventana, modo=params["modo"], carpeta_respaldo=Path(RESPALDO)
            )
        except ingesta.FotoVencida as e:
            raise AirflowSkipException(str(e)) from e
        except ingesta.ErrorDeEsquema as e:
            raise AirflowFailException(f"La API cambió su esquema: {e}") from e  # reintentar no lo arregla
        except requests.HTTPError as e:
            # 429 y 5xx ya los reintentó el cliente; lo que llega aquí es un 4xx (key mala, ruta mala)
            raise AirflowFailException(f"CoinGecko rechazó la llamada: {e}") from e

    aterrizar_foto()


pulso_cripto_horario()
