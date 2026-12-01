"""DAG pulso_cripto_diario: bronze → silver (Glue, PySpark) → gold (dbt sobre Athena, Iceberg) → controles.

    preparar_catalogo ────────┐
    rango ─> hay_bronze ──────┴─> silver_glue ─> validar_silver ─> frescura_bronze ─> dbt_build ─> controles

- Corre a las 00:30 UTC sobre el día que terminó. A mano: {"desde": "AAAA-MM-DD", "hasta": "AAAA-MM-DD"}.
- Glue y dbt tienen retries=0: cada intento cobra.
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta

from airflow.providers.amazon.aws.hooks.athena import AthenaHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.interval import CronDataIntervalTimetable
from pulso_comun import AWS_CONN, DBT, DBT_OPCIONES, argumentos, bucket, workgroup

from pulso_cripto import athena
from pulso_cripto.aterrizaje import dias_sin_bronze

FECHA = {"type": ["null", "string"], "format": "date"}
log = logging.getLogger(__name__)


@dag(
    dag_id="pulso_cripto_diario",
    schedule=CronDataIntervalTimetable("30 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 11, 27),
    catchup=False,
    max_active_runs=1,  # el Glue Job admite una ejecución a la vez
    dagrun_timeout=timedelta(hours=1),
    default_args=argumentos(reintentos=1),
    params={
        "desde": Param(
            None,
            **FECHA,
            description="Reprocesar desde (AAAA-MM-DD). Vacío = el día del run",
        ),
        "hasta": Param(None, **FECHA, description="Reprocesar hasta (inclusive)"),
    },
    tags=["pulso-cripto", "transformacion"],
    doc_md=__doc__,
)
def pulso_cripto_diario():
    @task
    def preparar_catalogo() -> int:
        """Tablas externas de bronze y silver con proyección de particiones (DDL idempotente, sin costo)."""
        return athena.preparar_catalogo(
            AthenaHook(aws_conn_id=AWS_CONN).get_conn(), workgroup(), bucket()
        )

    @task
    def rango(params=None, data_interval_start=None, dag_run=None) -> dict:
        """El día del run (programado) o el rango pedido (manual). Un run manual no tiene fecha lógica."""
        if params.get("desde"):
            desde = date.fromisoformat(params["desde"])
            hasta = date.fromisoformat(params.get("hasta") or params["desde"])
        else:
            base = data_interval_start or dag_run.run_after
            desde = hasta = base.date()
        if hasta < desde or (hasta - desde).days > 90:
            raise AirflowFailException(f"Rango inválido: {desde} → {hasta}")
        return {"desde": desde.isoformat(), "hasta": hasta.isoformat()}

    @task
    def hay_bronze(rango: dict) -> dict:
        """Si ningún día del rango tiene datos en bronze, falla antes de lanzar (y pagar) Glue."""
        desde, hasta = date.fromisoformat(rango["desde"]), date.fromisoformat(
            rango["hasta"]
        )
        faltan = dias_sin_bronze(
            S3Hook(aws_conn_id=AWS_CONN).get_conn(), bucket(), desde, hasta
        )
        dias = (hasta - desde).days + 1
        if len(faltan) == dias:
            raise AirflowFailException(
                f"No hay datos en bronze entre {desde} y {hasta}: el DAG horario no corrió esos días "
                "(¿Airflow apagado?). Rellena el hueco con pulso_cripto_backfill; Glue no se lanzó."
            )
        if faltan:
            log.warning(
                "Días sin datos en bronze (Glue procesa el resto): %s",
                [d.isoformat() for d in faltan],
            )
        return {"dias": dias, "sin_bronze": [d.isoformat() for d in faltan]}

    r = rango()
    bronze = hay_bronze(r)

    silver_glue = GlueJobOperator(
        task_id="silver_glue",
        job_name=os.environ.get("PULSO_GLUE_JOB", "pulso-cripto-silver"),
        aws_conn_id=AWS_CONN,
        script_args={
            "--DESDE": "{{ ti.xcom_pull(task_ids='rango')['desde'] }}",
            "--HASTA": "{{ ti.xcom_pull(task_ids='rango')['hasta'] }}",
        },
        wait_for_completion=True,
        verbose=False,
        stop_job_run_on_kill=True,
        retries=0,
        execution_timeout=timedelta(minutes=25),
    )

    @task
    def validar_silver(rango: dict) -> dict:
        """Un job SUCCEEDED no prueba que escribió: se cuenta en Athena lo que dejó (y lo que apartó)."""
        cliente = AthenaHook(aws_conn_id=AWS_CONN).get_conn()
        params = [f"'{rango['desde']}'", f"'{rango['hasta']}'"]
        validas = athena.consultar(
            cliente,
            "select count(*) as n from pulso_cripto_silver.observaciones where dt_ingesta between ? and ?",
            workgroup(),
            params,
        )[0]["n"]
        apartadas = athena.consultar(
            cliente,
            "select count(*) as n from pulso_cripto_silver.cuarentena where dt_ingesta between ? and ?",
            workgroup(),
            params,
        )[0]["n"]
        n_validas, n_apartadas = int(validas or 0), int(apartadas or 0)
        if n_validas == 0:
            raise AirflowFailException(
                f"Silver vacío para {rango}: ¿llegó algo a bronze esos días?"
            )
        return {"validas": n_validas, "cuarentena": n_apartadas}

    frescura_bronze = BashOperator(
        task_id="frescura_bronze",
        bash_command=f"{DBT} source freshness {DBT_OPCIONES} --select source:bronze",
        env={"DBT_TARGET": "prod"},
        append_env=True,
        retries=0,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        # Los unit tests corren en la CI (DuckDB): en Athena fallan por la precisión de timestamp(6).
        bash_command=f"{DBT} build {DBT_OPCIONES} --exclude-resource-type unit_test",
        env={"DBT_TARGET": "prod"},
        append_env=True,
        retries=0,
        execution_timeout=timedelta(minutes=20),
    )

    @task
    def controles(rango: dict) -> dict:
        """Gold tiene datos de las últimas 24 h."""
        fila = athena.consultar(
            AthenaHook(aws_conn_id=AWS_CONN).get_conn(),
            """
            select count(*) as filas, count(distinct moneda_id) as monedas,
                   count(distinct hora_utc) as horas, max(hora_utc) as ultima_hora
            from pulso_cripto_gold.fct_precio_hora
            where hora_utc >= date_add('day', -1, current_timestamp)
            """,
            workgroup(),
        )[0]
        if int(fila["filas"] or 0) == 0:
            raise AirflowFailException("Gold no tiene datos de las últimas 24 h")
        return fila

    (
        [preparar_catalogo(), bronze]
        >> silver_glue
        >> validar_silver(r)
        >> frescura_bronze
        >> dbt_build
        >> controles(r)
    )


pulso_cripto_diario()
