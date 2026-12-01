"""DAG pulso_cripto_diario: bronze → silver (Glue, PySpark) → gold (dbt sobre Athena, Iceberg) → controles.

    preparar_catalogo ────────┐
    rango ─> hay_bronze ──────┴─> silver_glue ─> validar_silver ─> frescura_bronze ─> dbt_build ─> controles

- Corre a las 00:30 UTC sobre el día que terminó. A mano: {"desde": "AAAA-MM-DD", "hasta": "AAAA-MM-DD"}.
- Glue y dbt tienen retries=0: cada intento cobra.
- La frescura de bronze solo se exige en la corrida programada: un reproceso a mano (o el backfill) puede
  correr justo después de tener Airflow apagado, cuando la última foto todavía es vieja.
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
        "desde": Param(None, **FECHA, description="Reprocesar desde (AAAA-MM-DD). Vacío = el día del run"),
        "hasta": Param(None, **FECHA, description="Reprocesar hasta (inclusive)"),
    },
    tags=["pulso-cripto", "transformacion"],
    doc_md=__doc__,
)
def pulso_cripto_diario():
    @task
    def preparar_catalogo() -> int:
        """Tablas externas de bronze y silver con proyección de particiones (DDL idempotente, sin costo)."""
        return athena.preparar_catalogo(AthenaHook(aws_conn_id=AWS_CONN).get_conn(), workgroup(), bucket())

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
        desde, hasta = date.fromisoformat(rango["desde"]), date.fromisoformat(rango["hasta"])
        faltan = dias_sin_bronze(S3Hook(aws_conn_id=AWS_CONN).get_conn(), bucket(), desde, hasta)
        dias = (hasta - desde).days + 1
        if len(faltan) == dias:
            raise AirflowFailException(
                f"No hay datos en bronze entre {desde} y {hasta}: el DAG horario no corrió esos días "
                "(¿Airflow apagado?). Rellena el hueco con pulso_cripto_backfill; Glue no se lanzó."
            )
        if faltan:
            log.warning("Días sin datos en bronze (Glue procesa el resto): %s", [d.isoformat() for d in faltan])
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
            raise AirflowFailException(f"Silver vacío para {rango}: ¿llegó algo a bronze esos días?")
        return {"validas": n_validas, "cuarentena": n_apartadas}

    frescura_bronze = BashOperator(
        task_id="frescura_bronze",
        bash_command=(
            "{% if params.desde %}echo 'Reproceso a mano: la frescura se exige solo en la corrida programada'"
            "{% else %}" + f"{DBT} source freshness {DBT_OPCIONES} --select source:bronze" + "{% endif %}"
        ),
        env={"DBT_TARGET": "prod"},
        append_env=True,
        retries=0,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        # Los unit tests corren en la CI (DuckDB): en Athena fallan por la precisión de timestamp(6).
        bash_command=f"{DBT} build {DBT_OPCIONES} --exclude-resource-type unit_test",
        # El rango le dice a fct_precio_hora qué días de silver recalcular, aunque sean viejos.
        env={
            "DBT_TARGET": "prod",
            "PULSO_REPROCESO_DESDE": "{{ ti.xcom_pull(task_ids='rango')['desde'] }}",
            "PULSO_REPROCESO_HASTA": "{{ ti.xcom_pull(task_ids='rango')['hasta'] }}",
        },
        append_env=True,
        retries=0,
        execution_timeout=timedelta(minutes=20),
    )

    @task
    def controles(rango: dict) -> dict:
        """Cada moneda-hora que silver tiene para el rango procesado está en gold."""
        fila = athena.consultar(
            AthenaHook(aws_conn_id=AWS_CONN).get_conn(),
            """
            select count(*) as horas_silver,
                   count_if(g.moneda_id is null) as faltan_en_gold,
                   count(distinct s.moneda_id) as monedas
            from (
                select distinct moneda_id, date_trunc('hour', observado_en) as hora_utc
                from pulso_cripto_silver.observaciones
                where dt_ingesta between ? and ?
            ) s
            left join pulso_cripto_gold.fct_precio_hora g
                on g.moneda_id = s.moneda_id and g.hora_utc = s.hora_utc
            """,
            workgroup(),
            [f"'{rango['desde']}'", f"'{rango['hasta']}'"],
        )[0]
        if int(fila["horas_silver"] or 0) == 0:
            raise AirflowFailException(f"Silver no tiene filas para {rango}")
        if int(fila["faltan_en_gold"] or 0) > 0:
            raise AirflowFailException(f"Gold no recibió {fila['faltan_en_gold']} moneda-horas de silver ({rango})")
        return fila

    [preparar_catalogo(), bronze] >> silver_glue >> validar_silver(r) >> frescura_bronze >> dbt_build >> controles(r)


pulso_cripto_diario()
