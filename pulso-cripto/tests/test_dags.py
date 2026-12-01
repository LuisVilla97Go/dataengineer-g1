"""Los DAGs cargan y cumplen las reglas del equipo. Necesita Airflow (sin él, conftest.py lo ignora):
corre en el job 'dags' de la CI o en la imagen del proyecto. No usa la base de metadatos.

    docker compose run --rm --no-deps --entrypoint bash airflow-scheduler -c \
        "pip install -q pytest==9.2.0 responses==0.26.3 && python -m pytest tests/test_dags.py -p no:cacheprovider"
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.timetables.interval import CronDataIntervalTimetable

CARPETA = Path(os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", Path(__file__).resolve().parents[1] / "dags"))


@pytest.fixture(scope="module")
def bolsa() -> DagBag:
    # Airflow pone dags/ en el sys.path al parsear (por eso funciona `import pulso_comun`); pytest no.
    sys.path.insert(0, str(CARPETA))
    return DagBag(dag_folder=str(CARPETA))  # sin include_examples: en 3.3 da TypeError


def dag_de(bolsa: DagBag, dag_id: str):
    # bolsa.get_dag() consulta la base de metadatos (en la CI no hay: "no such table: dag").
    # Para revisar la estructura basta lo que se parseó.
    return bolsa.dags[dag_id]


def test_sin_errores_de_importacion(bolsa):
    assert bolsa.import_errors == {}, bolsa.import_errors


def test_estan_los_tres_dags(bolsa):
    assert {"pulso_cripto_horario", "pulso_cripto_diario", "pulso_cripto_backfill"} <= set(bolsa.dag_ids)


@pytest.mark.parametrize("dag_id", ["pulso_cripto_horario", "pulso_cripto_diario", "pulso_cripto_backfill"])
def test_reglas_del_equipo(bolsa, dag_id):
    dag = dag_de(bolsa, dag_id)
    assert "pulso-cripto" in dag.tags
    assert dag.max_active_runs == 1
    for t in dag.tasks:
        assert t.execution_timeout is not None, f"{t.task_id} sin execution_timeout"
        assert t.retries <= 3, f"{t.task_id} con demasiados reintentos"


@pytest.mark.parametrize("dag_id", ["pulso_cripto_horario", "pulso_cripto_diario"])
def test_ventana_no_vacia(bolsa, dag_id):
    """En Airflow 3 un cron simple deja data_interval_start == data_interval_end."""
    assert isinstance(dag_de(bolsa, dag_id).timetable, CronDataIntervalTimetable)


def test_la_foto_programada_no_usa_el_respaldo(bolsa):
    # Si el respaldo ocupa la ruta de la hora, el reintento ya no puede guardar la foto real.
    assert dag_de(bolsa, "pulso_cripto_horario").params["modo"] == "api"


def test_la_frescura_no_frena_un_reproceso(bolsa):
    # Tras tener Airflow apagado, la última foto es vieja: un reproceso a mano no debe quedar bloqueado.
    comando = dag_de(bolsa, "pulso_cripto_diario").get_task("frescura_bronze").bash_command
    assert "params.desde" in comando and "source freshness" in comando


def test_lo_que_cobra_no_se_reintenta_solo(bolsa):
    dag = dag_de(bolsa, "pulso_cripto_diario")
    assert dag.get_task("silver_glue").retries == 0
    assert dag.get_task("dbt_build").retries == 0
