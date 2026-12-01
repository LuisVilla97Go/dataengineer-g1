from __future__ import annotations

from importlib.util import find_spec
from pathlib import Path

import pytest
import responses

from pulso_cripto.cliente import ClienteCoinGecko, LimiteDeRitmo

RAIZ = Path(__file__).resolve().parents[1]
RESPALDO = RAIZ / "datos_respaldo"

# Las pruebas de los DAGs necesitan Airflow: corren en la imagen y en el job 'dags' de la CI.
collect_ignore = [] if find_spec("airflow") else ["test_dags.py"]


@pytest.fixture
def esperas() -> list[float]:
    return []


@pytest.fixture
def cliente(esperas: list[float]):
    """Cliente sin esperas reales: las esperas se anotan para comprobarlas."""
    return ClienteCoinGecko(
        api_key="CG-prueba-no-real",
        limite=LimiteDeRitmo(por_segundo=1000, capacidad=1000),
        intentos=4,
        dormir=esperas.append,
    )


@pytest.fixture
def api():
    # Bloquea cualquier llamada no registrada: las pruebas nunca salen a internet.
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        yield mock
