"""Configuración del pipeline. Lo que cambia por entorno sale de variables de entorno."""

from __future__ import annotations
import os

API_BASE = "https://api.coingecko.com/api/v3"
CABECERA_KEY_DEMO = "x-cg-demo-api-key"
USER_AGENT = "pulso-cripto-tecsup/1.0 (proyecto academico)"

# Foto horaria: las N primeras monedas por capitalización, en una sola llamada (per_page máx. 250).
MONEDAS_POR_FOTO = 50
MONEDA_REFERENCIA = "usd"

# Backfill: market_chart/range devuelve puntos horarios para rangos de 2 a 90 días (granularidad automática).
MONEDAS_BACKFILL = (
    "bitcoin",
    "ethereum",
    "tether",
    "binancecoin",
    "solana",
    "ripple",
    "usd-coin",
    "dogecoin",
    "cardano",
    "tron",
)
DIAS_BACKFILL_MAX = 90

# Ritmo: el plan Demo permite 100/min (usamos el 80 %); sin key, la API cortó a la 7.ª llamada en ~16 s.
LLAMADAS_POR_SEGUNDO_CON_KEY = 100 * 0.8 / 60
LLAMADAS_POR_SEGUNDO_SIN_KEY = 1 / 6
TECHO_RETRY_AFTER_S = 90.0

# Rutas en el lago. La partición es la VENTANA del run que extrajo, no la hora del reloj.
PREFIJO_BRONZE = "bronze/fuente=coingecko"
ENDPOINT_MERCADOS = "coins_markets"
ENDPOINT_GRAFICO = "coins_market_chart"


def api_key() -> str | None:
    """La key demo, si existe. Sin key se usa la API pública (más lenta y con menos cupo)."""
    valor = os.environ.get("COINGECKO_API_KEY", "").strip()
    return valor or None


def bucket() -> str:
    valor = os.environ.get("PULSO_BUCKET", "").strip()
    if not valor:
        raise RuntimeError("Falta PULSO_BUCKET (sale de `terraform output bucket`)")
    return valor
