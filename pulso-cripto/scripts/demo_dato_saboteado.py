"""Demo: un precio roto hace fallar la calidad y las respuestas no se calculan.

En una copia temporal de dbt/ multiplica por 3 el precio de Bitcoin en 4 horas y corre dbt en DuckDB.

    dbt\\.venv\\Scripts\\python.exe scripts\\demo_dato_saboteado.py
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb

RAIZ = Path(__file__).resolve().parents[1]
DBT = RAIZ / "dbt"
EJECUTABLE = DBT / ".venv" / ("Scripts/dbt.exe" if sys.platform == "win32" else "bin/dbt")


def sabotear(copia: Path) -> int:
    archivo = next((copia / "fixtures" / "silver" / "observaciones").rglob("*.parquet")).as_posix()
    con = duckdb.connect()
    con.sql(f"create table t as select * from read_parquet('{archivo}')")
    horas = [
        h for (h,) in con.sql(
            "select observado_en from t where moneda_id = 'bitcoin' and origen = 'backfill' order by observado_en"
        ).fetchall()
    ]
    elegidas = [horas[100], horas[200], horas[300], horas[400]]  # sueltas: ninguna pegada a otra
    for h in elegidas:
        con.execute("update t set precio_usd = precio_usd * 3 where moneda_id = 'bitcoin' and observado_en = ?", [h])
    con.sql(f"copy t to '{archivo}' (format parquet)")
    return len(elegidas)


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="pulso_sabotaje_") as tmp:
        copia = Path(tmp) / "dbt"
        shutil.copytree(DBT, copia, ignore=shutil.ignore_patterns(".venv", "target", "logs", "*.duckdb*"))
        n = sabotear(copia)
        print(f"Sabotaje en una copia: precio de Bitcoin x3 en {n} horas sueltas. Corriendo dbt build en DuckDB...\n")
        # Ruta fija al dbt del venv del proyecto, sin shell ni datos externos
        salida = subprocess.run(
            [str(EJECUTABLE), "build", "--profiles-dir", ".", "--target", "ci"],
            cwd=copia, capture_output=True, text=True, check=False,
        )
        for linea in salida.stdout.splitlines():
            if any(p in linea for p in ("FAIL", "SKIP relation", "Got ", "Done.")):
                print(linea)
        print("\nResultado esperado: falla el test de saltos imposibles y las respuestas que usan retornos se saltan.")
        return 0 if salida.returncode != 0 else 1  # la demo sale bien cuando dbt falla


if __name__ == "__main__":
    sys.exit(main())
