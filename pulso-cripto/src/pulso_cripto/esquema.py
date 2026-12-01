"""Huella del esquema de la API: campos que faltan, campos nuevos y tipos que cambian.

Un campo puede admitir varios tipos (current_price llega entero para Bitcoin y decimal para otras).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

# Campos que silver usa de /coins/markets y los tipos JSON aceptados (medidos en la respuesta real).
REQUERIDOS_MERCADOS: dict[str, set[str]] = {
    "id": {"str"},
    "symbol": {"str"},
    "name": {"str"},
    "current_price": {"int", "float", "null"},
    "market_cap": {"int", "float", "null"},
    "market_cap_rank": {"int", "null"},
    "total_volume": {"int", "float", "null"},
    "last_updated": {"str", "null"},
}

REQUERIDOS_GRAFICO: dict[str, set[str]] = {
    "prices": {"list"},
    "market_caps": {"list"},
    "total_volumes": {"list"},
}


def _tipo(valor: Any) -> str:
    if valor is None:
        return "null"
    if isinstance(valor, bool):
        return "bool"
    return type(valor).__name__


def huella(filas: Iterable[Mapping[str, Any]]) -> dict[str, set[str]]:
    tipos: dict[str, set[str]] = {}
    for fila in filas:
        for clave, valor in fila.items():
            tipos.setdefault(clave, set()).add(_tipo(valor))
    return tipos


@dataclass
class Diferencias:
    faltan: list[str] = field(default_factory=list)
    cambian_tipo: dict[str, tuple[str, str]] = field(default_factory=dict)
    nuevos: list[str] = field(default_factory=list)

    @property
    def rompe(self) -> bool:
        """Falta un campo que silver usa o cambió su tipo: hay que parar antes de ensuciar el lago."""
        return bool(self.faltan or self.cambian_tipo)


def comparar(requeridos: Mapping[str, set[str]], filas: list[Mapping[str, Any]]) -> Diferencias:
    vista = huella(filas)
    dif = Diferencias()
    for campo, permitidos in requeridos.items():
        # Se revisa moneda por moneda: basta que a una le falte el campo
        if campo not in vista or any(campo not in fila for fila in filas):
            dif.faltan.append(campo)
        elif not vista[campo] <= permitidos:
            dif.cambian_tipo[campo] = ("|".join(sorted(permitidos)), "|".join(sorted(vista[campo])))
    dif.nuevos = sorted(set(vista) - set(requeridos))
    return dif
