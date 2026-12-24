"""Verifica la consistencia del catálogo de ciudades."""

import csv
from pathlib import Path

from src.config import CIUDADES, nombre_archivo


def test_ciudades_coinciden_con_seed() -> None:
    """Comprueba que el seed y la configuración Python coincidan."""
    ruta = (
        Path(__file__).resolve().parents[1]
        / "dbt"
        / "clima_dbt"
        / "seeds"
        / "ciudades.csv"
    )

    with ruta.open(encoding="utf-8", newline="") as archivo:
        registros = list(csv.DictReader(archivo))

    ciudades_seed = {
        fila["ciudad"]: (
            float(fila["latitud"]),
            float(fila["longitud"]),
        )
        for fila in registros
    }

    assert ciudades_seed == CIUDADES

    for fila in registros:
        assert fila["id_ciudad"] == nombre_archivo(fila["ciudad"])