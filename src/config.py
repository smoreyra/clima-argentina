"""Configuracion de ciudades, directorios y nombres de archivos."""
import csv
import os
import re
import unicodedata
from pathlib import Path

# ==========================================
# 1. CONFIGURACION DE CIUDADES
# ==========================================

def nombre_archivo(ciudad: str) -> str:
    """Normaliza el nombre de una ciudad para archivos Parquet.

    Args:
        ciudad: Nombre original de la ciudad.

    Returns:
        Nombre normalizado, sin tildes ni caracteres especiales.
    """
    # Eliminar tildes
    nombre = unicodedata.normalize("NFKD", ciudad)
    nombre = "".join(
        caracter
        for caracter in nombre
        if not unicodedata.combining(caracter)
    )

    # Convertir a minusculas
    nombre = nombre.lower()

    # Reemplazar espacios y caracteres especiales
    nombre = re.sub(r"[^a-z0-9]+", "_", nombre)

    return nombre.strip("_")


def obtener_ruta_ciudades() -> Path:
    """Devuelve la ruta del catalogo compartido de ciudades."""
    raiz_proyecto = Path(__file__).resolve().parent.parent

    return (
        raiz_proyecto
        / "dbt"
        / "clima_dbt"
        / "seeds"
        / "ciudades.csv"
    )


def cargar_ciudades() -> dict[str, tuple[float, float]]:
    """Carga ciudades y coordenadas desde el seed de dbt.

    Returns:
        Diccionario con ciudades y coordenadas geograficas.

    Raises:
        FileNotFoundError: Si el CSV no existe.
        ValueError: Si el catalogo contiene datos invalidos.
    """
    ruta = obtener_ruta_ciudades()

    ciudades: dict[str, tuple[float, float]] = {}
    identificadores: set[str] = set()

    with ruta.open(encoding="utf-8", newline="") as archivo:
        lector = csv.DictReader(archivo)

        columnas = {
            "id_ciudad",
            "ciudad",
            "latitud",
            "longitud",
        }

        if not columnas.issubset(set(lector.fieldnames or [])):
            raise ValueError(
                "El CSV no contiene las columnas obligatorias."
            )

        for fila in lector:
            ciudad = fila["ciudad"].strip()
            id_ciudad = fila["id_ciudad"].strip()

            if not ciudad or not id_ciudad:
                raise ValueError(
                    "El catalogo contiene ciudades sin identificar."
                )

            if ciudad in ciudades or id_ciudad in identificadores:
                raise ValueError(
                    f"Ciudad o identificador duplicado: {ciudad}"
                )

            if id_ciudad != nombre_archivo(ciudad):
                raise ValueError(
                    f"Identificador incorrecto para {ciudad}"
                )

            latitud = float(fila["latitud"])
            longitud = float(fila["longitud"])

            if not (-90 <= latitud <= 90):
                raise ValueError(
                    f"Latitud invalida para {ciudad}"
                )

            if not (-180 <= longitud <= 180):
                raise ValueError(
                    f"Longitud invalida para {ciudad}"
                )

            ciudades[ciudad] = (latitud, longitud)
            identificadores.add(id_ciudad)

    if not ciudades:
        raise ValueError("El catalogo de ciudades esta vacio.")

    return ciudades


CIUDADES: dict[str, tuple[float, float]] = cargar_ciudades()


# ==========================================
# 2. CONFIGURACION DE DIRECTORIOS
# ==========================================

def obtener_data_dir() -> Path:
    """Devuelve el directorio donde se almacenan los datos.

    - Si existe DATA_DIR, utiliza esa ruta.
    - Si no existe, utiliza la carpeta data/
      ubicada en la raiz del proyecto.

    Permite ejecutar el pipeline tanto localmente
    como dentro de Docker.
    """
    directorio_por_defecto = (
        Path(__file__).resolve().parent.parent / "data"
    )

    data_dir = os.getenv(
        "DATA_DIR",
        str(directorio_por_defecto)
    )

    return Path(data_dir).expanduser().resolve()