# 🌤️ Clima Argentina

### Pipeline de Data Engineering con Apache Airflow, Amazon Redshift y dbt

[![CI](https://github.com/smoreyra/clima-argentina/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/smoreyra/clima-argentina/actions/workflows/tests.yml)

Trabajo Práctico de **Data Engineering Applications del ITBA**, desarrollado por **Solange Micaela Moreyra Maida**.

Clima Argentina extrae datos meteorológicos históricos de Open-Meteo para cinco ciudades, valida su calidad, los guarda en Parquet, los carga de manera idempotente en Amazon Redshift y los transforma con dbt en un **esquema estrella** y dos marts analíticos. Airflow 3.1.0 orquesta las tareas y Docker Compose reproduce el entorno. Redshift es externo a Docker.

## 1. Arquitectura y decisiones

```text
Open-Meteo Archive → Python → Parquet → Redshift: clima_raw
                                             │
                                             ▼
                                         stg_clima ──────► fct_clima_horario
ciudades.csv (seed) ──────► dim_ciudad ───────────────────────┤
dbt_utils.date_spine ─────► dim_fecha ────────────────────────┤
                                                              ├──► mart_clima_diario
                                                              └──► mart_clima_mensual_region
```

- **Airflow 3.1.0 y TaskFlow:** DAG `clima_argentina`, tareas `procesar_clima`, `cargar_redshift` y `ejecutar_dbt`; ejecución diaria a las 12:00 de Argentina, reprocesamiento manual mediante `fecha` y retraso configurable `CLIMA_DIAS_RETRASO` (1–30, predeterminado 1).
- **dbt como servicio independiente:** Airflow invoca por HTTP al servicio Flask en Docker; `dbt deps` se ejecuta al iniciar el servicio, antes de Flask, para instalar `dbt_utils` incluso en un clon nuevo. Se mantuvo esta arquitectura por estar implementada y validada. Como alternativa más simple, dbt podría ejecutarse directamente desde Airflow mediante `BashOperator` con un entorno virtual dedicado, o utilizando Cosmos (`DbtTaskGroup`), lo que permitiría integrar la ejecución de los modelos en la interfaz de Airflow y eliminar el servicio Flask.
- **INSERT en vez de COPY:** suficiente para unas 120 filas por día. S3 + `COPY ... FORMAT AS PARQUET` es una mejora futura para mayor volumen.
- **Sin Spark:** pandas y SQL son adecuados al volumen actual; Spark agregaría complejidad operativa.
- **Seguridad:** `.env` excluido de Git; `.env.example` como plantilla; `profiles.yml` usa `env_var()`; CI ejecuta Gitleaks.

## 2. Fuente y calidad

Ciudades: Buenos Aires, Córdoba, Rosario, Mendoza y Bariloche. **La fuente única del catálogo** es `dbt/clima_dbt/seeds/ciudades.csv`; `src/config.py` lo lee y valida claves (`buenos_aires`, `cordoba`, etc.), duplicados y coordenadas. El test `tests/test_ciudades_seed.py` comprueba su consistencia.

Se extraen por hora temperatura, humedad relativa, precipitación y velocidad del viento. `src/validators.py` exige columnas, fechas, rangos, ausencia de nulos y duplicados, y **24 horas por ciudad**, equivalentes a **120 mediciones por día**. Primero se validan todas las ciudades y luego se escriben los Parquet; no se garantiza publicación atómica ante fallas de disco.

## 3. Modelado dimensional en dbt

### Diagrama del esquema estrella

```mermaid
erDiagram
    DIM_CIUDAD ||--o{ FCT_CLIMA_HORARIO : "id_ciudad"
    DIM_FECHA ||--o{ FCT_CLIMA_HORARIO : "id_fecha"
    DIM_CIUDAD {
      varchar id_ciudad PK
      varchar ciudad
      varchar provincia
      varchar region
      decimal latitud
      decimal longitud
    }
    DIM_FECHA {
      int id_fecha PK
      date fecha
      int dia
      int mes
      int anio
      boolean es_fin_de_semana
      varchar estacion
    }
    FCT_CLIMA_HORARIO {
      varchar id_ciudad FK
      int id_fecha FK
      timestamp fecha_hora
      int hora
      float temperatura_c
      float humedad_pct
      float precipitacion_mm
      float viento_kmh
    }
```

`stg_clima` es una vista de normalización que obtiene `id_ciudad` desde `ref('ciudades')`, tipa campos y expone métricas con unidades. El hecho preserva las mediciones de staging **sin INNER JOIN que descarte filas**; los tests `relationships` verifican correspondencia con las dimensiones.

| Modelo | Materialización | Granularidad | Propósito |
|---|---|---|---|
| `ciudades` | Seed | Una fila por ciudad | Catálogo común con provincia, región y coordenadas |
| `stg_clima` | Vista | Una fila por ciudad y hora | Tipos, normalización y unidades |
| `dim_ciudad` | Tabla | Una fila por `id_ciudad` | Atributos geográficos |
| `dim_fecha` | Tabla | Una fila por día de 2026–2027 | Día, mes, año, fin de semana y estación del hemisferio sur |
| `fct_clima_horario` | Tabla | Una fila por `id_ciudad` y `fecha_hora` | Métricas horarias y claves dimensionales |
| `mart_clima_diario` | Tabla | Una fila por ciudad y fecha | Temperaturas, humedad, precipitación, viento, cantidad de mediciones, provincia, región y estación |
| `mart_clima_mensual_region` | Tabla | Una fila por región, año y mes | Indicadores mensuales, días lluviosos y días con datos |

**Estaciones del hemisferio sur:** verano (diciembre–febrero), otoño (marzo–mayo), invierno (junio–agosto) y primavera (septiembre–noviembre).

### Preguntas de negocio

- **Mart diario:** ¿qué ciudad tuvo mayor precipitación o temperatura máxima en una fecha? ¿Cómo se comparan ciudades de una provincia o región? ¿Qué cambia por estación?
- **Mart mensual regional:** ¿qué región tuvo más lluvia o mayor temperatura promedio en un mes? ¿Cuántos días lluviosos hubo? ¿Cuántos días aportaron datos?

**Definición de día lluvioso:** fecha en la que al menos una ciudad de la región acumula **≥ 1 mm de precipitación en el día**. Una fecha cuenta una sola vez por región. `dias_con_datos` cuenta fechas distintas con mediciones y **no implica un mes completo**. La precipitación regional es la suma de las mediciones de las ciudades incluidas, no una estimación de toda la superficie regional.

### Tests del modelo

Se usan `unique`, `not_null`, `relationships`, `accepted_values`, `dbt_utils.unique_combination_of_columns` para (`id_ciudad`, `fecha_hora`) en el hecho y (`region`, `anio`, `mes`) en el mart mensual, además de un test SQL de consistencia (`dias_con_lluvia <= dias_con_datos`, cantidades positivas). Los modelos y sus tests se validaron mediante `dbt build` en el entorno de desarrollo. Los tests verifican integridad, no sustituyen la validación del contenido meteorológico.

## 4. Inicio rápido

Requisitos: Git, Docker Desktop/Compose, Internet, puerto 8080 disponible y acceso autorizado a Redshift (esquema existente y permisos).

```powershell
git clone https://github.com/smoreyra/clima-argentina.git
cd clima-argentina
Copy-Item .env.example .env
# Completar .env localmente, sin subirlo a Git
docker compose up -d --build
docker compose ps -a
```

`airflow-init` y `redshift-init` deben finalizar con `Exited (0)`; PostgreSQL debe estar saludable y Airflow/dbt activos. `redshift-init` crea o verifica `clima_raw` con `CREATE TABLE IF NOT EXISTS`. Airflow: [http://localhost:8080](http://localhost:8080).

> Las variables ya definidas en PowerShell/Git Bash pueden prevalecer sobre `.env` y causar errores de autenticación en Redshift. No muestres contraseñas ni ejecutes `docker compose down -v` para corregirlas.

Guía detallada: [Instalación](docs/instalacion.md). Errores conocidos: [Troubleshooting](docs/troubleshooting.md).

## 5. Validación y operación

```powershell
# Calidad Python
python -m pip install -r requirements-dev.txt
python -m pytest tests/ -v
python -m ruff check src tests airflow/dags dbt/dbt_service.py
python -m mypy src dbt/dbt_service.py airflow/dags/clima_argentina_dag.py tests --config-file mypy.ini

# dbt: deps antes de parse/build
docker compose exec dbt dbt deps --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
docker compose exec dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
docker compose exec dbt dbt build --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt

# Verificación de Redshift desde consola
docker compose exec airflow-scheduler python -m src.redshift_utils probar-conexion
docker compose exec airflow-scheduler python -m src.redshift_utils validar-carga
docker compose exec airflow-scheduler python -m src.redshift_utils verificar-mart
```

`dbt build` crea o reemplaza modelos en el esquema configurado: usar solo un entorno autorizado. GitHub Actions (`.github/workflows/tests.yml`) ejecuta Ruff, mypy, pytest, **dbt deps**, dbt parse y Gitleaks en pushes/PR hacia `dev` y `main`.

### Validación final de dbt

El 24/12/2026 se ejecutó `dbt build` utilizando dbt 1.11.2 y el adaptador Redshift 1.11.2.

Resultados:
- 6 modelos construidos correctamente.
- 48 tests de datos aprobados.
- 1 seed cargado correctamente (5 ciudades).

Resultado final:
```text
18:36:50  Completed successfully
18:36:50  Done. PASS=55 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=55
```

La ejecución finalizó correctamente, sin errores ni advertencias.

### Evidencia de carga e idempotencia

La estrategia transaccional reemplaza los registros de una fecha con `DELETE + INSERT`, `COMMIT` y `ROLLBACK` ante fallas. La prueba histórica del 12/12/2026 mantuvo 240 registros totales y cero duplicados tras reprocesar. El 17/12 se verificaron en el mart cinco filas para el **día meteorológico 15/12/2026**, con 24 mediciones por ciudad; la fecha meteorológica y la fecha de verificación son distintas.

Se realizó un backfill controlado del **01/10 al 07/10/2026**: siete fechas con 120 mediciones por día, cinco ciudades y cero duplicados; luego `dbt build` reconstruyó los modelos y el mart mensual reflejó siete días con datos en octubre. **No representa el mes completo**. Los modelos se reconstruyeron y sus tests finalizaron correctamente tras las correcciones de modelado.

## 6. Extras implementados

Los siguientes extras se presentan con los **puntos establecidos por la consigna** y los archivos que evidencian su implementación. Su reconocimiento depende de la evaluación docente.

| Bloque | Extra | Puntos | Evidencia |
|---|---|---:|---|
| Modelado y datos | Esquema estrella | +3 | `models/marts/core/fct_clima_horario.sql`, `dim_ciudad.sql`, `dim_fecha.sql`, tests de claves. Diagrama y granularidad: ver [sección 3](#3-modelado-dimensional-en-dbt) |
| Modelado y datos | ELT en capas | +3 | `sql/create_tables.sql`, `models/staging/stg_clima.sql`, `models/marts/` |
| Modelado y datos | Data marts | +2 | `models/marts/mart_clima_diario.sql`, `mart_clima_mensual_region.sql` |
| Calidad y operación | dbt o framework de calidad | +5 | `dbt/clima_dbt/`, modelos, YAML y tests ejecutados con `dbt build` |
| Calidad y operación | Checks de calidad propios | +2 | `src/validators.py`, controles de completitud, nulos, rangos y duplicados |
| Calidad y operación | Airflow Variables | +2 | `CLIMA_DIAS_RETRASO`, `src/fechas.py`, DAG `clima_argentina` |
| Ingeniería de software | Múltiples PRs | +2 | Historial de Pull Requests con descripción y CI en GitHub |
| Ingeniería de software | Docstrings | +2 | Docstrings en `src/` y `tests/`; reglas Ruff en CI |
| Ingeniería de software | Makefile | +1 | `Makefile` (`make test`, `make lint`, `make check`, `make up`) |
| Ingeniería de software | Linting en CI | +1 | `.github/workflows/tests.yml`, paso Ruff |
| Ingeniería de software | Typing | +1 | Type Hints en `src/`, `mypy.ini`, mypy en CI |
| Ingeniería de software | Secret scanning | +1 | Gitleaks en `.github/workflows/tests.yml` |

Los extras se documentan por separado de los requisitos mínimos. No se incluyen como implementados SCD2, alertas por Slack/correo, segunda API o tests end-to-end contra una base aislada.

## 7. Limitaciones y mejoras futuras

- `dim_fecha` utiliza un calendario fijo de 2026–2027. Para procesar otros años hay que ampliar o parametrizar el rango y reconstruir la dimensión.
- El mart mensual refleja solo los días cargados; para análisis estacionales representativos se necesita más histórico.
- La carga actual usa `executemany`; para mayores volúmenes evaluar S3 + COPY.
- Evaluar freshness usando una marca real de ingestión distinta de `fecha_hora` meteorológica.
- Alertas por correo/Slack, más pruebas de integración y seguridad de producción.
- **Optimización de Redshift:** evaluar `SORTKEY(fecha_hora)` para mejorar las consultas por rangos de fechas y las operaciones de carga, junto con `DISTSTYLE AUTO` para permitir que Redshift administre automáticamente la distribución de datos. También se propone evaluar materializaciones incrementales en dbt para evitar reconstruir todos los modelos en cada ejecución.
- El entorno depende de credenciales y conectividad autorizadas a Redshift; la guía de instalación describe cómo inicializarlo y verificarlo.
- El catálogo `ciudades.csv` incluye provincia, región y coordenadas geográficas, pero no altitud. Como mejora futura, se propone incorporar `altitud_m` utilizando el campo `elevation` de Open-Meteo, validando los valores para cada ciudad antes de actualizar el seed y la dimensión `dim_ciudad`.
- Actualmente, el renombrado de columnas meteorológicas al español se realiza durante la carga a Redshift. Como mejora futura, se propone trasladar esta transformación a `transformar_clima` en `src/extract.py`, para unificar el esquema de los archivos Parquet y la tabla de destino, y facilitar las pruebas de transformación.

## 8. Video de defensa

[🎬 Ver video de defensa de Clima Argentina](https://youtu.be/XPunOW_1YX8)


## Autora

**Solange Micaela Moreyra Maida**
Trabajo Práctico de Data Engineering Applications · Instituto Tecnológico de Buenos Aires (ITBA)
