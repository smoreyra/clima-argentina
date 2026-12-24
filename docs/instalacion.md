# Guía de instalación - Clima Argentina

Guía de instalación y ejecución del TP de Data Engineering Applications (ITBA). Redshift es externo a Docker Compose.

## 1. Requisitos y clonación

- Git, Docker Desktop y Docker Compose, Internet, puerto 8080 libre.
- Credenciales autorizadas y conectividad a Amazon Redshift; el esquema debe existir y el usuario tener permisos.
- Python 3.12 para ejecutar tests locales. Airflow 3.1 y dbt corren en Docker.

```powershell
git clone https://github.com/smoreyra/clima-argentina.git
cd clima-argentina
# Para la entrega final usar main; para desarrollo, dev o la rama de trabajo.
git switch main
```

## 2. Variables y credenciales

```powershell
Copy-Item .env.example .env
```

Completar localmente `AIRFLOW_JWT_SECRET`, `DBT_SERVICE_TOKEN`, `POSTGRES_PASSWORD`, `REDSHIFT_HOST`, `REDSHIFT_PORT`, `REDSHIFT_DATABASE`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD` y `REDSHIFT_SCHEMA`. No publicar `.env`, tokens ni contraseñas; `.env.example` contiene solo marcadores. dbt obtiene credenciales con `env_var()` en `profiles.yml`.

Una contraseña hexadecimal para PostgreSQL puede generarse una sola vez con:

```powershell
python -c "import secrets; print(secrets.token_hex(24))"
```

**Volumen existente:** `POSTGRES_PASSWORD` se aplica al inicializar PostgreSQL; cambiar `.env` no rota la contraseña almacenada. Para rotarla, actualizarla dentro de PostgreSQL de forma controlada. No borrar volúmenes para resolver autenticación.

**Precedencia:** variables de sesión pueden prevalecer sobre `.env`. En PowerShell, si hay credenciales antiguas de Redshift:

```powershell
Remove-Item Env:REDSHIFT_USER -ErrorAction SilentlyContinue
Remove-Item Env:REDSHIFT_PASSWORD -ErrorAction SilentlyContinue
```

En Git Bash: `unset REDSHIFT_USER REDSHIFT_PASSWORD`. Esto solo afecta la terminal actual.

## 3. Iniciar y verificar Docker

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

| Servicio | Estado esperado |
|---|---|
| postgres | Up (healthy) |
| airflow-init | Exited (0) |
| redshift-init | Exited (0) |
| airflow-api-server, airflow-scheduler, airflow-dag-processor | Up |
| dbt | Up |

`redshift-init` ejecuta `src.redshift_utils crear-tablas` y crea/verifica `clima_raw` con `CREATE TABLE IF NOT EXISTS`, sin crear el esquema externo. El servicio dbt ejecuta **`dbt deps` antes de iniciar Flask**, instalando `dbt_utils` 1.3.3 incluso tras un clon nuevo. Requiere conectividad al registro de paquetes.

```powershell
docker compose logs dbt --tail=100
docker compose exec airflow-scheduler airflow db check
```

El servicio dbt debe mostrar instalación de dependencias y luego el servidor Flask iniciado. Si el comando `airflow db check` funciona, Airflow accede a sus metadatos.

## 4. Redshift y dbt

```powershell
docker compose exec airflow-scheduler python -m src.redshift_utils probar-conexion
docker compose exec airflow-scheduler python -m src.redshift_utils validar-carga

docker compose exec dbt dbt debug --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
docker compose exec dbt dbt deps --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
docker compose exec dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
docker compose exec dbt dbt build --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

`dbt parse` no ejecuta SQL ni modifica tablas. `dbt build` sí crea o reemplaza modelos en el esquema configurado. El seed `ciudades.csv` es el catálogo compartido y la tabla de hechos preserva filas de staging, con tests de relaciones hacia las dimensiones.

## 5. Airflow: ejecución y reprocesamiento

Abrir [Airflow local](http://localhost:8080) y seleccionar `clima_argentina`. DAG TaskFlow con tres tareas: `procesar_clima` → `cargar_redshift` → `ejecutar_dbt`. Programado diariamente a las 12:00 hora argentina; `CLIMA_DIAS_RETRASO` predeterminado `1` (D-1), válido de 1 a 30. Para reprocesar manualmente, configurar el parámetro:

```json
{"fecha": "2026-12-12"}
```

Verificaciones CLI:

```powershell
docker compose exec airflow-dag-processor airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow tasks list clima_argentina
docker compose exec airflow-scheduler airflow variables get CLIMA_DIAS_RETRASO
```

No iniciar cargas concurrentes para la misma fecha. El reprocesamiento reemplaza los registros de esa fecha transaccionalmente.

## 6. Tests y CI

```powershell
python -m pip install -r requirements-dev.txt
python -m pytest tests/ -v
python -m ruff check src tests airflow/dags dbt/dbt_service.py
python -m mypy src dbt/dbt_service.py airflow/dags/clima_argentina_dag.py tests --config-file mypy.ini
```

El workflow `.github/workflows/tests.yml` corre Ruff, mypy, pytest, `dbt deps`, `dbt parse` y Gitleaks. El modelo incluye tests de `unique`, `not_null`, `relationships`, `accepted_values`, unicidad compuesta y consistencia del mart mensual. El número de tests puede cambiar al evolucionar el proyecto.

## 7. Backfill y validación

Para una fecha histórica, ejecutar primero extracción y después carga, solo en un esquema autorizado:

```powershell
docker compose exec airflow-scheduler python -m src.extract --fecha 2026-10-01
docker compose exec airflow-scheduler python -m src.load_redshift --fecha 2026-10-01
```

La semana del 01/10 al 07/10/2026 se validó con 120 mediciones diarias, cinco ciudades y cero duplicados. Después ejecutar `dbt build` para actualizar los marts. En el mart mensual, `dias_con_datos` cuenta fechas presentes y no garantiza mes completo; `dias_con_lluvia` usa el umbral de **≥ 1 mm acumulado diario por ciudad**.

## 8. Detener servicios y alcance

```powershell
docker compose down
```

**No usar `docker compose down -v`** salvo eliminación deliberada de volúmenes y sus datos. El proyecto requiere Redshift accesible y credenciales autorizadas. Para problemas frecuentes, consultar [troubleshooting](troubleshooting.md).