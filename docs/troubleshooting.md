# Solución de problemas - Clima Argentina

Errores frecuentes y comprobaciones seguras para el pipeline de Airflow 3.1, Redshift y dbt.

## 1. Docker Desktop no responde o Compose falla

```powershell
docker info
docker compose config --quiet
docker compose ps -a
docker compose logs --tail=100
```

Verificar Docker Engine, puerto 8080 y variables requeridas. `airflow-init` y `redshift-init` deben finalizar con `Exited (0)`; no deben permanecer `Up`.

## 2. `redshift-init`: password authentication failed

Un error `redshift_connector.error.InterfaceError` con código `28000` puede deberse a variables antiguas de la terminal que prevalecen sobre `.env`.

**PowerShell:**

```powershell
Remove-Item Env:REDSHIFT_USER -ErrorAction SilentlyContinue
Remove-Item Env:REDSHIFT_PASSWORD -ErrorAction SilentlyContinue
docker compose up -d --force-recreate
docker compose ps -a
```

**Git Bash:** `unset REDSHIFT_USER REDSHIFT_PASSWORD` y luego `docker compose up -d --force-recreate`. No mostrar valores de contraseña. Si persiste, revisar host, usuario, base, esquema, VPN y permisos con el administrador autorizado.

## 3. PostgreSQL rechaza la contraseña

`POSTGRES_PASSWORD` inicializa una base nueva, pero **no cambia** la contraseña almacenada en un volumen existente. Verificar:

```powershell
docker compose exec airflow-scheduler airflow db check
```

Mantener la contraseña anterior o rotarla dentro de PostgreSQL; sincronizar `.env` y recrear servicios cuando corresponda. **No ejecutar `docker compose down -v` para resolver autenticación.**

## 4. Airflow no responde, no encuentra DAG o falla la variable

```powershell
docker compose logs airflow-api-server --tail=100
docker compose exec airflow-dag-processor airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow variables get CLIMA_DIAS_RETRASO
```

Si la UI de Variables devuelve HTTP 500 pero CLI lee `CLIMA_DIAS_RETRASO`, revisar logs del API server. En Airflow 3.1 se observó una validación Pydantic de `VariableCollectionResponse` cuando `val=None`; no asumir que la variable desapareció solo por el error de interfaz. Si realmente falta, configurarla en el entorno autorizado:

```powershell
docker compose exec airflow-scheduler airflow variables set CLIMA_DIAS_RETRASO 1
```

## 5. Fecha manual inválida o Open-Meteo incompleto

El parámetro `fecha` debe usar `AAAA-MM-DD`, por ejemplo `2026-12-12`, no `12/12/2026`. Los datos deben tener 24 horas por ciudad, sin nulos, duplicados ni rangos inválidos. Si Archive todavía no publicó un día completo, no rellenar artificialmente: esperar, cambiar temporalmente el retraso D-1 a D-2 o reprocesar una fecha histórica. Ejecutar:

```powershell
python -m pytest tests/test_fechas.py -v
```

## 6. `ModuleNotFoundError` o imports de Airflow en VS Code

Ejecutar desde la raíz con `python -m ...`. Airflow usa `PYTHONPATH=/opt/airflow` dentro de Docker; Pylance en Windows puede no resolver `airflow.sdk` sin Airflow local. No confundir una advertencia del editor con un fallo del DAG. Para ver import errors reales usar `airflow dags list-import-errors` en el contenedor.

## 7. dbt no encuentra `dbt_utils` o falla al iniciar

El proyecto tiene `packages.yml` y fija `dbt_utils` 1.3.3. El contenedor **debe ejecutar `dbt deps` antes de Flask**; GitHub Actions debe ejecutarlo antes de `dbt parse`.

```powershell
docker compose logs dbt --tail=100
docker compose exec dbt dbt deps --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
docker compose exec dbt dbt parse --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

Si el registro de paquetes no está accesible, revisar conectividad. No asumir que una carpeta `dbt_packages/` conservada por el volumen estará presente en un clon nuevo. La advertencia de versión más reciente no obliga a cambiar la versión fijada.

## 8. dbt HTTP 500, 401, 409 o 504

- **500:** revisar logs de dbt y SQL. Un error histórico de parseo parcial (`KeyError: dbt_redshift://macros/relations.sql`) se mitigó con `--no-partial-parse`.
- **401:** comprobar que `DBT_SERVICE_TOKEN` coincida en Airflow y dbt, sin imprimirlo.
- **409:** existe una ejecución dbt en curso; esperar, no disparar otra.
- **504:** revisar timeouts, conectividad Redshift y duración del build.

```powershell
docker compose logs dbt --tail=100
```

El servidor integrado de Flask advierte que es de desarrollo: no es una falla de ejecución, pero no equivale a una configuración productiva.

## 9. Tests de dbt o relaciones fallan

- `stg_clima` obtiene `id_ciudad` mediante LEFT JOIN con el seed `ciudades`; si falta una ciudad, `id_ciudad` queda nulo y debe fallar el test.
- `fct_clima_horario` no usa INNER JOIN para filtrar registros: `relationships` debe detectar claves ausentes en dimensiones.
- `dim_fecha` cubre 2026–2027; fechas fuera del rango pueden fallar el test de relación. Ampliar el calendario antes de cargar otros años.
- La unicidad del hecho se valida con (`id_ciudad`, `fecha_hora`); la del mart mensual con (`region`, `anio`, `mes`).
- El test mensual comprueba `dias_con_lluvia <= dias_con_datos` y conteos positivos. Días lluviosos significa **≥ 1 mm acumulado por ciudad y día**, no cualquier hora con lluvia.

```powershell
docker compose exec dbt dbt build --no-partial-parse --project-dir /app/clima_dbt --profiles-dir /app/clima_dbt
```

`dbt build` modifica modelos en Redshift; ejecutar solo en el esquema autorizado.

## 10. Ruff, mypy, pytest y dependencias

```powershell
python -m pytest tests/ -v
python -m ruff check src tests airflow/dags dbt/dbt_service.py
python -m ruff check src/config.py --select I001 --diff
python -m mypy src dbt/dbt_service.py airflow/dags/clima_argentina_dag.py tests --config-file mypy.ini
```

`I001` indica imports sin el orden/formato requerido; `--diff` **no modifica** archivos. En Windows, ejecutar pytest limitado a `tests/` evita recorrer logs de Airflow. Si CI dice `No module named pytest`, instalar `requirements-dev.txt`. Un conflicto histórico de dependencias se resolvió fijando `redshift_connector==2.1.8` en vez de 2.2.0 con dbt-redshift 1.11.2.

## 11. GNU Make en Windows

`make` puede no estar instalado. Usar comandos directos o validar `make help` desde un contenedor temporal; eso no garantiza que todas las tareas del Makefile corran dentro de Alpine.

## 12. Validación de carga e idempotencia

```powershell
docker compose exec airflow-scheduler python -m src.redshift_utils probar-conexion
docker compose exec airflow-scheduler python -m src.redshift_utils validar-carga
docker compose exec airflow-scheduler python -m src.redshift_utils verificar-mart
```

Los conteos totales cambian a medida que se cargan fechas: no usar `240`, `600` o `960` como valores actuales permanentes. Verificar **por fecha y ciudad**. La prueba de octubre del 01/10 al 07/10/2026 tuvo 120 registros por día, cinco ciudades y cero duplicados. No iniciar cargas concurrentes sobre la misma fecha.

## 13. Recomendaciones generales

Antes de reintentar: leer logs de la tarea fallida, confirmar fecha, verificar servicios y esquema de Redshift, y evitar ejecuciones simultáneas. No publicar `.env`, tokens ni logs sensibles. No eliminar volúmenes ni tablas sin evaluar el impacto.