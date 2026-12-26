{{ config(materialized='table') }}

SELECT
    id_ciudad,

    CAST(TO_CHAR(fecha, 'YYYYMMDD') AS INTEGER) AS id_fecha,

    fecha_hora,
    hora,

    temperatura_c,
    humedad_pct,
    precipitacion_mm,
    viento_kmh

FROM {{ ref('stg_clima') }}