{{ config(materialized='table') }}

WITH mediciones AS (

    SELECT
        s.id_ciudad,
        CAST(TO_CHAR(s.fecha, 'YYYYMMDD') AS INTEGER) AS id_fecha,
        s.fecha_hora,
        s.hora,

        s.temperatura_c,
        s.humedad_pct,
        s.precipitacion_mm,
        s.viento_kmh

    FROM {{ ref('stg_clima') }} AS s

),

hechos AS (

    SELECT
        m.id_ciudad,
        m.id_fecha,
        m.fecha_hora,
        m.hora,

        m.temperatura_c,
        m.humedad_pct,
        m.precipitacion_mm,
        m.viento_kmh

    FROM mediciones AS m

    INNER JOIN {{ ref('dim_ciudad') }} AS c
        ON m.id_ciudad = c.id_ciudad

    INNER JOIN {{ ref('dim_fecha') }} AS f
        ON m.id_fecha = f.id_fecha

)

SELECT *
FROM hechos