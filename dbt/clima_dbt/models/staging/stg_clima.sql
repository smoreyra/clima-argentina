{{ config(materialized='view') }}

WITH fuente AS (

    SELECT
        TRIM(ciudad) AS ciudad,
        CAST(fecha_hora AS TIMESTAMP) AS fecha_hora,

        CAST(temperatura AS FLOAT) AS temperatura_c,
        CAST(humedad AS FLOAT) AS humedad_pct,
        CAST(precipitacion AS FLOAT) AS precipitacion_mm,
        CAST(velocidad_viento AS FLOAT) AS viento_kmh

    FROM {{ source('raw', 'clima_raw') }}

),

normalizado AS (

    SELECT
        c.id_ciudad,
        f.ciudad,
        f.fecha_hora,

        CAST(f.fecha_hora AS DATE) AS fecha,
        EXTRACT(HOUR FROM f.fecha_hora) AS hora,

        f.temperatura_c,
        f.humedad_pct,
        f.precipitacion_mm,
        f.viento_kmh

    FROM fuente AS f

    LEFT JOIN {{ ref('ciudades') }} AS c
        ON f.ciudad = TRIM(c.ciudad)

)

SELECT *
FROM normalizado