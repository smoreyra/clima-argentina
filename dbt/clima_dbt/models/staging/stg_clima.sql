{{ config(materialized='view') }}

WITH fuente AS (

    SELECT
        TRIM(ciudad) AS ciudad,
        CAST(fecha_hora AS TIMESTAMP) AS fecha_hora,
        CAST(temperatura AS FLOAT) AS temperatura,
        CAST(humedad AS FLOAT) AS humedad,
        CAST(precipitacion AS FLOAT) AS precipitacion,
        CAST(velocidad_viento AS FLOAT) AS velocidad_viento

    FROM {{ source('raw', 'clima_raw') }}

),

normalizado AS (

    SELECT
        CASE
            WHEN ciudad = 'Buenos Aires' THEN 'buenos_aires'
            WHEN ciudad = 'Córdoba' THEN 'cordoba'
            WHEN ciudad = 'Rosario' THEN 'rosario'
            WHEN ciudad = 'Mendoza' THEN 'mendoza'
            WHEN ciudad = 'Bariloche' THEN 'bariloche'
        END AS id_ciudad,

        ciudad,
        fecha_hora,
        CAST(fecha_hora AS DATE) AS fecha,
        EXTRACT(HOUR FROM fecha_hora) AS hora,

        temperatura,
        humedad,
        precipitacion,
        velocidad_viento,

        temperatura AS temperatura_c,
        humedad AS humedad_pct,
        precipitacion AS precipitacion_mm,
        velocidad_viento AS viento_kmh

    FROM fuente

)

SELECT *
FROM normalizado