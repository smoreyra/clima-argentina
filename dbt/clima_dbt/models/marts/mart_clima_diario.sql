{{ config(materialized='table') }}

SELECT
    c.ciudad,
    d.fecha,
    c.provincia,
    c.region,
    d.estacion,

    ROUND(AVG(f.temperatura_c)::NUMERIC, 2)
        AS temperatura_promedio,

    MAX(f.temperatura_c)
        AS temperatura_maxima,

    MIN(f.temperatura_c)
        AS temperatura_minima,

    ROUND(AVG(f.humedad_pct)::NUMERIC, 2)
        AS humedad_promedio,

    SUM(f.precipitacion_mm)
        AS precipitacion_total,

    ROUND(AVG(f.viento_kmh)::NUMERIC, 2)
        AS velocidad_viento_promedio,

    COUNT(*)
        AS cantidad_mediciones

FROM {{ ref('fct_clima_horario') }} AS f

INNER JOIN {{ ref('dim_ciudad') }} AS c
    ON f.id_ciudad = c.id_ciudad

INNER JOIN {{ ref('dim_fecha') }} AS d
    ON f.id_fecha = d.id_fecha

GROUP BY
    c.ciudad,
    d.fecha,
    c.provincia,
    c.region,
    d.estacion