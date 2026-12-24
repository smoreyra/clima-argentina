{{ config(materialized='table') }}

WITH mediciones AS (

    SELECT
        c.region,
        d.anio,
        d.mes,
        d.estacion,
        d.fecha,
        f.temperatura_c,
        f.precipitacion_mm

    FROM {{ ref('fct_clima_horario') }} AS f

    INNER JOIN {{ ref('dim_ciudad') }} AS c
        ON f.id_ciudad = c.id_ciudad

    INNER JOIN {{ ref('dim_fecha') }} AS d
        ON f.id_fecha = d.id_fecha

),

resumen AS (

    SELECT
        region,
        anio,
        mes,
        estacion,

        ROUND(AVG(temperatura_c)::NUMERIC, 2)
            AS temperatura_promedio,

        SUM(precipitacion_mm)
            AS precipitacion_total,

        COUNT(DISTINCT CASE
            WHEN precipitacion_mm > 0 THEN fecha
        END) AS dias_con_lluvia,

        COUNT(DISTINCT fecha)
            AS dias_con_datos,

        COUNT(*)
            AS cantidad_mediciones

    FROM mediciones

    GROUP BY
        region,
        anio,
        mes,
        estacion

)

SELECT *
FROM resumen