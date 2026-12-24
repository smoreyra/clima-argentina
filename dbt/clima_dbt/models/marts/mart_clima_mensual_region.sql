{{ config(materialized='table') }}

WITH mediciones AS (

    SELECT
        f.id_ciudad,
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

-- Primero calculamos la precipitacion diaria por ciudad.
resumen_ciudad_dia AS (

    SELECT
        id_ciudad,
        region,
        anio,
        mes,
        estacion,
        fecha,

        SUM(temperatura_c) AS suma_temperatura,
        COUNT(*) AS cantidad_mediciones,

        SUM(precipitacion_mm) AS precipitacion_diaria

    FROM mediciones

    GROUP BY
        id_ciudad,
        region,
        anio,
        mes,
        estacion,
        fecha

),

-- Despues agregamos los resultados por region y mes.
resumen_mensual AS (

    SELECT
        region,
        anio,
        mes,
        estacion,

        ROUND(
            (
                SUM(suma_temperatura)
                / NULLIF(SUM(cantidad_mediciones), 0)
            )::NUMERIC,
            2
        ) AS temperatura_promedio,

        SUM(precipitacion_diaria)
            AS precipitacion_total,

        COUNT(DISTINCT CASE
            WHEN precipitacion_diaria >= 1 THEN fecha
        END) AS dias_con_lluvia,

        COUNT(DISTINCT fecha)
            AS dias_con_datos,

        SUM(cantidad_mediciones)
            AS cantidad_mediciones

    FROM resumen_ciudad_dia

    GROUP BY
        region,
        anio,
        mes,
        estacion

)

SELECT *
FROM resumen_mensual