{{ config(materialized='table') }}

WITH fechas AS (

    {{
        dbt_utils.date_spine(
            datepart="day",
            start_date="cast('2026-01-01' as date)",
            end_date="cast('2028-01-01' as date)"
        )
    }}

),

calendario AS (

    SELECT
        CAST(TO_CHAR(date_day, 'YYYYMMDD') AS INTEGER) AS id_fecha,
        CAST(date_day AS DATE) AS fecha,

        EXTRACT(DAY FROM date_day) AS dia,
        EXTRACT(MONTH FROM date_day) AS mes,
        EXTRACT(YEAR FROM date_day) AS anio,

        CASE
            WHEN EXTRACT(DOW FROM date_day) IN (0, 6)
                THEN TRUE
            ELSE FALSE
        END AS es_fin_de_semana,

        CASE
            WHEN EXTRACT(MONTH FROM date_day) IN (12, 1, 2)
                THEN 'Verano'
            WHEN EXTRACT(MONTH FROM date_day) IN (3, 4, 5)
                THEN 'Otoño'
            WHEN EXTRACT(MONTH FROM date_day) IN (6, 7, 8)
                THEN 'Invierno'
            ELSE 'Primavera'
        END AS estacion

    FROM fechas

)

SELECT *
FROM calendario