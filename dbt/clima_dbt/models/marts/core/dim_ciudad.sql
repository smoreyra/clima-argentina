{{ config(materialized='table') }}

SELECT
    id_ciudad,
    ciudad,
    provincia,
    region,
    latitud,
    longitud
FROM {{ ref('ciudades') }}