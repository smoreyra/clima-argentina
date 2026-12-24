SELECT *
FROM {{ ref('mart_clima_mensual_region') }}
WHERE
    dias_con_lluvia > dias_con_datos
    OR dias_con_datos <= 0
    OR cantidad_mediciones <= 0
    OR dias_con_lluvia < 0