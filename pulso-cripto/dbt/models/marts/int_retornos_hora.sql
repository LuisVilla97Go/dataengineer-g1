{{ config(materialized='view', schema='gold') }}
-- Retorno logarítmico hora a hora por moneda, solo entre horas consecutivas: si falta una hora,
-- el retorno de la siguiente queda nulo (no se compara 14:00 con 17:00 como si fuera una hora).
with base as (
    select
        moneda_id,
        hora_utc,
        hora_lima,
        precio_usd,
        volumen_24h_usd,
        lag(hora_utc) over (partition by moneda_id order by hora_utc) as hora_anterior,
        lag(precio_usd) over (partition by moneda_id order by hora_utc) as precio_anterior,
        lag(volumen_24h_usd) over (partition by moneda_id order by hora_utc) as volumen_anterior
    from {{ ref('fct_precio_hora') }}
)

select
    moneda_id,
    hora_utc,
    hora_lima,
    precio_usd,
    volumen_24h_usd,
    case
        when hora_anterior = hora_utc - interval '1' hour and precio_anterior > 0
        then ln(precio_usd / precio_anterior)
    end as retorno_log,
    case
        when hora_anterior = hora_utc - interval '1' hour and volumen_anterior > 0 and volumen_24h_usd > 0
        then ln(volumen_24h_usd / volumen_anterior)
    end as cambio_log_volumen
from base
