{{ config(schema='gold') }}
-- P1. ¿Qué moneda fue la más volátil cada semana?
-- Volatilidad = desviación estándar del retorno logarítmico horario, en %. Grano: moneda + semana (Lima).
with r as (
    select
        moneda_id,
        cast(date_trunc('week', hora_lima) as date) as semana_lima,
        retorno_log
    from {{ ref('int_retornos_hora') }}
    where retorno_log is not null
),

por_semana as (
    select
        moneda_id,
        semana_lima,
        count(*) as horas_medidas,
        round(stddev_samp(retorno_log) * 100, 4) as volatilidad_horaria_pct,
        round((exp(sum(retorno_log)) - 1) * 100, 2) as variacion_semana_pct
    from r
    group by moneda_id, semana_lima
    having count(*) >= 24   -- al menos un día de datos para que la cifra signifique algo
)

select
    p.*,
    rank() over (partition by semana_lima order by volatilidad_horaria_pct desc) as puesto_volatilidad
from por_semana p
