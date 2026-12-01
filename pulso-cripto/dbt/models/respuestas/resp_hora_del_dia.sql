{{ config(schema='gold') }}
-- P3. ¿Cuál es la mejor y la peor hora del día (hora de Lima)?
-- Por hora: retorno medio, % de horas en alza y volatilidad media (movimiento absoluto). Todas las monedas juntas.
with r as (
    select
        hour(hora_lima) as hora_del_dia_lima,
        retorno_log
    from {{ ref('int_retornos_hora') }}
    where retorno_log is not null
),

por_hora as (
    select
        hora_del_dia_lima,
        count(*) as observaciones,
        round(avg(retorno_log) * 100, 4) as retorno_medio_pct,
        round(avg(case when retorno_log > 0 then 1.0 else 0.0 end) * 100, 1) as pct_horas_en_alza,
        round(avg(abs(retorno_log)) * 100, 4) as movimiento_medio_pct
    from r
    group by hora_del_dia_lima
)

select
    *,
    rank() over (order by retorno_medio_pct desc) as puesto_mejor,
    rank() over (order by retorno_medio_pct asc) as puesto_peor
from por_hora
