{{ config(schema='gold') }}
-- P5. ¿Las demás monedas se mueven con Bitcoin?
-- Correlación del retorno horario de cada moneda con el de Bitcoin en la misma hora.
with bitcoin as (
    select hora_utc, retorno_log as retorno_btc
    from {{ ref('int_retornos_hora') }}
    where moneda_id = 'bitcoin' and retorno_log is not null
)

select
    r.moneda_id,
    count(*) as horas,
    round(corr(r.retorno_log, b.retorno_btc), 3) as corr_con_bitcoin,
    case
        when corr(r.retorno_log, b.retorno_btc) >= 0.7 then 'se mueve con Bitcoin'
        when corr(r.retorno_log, b.retorno_btc) >= 0.3 then 'se mueve en parte'
        else 'va por su cuenta'
    end as lectura
from {{ ref('int_retornos_hora') }} r
inner join bitcoin b on r.hora_utc = b.hora_utc
where r.moneda_id <> 'bitcoin'
  and r.retorno_log is not null
group by r.moneda_id
having count(*) >= 48
