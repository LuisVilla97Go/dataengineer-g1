{{ config(schema='gold') }}
-- P2. ¿El volumen anticipa los cambios de precio?
-- Correlación entre el cambio de volumen en la hora t y el movimiento absoluto del precio en t+1.
-- Se compara con la de la misma hora: si la de t+1 es mucho menor, el volumen acompaña, no anticipa.
with r as (
    select
        moneda_id,
        hora_utc,
        cambio_log_volumen,
        abs(retorno_log) as movimiento,
        lead(abs(retorno_log)) over (partition by moneda_id order by hora_utc) as movimiento_siguiente,
        lead(hora_utc) over (partition by moneda_id order by hora_utc) as hora_siguiente
    from {{ ref('int_retornos_hora') }}
)

select
    moneda_id,
    count(*) as pares,
    round(corr(cambio_log_volumen, movimiento_siguiente), 3) as corr_volumen_t_vs_precio_t1,
    round(corr(cambio_log_volumen, movimiento), 3) as corr_volumen_t_vs_precio_t,
    case
        when corr(cambio_log_volumen, movimiento_siguiente) >= 0.3 then 'anticipa (moderado o fuerte)'
        when corr(cambio_log_volumen, movimiento_siguiente) >= 0.1 then 'anticipa poco'
        else 'no anticipa'
    end as lectura
from r
where cambio_log_volumen is not null
  and movimiento_siguiente is not null
  and hora_siguiente = hora_utc + interval '1' hour
group by moneda_id
having count(*) >= 48
