{{ config(schema='gold') }}
-- P4. ¿Las monedas estables realmente valen 1 USD?
-- Desvío respecto de 1 USD, en %. "Fuera" = más de 0,1 % de diferencia en esa hora.
select
    moneda_id,
    count(*) as horas,
    round(min(precio_usd), 4) as precio_minimo,
    round(max(precio_usd), 4) as precio_maximo,
    round(avg(abs(precio_usd - 1)) * 100, 4) as desvio_medio_pct,
    round(max(abs(precio_usd - 1)) * 100, 3) as desvio_maximo_pct,
    round(avg(case when abs(precio_usd - 1) > 0.001 then 1.0 else 0.0 end) * 100, 1) as pct_horas_fuera
from {{ ref('fct_precio_hora') }}
where moneda_id in ('tether', 'usd-coin')
group by moneda_id
