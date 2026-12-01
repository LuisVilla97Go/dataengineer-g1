-- Avisa si en el último día de ingesta más del 5 % de las filas se fue a la cuarentena
-- (la API cambió algo o el job tiene un bug).
{{ config(severity='warn') }}
with ultimo as (
    select max(dt_ingesta) as dt from {{ source('silver', 'observaciones') }}
),

conteos as (
    select
        (select count(*) from {{ source('silver', 'observaciones') }} where dt_ingesta = (select dt from ultimo)) as validas,
        (select count(*) from {{ source('silver', 'cuarentena') }} where dt_ingesta = (select dt from ultimo)) as apartadas
)

select *
from conteos
where apartadas > 0.05 * (validas + apartadas)
