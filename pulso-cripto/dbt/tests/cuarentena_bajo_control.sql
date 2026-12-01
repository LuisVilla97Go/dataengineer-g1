-- Avisa si en el último día de ingesta más del 5 % de las filas se fue a la cuarentena
-- (la API cambió algo o el job tiene un bug).
{{ config(severity='warn') }}
-- El último día sale de las dos tablas: si todo un día fue a la cuarentena, ese día también cuenta.
with ultimo as (
    select max(dt_ingesta) as dt from (
        select dt_ingesta from {{ source('silver', 'observaciones') }}
        union all
        select dt_ingesta from {{ source('silver', 'cuarentena') }}
    ) as dias
),

conteos as (
    select
        (select count(*) from {{ source('silver', 'observaciones') }} where dt_ingesta = (select dt from ultimo)) as validas,
        (select count(*) from {{ source('silver', 'cuarentena') }} where dt_ingesta = (select dt from ultimo)) as apartadas
)

select *
from conteos
where apartadas > 0.05 * (validas + apartadas)
