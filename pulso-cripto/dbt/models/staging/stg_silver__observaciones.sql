-- Staging limpia, no decide: renombra, tipa y calcula la hora. El filtro y la prioridad van en el mart.
with origen as (
    select * from {{ source('silver', 'observaciones') }}
)

select
    moneda_id,
    simbolo,
    nombre,
    ranking,
    precio_usd,
    market_cap_usd,
    volumen_24h_usd,
    cast(observado_en as timestamp) as observado_en,
    cast(date_trunc('hour', observado_en) as timestamp) as hora_utc,
    origen,
    -- una foto vale más que un punto de backfill de la misma hora
    case origen when 'snapshot' then 1 else 2 end as prioridad_origen,
    modo,
    cast(extraido_en as timestamp) as extraido_en,
    clave_lote,
    dt_ingesta
from origen
