{#
  Una fila = una moneda en una hora UTC. MERGE incremental: las horas tocadas por datos nuevos se
  recalculan con todo silver (una foto gana a un punto de backfill; entre iguales, la extracción más reciente).
  El DAG diario pasa los días que Glue reprocesó (PULSO_REPROCESO_DESDE/HASTA): sus horas también se
  recalculan, aunque su extraido_en sea viejo.
#}
{% set reproceso_desde = env_var('PULSO_REPROCESO_DESDE', '') %}
{% set reproceso_hasta = env_var('PULSO_REPROCESO_HASTA', '') %}
{{ config(
    materialized='incremental',
    incremental_strategy=estrategia_incremental(),
    unique_key=['moneda_id', 'hora_utc'],
    partitioned_by=['day(hora_utc)'],
    on_schema_change='append_new_columns'
) }}

with observaciones as (
    select
        moneda_id, hora_utc, precio_usd, market_cap_usd, volumen_24h_usd,
        observado_en, origen, prioridad_origen, extraido_en, clave_lote, dt_ingesta
    from {{ ref('stg_silver__observaciones') }}
),

{% if is_incremental() %}
horas_tocadas as (
    select distinct moneda_id, hora_utc
    from observaciones
    -- Si la marca es nula (gold vacío o filas sin fecha), se recalcula todo en vez de no tomar nada.
    where extraido_en > (
        select coalesce(max(extraido_en), timestamp '1970-01-01 00:00:00') - interval '3' hour from {{ this }}
    )
    {% if reproceso_desde and reproceso_hasta %}
       or dt_ingesta between '{{ reproceso_desde }}' and '{{ reproceso_hasta }}'
    {% endif %}
),

candidatas as (
    select o.*
    from observaciones o
    inner join horas_tocadas h
        on o.moneda_id = h.moneda_id and o.hora_utc = h.hora_utc
),
{% else %}
candidatas as (
    select * from observaciones
),
{% endif %}

priorizadas as (
    select
        *,
        row_number() over (
            partition by moneda_id, hora_utc
            order by prioridad_origen, extraido_en desc, observado_en desc, clave_lote
        ) as n
    from candidatas
)

select
    moneda_id || '|' || {{ texto_hora('hora_utc') }} as precio_hora_id,
    moneda_id,
    hora_utc,
    {{ a_hora_lima('hora_utc') }} as hora_lima,
    precio_usd,
    market_cap_usd,
    volumen_24h_usd,
    observado_en,
    origen,
    extraido_en
from priorizadas
where n = 1
