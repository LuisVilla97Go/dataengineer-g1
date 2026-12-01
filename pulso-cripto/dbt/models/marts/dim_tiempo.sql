-- Dimensión tiempo: una fila por hora UTC, sin huecos, entre la primera y la última hora con datos.
-- Los análisis se leen en hora de Lima (UTC-5).
with limites as (
    select min(hora_utc) as desde, max(hora_utc) as hasta from {{ ref('fct_precio_hora') }}
),

horas as (
    {{ serie_horas('limites', 'desde', 'hasta') }}
)

select
    hora_utc,
    {{ a_hora_lima('hora_utc') }} as hora_lima,
    cast({{ a_hora_lima('hora_utc') }} as date) as fecha_lima,
    hour({{ a_hora_lima('hora_utc') }}) as hora_del_dia_lima,
    {{ dia_semana_iso(a_hora_lima('hora_utc')) }} as dia_semana_iso,
    cast(date_trunc('week', {{ a_hora_lima('hora_utc') }}) as date) as semana_lima,
    case when {{ dia_semana_iso(a_hora_lima('hora_utc')) }} in (6, 7) then true else false end as es_fin_de_semana
from horas
