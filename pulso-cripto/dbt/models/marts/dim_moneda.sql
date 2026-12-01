-- Dimensión: una fila por moneda. Nombre y símbolo de la foto más reciente; las monedas que solo
-- llegaron por backfill también entran (para que la relación con el hecho nunca quede huérfana).
with fotos as (
    select
        moneda_id, simbolo, nombre, ranking, extraido_en,
        row_number() over (partition by moneda_id order by extraido_en desc) as n
    from {{ ref('stg_silver__observaciones') }}
    where origen = 'snapshot'
),

ultima_foto as (
    select moneda_id, upper(simbolo) as simbolo, nombre, ranking as ranking_actual, extraido_en as visto_en
    from fotos
    where n = 1
),

todas as (
    select moneda_id, min(hora_utc) as primera_hora, max(hora_utc) as ultima_hora, count(*) as horas_con_dato
    from {{ ref('fct_precio_hora') }}
    group by moneda_id
)

select
    t.moneda_id,
    coalesce(u.simbolo, upper(t.moneda_id)) as simbolo,
    coalesce(u.nombre, t.moneda_id) as nombre,
    u.ranking_actual,
    case
        when u.ranking_actual <= 10 then 'top 10'
        when u.ranking_actual <= 50 then 'top 50'
        else 'sin ranking'
    end as segmento,
    t.primera_hora,
    t.ultima_hora,
    t.horas_con_dato
from todas t
left join ultima_foto u on t.moneda_id = u.moneda_id
