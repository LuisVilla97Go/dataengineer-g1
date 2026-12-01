{#
  Lo que cambia entre Athena (Trino) y DuckDB (la CI sin nube) va aquí, con adapter.dispatch.
  El resto del SQL es el mismo en los dos motores.
#}

{# El esquema por capa: pulso_cripto_silver, pulso_cripto_gold (sin el prefijo del target). #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}{{ target.schema }}
    {%- else -%}pulso_cripto_{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}

{# Lima es UTC-5 todo el año (sin horario de verano): restar 5 horas es exacto y funciona igual en ambos motores. #}
{% macro a_hora_lima(columna) -%}
    ({{ columna }} - interval '5' hour)
{%- endmacro %}

{# Clave de texto de la hora: 2026-11-27T14 #}
{% macro texto_hora(columna) %}{{ return(adapter.dispatch('texto_hora')(columna)) }}{% endmacro %}
{% macro athena__texto_hora(columna) %}date_format({{ columna }}, '%Y-%m-%dT%H'){% endmacro %}
{% macro default__texto_hora(columna) %}strftime({{ columna }}, '%Y-%m-%dT%H'){% endmacro %}

{# Día de la semana ISO: 1 = lunes … 7 = domingo #}
{% macro dia_semana_iso(columna) %}{{ return(adapter.dispatch('dia_semana_iso')(columna)) }}{% endmacro %}
{% macro athena__dia_semana_iso(columna) %}day_of_week({{ columna }}){% endmacro %}
{% macro default__dia_semana_iso(columna) %}isodow({{ columna }}){% endmacro %}

{# Una fila por hora entre dos columnas de una relación de una sola fila (calendario sin huecos).
   Athena no acepta una subconsulta dentro de sequence(): se cruza con la relación (medido). #}
{% macro serie_horas(relacion, desde, hasta) %}{{ return(adapter.dispatch('serie_horas')(relacion, desde, hasta)) }}{% endmacro %}
{% macro athena__serie_horas(relacion, desde, hasta) %}
    select t.h as hora_utc
    from {{ relacion }}
    cross join unnest(sequence({{ desde }}, {{ hasta }}, interval '1' hour)) as t(h)
{% endmacro %}
{% macro default__serie_horas(relacion, desde, hasta) %}
    select cast(unnest(generate_series({{ desde }}, {{ hasta }}, interval '1' hour)) as timestamp) as hora_utc
    from {{ relacion }}
{% endmacro %}

{# Estrategia incremental: MERGE de Iceberg en Athena; en DuckDB, delete+insert por la misma clave. #}
{% macro estrategia_incremental() -%}
    {{ return('merge' if target.type == 'athena' else 'delete+insert') }}
{%- endmacro %}
