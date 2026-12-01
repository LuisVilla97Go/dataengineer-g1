-- Falla si un precio no es positivo o si una moneda se movió más de 50 % en UNA hora:
-- en las 10 primeras por capitalización eso es un dato roto (o un depeg que alguien tiene que mirar).
{{ config(severity='error', warn_if='>0', error_if='>3') }}
select moneda_id, hora_utc, precio_usd, retorno_log
from {{ ref('int_retornos_hora') }}
where precio_usd <= 0
   or abs(retorno_log) > ln(1.5)
