-- Falla si un precio no es positivo o si en una sola hora una moneda subió más de 50 % o cayó más de un
-- tercio (|retorno log| > ln 1,5). En las 10 primeras por capitalización eso es un dato roto o un depeg.
{{ config(severity='error', warn_if='>0', error_if='>3') }}
select moneda_id, hora_utc, precio_usd, retorno_log
from {{ ref('int_retornos_hora') }}
where precio_usd <= 0
   or abs(retorno_log) > ln(1.5)
