-- Precio no positivo, o en una sola hora una subida de más de 50 % o una caída de más de un tercio
-- (|retorno log| > ln 1,5). Con 1 a 3 filas avisa; con más, falla y frena las respuestas.
{{ config(severity='error', warn_if='>0', error_if='>3') }}
select moneda_id, hora_utc, precio_usd, retorno_log
from {{ ref('int_retornos_hora') }}
where precio_usd <= 0
   or abs(retorno_log) > ln(1.5)
