-- Ejercicio 14. La llave del mart es compuesta: mes + categoria.
-- Falla si alguna combinacion aparece mas de una vez.
select mes, categoria, count(*) as filas
from {{ ref('mart_ventas_categoria') }}
group by mes, categoria
having count(*) > 1
