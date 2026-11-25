-- Ejercicio 11. Una prueba dbt falla cuando esta consulta devuelve filas.
-- Los valores nulos los cubren los tests not_null de schema.yml.
select linea_id, cantidad, precio_unitario, descuento_pct
from {{ ref('fact_ventas') }}
where cantidad <= 0
   or precio_unitario < 0
   or descuento_pct not between 0 and 100
