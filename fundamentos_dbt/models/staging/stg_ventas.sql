select
    try_cast(id_linea as int) as linea_id,
    try_cast(id_venta as int) as venta_id,
    try_cast(fecha as date) as fecha,
    try_cast(id_cliente as int) as cliente_id,
    try_cast(id_producto as int) as producto_id,
    try_cast(cantidad as int) as cantidad,
    try_cast(precio_unitario as decimal(12, 2)) as precio_unitario,
    try_cast(descuento_pct as decimal(5, 2)) as descuento_pct,
    lower(trim(estado)) as estado
from {{ source('tienda', 'ventas') }}
