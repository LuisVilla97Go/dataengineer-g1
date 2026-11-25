select
    try_cast(id_producto as int) as producto_id,
    initcap(trim(nombre)) as producto,
    lower(trim(categoria)) as categoria
from {{ source('tienda', 'productos') }}
