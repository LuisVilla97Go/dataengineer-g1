select
    try_cast(id_cliente as int) as cliente_id,
    initcap(trim(nombre)) as nombre,
    cast(dni as string) as dni,
    upper(trim(ciudad)) as ciudad
from {{ source('tienda', 'clientes') }}
