select
    cast(date_trunc('month', fecha) as date) as mes,
    count(distinct venta_id) as ventas_pagadas,
    sum(cantidad) as unidades,
    sum(venta_neta) as venta_neta
from {{ ref('fact_ventas') }}
where estado = 'pagada'
group by cast(date_trunc('month', fecha) as date)
