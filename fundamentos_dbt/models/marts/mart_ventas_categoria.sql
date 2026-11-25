select
    cast(date_trunc('month', v.fecha) as date) as mes,
    p.categoria,
    count(distinct v.venta_id) as ventas_pagadas,
    sum(v.cantidad) as unidades,
    sum(v.venta_neta) as venta_neta
from {{ ref('fact_ventas') }} as v
inner join {{ ref('dim_producto') }} as p on v.producto_id = p.producto_id
where v.estado = 'pagada'
group by cast(date_trunc('month', v.fecha) as date), p.categoria
