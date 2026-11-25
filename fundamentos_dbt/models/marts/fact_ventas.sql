with importes as (
    select
        linea_id, venta_id, fecha, cliente_id, producto_id,
        cantidad, precio_unitario, descuento_pct, estado,
        cast(round(cantidad * precio_unitario, 2) as decimal(18, 2)) as venta_bruta,
        cast(round(cantidad * precio_unitario * descuento_pct / 100, 2) as decimal(18, 2)) as descuento
    from {{ ref('stg_ventas') }}
)
select
    linea_id, venta_id, fecha, cliente_id, producto_id,
    cantidad, precio_unitario, descuento_pct, estado,
    venta_bruta, descuento,
    cast(venta_bruta - descuento as decimal(18, 2)) as venta_neta
from importes
