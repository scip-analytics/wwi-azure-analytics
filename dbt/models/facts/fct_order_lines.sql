-- One row per order line. Used for the backorder rate and as the demand behind
-- days of cover.
with backorder_orders as (
    -- Orders that were created as the backorder of another order
    select distinct BackorderOrderID as order_id
    from {{ source('bronze', 'sales_orders') }}
    where BackorderOrderID is not null
)

select
    ol.OrderLineID as order_line_id,
    ol.OrderID as order_id,
    cast(o.OrderDate as date) as order_date,
    o.CustomerID as customer_id,
    ol.StockItemID as stock_item_id,
    ol.Quantity as quantity,
    ol.PickedQuantity as picked_quantity,
    ol.UnitPrice as unit_price,
    cast(case when bo.order_id is not null then 1 else 0 end as bit) as is_backorder_order,
{% if var('demand_excludes_backorder_orders', true) %}
    cast(case when bo.order_id is null then 1 else 0 end as bit) as counts_as_demand
{% else %}
    cast(1 as bit) as counts_as_demand
{% endif %}
from {{ source('bronze', 'sales_order_lines') }} as ol
join {{ source('bronze', 'sales_orders') }} as o
    on o.OrderID = ol.OrderID
left join backorder_orders as bo
    on bo.order_id = ol.OrderID
