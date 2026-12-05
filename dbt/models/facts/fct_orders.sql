-- One row per order, with its delivery. "Due" and "late" are judged on the as-of day,
-- so an order that is due but not delivered counts as late (no right-censoring bias).
with invoices as (
    -- At most one non-credit-note invoice per order (verified)
    select
        OrderID as order_id,
        min(cast(InvoiceDate as date)) as invoice_date,
        min(ConfirmedDeliveryTime) as confirmed_delivery_time
    from {{ source('bronze', 'sales_invoices') }}
    where IsCreditNote = 0
    group by OrderID
),

backorder_orders as (
    select distinct BackorderOrderID as order_id
    from {{ source('bronze', 'sales_orders') }}
    where BackorderOrderID is not null
),

orders_with_flagged_items as (
    select distinct ol.OrderID as order_id
    from {{ source('bronze', 'sales_order_lines') }} as ol
    join {{ ref('dim_product') }} as p
        on p.stock_item_id = ol.StockItemID
    where p.is_ledger_balance_mismatch = 1
),

orders as (
    select
        o.OrderID as order_id,
        o.CustomerID as customer_id,
        o.SalespersonPersonID as salesperson_person_id,
        cast(o.OrderDate as date) as order_date,
        cast(o.ExpectedDeliveryDate as date) as expected_delivery_date,
        cast(o.PickingCompletedWhen as date) as picking_completed_date,
        i.invoice_date,
        cast(i.confirmed_delivery_time as date) as delivered_date,
        case when bo.order_id is not null then 1 else 0 end as is_backorder_order,
        case when o.BackorderOrderID is not null then 1 else 0 end as has_backorder,
        case when f.order_id is not null then 1 else 0 end as contains_flagged_item,
        a.as_of_date
    from {{ source('bronze', 'sales_orders') }} as o
    left join invoices as i
        on i.order_id = o.OrderID
    left join backorder_orders as bo
        on bo.order_id = o.OrderID
    left join orders_with_flagged_items as f
        on f.order_id = o.OrderID
    cross join {{ ref('util_as_of_date') }} as a
)

select
    order_id,
    customer_id,
    salesperson_person_id,
    order_date,
    expected_delivery_date,
    picking_completed_date,
    invoice_date,
    delivered_date,
    datediff(day, order_date, delivered_date) as order_to_delivery_days,
    cast(is_backorder_order as bit) as is_backorder_order,
    cast(has_backorder as bit) as has_backorder,
    cast(contains_flagged_item as bit) as contains_flagged_item,
    cast(case when expected_delivery_date <= as_of_date then 1 else 0 end as bit) as is_due,
    cast(case
        when expected_delivery_date <= as_of_date
            and delivered_date is not null
            and delivered_date <= expected_delivery_date then 1
        else 0
    end as bit) as is_on_time,
    case
        when delivered_date is not null and delivered_date <= expected_delivery_date then 'On time'
        when delivered_date is not null then 'Late'
        when expected_delivery_date <= as_of_date then 'Overdue, not delivered'
        else 'Not due'
    end as delivery_status
from orders
