-- One row per purchase order line: fill rate, on-time receipt and the lead time gap.
-- A line that is due but not received counts as late.
select
    pol.PurchaseOrderLineID as purchase_order_line_id,
    pol.PurchaseOrderID as purchase_order_id,
    po.SupplierID as supplier_id,
    pol.StockItemID as stock_item_id,
    cast(po.OrderDate as date) as order_date,
    cast(po.ExpectedDeliveryDate as date) as expected_delivery_date,
    cast(pol.LastReceiptDate as date) as last_receipt_date,
    pol.OrderedOuters as ordered_outers,
    pol.ReceivedOuters as received_outers,
    pol.IsOrderLineFinalized as is_order_line_finalized,
    datediff(day, cast(po.OrderDate as date), cast(pol.LastReceiptDate as date)) as actual_lead_time_days,
    datediff(day, cast(po.OrderDate as date), cast(po.ExpectedDeliveryDate as date)) as expected_lead_time_days,
    p.lead_time_days as planned_lead_time_days,
    cast(case when cast(po.ExpectedDeliveryDate as date) <= a.as_of_date then 1 else 0 end as bit) as is_due,
    cast(case
        when cast(po.ExpectedDeliveryDate as date) <= a.as_of_date
            and pol.LastReceiptDate is not null
            and cast(pol.LastReceiptDate as date) <= cast(po.ExpectedDeliveryDate as date) then 1
        else 0
    end as bit) as is_on_time
from {{ source('bronze', 'purchasing_purchase_order_lines') }} as pol
join {{ source('bronze', 'purchasing_purchase_orders') }} as po
    on po.PurchaseOrderID = pol.PurchaseOrderID
left join {{ ref('dim_product') }} as p
    on p.stock_item_id = pol.StockItemID
cross join {{ ref('util_as_of_date') }} as a
