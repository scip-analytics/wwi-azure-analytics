-- One row per invoice line (credit notes excluded; the data has none).
-- Revenue excl. tax = Quantity x UnitPrice; ExtendedPrice includes tax.
select
    il.InvoiceLineID as invoice_line_id,
    il.InvoiceID as invoice_id,
    i.OrderID as order_id,
    cast(i.InvoiceDate as date) as invoice_date,
    i.CustomerID as customer_id,
    il.StockItemID as stock_item_id,
    il.Quantity as quantity,
    il.UnitPrice as unit_price,
    il.Quantity * il.UnitPrice as revenue_excl_tax,
    il.TaxAmount as tax_amount,
    il.ExtendedPrice as extended_price,
    il.LineProfit as gross_profit
from {{ source('bronze', 'sales_invoice_lines') }} as il
join {{ source('bronze', 'sales_invoices') }} as i
    on i.InvoiceID = il.InvoiceID
where i.IsCreditNote = 0
