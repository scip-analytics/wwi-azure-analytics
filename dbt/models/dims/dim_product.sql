-- One row per stock item: its latest version, plus the stock reference exported once
-- from the source (opening balance and current reorder settings).
with item_versions as (
    select
        StockItemID,
        StockItemName,
        SupplierID,
        Brand,
        Size,
        LeadTimeDays,
        QuantityPerOuter,
        IsChillerStock,
        UnitPrice,
        RecommendedRetailPrice,
        TaxRate,
        row_number() over (partition by StockItemID order by ValidFrom desc, _extracted_at_utc desc) as version_rank
    from {{ source('bronze', 'warehouse_stock_items') }}
)

select
    i.StockItemID as stock_item_id,
    i.StockItemName as stock_item_name,
    i.SupplierID as supplier_id,
    i.Brand as brand,
    i.Size as size,
    i.LeadTimeDays as lead_time_days,
    i.QuantityPerOuter as quantity_per_outer,
    i.IsChillerStock as is_chiller_stock,
    i.UnitPrice as unit_price,
    i.RecommendedRetailPrice as recommended_retail_price,
    i.TaxRate as tax_rate,
    coalesce(r.opening_quantity, 0) as opening_quantity,
    r.quantity_on_hand as current_quantity_on_hand,
    r.last_cost_price,
    r.reorder_level,
    r.target_stock_level,
    -- Receipts posted but stock never updated: a negative implied opening balance.
    -- These items stay out of the stock facts and go to a reconciliation page instead.
    cast(case when r.opening_quantity < 0 then 1 else 0 end as bit) as is_ledger_balance_mismatch
from item_versions as i
left join {{ ref('stock_item_reference') }} as r
    on r.stock_item_id = i.StockItemID
where i.version_rank = 1
