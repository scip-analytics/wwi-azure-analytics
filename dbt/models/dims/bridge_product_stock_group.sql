-- Stock items belong to several stock groups (many-to-many). Totals by stock group
-- are therefore not additive across groups.
with group_versions as (
    select
        StockGroupID,
        StockGroupName,
        row_number() over (partition by StockGroupID order by ValidFrom desc, _extracted_at_utc desc) as version_rank
    from {{ source('bronze', 'warehouse_stock_groups') }}
)

select
    m.StockItemStockGroupID as stock_item_stock_group_id,
    m.StockItemID as stock_item_id,
    m.StockGroupID as stock_group_id,
    g.StockGroupName as stock_group_name
from {{ source('bronze', 'warehouse_stock_item_stock_groups') }} as m
left join group_versions as g
    on g.StockGroupID = m.StockGroupID
    and g.version_rank = 1
