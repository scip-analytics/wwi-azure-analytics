-- One row per stock item and day, up to the as-of day.
-- Stock on a day = opening balance + all stock movements up to and including that day.
-- Days of cover = stock / (original demand of the last 90 days / 90).
-- The 9 items with a ledger balance mismatch are left out (see dim_product).
with as_of as (
    select as_of_date from {{ ref('util_as_of_date') }}
),

items as (
    select
        stock_item_id,
        opening_quantity,
        last_cost_price,
        lead_time_days,
        is_chiller_stock
    from {{ ref('dim_product') }}
    where is_ledger_balance_mismatch = 0
),

days as (
    select d.date_day
    from {{ ref('dim_date') }} as d
    cross join as_of as a
    where d.date_day <= a.as_of_date
),

movements as (
    select
        StockItemID as stock_item_id,
        cast(TransactionOccurredWhen as date) as date_day,
        sum(Quantity) as net_movement
    from {{ source('bronze', 'warehouse_stock_item_transactions') }}
    group by StockItemID, cast(TransactionOccurredWhen as date)
),

demand as (
    select
        stock_item_id,
        order_date as date_day,
        sum(quantity) as demand_quantity
    from {{ ref('fct_order_lines') }}
    where counts_as_demand = 1
    group by stock_item_id, order_date
),

grid as (
    select
        i.stock_item_id,
        d.date_day,
        i.opening_quantity,
        i.last_cost_price,
        i.lead_time_days,
        i.is_chiller_stock,
        coalesce(m.net_movement, 0) as net_movement,
        coalesce(o.demand_quantity, 0) as demand_quantity
    from items as i
    cross join days as d
    left join movements as m
        on m.stock_item_id = i.stock_item_id
        and m.date_day = d.date_day
    left join demand as o
        on o.stock_item_id = i.stock_item_id
        and o.date_day = d.date_day
),

running as (
    select
        stock_item_id,
        date_day,
        last_cost_price,
        lead_time_days,
        is_chiller_stock,
        net_movement,
        demand_quantity,
        opening_quantity + sum(net_movement) over (
            partition by stock_item_id order by date_day rows between unbounded preceding and current row
        ) as stock_quantity,
        sum(demand_quantity) over (
            partition by stock_item_id order by date_day rows between 89 preceding and current row
        ) as demand_last_90_days
    from grid
),

cover as (
    select
        *,
        cast(case
            when demand_last_90_days > 0 then stock_quantity / (demand_last_90_days / 90.0)
        end as decimal(18, 2)) as days_of_cover
    from running
)

select
    stock_item_id,
    date_day,
    stock_quantity,
    stock_quantity * last_cost_price as stock_value,
    net_movement,
    demand_quantity,
    demand_last_90_days,
    days_of_cover,
    -- No demand in the last 90 days = cover without end, so it falls in the top band
    case
        when days_of_cover is null then '> 365 days'
        when days_of_cover < 7 then '< 7 days'
        when days_of_cover < 90 then '7-90 days'
        when days_of_cover <= 365 then '90-365 days'
        else '> 365 days'
    end as cover_band,
    case
        when days_of_cover is null then 4
        when days_of_cover < 7 then 1
        when days_of_cover < 90 then 2
        when days_of_cover <= 365 then 3
        else 4
    end as cover_band_order,
    cast(case
        when is_chiller_stock = 1 and stock_quantity > 0 and (days_of_cover is null or days_of_cover > 90) then 1
        else 0
    end as bit) as is_chilled_overstock,
    cast(case when days_of_cover < lead_time_days then 1 else 0 end as bit) as is_stockout_risk
from cover
