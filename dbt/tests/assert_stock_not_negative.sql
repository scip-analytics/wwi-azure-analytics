{{ config(severity='warn') }}

-- Rebuilt stock never goes below zero for the items kept in fct_stock_daily
-- (verified in the exploration for all items without a ledger balance mismatch).
-- Returns the item-days that break it. Warns only: during the replay a receipt can land
-- one week after an issue from the same day.
select stock_item_id, date_day, stock_quantity
from {{ ref('fct_stock_daily') }}
where stock_quantity < 0
