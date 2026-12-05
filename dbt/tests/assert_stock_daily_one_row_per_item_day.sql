-- fct_stock_daily has exactly one row per stock item and day. Returns the duplicates.
select stock_item_id, date_day, count(*) as row_count
from {{ ref('fct_stock_daily') }}
group by stock_item_id, date_day
having count(*) > 1
