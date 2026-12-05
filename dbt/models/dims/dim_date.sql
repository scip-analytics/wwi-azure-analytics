-- One row per day from 2013-01-01 to 2016-12-31. Power BI rolls the daily facts up
-- to week, month and year through this table.
with digits as (
    select v from (values (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) as t (v)
),

numbers as (
    select a.v + 10 * b.v + 100 * c.v + 1000 * d.v as n
    from digits as a
    cross join digits as b
    cross join digits as c
    cross join digits as d
),

days as (
    select dateadd(day, n, cast('2013-01-01' as date)) as date_day
    from numbers
    where n <= datediff(day, cast('2013-01-01' as date), cast('2016-12-31' as date))
)

select
    date_day,
    year(date_day) as year_number,
    datepart(quarter, date_day) as quarter_number,
    month(date_day) as month_number,
    datename(month, date_day) as month_name,
    convert(char(7), date_day, 126) as year_month,
    datepart(iso_week, date_day) as iso_week_number,
    -- 1900-01-01 was a Monday, so this gives Monday = 1 ... Sunday = 7
    datediff(day, cast('1900-01-01' as date), date_day) % 7 + 1 as day_of_week_number,
    datename(weekday, date_day) as day_name,
    cast(case when datediff(day, cast('1900-01-01' as date), date_day) % 7 >= 5 then 1 else 0 end as bit) as is_weekend
from days
