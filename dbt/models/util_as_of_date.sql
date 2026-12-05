{{ config(materialized='view') }}

-- The last day the warehouse holds complete data for: the day before the replay clock.
-- "Due" and "late" in the facts are judged against this day, not against today's date.
select
    dateadd(day, -1, cast(max(high_watermark) as date)) as as_of_date
from {{ source('ops', 'ingest_watermark') }}
