-- Table, not view: the as-of date moves only when a dbt build succeeds,
-- so it always matches the facts built from it.
{{ config(materialized='table') }}

select
    dateadd(day, -1, cast(max(high_watermark) as date))
        as as_of_date
from {{ source('ops', 'ingest_watermark') }}