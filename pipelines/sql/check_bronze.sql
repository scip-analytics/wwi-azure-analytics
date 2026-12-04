/*
    check_bronze.sql
    Checks after Data Factory has loaded ingestion runs into bronze. Run in wwi_dw.
    Each query reads a few thousand rows at most, so it costs seconds of compute.
*/

/* 1. Rows per run: what the ingestion job extracted vs what landed in bronze.
      Expected: result = PASS on every row. A run with 0 extracted rows has no
      files, so it shows 0 in bronze and still passes. */
WITH bronze_rows AS (
    SELECT _run_id, COUNT_BIG(*) AS rows_in_bronze
    FROM bronze.sales_orders
    GROUP BY _run_id
)
SELECT
    r.run_id,
    r.clock,
    t.row_count                         AS rows_extracted,
    COALESCE(b.rows_in_bronze, 0)       AS rows_in_bronze,
    CASE WHEN t.row_count = COALESCE(b.rows_in_bronze, 0) THEN 'PASS' ELSE 'FAIL' END AS result
FROM ops.ingest_run AS r
JOIN ops.ingest_run_table AS t
    ON t.run_id = r.run_id
   AND t.table_name = N'Sales.Orders'
LEFT JOIN bronze_rows AS b
    ON b._run_id = r.run_id
WHERE r.status = 'succeeded'
ORDER BY r.clock;

/* 2. Rows in bronze from runs the ingestion log does not know as succeeded.
      Expected: no rows. */
SELECT b._run_id, COUNT_BIG(*) AS rows_in_bronze
FROM bronze.sales_orders AS b
LEFT JOIN ops.ingest_run AS r
    ON r.run_id = b._run_id
   AND r.status = 'succeeded'
WHERE r.run_id IS NULL
GROUP BY b._run_id;

/* 3. Duplicates of one order version. The same OrderID can appear more than once
      across runs (an order edited later lands again with a newer LastEditedWhen),
      but the same OrderID + LastEditedWhen twice means a run was loaded twice.
      Expected: no rows. */
SELECT TOP (20) OrderID, LastEditedWhen, COUNT_BIG(*) AS copies
FROM bronze.sales_orders
GROUP BY OrderID, LastEditedWhen
HAVING COUNT_BIG(*) > 1
ORDER BY copies DESC, OrderID;

/* 4. Column types Data Factory chose when it created the table.
      Expected: 21 columns (16 source + 5 metadata). OrderDate / ExpectedDeliveryDate as
      date (or datetime2), LastEditedWhen /
      PickingCompletedWhen / _extracted_at_utc / _window_* as datetime2, IDs as int,
      IsUndersupplyBackordered as bit, text as nvarchar(max). Text widths are fixed
      later in dbt staging, so nvarchar(max) is fine in bronze. */
SELECT
    c.column_id,
    c.name                  AS column_name,
    ty.name                 AS type_name,
    c.max_length,
    c.precision,
    c.scale,
    c.is_nullable
FROM sys.columns AS c
JOIN sys.types AS ty
    ON ty.user_type_id = c.user_type_id
WHERE c.object_id = OBJECT_ID(N'bronze.sales_orders')
ORDER BY c.column_id;
