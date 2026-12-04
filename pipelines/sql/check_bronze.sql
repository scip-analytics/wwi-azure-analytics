/*
    check_bronze.sql
    Run in wwi_dw after Data Factory has loaded ingestion runs.

    For every succeeded run and every table in it, compares the rows the ingestion job
    extracted (ops.ingest_run_table) with the rows that landed in bronze for that run.
    Expected: result = PASS on every row. Failures are listed first.
    A table that has not been loaded yet shows 0 rows in bronze and FAIL.

    Reads each bronze table once. At the end of the replay that is about 1.5 million rows,
    a few seconds of compute.
*/

DECLARE @counts nvarchar(max);

SELECT @counts = STRING_AGG(
    CAST(
        N'SELECT N''' + bronze_name + N''' AS bronze_name, _run_id, COUNT_BIG(*) AS rows_in_bronze '
      + N'FROM bronze.' + QUOTENAME(bronze_name) + N' GROUP BY _run_id'
    AS nvarchar(max)),
    N' UNION ALL ')
FROM (
    SELECT DISTINCT LEFT(folder_path, CHARINDEX(N'/', folder_path) - 1) AS bronze_name
    FROM ops.ingest_run_table
) AS t
WHERE OBJECT_ID(N'bronze.' + QUOTENAME(bronze_name), N'U') IS NOT NULL;

DECLARE @sql nvarchar(max) = N'
WITH bronze_rows AS (
    ' + COALESCE(@counts, N'SELECT CAST(NULL AS nvarchar(128)) AS bronze_name, CAST(NULL AS nvarchar(64)) AS _run_id, CAST(0 AS bigint) AS rows_in_bronze WHERE 1 = 0') + N'
)
SELECT
    r.clock,
    t.table_name,
    t.row_count                     AS rows_extracted,
    COALESCE(b.rows_in_bronze, 0)   AS rows_in_bronze,
    CASE WHEN t.row_count = COALESCE(b.rows_in_bronze, 0) THEN ''PASS'' ELSE ''FAIL'' END AS result,
    r.run_id
FROM ops.ingest_run AS r
JOIN ops.ingest_run_table AS t
    ON t.run_id = r.run_id
LEFT JOIN bronze_rows AS b
    ON b.bronze_name = LEFT(t.folder_path, CHARINDEX(N''/'', t.folder_path) - 1)
   AND b._run_id = r.run_id
WHERE r.status = ''succeeded''
ORDER BY
    CASE WHEN t.row_count = COALESCE(b.rows_in_bronze, 0) THEN 1 ELSE 0 END,
    r.clock,
    t.table_name;';

EXEC sys.sp_executesql @sql;
