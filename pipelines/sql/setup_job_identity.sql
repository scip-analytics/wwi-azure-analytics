/*
    setup_job_identity.sql
    Run once in wwi_source AND once in wwi_dw (Query editor, signed in with Microsoft Entra).
    Safe to run again.

    Adds the jobs' user-assigned managed identity id-scip-jobs as a database user:
      wwi_source: db_datareader  (the ingest job reads the source tables)
      wwi_dw:     db_owner       (the ingest job writes ops; the dbt job reads bronze
                                  and creates the tables in mart)
*/

DECLARE @identity sysname = N'id-scip-jobs';
DECLARE @role sysname =
    CASE DB_NAME()
        WHEN N'wwi_source' THEN N'db_datareader'
        WHEN N'wwi_dw' THEN N'db_owner'
    END;
DECLARE @sql nvarchar(max);

IF @role IS NULL
    THROW 50000, 'Run this script in wwi_source or wwi_dw.', 1;

IF DATABASE_PRINCIPAL_ID(@identity) IS NULL
BEGIN
    SET @sql = N'CREATE USER ' + QUOTENAME(@identity) + N' FROM EXTERNAL PROVIDER;';
    EXEC (@sql);
END;

SET @sql = N'ALTER ROLE ' + QUOTENAME(@role) + N' ADD MEMBER ' + QUOTENAME(@identity) + N';';
EXEC (@sql);

/* Expected: one row, id-scip-jobs with db_datareader (wwi_source) or db_owner (wwi_dw). */
SELECT
    DB_NAME() AS database_name,
    m.name AS member_name,
    r.name AS role_name
FROM sys.database_role_members AS rm
JOIN sys.database_principals AS r
    ON r.principal_id = rm.role_principal_id
JOIN sys.database_principals AS m
    ON m.principal_id = rm.member_principal_id
WHERE m.name = @identity;
