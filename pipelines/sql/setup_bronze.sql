/*
    setup_bronze.sql
    One-time setup in wwi_dw for the bronze load. Safe to run again.

    Run in wwi_dw (portal Query editor or VS Code), signed in with a Microsoft Entra
    account that can create users (the server's Entra admin, or a member of the admin group).

    1. Creates the bronze schema. Data Factory's Copy activity creates each bronze
       table on its first load, but it does not create the schema.
    2. Adds Data Factory's system-assigned managed identity as a database user.
    3. Gives that user rights on the bronze schema only: create tables there,
       read, append, and delete (the delete makes a rerun of one ingestion run
       replace that run's rows instead of duplicating them).

    Before running: set @factory to the Data Factory name exactly as the portal shows it.
*/

IF SCHEMA_ID(N'bronze') IS NULL
    EXEC (N'CREATE SCHEMA bronze AUTHORIZATION dbo;');

DECLARE @factory sysname = N'adf-scip-bjj';  -- <-- the Data Factory name
DECLARE @user nvarchar(258) = QUOTENAME(@factory);
DECLARE @sql nvarchar(max);

IF DATABASE_PRINCIPAL_ID(@factory) IS NULL
BEGIN
    SET @sql = N'CREATE USER ' + @user + N' FROM EXTERNAL PROVIDER;';
    EXEC (@sql);
END;

SET @sql =
      N'GRANT CREATE TABLE TO ' + @user + N';'
    + N'GRANT ALTER, SELECT, INSERT, DELETE ON SCHEMA::bronze TO ' + @user + N';';
EXEC (@sql);

/* Expected: one row per permission for the factory (CREATE TABLE on the database,
   ALTER / SELECT / INSERT / DELETE on the bronze schema). */
SELECT
    pr.name                         AS principal_name,
    pr.type_desc                    AS principal_type,
    pe.permission_name,
    pe.class_desc,
    CASE WHEN pe.class = 3 THEN SCHEMA_NAME(pe.major_id) ELSE DB_NAME() END AS securable,
    pe.state_desc
FROM sys.database_principals AS pr
JOIN sys.database_permissions AS pe
    ON pe.grantee_principal_id = pr.principal_id
WHERE pr.name = @factory
  AND pe.permission_name <> N'CONNECT'
ORDER BY pe.class, pe.permission_name;
