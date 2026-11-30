/* ============================================================================
   verify_wwi_source.sql
   Post-import check for WideWorldImporters-Standard.bacpac -> wwi_source.

   Read-only. Returns ONE result set (check_group, check_name, actual,
   expected, result), so it works in the Azure portal Query editor.
   Run the whole script at once.

   result values:
     PASS  - as expected
     FAIL  - import is likely incomplete; investigate before building on it
     INFO  - not an import failure, but relevant for later design
   ============================================================================ */

WITH row_counts AS (
    SELECT 'Sales.Orders'                    AS table_name, COUNT_BIG(*) AS row_count FROM Sales.Orders
    UNION ALL SELECT 'Sales.OrderLines',                 COUNT_BIG(*) FROM Sales.OrderLines
    UNION ALL SELECT 'Sales.Invoices',                   COUNT_BIG(*) FROM Sales.Invoices
    UNION ALL SELECT 'Sales.InvoiceLines',               COUNT_BIG(*) FROM Sales.InvoiceLines
    UNION ALL SELECT 'Sales.Customers',                  COUNT_BIG(*) FROM Sales.Customers
    UNION ALL SELECT 'Sales.CustomerTransactions',       COUNT_BIG(*) FROM Sales.CustomerTransactions
    UNION ALL SELECT 'Purchasing.PurchaseOrders',        COUNT_BIG(*) FROM Purchasing.PurchaseOrders
    UNION ALL SELECT 'Purchasing.PurchaseOrderLines',    COUNT_BIG(*) FROM Purchasing.PurchaseOrderLines
    UNION ALL SELECT 'Purchasing.Suppliers',             COUNT_BIG(*) FROM Purchasing.Suppliers
    UNION ALL SELECT 'Purchasing.SupplierTransactions',  COUNT_BIG(*) FROM Purchasing.SupplierTransactions
    UNION ALL SELECT 'Warehouse.StockItems',             COUNT_BIG(*) FROM Warehouse.StockItems
    UNION ALL SELECT 'Warehouse.StockItemHoldings',      COUNT_BIG(*) FROM Warehouse.StockItemHoldings
    UNION ALL SELECT 'Warehouse.StockItemTransactions',  COUNT_BIG(*) FROM Warehouse.StockItemTransactions
),
checks AS (

    /* 1. Core tables are not empty */
    SELECT 1 AS sort_key,
           N'1 row count' AS check_group,
           CAST(table_name AS nvarchar(200)) AS check_name,
           CAST(row_count AS nvarchar(100)) AS actual,
           N'> 0' AS expected,
           CASE WHEN row_count > 0 THEN 'PASS' ELSE 'FAIL' END AS result
    FROM row_counts

    /* 2. Date range: WWI v1.0 data runs from 2013 into 2016 */
    UNION ALL
    SELECT 2, N'2 date range', N'Sales.Orders.OrderDate',
           CONCAT(MIN(OrderDate), ' ~ ', MAX(OrderDate)), N'2013 ~ 2016',
           CASE WHEN YEAR(MIN(OrderDate)) = 2013 AND YEAR(MAX(OrderDate)) = 2016
                THEN 'PASS' ELSE 'FAIL' END
    FROM Sales.Orders

    UNION ALL
    SELECT 2, N'2 date range', N'Purchasing.PurchaseOrders.OrderDate',
           CONCAT(MIN(OrderDate), ' ~ ', MAX(OrderDate)), N'2013 ~ 2016',
           CASE WHEN YEAR(MIN(OrderDate)) = 2013 AND YEAR(MAX(OrderDate)) = 2016
                THEN 'PASS' ELSE 'FAIL' END
    FROM Purchasing.PurchaseOrders

    /* 3. Referential integrity: a partially loaded parent table shows up as orphans.
          Every count below should be 0. */
    UNION ALL
    SELECT 3, N'3 integrity', N'OrderLines without Order',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'0',
           CASE WHEN COUNT_BIG(*) = 0 THEN 'PASS' ELSE 'FAIL' END
    FROM Sales.OrderLines AS ol
    WHERE NOT EXISTS (SELECT 1 FROM Sales.Orders AS o WHERE o.OrderID = ol.OrderID)

    UNION ALL
    SELECT 3, N'3 integrity', N'Orders without any OrderLine',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'0',
           CASE WHEN COUNT_BIG(*) = 0 THEN 'PASS' ELSE 'FAIL' END
    FROM Sales.Orders AS o
    WHERE NOT EXISTS (SELECT 1 FROM Sales.OrderLines AS ol WHERE ol.OrderID = o.OrderID)

    UNION ALL
    SELECT 3, N'3 integrity', N'Orders without Customer',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'0',
           CASE WHEN COUNT_BIG(*) = 0 THEN 'PASS' ELSE 'FAIL' END
    FROM Sales.Orders AS o
    WHERE NOT EXISTS (SELECT 1 FROM Sales.Customers AS c WHERE c.CustomerID = o.CustomerID)

    UNION ALL
    SELECT 3, N'3 integrity', N'InvoiceLines without Invoice',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'0',
           CASE WHEN COUNT_BIG(*) = 0 THEN 'PASS' ELSE 'FAIL' END
    FROM Sales.InvoiceLines AS il
    WHERE NOT EXISTS (SELECT 1 FROM Sales.Invoices AS i WHERE i.InvoiceID = il.InvoiceID)

    UNION ALL
    SELECT 3, N'3 integrity', N'Invoices pointing to a missing Order',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'0',
           CASE WHEN COUNT_BIG(*) = 0 THEN 'PASS' ELSE 'FAIL' END
    FROM Sales.Invoices AS i
    WHERE i.OrderID IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM Sales.Orders AS o WHERE o.OrderID = i.OrderID)

    UNION ALL
    SELECT 3, N'3 integrity', N'PurchaseOrderLines without PurchaseOrder',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'0',
           CASE WHEN COUNT_BIG(*) = 0 THEN 'PASS' ELSE 'FAIL' END
    FROM Purchasing.PurchaseOrderLines AS pol
    WHERE NOT EXISTS (SELECT 1 FROM Purchasing.PurchaseOrders AS po
                      WHERE po.PurchaseOrderID = pol.PurchaseOrderID)

    UNION ALL
    SELECT 3, N'3 integrity', N'StockItemTransactions without StockItem',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'0',
           CASE WHEN COUNT_BIG(*) = 0 THEN 'PASS' ELSE 'FAIL' END
    FROM Warehouse.StockItemTransactions AS t
    WHERE NOT EXISTS (SELECT 1 FROM Warehouse.StockItems AS s WHERE s.StockItemID = t.StockItemID)

    /* 4. Import mechanics: SqlPackage disables indexes during load and
          re-enables them at the end. None should be left disabled. */
    UNION ALL
    SELECT 4, N'4 import', N'Indexes still disabled',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'0',
           CASE WHEN COUNT_BIG(*) = 0 THEN 'PASS' ELSE 'FAIL' END
    FROM sys.indexes AS i
    JOIN sys.objects AS o ON o.object_id = i.object_id
    WHERE o.is_ms_shipped = 0
      AND i.is_disabled = 1

    /* 5. Design-relevant facts (INFO, not import failures) */
    UNION ALL
    SELECT 5, N'5 info', N'Foreign keys disabled or not trusted',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'0 preferred',
           CASE WHEN COUNT_BIG(*) = 0 THEN 'PASS' ELSE 'INFO' END
    FROM sys.foreign_keys
    WHERE is_disabled = 1 OR is_not_trusted = 1

    UNION ALL
    -- temporal_type = 2: system-versioned table (has a *_Archive history table).
    -- Relevant for SCD2 on suppliers / customers / stock items later.
    SELECT 5, N'5 info', N'System-versioned temporal tables',
           CAST(COUNT_BIG(*) AS nvarchar(100)), N'> 0',
           CASE WHEN COUNT_BIG(*) > 0 THEN 'PASS' ELSE 'INFO' END
    FROM sys.tables
    WHERE temporal_type = 2

    UNION ALL
    -- Candidate watermark column for incremental extraction / historical replay.
    -- temporal_type <> 1 excludes the history (*_Archive) tables.
    SELECT 5, N'5 info', N'Tables with a LastEditedWhen column',
           CAST(COUNT_BIG(DISTINCT c.object_id) AS nvarchar(100)), N'(informational)',
           'INFO'
    FROM sys.columns AS c
    JOIN sys.tables  AS t ON t.object_id = c.object_id
    WHERE c.name = 'LastEditedWhen'
      AND t.temporal_type <> 1

    UNION ALL
    -- Free offer limit is 32 GB of data per database.
    SELECT 5, N'5 info', N'Reserved space (MB)',
           CAST(CAST(SUM(reserved_page_count) * 8.0 / 1024 AS decimal(10, 1)) AS nvarchar(100)),
           N'< 32768',
           CASE WHEN SUM(reserved_page_count) * 8.0 / 1024 < 32768 THEN 'PASS' ELSE 'FAIL' END
    FROM sys.dm_db_partition_stats
)
SELECT check_group, check_name, actual, expected, result
FROM checks
ORDER BY sort_key, check_name;
