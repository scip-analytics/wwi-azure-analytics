/* ============================================================================
   explore_business_questions.sql
   Feasibility check for candidate business questions on wwi_source (WWI OLTP).

   How to run: paste and run ONE block at a time in the portal Query editor
   (each block returns a single result set).

   What we are testing for each question:
     coverage - are the needed fields populated?
     signal   - is there real variation (or is the simulation flat)?
     joins    - do the tables link at the grain we need, without fan-out?

   Column names follow the WWI documentation. If a block fails with
   "Invalid column name", check the output of Q0.
   ============================================================================ */


/* ---------------------------------------------------------------------------
   Q0. Column inventory of the tables used below (current tables only,
       *_Archive history tables excluded)
   --------------------------------------------------------------------------- */
SELECT s.name AS schema_name, t.name AS table_name, c.column_id,
       c.name AS column_name, ty.name AS data_type, c.is_nullable, c.is_computed
FROM sys.columns AS c
JOIN sys.tables  AS t  ON t.object_id = c.object_id
JOIN sys.schemas AS s  ON s.schema_id = t.schema_id
JOIN sys.types   AS ty ON ty.user_type_id = c.user_type_id
WHERE t.temporal_type <> 1
  AND t.name IN ('Suppliers', 'PurchaseOrders', 'PurchaseOrderLines', 'SupplierTransactions',
                 'StockItems', 'StockItemHoldings', 'StockItemTransactions',
                 'StockGroups', 'StockItemStockGroups',
                 'Customers', 'CustomerCategories', 'BuyingGroups',
                 'Orders', 'OrderLines', 'Invoices', 'InvoiceLines',
                 'CustomerTransactions', 'TransactionTypes')
ORDER BY s.name, t.name, c.column_id;


/* ===========================================================================
   PROCUREMENT - decision: which suppliers to renegotiate or replace?
   =========================================================================== */

/* ---------------------------------------------------------------------------
   P1. Supplier delivery performance at PO-line level
       promised days = PO ExpectedDeliveryDate - OrderDate
       actual days   = LastReceiptDate - OrderDate
       delay         = LastReceiptDate - ExpectedDeliveryDate
       fill rate     = ReceivedOuters / OrderedOuters
   Look for: does delay / on-time rate / fill rate VARY between suppliers?
   If every supplier is always on time and fully filled, this KPI has no
   signal in WWI and becomes an injected-scenario candidate instead.
   --------------------------------------------------------------------------- */
SELECT s.SupplierName,
       COUNT(*)                                                         AS po_lines,
       COUNT(DISTINCT po.PurchaseOrderID)                               AS purchase_orders,
       SUM(CASE WHEN pol.LastReceiptDate IS NULL THEN 1 ELSE 0 END)     AS lines_not_received,
       AVG(CAST(si.LeadTimeDays AS decimal(9,2)))                       AS avg_item_lead_time_days,
       AVG(CAST(DATEDIFF(day, po.OrderDate, po.ExpectedDeliveryDate) AS decimal(9,2))) AS avg_promised_days,
       AVG(CAST(DATEDIFF(day, po.OrderDate, pol.LastReceiptDate) AS decimal(9,2)))     AS avg_actual_days,
       MIN(DATEDIFF(day, po.ExpectedDeliveryDate, pol.LastReceiptDate)) AS min_delay_days,
       MAX(DATEDIFF(day, po.ExpectedDeliveryDate, pol.LastReceiptDate)) AS max_delay_days,
       STDEV(DATEDIFF(day, po.ExpectedDeliveryDate, pol.LastReceiptDate)) AS stdev_delay_days,
       AVG(CASE WHEN pol.LastReceiptDate IS NULL THEN NULL
                WHEN pol.LastReceiptDate <= po.ExpectedDeliveryDate THEN 1.0 ELSE 0.0 END) AS on_time_rate,
       CAST(SUM(pol.ReceivedOuters) * 1.0 / NULLIF(SUM(pol.OrderedOuters), 0) AS decimal(9,4)) AS fill_rate
FROM Purchasing.PurchaseOrderLines AS pol
JOIN Purchasing.PurchaseOrders     AS po ON po.PurchaseOrderID = pol.PurchaseOrderID
JOIN Purchasing.Suppliers          AS s  ON s.SupplierID = po.SupplierID
JOIN Warehouse.StockItems          AS si ON si.StockItemID = pol.StockItemID
GROUP BY s.SupplierName
ORDER BY po_lines DESC;


/* ---------------------------------------------------------------------------
   P2. Spend and payables by supplier, split by transaction type
   Look for: is spend concentrated in a few suppliers? Is there an
   outstanding (unpaid) balance, or is everything settled?
   --------------------------------------------------------------------------- */
SELECT s.SupplierName,
       tt.TransactionTypeName,
       COUNT(*)                     AS txn_count,
       SUM(st.AmountExcludingTax)   AS amount_excl_tax,
       SUM(st.OutstandingBalance)   AS outstanding_balance,
       SUM(CASE WHEN st.IsFinalized = 0 THEN 1 ELSE 0 END) AS not_finalized,
       MIN(st.TransactionDate)      AS first_date,
       MAX(st.TransactionDate)      AS last_date
FROM Purchasing.SupplierTransactions AS st
JOIN Purchasing.Suppliers            AS s  ON s.SupplierID = st.SupplierID
JOIN Application.TransactionTypes    AS tt ON tt.TransactionTypeID = st.TransactionTypeID
GROUP BY s.SupplierName, tt.TransactionTypeName
ORDER BY s.SupplierName, tt.TransactionTypeName;


/* ===========================================================================
   INVENTORY - decision: what needs replenishing, where is capital tied up?
   =========================================================================== */

/* ---------------------------------------------------------------------------
   I1. Current stock position vs reorder level, with days of cover
       demand    = ordered quantity in the last 90 days of the data
       days of cover = QuantityOnHand / (demand_qty_90d / 90)
   Note: StockItemHoldings is ONE snapshot (state at the end of the data),
   not a history.
   Look for: a spread of days_of_cover and some items at/below reorder level.
   --------------------------------------------------------------------------- */
WITH data_end AS (
    SELECT MAX(OrderDate) AS end_date FROM Sales.Orders
),
demand_90d AS (
    SELECT ol.StockItemID, SUM(ol.Quantity) AS qty_90d
    FROM Sales.OrderLines AS ol
    JOIN Sales.Orders     AS o ON o.OrderID = ol.OrderID
    CROSS JOIN data_end   AS d
    WHERE o.OrderDate > DATEADD(day, -90, d.end_date)
    GROUP BY ol.StockItemID
)
SELECT si.StockItemName,
       s.SupplierName,
       si.IsChillerStock,
       h.QuantityOnHand,
       h.ReorderLevel,
       h.TargetStockLevel,
       h.LastCostPrice,
       CAST(h.QuantityOnHand * h.LastCostPrice AS decimal(18,2))           AS stock_value_at_cost,
       ISNULL(d.qty_90d, 0)                                                AS demand_qty_90d,
       CAST(h.QuantityOnHand / NULLIF(d.qty_90d / 90.0, 0) AS decimal(12,1)) AS days_of_cover,
       CASE WHEN h.QuantityOnHand <= h.ReorderLevel THEN 'AT/BELOW REORDER' ELSE '' END AS reorder_flag
FROM Warehouse.StockItemHoldings AS h
JOIN Warehouse.StockItems        AS si ON si.StockItemID = h.StockItemID
JOIN Purchasing.Suppliers        AS s  ON s.SupplierID = si.SupplierID
LEFT JOIN demand_90d             AS d  ON d.StockItemID = h.StockItemID
ORDER BY days_of_cover;


/* ---------------------------------------------------------------------------
   I2a. Can a daily stock history be rebuilt from the transactions?
        implied opening balance = QuantityOnHand - SUM(all transaction quantities)
   Look for: if the implied opening balance is 0 (or a clean, non-negative
   number) for every item, stock-over-time can be reconstructed and the
   inventory page can show trends. Negative values mean it cannot be
   reconstructed reliably.
   --------------------------------------------------------------------------- */
WITH txn AS (
    SELECT StockItemID,
           SUM(Quantity)                 AS net_qty_all_time,
           COUNT(*)                      AS txn_count,
           MIN(TransactionOccurredWhen)  AS first_txn,
           MAX(TransactionOccurredWhen)  AS last_txn
    FROM Warehouse.StockItemTransactions
    GROUP BY StockItemID
)
SELECT COUNT(*)                                                                    AS stock_items,
       SUM(CASE WHEN t.StockItemID IS NULL THEN 1 ELSE 0 END)                      AS items_without_txn,
       SUM(CASE WHEN h.QuantityOnHand = ISNULL(t.net_qty_all_time, 0) THEN 1 ELSE 0 END) AS items_opening_is_zero,
       SUM(CASE WHEN h.QuantityOnHand - ISNULL(t.net_qty_all_time, 0) < 0 THEN 1 ELSE 0 END) AS items_negative_opening,
       MIN(h.QuantityOnHand - ISNULL(t.net_qty_all_time, 0))                       AS min_implied_opening,
       MAX(h.QuantityOnHand - ISNULL(t.net_qty_all_time, 0))                       AS max_implied_opening,
       MIN(t.first_txn)                                                            AS earliest_txn,
       MAX(t.last_txn)                                                             AS latest_txn
FROM Warehouse.StockItemHoldings AS h
LEFT JOIN txn                    AS t ON t.StockItemID = h.StockItemID;


/* ---------------------------------------------------------------------------
   I2b. What kinds of stock movements exist?
   Look for: receipts (+) and issues (-) as expected; any stocktake
   adjustments or transfers that a stock model has to handle.
   --------------------------------------------------------------------------- */
SELECT tt.TransactionTypeName,
       COUNT(*)                                          AS txn_count,
       SUM(t.Quantity)                                   AS net_qty,
       SUM(CASE WHEN t.Quantity > 0 THEN 1 ELSE 0 END)   AS positive_rows,
       SUM(CASE WHEN t.Quantity < 0 THEN 1 ELSE 0 END)   AS negative_rows,
       SUM(CASE WHEN t.PurchaseOrderID IS NOT NULL THEN 1 ELSE 0 END) AS rows_with_po,
       SUM(CASE WHEN t.InvoiceID IS NOT NULL THEN 1 ELSE 0 END)       AS rows_with_invoice
FROM Warehouse.StockItemTransactions AS t
JOIN Application.TransactionTypes    AS tt ON tt.TransactionTypeID = t.TransactionTypeID
GROUP BY tt.TransactionTypeName
ORDER BY txn_count DESC;


/* ---------------------------------------------------------------------------
   I3. Cross-domain: are backorders concentrated in items from certain
       suppliers? (supply problem -> lost or delayed sales)
       A backorder = Sales.Orders.BackorderOrderID points to a follow-up
       order holding the undelivered quantity.
   Note: ordered_qty also includes the backorder orders themselves, so the
   share is indicative only at this stage.
   Look for: backorder share that differs clearly between suppliers.
   --------------------------------------------------------------------------- */
WITH bo_lines AS (
    SELECT ol.StockItemID,
           SUM(ol.Quantity)            AS backordered_qty,
           COUNT(DISTINCT o.OrderID)   AS backorder_events
    FROM Sales.Orders     AS o
    JOIN Sales.OrderLines AS ol ON ol.OrderID = o.BackorderOrderID
    WHERE o.BackorderOrderID IS NOT NULL
    GROUP BY ol.StockItemID
),
all_lines AS (
    SELECT StockItemID, SUM(Quantity) AS ordered_qty
    FROM Sales.OrderLines
    GROUP BY StockItemID
)
SELECT s.SupplierName,
       COUNT(*)                                     AS items_sold,
       SUM(a.ordered_qty)                           AS ordered_qty,
       SUM(ISNULL(b.backordered_qty, 0))            AS backordered_qty,
       CAST(SUM(ISNULL(b.backordered_qty, 0)) * 1.0 / NULLIF(SUM(a.ordered_qty), 0) AS decimal(9,4)) AS backorder_qty_share,
       SUM(ISNULL(b.backorder_events, 0))           AS backorder_events
FROM all_lines                AS a
JOIN Warehouse.StockItems     AS si ON si.StockItemID = a.StockItemID
JOIN Purchasing.Suppliers     AS s  ON s.SupplierID = si.SupplierID
LEFT JOIN bo_lines            AS b  ON b.StockItemID = a.StockItemID
GROUP BY s.SupplierName
ORDER BY backorder_qty_share DESC;


/* ===========================================================================
   SALES / FINANCE - decision: where is the profit, where is cash stuck?
   =========================================================================== */

/* ---------------------------------------------------------------------------
   S1a. Revenue and margin by customer category and year
        revenue excl. tax = Quantity * UnitPrice
        identity check: ExtendedPrice = Quantity * UnitPrice + TaxAmount
        (identity_gap should be 0; if not, the revenue definition must change)
   Look for: margin_pct differing across categories / years; credit notes.
   --------------------------------------------------------------------------- */
SELECT cc.CustomerCategoryName,
       YEAR(i.InvoiceDate)                                   AS invoice_year,
       COUNT(DISTINCT i.InvoiceID)                           AS invoices,
       SUM(il.Quantity * il.UnitPrice)                       AS revenue_excl_tax,
       SUM(il.LineProfit)                                    AS line_profit,
       CAST(SUM(il.LineProfit) / NULLIF(SUM(il.Quantity * il.UnitPrice), 0) AS decimal(9,4)) AS margin_pct,
       SUM(il.ExtendedPrice) - SUM(il.Quantity * il.UnitPrice + il.TaxAmount) AS identity_gap,
       SUM(CASE WHEN i.IsCreditNote = 1 THEN 1 ELSE 0 END)   AS credit_note_lines
FROM Sales.InvoiceLines        AS il
JOIN Sales.Invoices            AS i  ON i.InvoiceID = il.InvoiceID
JOIN Sales.Customers           AS c  ON c.CustomerID = i.CustomerID
JOIN Sales.CustomerCategories  AS cc ON cc.CustomerCategoryID = c.CustomerCategoryID
GROUP BY cc.CustomerCategoryName, YEAR(i.InvoiceDate)
ORDER BY cc.CustomerCategoryName, invoice_year;


/* ---------------------------------------------------------------------------
   S1b. Stock groups: how many groups does one item belong to?
   Look for: if items sit in more than one group, revenue "by stock group"
   double counts unless modelled with a bridge table / weighting.
   --------------------------------------------------------------------------- */
SELECT groups_per_item, COUNT(*) AS stock_items
FROM (
    SELECT StockItemID, COUNT(*) AS groups_per_item
    FROM Warehouse.StockItemStockGroups
    GROUP BY StockItemID
) AS x
GROUP BY groups_per_item
ORDER BY groups_per_item;


/* ---------------------------------------------------------------------------
   S2. Order-to-delivery cycle and on-time delivery to customers
       order -> picking completed -> invoiced -> confirmed delivery
   order_rows vs orders: if they differ, an order has several invoices
   (fan-out) and the averages are distorted.
   Look for: variation in days and an on-time rate below 1.
   --------------------------------------------------------------------------- */
WITH o2d AS (
    SELECT o.OrderID,
           o.OrderDate,
           o.ExpectedDeliveryDate,
           CAST(o.PickingCompletedWhen AS date)   AS picked_date,
           i.InvoiceDate,
           CAST(i.ConfirmedDeliveryTime AS date)  AS delivered_date
    FROM Sales.Orders        AS o
    LEFT JOIN Sales.Invoices AS i ON i.OrderID = o.OrderID AND i.IsCreditNote = 0
)
SELECT YEAR(OrderDate)                                              AS order_year,
       COUNT(*)                                                     AS order_rows,
       COUNT(DISTINCT OrderID)                                      AS orders,
       SUM(CASE WHEN picked_date    IS NULL THEN 1 ELSE 0 END)      AS not_picked,
       SUM(CASE WHEN InvoiceDate    IS NULL THEN 1 ELSE 0 END)      AS not_invoiced,
       SUM(CASE WHEN delivered_date IS NULL THEN 1 ELSE 0 END)      AS no_confirmed_delivery,
       AVG(CAST(DATEDIFF(day, OrderDate, picked_date)    AS decimal(9,2))) AS avg_days_to_pick,
       AVG(CAST(DATEDIFF(day, OrderDate, InvoiceDate)    AS decimal(9,2))) AS avg_days_to_invoice,
       AVG(CAST(DATEDIFF(day, OrderDate, delivered_date) AS decimal(9,2))) AS avg_days_to_deliver,
       AVG(CASE WHEN delivered_date IS NULL THEN NULL
                WHEN delivered_date <= ExpectedDeliveryDate THEN 1.0 ELSE 0.0 END) AS on_time_rate,
       MAX(DATEDIFF(day, ExpectedDeliveryDate, delivered_date))    AS max_delay_days
FROM o2d
GROUP BY YEAR(OrderDate)
ORDER BY order_year;


/* ---------------------------------------------------------------------------
   S3. Receivables: what is outstanding and what is overdue
       overdue = outstanding where TransactionDate + customer PaymentDays
                 is before the end of the data
   Look for: a non-zero outstanding balance and some overdue amount;
   if everything is settled, an AR-ageing page has no signal.
   --------------------------------------------------------------------------- */
WITH data_end AS (
    SELECT MAX(TransactionDate) AS end_date FROM Sales.CustomerTransactions
)
SELECT tt.TransactionTypeName,
       COUNT(*)                                              AS txn_count,
       SUM(ct.TransactionAmount)                             AS transaction_amount,
       SUM(ct.OutstandingBalance)                            AS outstanding_balance,
       SUM(CASE WHEN ct.IsFinalized = 0 THEN 1 ELSE 0 END)   AS not_finalized,
       SUM(CASE WHEN ct.OutstandingBalance <> 0
                 AND DATEADD(day, c.PaymentDays, ct.TransactionDate) < d.end_date
                THEN ct.OutstandingBalance ELSE 0 END)       AS overdue_vs_payment_terms
FROM Sales.CustomerTransactions   AS ct
JOIN Sales.Customers              AS c  ON c.CustomerID = ct.CustomerID
JOIN Application.TransactionTypes AS tt ON tt.TransactionTypeID = ct.TransactionTypeID
CROSS JOIN data_end               AS d
GROUP BY tt.TransactionTypeName
ORDER BY txn_count DESC;
