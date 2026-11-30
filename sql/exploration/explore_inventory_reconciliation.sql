/* ============================================================================
   explore_inventory_reconciliation.sql
   Follow-up to I2a / I2b: can a daily stock history be rebuilt from
   Warehouse.StockItemTransactions, and why do 9 items not reconcile?

   Run ONE block at a time in the portal Query editor.
   Both blocks read only StockItemTransactions (~237k rows) plus small
   lookup tables; each runs in seconds.
   ============================================================================ */


/* ---------------------------------------------------------------------------
   I2c. Rebuild end-of-day stock per item and list items that ever go negative
        implied opening   = QuantityOnHand - SUM(all transaction quantities)
        stock_end_of_day  = implied opening + running SUM(daily net quantity)
   By construction the last day equals QuantityOnHand, so the test is
   whether the PATH stays >= 0.
   Look for:
     - the 9 items with a negative implied opening (expected to appear here);
       are they the fast movers with < 1 day of cover in I1?
     - any OTHER item: a positive opening but a negative day in between
       means the ledger cannot support a trusted daily history for it either.
   txn_days_negative counts days that have transactions, not calendar days.
   --------------------------------------------------------------------------- */
WITH txn_daily AS (
    SELECT StockItemID,
           CAST(TransactionOccurredWhen AS date) AS txn_date,
           SUM(Quantity)                         AS net_qty
    FROM Warehouse.StockItemTransactions
    GROUP BY StockItemID, CAST(TransactionOccurredWhen AS date)
),
totals AS (
    SELECT StockItemID, SUM(net_qty) AS net_all
    FROM txn_daily
    GROUP BY StockItemID
),
running AS (
    SELECT d.StockItemID,
           d.txn_date,
           (h.QuantityOnHand - t.net_all)
             + SUM(d.net_qty) OVER (PARTITION BY d.StockItemID
                                    ORDER BY d.txn_date
                                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
             AS stock_end_of_day
    FROM txn_daily                     AS d
    JOIN totals                        AS t ON t.StockItemID = d.StockItemID
    JOIN Warehouse.StockItemHoldings   AS h ON h.StockItemID = d.StockItemID
)
SELECT si.StockItemName,
       s.SupplierName,
       h.QuantityOnHand,
       h.QuantityOnHand - t.net_all                               AS implied_opening,
       MIN(r.stock_end_of_day)                                    AS min_daily_stock,
       SUM(CASE WHEN r.stock_end_of_day < 0 THEN 1 ELSE 0 END)    AS txn_days_negative,
       COUNT(*)                                                   AS txn_days
FROM running                         AS r
JOIN totals                          AS t  ON t.StockItemID = r.StockItemID
JOIN Warehouse.StockItemHoldings     AS h  ON h.StockItemID = r.StockItemID
JOIN Warehouse.StockItems            AS si ON si.StockItemID = r.StockItemID
JOIN Purchasing.Suppliers            AS s  ON s.SupplierID = si.SupplierID
GROUP BY si.StockItemName, s.SupplierName, h.QuantityOnHand, t.net_all
HAVING MIN(r.stock_end_of_day) < 0
ORDER BY min_daily_stock;


/* ---------------------------------------------------------------------------
   I2d. Unit consistency of stock receipts
        expected units = PurchaseOrderLines.ReceivedOuters * StockItems.QuantityPerOuter
        ratio          = receipt quantity in the ledger / expected units
   Look for:
     ratio = 1                     -> receipts are booked in units, consistent
     ratio = 1 / QuantityPerOuter  -> receipts are booked in outers
     anything else                 -> inconsistent receipt quantities; check
                                      whether these are the same 9 items
   Sorted with the largest deviation from 1 first.
   --------------------------------------------------------------------------- */
WITH receipts AS (
    SELECT PurchaseOrderID, StockItemID, SUM(Quantity) AS received_qty_txn
    FROM Warehouse.StockItemTransactions
    WHERE PurchaseOrderID IS NOT NULL
    GROUP BY PurchaseOrderID, StockItemID
),
po_lines AS (
    SELECT PurchaseOrderID, StockItemID, SUM(ReceivedOuters) AS received_outers
    FROM Purchasing.PurchaseOrderLines
    GROUP BY PurchaseOrderID, StockItemID
)
SELECT si.StockItemName,
       si.QuantityPerOuter,
       COUNT(*)                                        AS po_item_pairs,
       SUM(r.received_qty_txn)                         AS received_qty_txn,
       SUM(p.received_outers)                          AS received_outers,
       SUM(p.received_outers * si.QuantityPerOuter)    AS expected_units,
       CAST(SUM(r.received_qty_txn)
            / NULLIF(SUM(p.received_outers * si.QuantityPerOuter), 0) AS decimal(12,4)) AS ratio_txn_to_expected
FROM receipts                   AS r
JOIN po_lines                   AS p  ON p.PurchaseOrderID = r.PurchaseOrderID
                                     AND p.StockItemID     = r.StockItemID
JOIN Warehouse.StockItems       AS si ON si.StockItemID = r.StockItemID
GROUP BY si.StockItemName, si.QuantityPerOuter
ORDER BY ABS(1 - SUM(r.received_qty_txn)
                 / NULLIF(SUM(p.received_outers * si.QuantityPerOuter), 0)) DESC;
