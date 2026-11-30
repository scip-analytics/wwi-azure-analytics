/* ============================================================================
   post_meeting_queries.sql
   The six follow-up queries from the 19 Nov exploration session (see the
   "Open questions and pending definitions" section of the summary doc).

   How to run: paste and run ONE block at a time in the portal Query editor
   (wwi_source). Each block returns a single result set.
   Cost: the whole database is under 700 MB and the largest tables have
   ~230k rows; each block runs in seconds and uses a negligible share of
   the free vCore-second allowance.

   F1  Backorders by item: are they concentrated on the 9 flagged items?
   F2  Late and open orders: do they contain the 9 flagged items?
   F3  Ledger balance identity for supplier (and customer, as a control)
   F4  Customer invoice total in the ledger vs invoice lines: exact match?
   F5  Revenue growth decomposition by customer category and year
   F6  Jan-May 2016 vs Jan-May 2015, like-for-like

   "Flagged item" in F1/F2 uses the same rule as the data quality flag in
   the contract: implied opening balance < 0, where
   implied opening balance = QuantityOnHand - SUM(all stock movements).
   ============================================================================ */


/* ---------------------------------------------------------------------------
   F1. Backorders by item
   Purpose
     Confirm the customer-side path of the key finding: backorders are
     concentrated on the 9 items whose stock balance was never updated.
     I3 only showed this at supplier level.
   Expected result
     The rows with is_flagged = 1 sit at the top, and cumulative_share is
     already close to 1 after those rows.
   How to read it
     If unflagged items carry a large share of backordered quantity,
     backorders have other causes too and the chain story must be softened.
   --------------------------------------------------------------------------- */
WITH net AS (
    SELECT StockItemID, SUM(Quantity) AS net_qty
    FROM Warehouse.StockItemTransactions
    GROUP BY StockItemID
),
flagged AS (
    SELECT h.StockItemID,
           CASE WHEN h.QuantityOnHand - ISNULL(n.net_qty, 0) < 0 THEN 1 ELSE 0 END AS is_flagged
    FROM Warehouse.StockItemHoldings AS h
    LEFT JOIN net                    AS n ON n.StockItemID = h.StockItemID
),
bo AS (
    SELECT ol.StockItemID,
           SUM(ol.Quantity)          AS backordered_qty,
           COUNT(DISTINCT o.OrderID) AS backorder_events
    FROM Sales.Orders     AS o
    JOIN Sales.OrderLines AS ol ON ol.OrderID = o.BackorderOrderID
    WHERE o.BackorderOrderID IS NOT NULL
    GROUP BY ol.StockItemID
)
SELECT si.StockItemName,
       s.SupplierName,
       f.is_flagged,
       b.backorder_events,
       b.backordered_qty,
       CAST(b.backordered_qty * 1.0 / SUM(b.backordered_qty) OVER () AS decimal(9,4)) AS share_of_backordered_qty,
       CAST(SUM(b.backordered_qty) OVER (ORDER BY b.backordered_qty DESC, b.StockItemID
                                         ROWS UNBOUNDED PRECEDING) * 1.0
            / SUM(b.backordered_qty) OVER () AS decimal(9,4))                        AS cumulative_share
FROM bo                       AS b
JOIN Warehouse.StockItems     AS si ON si.StockItemID = b.StockItemID
JOIN Purchasing.Suppliers     AS s  ON s.SupplierID = si.SupplierID
JOIN flagged                  AS f  ON f.StockItemID = b.StockItemID
ORDER BY b.backordered_qty DESC;


/* ---------------------------------------------------------------------------
   F2. Late and open orders vs the 9 flagged items
   Purpose
     Check whether the long delays and the never-picked backlog seen in S2
     come from orders that contain flagged items.
   Status buckets (as of the end of the data)
     1 open: not picked
     2 open: picked, no confirmed delivery
     3 delivered on time      (delivery date <= ExpectedDeliveryDate)
     4-6 delivered late, by days late
   Expected result
     share_with_flagged_item is low for "3 delivered on time" and close to 1
     for "1 open: not picked" and "6 late over 90 days"; those buckets are
     also mostly backorder orders (share_backorder_orders close to 1).
   How to read it
     The on-time bucket is the baseline. If the late and open buckets do not
     stand clearly above it, the delay path is not explained by the 9 items.
   --------------------------------------------------------------------------- */
WITH net AS (
    SELECT StockItemID, SUM(Quantity) AS net_qty
    FROM Warehouse.StockItemTransactions
    GROUP BY StockItemID
),
flagged AS (
    SELECT h.StockItemID,
           CASE WHEN h.QuantityOnHand - ISNULL(n.net_qty, 0) < 0 THEN 1 ELSE 0 END AS is_flagged
    FROM Warehouse.StockItemHoldings AS h
    LEFT JOIN net                    AS n ON n.StockItemID = h.StockItemID
),
flagged_orders AS (
    SELECT DISTINCT ol.OrderID
    FROM Sales.OrderLines AS ol
    JOIN flagged          AS f ON f.StockItemID = ol.StockItemID
    WHERE f.is_flagged = 1
),
backorder_orders AS (
    SELECT DISTINCT BackorderOrderID AS OrderID
    FROM Sales.Orders
    WHERE BackorderOrderID IS NOT NULL
),
order_status AS (
    SELECT o.OrderID,
           CASE
             WHEN o.PickingCompletedWhen IS NULL THEN '1 open: not picked'
             WHEN i.ConfirmedDeliveryTime IS NULL THEN '2 open: picked, no confirmed delivery'
             WHEN CAST(i.ConfirmedDeliveryTime AS date) <= o.ExpectedDeliveryDate THEN '3 delivered on time'
             WHEN DATEDIFF(day, o.ExpectedDeliveryDate, CAST(i.ConfirmedDeliveryTime AS date)) <= 7 THEN '4 late 1-7 days'
             WHEN DATEDIFF(day, o.ExpectedDeliveryDate, CAST(i.ConfirmedDeliveryTime AS date)) <= 90 THEN '5 late 8-90 days'
             ELSE '6 late over 90 days'
           END                                                AS order_status,
           CASE WHEN fo.OrderID IS NOT NULL THEN 1 ELSE 0 END AS has_flagged_item,
           CASE WHEN bk.OrderID IS NOT NULL THEN 1 ELSE 0 END AS is_backorder_order
    FROM Sales.Orders          AS o
    LEFT JOIN Sales.Invoices   AS i  ON i.OrderID = o.OrderID AND i.IsCreditNote = 0
    LEFT JOIN flagged_orders   AS fo ON fo.OrderID = o.OrderID
    LEFT JOIN backorder_orders AS bk ON bk.OrderID = o.OrderID
)
SELECT order_status,
       COUNT(*)                                          AS orders,
       SUM(has_flagged_item)                             AS orders_with_flagged_item,
       CAST(AVG(has_flagged_item * 1.0) AS decimal(9,4))   AS share_with_flagged_item,
       SUM(is_backorder_order)                           AS backorder_orders,
       CAST(AVG(is_backorder_order * 1.0) AS decimal(9,4)) AS share_backorder_orders
FROM order_status
GROUP BY order_status
ORDER BY order_status;


/* ---------------------------------------------------------------------------
   F3. Ledger balance identity: SUM(TransactionAmount) = SUM(OutstandingBalance)
   Purpose
     Verify the identity on the supplier ledger. The customer ledger already
     passed in S3 and is included as a control.
   Expected result
     Both rows PASS with gap = 0.
   How to read it
     A FAIL on the supplier row usually means a different sign convention.
     Group the supplier ledger by TransactionTypeName to see which type
     breaks it before turning this into a dbt test.
   --------------------------------------------------------------------------- */
SELECT 'Customer'                                         AS ledger,
       SUM(TransactionAmount)                             AS sum_transaction_amount,
       SUM(OutstandingBalance)                            AS sum_outstanding_balance,
       SUM(TransactionAmount) - SUM(OutstandingBalance)   AS gap,
       CASE WHEN SUM(TransactionAmount) = SUM(OutstandingBalance) THEN 'PASS' ELSE 'FAIL' END AS result
FROM Sales.CustomerTransactions
UNION ALL
SELECT 'Supplier',
       SUM(TransactionAmount),
       SUM(OutstandingBalance),
       SUM(TransactionAmount) - SUM(OutstandingBalance),
       CASE WHEN SUM(TransactionAmount) = SUM(OutstandingBalance) THEN 'PASS' ELSE 'FAIL' END
FROM Purchasing.SupplierTransactions;


/* ---------------------------------------------------------------------------
   F4. Customer invoice amounts: ledger vs invoice lines, per invoice
       incl. tax: ledger TransactionAmount  vs SUM(InvoiceLines.ExtendedPrice)
       excl. tax: ledger AmountExcludingTax vs SUM(Quantity * UnitPrice)
   Purpose
     S3 and S1a only matched roughly at the total level. This checks whether
     the two sources agree exactly, invoice by invoice.
   Expected result
     invoices_missing_in_ledger = 0, ledger_invoices_without_lines = 0,
     exact_matches_incl_tax = exact_matches_excl_tax = invoices_compared,
     all gaps = 0.
   How to read it
     A small non-zero max gap (cents) means rounding: the dbt test then needs
     a tolerance. Large gaps or missing invoices mean the two sources must
     not be mixed in one KPI.
   --------------------------------------------------------------------------- */
WITH ledger AS (
    SELECT ct.InvoiceID,
           SUM(ct.TransactionAmount)  AS ledger_incl_tax,
           SUM(ct.AmountExcludingTax) AS ledger_excl_tax
    FROM Sales.CustomerTransactions   AS ct
    JOIN Application.TransactionTypes AS tt ON tt.TransactionTypeID = ct.TransactionTypeID
    WHERE tt.TransactionTypeName = 'Customer Invoice'
    GROUP BY ct.InvoiceID
),
lines AS (
    SELECT InvoiceID,
           SUM(ExtendedPrice)        AS lines_incl_tax,
           SUM(Quantity * UnitPrice) AS lines_excl_tax
    FROM Sales.InvoiceLines
    GROUP BY InvoiceID
)
SELECT COUNT(*)                                                                    AS invoices_compared,
       SUM(CASE WHEN g.InvoiceID IS NULL THEN 1 ELSE 0 END)                        AS invoices_missing_in_ledger,
       SUM(CASE WHEN l.InvoiceID IS NULL THEN 1 ELSE 0 END)                        AS ledger_invoices_without_lines,
       SUM(CASE WHEN g.ledger_incl_tax = l.lines_incl_tax THEN 1 ELSE 0 END)       AS exact_matches_incl_tax,
       MAX(ABS(g.ledger_incl_tax - l.lines_incl_tax))                              AS max_abs_gap_incl_tax,
       SUM(g.ledger_incl_tax) - SUM(l.lines_incl_tax)                              AS total_gap_incl_tax,
       SUM(CASE WHEN g.ledger_excl_tax = l.lines_excl_tax THEN 1 ELSE 0 END)       AS exact_matches_excl_tax,
       MAX(ABS(g.ledger_excl_tax - l.lines_excl_tax))                              AS max_abs_gap_excl_tax,
       SUM(g.ledger_excl_tax) - SUM(l.lines_excl_tax)                              AS total_gap_excl_tax
FROM ledger                AS g
FULL OUTER JOIN lines      AS l ON l.InvoiceID = g.InvoiceID;


/* ---------------------------------------------------------------------------
   F5. Revenue growth decomposition by customer category and year
       revenue = active customers x invoices per customer x revenue per invoice
       (one order has one invoice, so invoices = orders)
   Purpose
     Find which factor drives the faster growth of the smaller customer
     categories seen in S1a: more customers, more orders per customer, or
     bigger orders.
   Expected result
     For each category and year the three factors multiply back to revenue
     (up to rounding). Year-on-year columns show which factor moves most.
     2016 covers Jan-May only, so its year-on-year columns are left empty;
     F6 handles 2016.
   How to read it
     Compare the yoy_* columns of the small categories with Novelty Shop.
     The factor that differs most is the answer to "where does growth come
     from".
   --------------------------------------------------------------------------- */
WITH base AS (
    SELECT cc.CustomerCategoryName           AS customer_category,
           YEAR(i.InvoiceDate)               AS invoice_year,
           COUNT(DISTINCT i.CustomerID)      AS active_customers,
           COUNT(DISTINCT i.InvoiceID)       AS invoices,
           SUM(il.Quantity * il.UnitPrice)   AS revenue_excl_tax
    FROM Sales.Invoices           AS i
    JOIN Sales.InvoiceLines       AS il ON il.InvoiceID = i.InvoiceID
    JOIN Sales.Customers          AS c  ON c.CustomerID = i.CustomerID
    JOIN Sales.CustomerCategories AS cc ON cc.CustomerCategoryID = c.CustomerCategoryID
    WHERE i.IsCreditNote = 0
    GROUP BY cc.CustomerCategoryName, YEAR(i.InvoiceDate)
),
factors AS (
    SELECT customer_category,
           invoice_year,
           active_customers,
           invoices,
           revenue_excl_tax,
           invoices * 1.0 / active_customers AS invoices_per_customer,
           revenue_excl_tax / invoices       AS revenue_per_invoice
    FROM base
)
SELECT customer_category,
       invoice_year,
       CASE WHEN invoice_year = 2016 THEN 'Jan-May only' ELSE '' END AS note,
       active_customers,
       CAST(invoices_per_customer AS decimal(12,2))                  AS invoices_per_customer,
       CAST(revenue_per_invoice AS decimal(18,2))                    AS revenue_per_invoice,
       revenue_excl_tax,
       CASE WHEN invoice_year = 2016 THEN NULL ELSE CAST(
         active_customers * 1.0
         / NULLIF(LAG(active_customers) OVER (PARTITION BY customer_category ORDER BY invoice_year), 0) - 1
         AS decimal(9,4)) END                                        AS yoy_active_customers,
       CASE WHEN invoice_year = 2016 THEN NULL ELSE CAST(
         invoices_per_customer
         / NULLIF(LAG(invoices_per_customer) OVER (PARTITION BY customer_category ORDER BY invoice_year), 0) - 1
         AS decimal(9,4)) END                                        AS yoy_invoices_per_customer,
       CASE WHEN invoice_year = 2016 THEN NULL ELSE CAST(
         revenue_per_invoice
         / NULLIF(LAG(revenue_per_invoice) OVER (PARTITION BY customer_category ORDER BY invoice_year), 0) - 1
         AS decimal(9,4)) END                                        AS yoy_revenue_per_invoice,
       CASE WHEN invoice_year = 2016 THEN NULL ELSE CAST(
         revenue_excl_tax
         / NULLIF(LAG(revenue_excl_tax) OVER (PARTITION BY customer_category ORDER BY invoice_year), 0) - 1
         AS decimal(9,4)) END                                        AS yoy_revenue
FROM factors
ORDER BY customer_category, invoice_year;


/* ---------------------------------------------------------------------------
   F6. Jan-May 2016 vs Jan-May 2015, like-for-like, by customer category
   Purpose
     2016 only has five months of data, so full-year comparisons are
     meaningless. This compares the same five months to see whether growth
     continued, slowed or reversed in 2016.
   Expected result
     One row per category plus an "All categories" row, with revenue,
     invoices and active customers for both periods and the revenue growth.
   How to read it
     Compare yoy_revenue here with the 2014 -> 2015 yoy_revenue from F5.
     Caveats: the last days of May 2016 can be slightly short because
     invoicing lags ordering by about a day, and the two periods differ by
     a leap day and in the number of weekdays.
   --------------------------------------------------------------------------- */
WITH base AS (
    SELECT cc.CustomerCategoryName      AS customer_category,
           YEAR(i.InvoiceDate)          AS invoice_year,
           i.CustomerID,
           i.InvoiceID,
           il.Quantity * il.UnitPrice   AS revenue
    FROM Sales.Invoices           AS i
    JOIN Sales.InvoiceLines       AS il ON il.InvoiceID = i.InvoiceID
    JOIN Sales.Customers          AS c  ON c.CustomerID = i.CustomerID
    JOIN Sales.CustomerCategories AS cc ON cc.CustomerCategoryID = c.CustomerCategoryID
    WHERE i.IsCreditNote = 0
      AND YEAR(i.InvoiceDate) IN (2015, 2016)
      AND MONTH(i.InvoiceDate) BETWEEN 1 AND 5
)
SELECT ISNULL(customer_category, 'All categories')                             AS customer_category,
       SUM(CASE WHEN invoice_year = 2015 THEN revenue END)                     AS revenue_jan_may_2015,
       SUM(CASE WHEN invoice_year = 2016 THEN revenue END)                     AS revenue_jan_may_2016,
       CAST(SUM(CASE WHEN invoice_year = 2016 THEN revenue END)
            / NULLIF(SUM(CASE WHEN invoice_year = 2015 THEN revenue END), 0) - 1
            AS decimal(9,4))                                                   AS yoy_revenue,
       COUNT(DISTINCT CASE WHEN invoice_year = 2015 THEN InvoiceID END)        AS invoices_2015,
       COUNT(DISTINCT CASE WHEN invoice_year = 2016 THEN InvoiceID END)        AS invoices_2016,
       COUNT(DISTINCT CASE WHEN invoice_year = 2015 THEN CustomerID END)       AS active_customers_2015,
       COUNT(DISTINCT CASE WHEN invoice_year = 2016 THEN CustomerID END)       AS active_customers_2016
FROM base
GROUP BY ROLLUP (customer_category)
ORDER BY GROUPING(customer_category), customer_category;
