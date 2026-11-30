/* ============================================================================
   check_watermark_range.sql  (run once in the Query editor on wwi_source)

   The replay windows assume LastEditedWhen holds simulated dates (2013-2016),
   not the date the sample database was built. Check that before the first load.

   Expected:
     min_last_edited ~ 2013-01-01, max_last_edited ~ 2016-05-31
     rows_never_loaded = 0          (nothing at or after REPLAY_END 2016-06-03)
     edited_before_ordered = 0      (no edit before the order date)
     rows_initial_load + rows_replay = total_rows
   late_arriving shows orders placed in 2015 but last edited in 2016: they land
   in a replay week, not in the initial load, because the source only keeps the
   final state of each row.
   ============================================================================ */
SELECT COUNT(*)                                                                    AS total_rows,
       MIN(LastEditedWhen)                                                         AS min_last_edited,
       MAX(LastEditedWhen)                                                         AS max_last_edited,
       SUM(CASE WHEN LastEditedWhen <  '2016-01-01' THEN 1 ELSE 0 END)             AS rows_initial_load,
       SUM(CASE WHEN LastEditedWhen >= '2016-01-01'
                 AND LastEditedWhen <  '2016-06-03' THEN 1 ELSE 0 END)             AS rows_replay,
       SUM(CASE WHEN LastEditedWhen >= '2016-06-03' THEN 1 ELSE 0 END)             AS rows_never_loaded,
       SUM(CASE WHEN CAST(LastEditedWhen AS date) < OrderDate THEN 1 ELSE 0 END)   AS edited_before_ordered,
       SUM(CASE WHEN OrderDate < '2016-01-01'
                 AND LastEditedWhen >= '2016-01-01' THEN 1 ELSE 0 END)             AS late_arriving
FROM Sales.Orders;
