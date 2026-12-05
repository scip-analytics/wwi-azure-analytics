"""Export the stock reference for dbt: python -m ingest.reference

Writes dbt/seeds/stock_item_reference.csv with one row per stock item:

- quantity_on_hand, last_cost_price, reorder_level, target_stock_level from
  Warehouse.StockItemHoldings (the current state, last edited 2016-05-31);
- opening_quantity = QuantityOnHand minus the net of all stock movements, i.e. the stock
  before the first movement. Stock on any day = opening_quantity + movements up to that day.

StockItemHoldings is not part of the weekly replay (it holds only the current state), so
this one-off export is how the warehouse gets it. Run it once; rerun only if the source changes.
"""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path
from typing import Any, Sequence

from .config import Settings

QUERY = """
SELECT
    h.StockItemID                                AS stock_item_id,
    h.QuantityOnHand                             AS quantity_on_hand,
    h.QuantityOnHand - COALESCE(t.net_quantity, 0) AS opening_quantity,
    h.LastCostPrice                              AS last_cost_price,
    h.ReorderLevel                               AS reorder_level,
    h.TargetStockLevel                           AS target_stock_level
FROM Warehouse.StockItemHoldings AS h
LEFT JOIN (
    SELECT StockItemID, SUM(Quantity) AS net_quantity
    FROM Warehouse.StockItemTransactions
    GROUP BY StockItemID
) AS t
    ON t.StockItemID = h.StockItemID
ORDER BY h.StockItemID;
"""

DEFAULT_OUTPUT = Path(__file__).resolve().parents[2] / "dbt" / "seeds" / "stock_item_reference.csv"


def write_csv(path: Path, columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(["" if value is None else value for value in row] for row in rows)


def export(conn: Any, path: Path) -> int:
    cursor = conn.cursor()
    try:
        cursor.execute(QUERY)
        columns = [column[0] for column in cursor.description]
        rows = cursor.fetchall()
    finally:
        cursor.close()
    write_csv(path, columns, rows)
    return len(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ingest.reference", description=__doc__.splitlines()[0])
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help=f"Default: {DEFAULT_OUTPUT}")
    args = parser.parse_args(argv)

    try:
        from dotenv import load_dotenv  # optional, for local development
    except ImportError:
        pass
    else:
        load_dotenv()

    try:
        settings = Settings.from_env()
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    from azure.identity import DefaultAzureCredential

    from .db import connect

    credential = DefaultAzureCredential(process_timeout=60)
    conn = connect(settings.sql_server, settings.source_database, credential, driver=settings.odbc_driver)
    try:
        count = export(conn, args.output)
    finally:
        conn.close()
    print(f"wrote {count} stock items to {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
