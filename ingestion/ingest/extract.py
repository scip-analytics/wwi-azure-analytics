"""Read one table window from the source database as Arrow batches."""

from __future__ import annotations

import datetime as dt
import decimal
from typing import Any, Iterator, Sequence

import pyarrow as pa

from .config import TableSpec


def build_query(spec: TableSpec, has_lower_bound: bool) -> str:
    """SELECT for the half-open window [lower, upper) on the watermark column.

    The bounds are passed as ISO strings and cast in SQL, so the comparison runs at
    datetime2(7) precision whatever type the driver would bind a datetime as.
    Sorting makes the same window always produce the same files.
    """
    columns = ", ".join(f"[{c}]" for c in spec.columns)
    source = f"[{spec.schema}].[{spec.table}]"
    if spec.kind == "temporal":
        source += " FOR SYSTEM_TIME ALL"
    watermark = f"[{spec.watermark_column}]"
    predicates = [f"{watermark} < CAST(? AS datetime2(7))"]
    if has_lower_bound:
        predicates.insert(0, f"{watermark} >= CAST(? AS datetime2(7))")
    order_by = ", ".join(f"[{c}]" for c in (spec.watermark_column, *spec.key))
    return f"SELECT {columns} FROM {source} WHERE {' AND '.join(predicates)} ORDER BY {order_by}"


def query_params(window_start: dt.datetime | None, window_end: dt.datetime) -> list[str]:
    bounds = [window_end] if window_start is None else [window_start, window_end]
    return [bound.isoformat(timespec="microseconds") for bound in bounds]


def arrow_type(column: Sequence[Any]) -> pa.DataType:
    """Map one pyodbc cursor.description entry to an Arrow type.

    The entry is (name, type_code, display_size, internal_size, precision, scale, null_ok).
    """
    name, type_code, _, _, precision, scale, _ = column
    if type_code is bool:
        return pa.bool_()
    if type_code is int:  # tinyint/smallint/int report precision <= 10, bigint 19
        return pa.int32() if (precision or 19) <= 10 else pa.int64()
    if type_code is decimal.Decimal:
        return pa.decimal128(precision, scale)
    if type_code is float:
        return pa.float64()
    if type_code is str:
        return pa.string()
    if type_code is dt.datetime:
        return pa.timestamp("us")
    if type_code is dt.date:
        return pa.date32()
    if type_code is dt.time:
        return pa.time64("us")
    if type_code in (bytes, bytearray):
        return pa.binary()
    raise TypeError(f"Unsupported source type for column {name}: {type_code!r}")


def rows_to_table(description: Sequence[Sequence[Any]], rows: Sequence[Sequence[Any]]) -> pa.Table:
    """Build an Arrow table with a fixed schema taken from the cursor, not inferred from values."""
    schema = pa.schema([pa.field(column[0], arrow_type(column), nullable=True) for column in description])
    columns = list(zip(*rows)) if rows else [[] for _ in description]
    arrays = [pa.array(values, type=field.type) for values, field in zip(columns, schema)]
    return pa.Table.from_arrays(arrays, schema=schema)


class SqlSource:
    """Reads windows from wwi_source over one connection for the whole run."""

    def __init__(self, conn: Any, batch_rows: int) -> None:
        self._conn = conn
        self._batch_rows = batch_rows

    def __enter__(self) -> "SqlSource":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self._conn.close()

    def read_batches(
        self, spec: TableSpec, window_start: dt.datetime | None, window_end: dt.datetime
    ) -> Iterator[pa.Table]:
        cursor = self._conn.cursor()
        try:
            cursor.execute(build_query(spec, window_start is not None), query_params(window_start, window_end))
            description = cursor.description
            while True:
                rows = cursor.fetchmany(self._batch_rows)
                if not rows:
                    break
                yield rows_to_table(description, rows)
        finally:
            cursor.close()
