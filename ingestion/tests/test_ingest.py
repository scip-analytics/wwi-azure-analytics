"""Unit tests with in-memory fakes for the source, the landing zone and the ops store."""

from __future__ import annotations

import datetime as dt
import decimal
import io
import json
import sys
import types
from contextlib import contextmanager

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingest import db
from ingest.__main__ import main
from ingest.config import TABLES, Settings, TableSpec, parse_clock, select_tables
from ingest.extract import arrow_type, build_query, query_params, rows_to_table
from ingest.run import PlanningError, plan_run, run, to_parquet_bytes

D = dt.datetime
WEEK = dt.timedelta(days=7)
END = D(2016, 6, 3)


@pytest.fixture(autouse=True)
def ignore_local_env_file(monkeypatch):
    """main() loads ingestion/.env for local runs; the tests must not pick up a developer's .env."""
    try:
        import dotenv
    except ImportError:
        return
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *args, **kwargs: False)

ORDERS = TableSpec(
    schema="Sales",
    table="Orders",
    kind="transactional",
    key=("OrderID",),
    columns=("OrderID", "OrderDate", "Comments", "LastEditedWhen"),
)
CUSTOMERS = TableSpec(
    schema="Sales",
    table="Customers",
    kind="temporal",
    key=("CustomerID",),
    columns=("CustomerID", "CustomerName", "ValidFrom", "ValidTo"),
)


def col(name, type_code, precision=None, scale=None):
    """A pyodbc-style cursor.description entry."""
    return (name, type_code, None, precision, precision, scale, True)


ORDERS_DESCRIPTION = [
    col("OrderID", int, 10, 0),
    col("OrderDate", dt.date, 10, 0),
    col("Comments", str, 4000, 0),
    col("LastEditedWhen", D, 27, 7),
]
ORDERS_ROWS = [
    (1, dt.date(2015, 12, 30), None, D(2015, 12, 31, 12)),
    # Placed in 2015 but last edited (picked) in 2016: lands in the first replay week.
    (2, dt.date(2015, 12, 31), "late", D(2016, 1, 2, 12)),
    (3, dt.date(2016, 1, 5), None, D(2016, 1, 5, 12)),
    (4, dt.date(2016, 1, 8), None, D(2016, 1, 9, 12)),
]
CUSTOMERS_DESCRIPTION = [
    col("CustomerID", int, 10, 0),
    col("CustomerName", str, 100, 0),
    col("ValidFrom", D, 27, 7),
    col("ValidTo", D, 27, 7),
]
CUSTOMERS_ROWS = [
    (10, "Tailspin v1", D(2013, 1, 1), D(2016, 1, 4)),  # archived version
    (10, "Tailspin v2", D(2016, 1, 4), D(9999, 12, 31)),  # current version
]


class FakeSource:
    def __init__(self, data, batch_rows=10, fail_on=None):
        self.data, self.batch_rows, self.fail_on = data, batch_rows, fail_on
        self.calls, self.closed = [], False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.closed = True

    def read_batches(self, spec, start, end):
        self.calls.append((spec.name, start, end))
        if spec.name == self.fail_on:
            raise RuntimeError("source went away")
        description, rows = self.data[spec.name]
        position = [c[0] for c in description].index(spec.watermark_column)
        selected = [r for r in rows if (start is None or r[position] >= start) and r[position] < end]
        for i in range(0, len(selected), self.batch_rows):
            yield rows_to_table(description, selected[i : i + self.batch_rows])


class FakeSink:
    def __init__(self):
        self.files, self.order = {}, []

    def write(self, path, data):
        self.files[path] = data
        self.order.append(path)

    def location(self, path):
        return f"mem://{path}"


class FakeOps:
    def __init__(self, watermarks=None, fail_commit=False):
        self.watermarks = dict(watermarks or {})
        self.fail_commit = fail_commit
        self.events = []

    def ensure_schema(self):
        self.events.append("ensure_schema")

    def acquire_lock(self):
        self.events.append("acquire_lock")

    def get_watermarks(self):
        return dict(self.watermarks)

    def start_run(self, run_id, clock, started_at, image_tag):
        self.events.append(("start_run", run_id, clock))

    def commit_run(self, run_id, completed_at, results, manifest_path):
        if self.fail_commit:
            raise RuntimeError("database went away")
        for result in results:
            self.watermarks[result.table] = result.window_end
        self.events.append(("commit_run", run_id, manifest_path))

    def fail_run(self, run_id, completed_at, error):
        self.events.append(("fail_run", run_id, error))


FIXED_NOW = D(2026, 11, 30, 18, 0, 0)


def do_run(ops, sink, source, tables=(ORDERS,), until=None):
    return run(
        tables=list(tables),
        ops=ops,
        sink=sink,
        open_source=lambda: source,
        until=until,
        step=WEEK,
        end=END,
        image_tag="test",
        now=lambda: FIXED_NOW,
        make_run_id=lambda started_at: "r1",
    )


def read_parquet(data: bytes) -> pa.Table:
    return pq.read_table(io.BytesIO(data))


# --------------------------------------------------------------------------- planning


def test_first_run_needs_until():
    with pytest.raises(PlanningError, match="--until"):
        plan_run([ORDERS], {}, until=None, step=WEEK, end=END)


def test_initial_load_window_is_open_at_the_start():
    plan = plan_run([ORDERS], {}, until=D(2016, 1, 1), step=WEEK, end=END)
    assert plan.clock == D(2016, 1, 1)
    assert [(w.spec.name, w.start, w.end) for w in plan.windows] == [("Sales.Orders", None, D(2016, 1, 1))]


def test_default_run_advances_one_step():
    plan = plan_run([ORDERS], {"Sales.Orders": D(2016, 1, 1)}, until=None, step=WEEK, end=END)
    assert (plan.windows[0].start, plan.windows[0].end) == (D(2016, 1, 1), D(2016, 1, 8))


def test_newly_registered_table_catches_up_to_the_clock():
    plan = plan_run([ORDERS, CUSTOMERS], {"Sales.Orders": D(2016, 2, 5)}, until=None, step=WEEK, end=END)
    windows = {w.spec.name: (w.start, w.end) for w in plan.windows}
    assert windows == {
        "Sales.Orders": (D(2016, 2, 5), D(2016, 2, 12)),
        "Sales.Customers": (None, D(2016, 2, 12)),
    }


def test_last_step_is_capped_at_replay_end():
    plan = plan_run([ORDERS], {"Sales.Orders": D(2016, 5, 30)}, until=None, step=WEEK, end=END)
    assert plan.clock == END


def test_replay_complete_returns_none():
    assert plan_run([ORDERS], {"Sales.Orders": END}, until=None, step=WEEK, end=END) is None


@pytest.mark.parametrize("until", [D(2016, 1, 1), D(2015, 12, 1)])
def test_until_must_move_the_clock_forward(until):
    with pytest.raises(PlanningError, match="must be after"):
        plan_run([ORDERS], {"Sales.Orders": D(2016, 1, 1)}, until=until, step=WEEK, end=END)


def test_until_cannot_pass_replay_end():
    with pytest.raises(PlanningError, match="REPLAY_END"):
        plan_run([ORDERS], {}, until=D(2016, 7, 1), step=WEEK, end=END)


# --------------------------------------------------------------------------- queries and types


def test_transactional_query_with_both_bounds():
    assert build_query(ORDERS, has_lower_bound=True) == (
        "SELECT [OrderID], [OrderDate], [Comments], [LastEditedWhen] FROM [Sales].[Orders] "
        "WHERE [LastEditedWhen] >= CAST(? AS datetime2(7)) AND [LastEditedWhen] < CAST(? AS datetime2(7)) "
        "ORDER BY [LastEditedWhen], [OrderID]"
    )


def test_initial_query_has_only_the_upper_bound():
    query = build_query(ORDERS, has_lower_bound=False)
    assert "WHERE [LastEditedWhen] < CAST(? AS datetime2(7)) ORDER BY" in query
    assert ">=" not in query


def test_temporal_query_reads_all_versions_on_valid_from():
    query = build_query(CUSTOMERS, has_lower_bound=True)
    assert "FROM [Sales].[Customers] FOR SYSTEM_TIME ALL WHERE [ValidFrom] >=" in query
    assert query.endswith("ORDER BY [ValidFrom], [CustomerID]")


def test_query_params_are_iso_strings():
    assert query_params(None, D(2016, 1, 1)) == ["2016-01-01T00:00:00.000000"]
    assert query_params(D(2016, 1, 1), D(2016, 1, 8)) == ["2016-01-01T00:00:00.000000", "2016-01-08T00:00:00.000000"]


def test_registered_orders_spec():
    spec = TABLES["sales.orders"]
    assert spec.folder == "sales_orders" and spec.bronze_table == "bronze.sales_orders"
    assert len(spec.columns) == 16 and spec.watermark_column == "LastEditedWhen"
    select_list = build_query(spec, True).split(" FROM ")[0].removeprefix("SELECT ")
    assert select_list == ", ".join(f"[{c}]" for c in spec.columns)


def test_folder_names_are_snake_case():
    spec = TableSpec(
        schema="Warehouse",
        table="StockItemTransactions",
        kind="transactional",
        key=("StockItemTransactionID",),
        columns=("StockItemTransactionID", "LastEditedWhen"),
    )
    assert spec.folder == "warehouse_stock_item_transactions"


@pytest.mark.parametrize(
    "kwargs, message",
    [
        (dict(table="Orders; DROP TABLE x"), "plain SQL identifier"),
        (dict(columns=("OrderID", "OrderDate")), "LastEditedWhen"),
        (dict(key=("Missing",)), "Missing"),
        (dict(kind="snapshot"), "Unknown kind"),
    ],
)
def test_invalid_specs_are_rejected(kwargs, message):
    base = dict(schema="Sales", table="Orders", kind="transactional", key=("OrderID",), columns=ORDERS.columns)
    with pytest.raises(ValueError, match=message):
        TableSpec(**{**base, **kwargs})


def test_select_tables():
    assert [s.name for s in select_tables(None)] == [s.name for s in TABLES.values()]
    assert [s.name for s in select_tables(["sales.ORDERS", "Sales.Orders"])] == ["Sales.Orders"]
    assert [s.name for s in select_tables(["Sales.Invoices", "sales.orders"])] == ["Sales.Invoices", "Sales.Orders"]
    with pytest.raises(ValueError, match="Unknown table"):
        select_tables(["Sales.Nope"])


def test_registry_covers_the_kpi_tables_and_keeps_the_exclusions():
    assert {s.name for s in TABLES.values()} == {
        "Sales.Orders", "Sales.OrderLines", "Sales.Invoices", "Sales.InvoiceLines", "Sales.CustomerTransactions",
        "Purchasing.PurchaseOrders", "Purchasing.PurchaseOrderLines", "Purchasing.SupplierTransactions",
        "Warehouse.StockItemTransactions", "Warehouse.StockItemStockGroups",
        "Warehouse.StockItems", "Warehouse.StockGroups", "Purchasing.Suppliers", "Sales.Customers",
        "Sales.CustomerCategories", "Application.TransactionTypes",
    }
    bronze = [s.bronze_table for s in TABLES.values()]
    assert len(bronze) == len(set(bronze))
    for spec in TABLES.values():
        excluded = {"DeliveryLocation", "Photo", "ValidTo"} | {c for c in spec.columns if c.startswith("Bank")}
        assert not excluded & set(spec.columns), spec.name
        assert spec.watermark_column == ("ValidFrom" if spec.kind == "temporal" else "LastEditedWhen")


def test_rows_to_table_uses_the_cursor_types():
    description = [
        col("Id", int, 10, 0),
        col("BigId", int, 19, 0),
        col("Amount", decimal.Decimal, 18, 2),
        col("Flag", bool, 1, 0),
        col("Day", dt.date, 10, 0),
        col("At", D, 27, 7),
        col("Note", str, 50, 0),
    ]
    rows = [
        (1, 2**40, decimal.Decimal("12.50"), True, dt.date(2016, 1, 1), D(2016, 1, 1, 8, 30), "a"),
        (2, None, None, None, None, None, None),
    ]
    table = rows_to_table(description, rows)
    assert table.schema.types == [
        pa.int32(), pa.int64(), pa.decimal128(18, 2), pa.bool_(), pa.date32(), pa.timestamp("us"), pa.string()
    ]
    assert table.column("Amount").to_pylist() == [decimal.Decimal("12.50"), None]


def test_empty_result_keeps_the_schema():
    table = rows_to_table(ORDERS_DESCRIPTION, [])
    assert table.num_rows == 0 and table.column_names == list(ORDERS.columns)


def test_unsupported_type_is_rejected():
    with pytest.raises(TypeError, match="Location"):
        arrow_type(col("Location", object))


def test_timestamps_are_written_as_int96():
    table = pa.table({"At": pa.array([D(2016, 1, 1, 12, 0, 0, 123456)], pa.timestamp("us"))})
    parquet = pq.ParquetFile(io.BytesIO(to_parquet_bytes(table)))
    assert parquet.schema.column(0).physical_type == "INT96"


# --------------------------------------------------------------------------- runs


def test_initial_run_lands_parts_then_manifest_then_commits():
    ops, sink = FakeOps(), FakeSink()
    source = FakeSource({"Sales.Orders": (ORDERS_DESCRIPTION, ORDERS_ROWS)})
    outcome = do_run(ops, sink, source, until=D(2016, 1, 1))

    part = "sales_orders/load_date=2016-01-01/run_id=r1/part-00000.parquet"
    manifest = "_runs/load_date=2016-01-01/run_id=r1/_SUCCESS.json"
    assert sink.order == [part, manifest]  # the manifest is written last
    assert ops.events == ["ensure_schema", "acquire_lock", ("start_run", "r1", D(2016, 1, 1)), ("commit_run", "r1", manifest)]
    assert ops.watermarks == {"Sales.Orders": D(2016, 1, 1)}
    assert (outcome.status, outcome.rows_total) == ("succeeded", 1)
    assert source.closed

    landed = read_parquet(sink.files[part])
    assert landed.column("OrderID").to_pylist() == [1]  # order 2 was last edited in 2016
    assert landed.column_names[-5:] == ["_run_id", "_extracted_at_utc", "_window_start", "_window_end", "_scenario_id"]
    assert landed.column("_window_start").to_pylist() == [None]
    assert landed.column("_scenario_id").to_pylist() == [None]

    body = json.loads(sink.files[manifest])
    assert body["clock"] == "2016-01-01T00:00:00" and body["rows_total"] == 1
    assert body["tables"] == [
        {
            "table": "Sales.Orders",
            "bronze_table": "bronze.sales_orders",
            "watermark_column": "LastEditedWhen",
            "window_start": None,
            "window_end": "2016-01-01T00:00:00",
            "row_count": 1,
            "folder": "sales_orders/load_date=2016-01-01/run_id=r1",
            "files": [{"path": part, "rows": 1, "bytes": len(sink.files[part])}],
        }
    ]


def test_replay_step_splits_into_part_files():
    ops, sink = FakeOps({"Sales.Orders": D(2016, 1, 1)}), FakeSink()
    source = FakeSource({"Sales.Orders": (ORDERS_DESCRIPTION, ORDERS_ROWS)}, batch_rows=1)
    do_run(ops, sink, source)

    assert source.calls == [("Sales.Orders", D(2016, 1, 1), D(2016, 1, 8))]
    parts = sorted(p for p in sink.files if p.endswith(".parquet"))
    assert [p.rsplit("/", 1)[1] for p in parts] == ["part-00000.parquet", "part-00001.parquet"]
    assert [read_parquet(sink.files[p]).column("OrderID")[0].as_py() for p in parts] == [2, 3]
    assert ops.watermarks["Sales.Orders"] == D(2016, 1, 8)


def test_empty_window_writes_no_parts_but_still_advances():
    ops, sink = FakeOps({"Sales.Orders": D(2016, 5, 27)}), FakeSink()
    do_run(ops, sink, FakeSource({"Sales.Orders": (ORDERS_DESCRIPTION, ORDERS_ROWS)}))

    assert list(sink.files) == ["_runs/load_date=2016-06-03/run_id=r1/_SUCCESS.json"]
    table = json.loads(sink.files["_runs/load_date=2016-06-03/run_id=r1/_SUCCESS.json"])["tables"][0]
    assert (table["row_count"], table["files"]) == (0, [])
    assert ops.watermarks["Sales.Orders"] == END


def test_one_manifest_covers_every_table_of_the_run():
    ops, sink = FakeOps(), FakeSink()
    source = FakeSource(
        {"Sales.Orders": (ORDERS_DESCRIPTION, ORDERS_ROWS), "Sales.Customers": (CUSTOMERS_DESCRIPTION, CUSTOMERS_ROWS)}
    )
    do_run(ops, sink, source, tables=(ORDERS, CUSTOMERS), until=D(2016, 1, 8))

    manifests = [p for p in sink.files if p.endswith("_SUCCESS.json")]
    assert manifests == ["_runs/load_date=2016-01-08/run_id=r1/_SUCCESS.json"]
    tables = {t["table"]: t["row_count"] for t in json.loads(sink.files[manifests[0]])["tables"]}
    assert tables == {"Sales.Orders": 3, "Sales.Customers": 2}  # both customer versions started before the clock


def test_failure_before_the_manifest_keeps_the_watermark():
    ops, sink = FakeOps({"Sales.Orders": D(2016, 1, 1)}), FakeSink()
    source = FakeSource({"Sales.Orders": (ORDERS_DESCRIPTION, ORDERS_ROWS)}, fail_on="Sales.Orders")
    with pytest.raises(RuntimeError, match="source went away"):
        do_run(ops, sink, source)

    assert not any(p.endswith("_SUCCESS.json") for p in sink.files)
    assert ops.watermarks == {"Sales.Orders": D(2016, 1, 1)}
    assert ops.events[-1] == ("fail_run", "r1", "RuntimeError: source went away")


def test_failure_after_the_manifest_is_at_least_once():
    ops, sink = FakeOps({"Sales.Orders": D(2016, 1, 1)}, fail_commit=True), FakeSink()
    with pytest.raises(RuntimeError, match="database went away"):
        do_run(ops, sink, FakeSource({"Sales.Orders": (ORDERS_DESCRIPTION, ORDERS_ROWS)}))

    # The batch is complete and may be loaded, but the window is not committed:
    # the next run lands it again, so downstream models deduplicate on the key.
    assert any(p.endswith("_SUCCESS.json") for p in sink.files)
    assert ops.watermarks == {"Sales.Orders": D(2016, 1, 1)}
    assert ops.events[-1][0] == "fail_run"


def test_nothing_to_do_never_opens_the_source():
    def open_source():
        raise AssertionError("the source database must not be woken up")

    outcome = run(
        tables=[ORDERS],
        ops=FakeOps({"Sales.Orders": END}),
        sink=FakeSink(),
        open_source=open_source,
        until=None,
        step=WEEK,
        end=END,
        image_tag="test",
    )
    assert outcome.status == "nothing_to_do"


# --------------------------------------------------------------------------- connection and settings


class FakeCredential:
    def get_token(self, scope):
        assert scope == db.SQL_SCOPE
        return types.SimpleNamespace(token="tok")


def fake_pyodbc(failures):
    module = types.ModuleType("pyodbc")

    class Error(Exception):
        pass

    module.Error = Error
    module.calls = []

    def connect(conn_str, attrs_before, timeout, autocommit):
        module.calls.append((conn_str, attrs_before, timeout, autocommit))
        if failures:
            raise Error(failures.pop(0))
        return types.SimpleNamespace(timeout=None)

    module.connect = connect
    return module


def test_connect_retries_while_the_database_resumes(monkeypatch):
    module = fake_pyodbc(["[42000] Database 'wwi_source' is not currently available (40613)"] * 2)
    monkeypatch.setitem(sys.modules, "pyodbc", module)
    sleeps = []
    conn = db.connect("srv", "wwi_source", FakeCredential(), driver="ODBC Driver 18 for SQL Server", sleep=sleeps.append)

    assert sleeps == [10.0, 20.0] and len(module.calls) == 3
    conn_str, attrs, timeout, autocommit = module.calls[-1]
    assert conn_str.startswith("Driver={ODBC Driver 18 for SQL Server};Server=tcp:srv,1433;Database=wwi_source;")
    token = "tok".encode("utf-16-le")
    assert attrs == {1256: len(token).to_bytes(4, "little") + token}
    assert (timeout, autocommit, conn.timeout) == (60, False, 600)


def test_connect_does_not_retry_a_login_failure(monkeypatch):
    module = fake_pyodbc(["[28000] Login failed for user '<token-identified principal>'. (18456)"])
    monkeypatch.setitem(sys.modules, "pyodbc", module)
    with pytest.raises(module.Error):
        db.connect("srv", "wwi_dw", FakeCredential(), driver="d", sleep=lambda s: None)
    assert len(module.calls) == 1


def test_settings_from_env():
    with pytest.raises(ValueError, match="SQL_SERVER"):
        Settings.from_env({})
    settings = Settings.from_env({"SQL_SERVER": "srv", "REPLAY_END": "2016-06-03", "STEP_DAYS": "14"})
    assert (settings.source_database, settings.ops_database, settings.adls_container) == ("wwi_source", "wwi_dw", "raw")
    assert (settings.replay_end, settings.step_days) == (END, 14)


def test_parse_clock_rejects_time_zones():
    assert parse_clock("2016-01-01") == D(2016, 1, 1)
    with pytest.raises(ValueError):
        parse_clock("2016-01-01T00:00:00+01:00")


def test_cli_rejects_unknown_tables_before_connecting(monkeypatch):
    monkeypatch.setenv("SQL_SERVER", "srv")
    monkeypatch.setenv("ADLS_ACCOUNT", "acct")
    assert main(["--tables", "Sales.Nope"]) == 2


def test_cli_requires_adls_unless_dry_run(monkeypatch):
    monkeypatch.setenv("SQL_SERVER", "srv")
    monkeypatch.delenv("ADLS_ACCOUNT", raising=False)
    assert main([]) == 2


# --------------------------------------------------------------------------- stock reference export


def test_reference_export_writes_the_dbt_seed(tmp_path):
    from decimal import Decimal

    from ingest.reference import DEFAULT_OUTPUT, export

    class Cursor:
        description = [
            ("stock_item_id",), ("quantity_on_hand",), ("opening_quantity",),
            ("last_cost_price",), ("reorder_level",), ("target_stock_level",),
        ]

        def execute(self, sql):
            assert "Warehouse.StockItemHoldings" in sql and "Warehouse.StockItemTransactions" in sql

        def fetchall(self):
            return [(1, 10, Decimal("-5.000"), Decimal("1.50"), 3, None), (2, 0, Decimal("0.000"), Decimal("2.00"), 1, 4)]

        def close(self):
            pass

    class Conn:
        def cursor(self):
            return Cursor()

    path = tmp_path / "seeds" / "stock_item_reference.csv"
    assert export(Conn(), path) == 2
    assert path.read_text(encoding="utf-8").splitlines() == [
        "stock_item_id,quantity_on_hand,opening_quantity,last_cost_price,reorder_level,target_stock_level",
        "1,10,-5.000,1.50,3,",
        "2,0,0.000,2.00,1,4",
    ]
    assert DEFAULT_OUTPUT.parts[-3:] == ("dbt", "seeds", "stock_item_reference.csv")
