"""Runtime settings and the registry of source tables to extract."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Mapping

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_CAMEL_BOUNDARY = re.compile(r"(?<!^)(?=[A-Z])")


def _identifier(name: str) -> str:
    """Accept only plain SQL identifiers, so names can be bracket-quoted safely."""
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(f"Not a plain SQL identifier: {name!r}")
    return name


def _snake(name: str) -> str:
    return _CAMEL_BOUNDARY.sub("_", name).lower()


@dataclass(frozen=True)
class TableSpec:
    """One source table and how to extract it.

    kind="transactional": rows carry LastEditedWhen, which changes on every insert
        and edit; the window is applied to it.
    kind="temporal": system-versioned table; every version (current and *_Archive)
        is read with FOR SYSTEM_TIME ALL and windowed on ValidFrom. This is the
        input for SCD2 dimensions in dbt.
    """

    schema: str
    table: str
    kind: Literal["transactional", "temporal"]
    key: tuple[str, ...]
    columns: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.kind not in ("transactional", "temporal"):
            raise ValueError(f"Unknown kind for {self.schema}.{self.table}: {self.kind!r}")
        for name in (self.schema, self.table, *self.key, *self.columns):
            _identifier(name)
        if len(set(self.columns)) != len(self.columns):
            raise ValueError(f"Duplicate column in {self.name}")
        for required in (*self.key, self.watermark_column):
            if required not in self.columns:
                raise ValueError(f"{self.name}: the column list must include {required}")

    @property
    def name(self) -> str:
        """Canonical name, also the key in ops.ingest_watermark, e.g. Sales.Orders."""
        return f"{self.schema}.{self.table}"

    @property
    def folder(self) -> str:
        """Landing folder and bronze table name, e.g. sales_orders."""
        return f"{_snake(self.schema)}_{_snake(self.table)}"

    @property
    def bronze_table(self) -> str:
        return f"bronze.{self.folder}"

    @property
    def watermark_column(self) -> str:
        return "LastEditedWhen" if self.kind == "transactional" else "ValidFrom"


# Every table lists its columns explicitly (data contract). Excluded on purpose when
# those tables are added: geography columns (DeliveryLocation on Customers and
# Suppliers), the bank account columns on Suppliers, and StockItems.Photo.
_REGISTERED: tuple[TableSpec, ...] = (
    TableSpec(
        schema="Sales",
        table="Orders",
        kind="transactional",
        key=("OrderID",),
        columns=(
            "OrderID",
            "CustomerID",
            "SalespersonPersonID",
            "PickedByPersonID",
            "ContactPersonID",
            "BackorderOrderID",
            "OrderDate",
            "ExpectedDeliveryDate",
            "CustomerPurchaseOrderNumber",
            "IsUndersupplyBackordered",
            "Comments",
            "DeliveryInstructions",
            "InternalComments",
            "PickingCompletedWhen",
            "LastEditedBy",
            "LastEditedWhen",
        ),
    ),
)

TABLES: dict[str, TableSpec] = {spec.name.lower(): spec for spec in _REGISTERED}


def select_tables(names: list[str] | None) -> list[TableSpec]:
    """Resolve --tables arguments (case-insensitive); no names means every registered table."""
    if not names:
        return list(TABLES.values())
    selected: list[TableSpec] = []
    for name in names:
        spec = TABLES.get(name.lower())
        if spec is None:
            known = ", ".join(s.name for s in TABLES.values())
            raise ValueError(f"Unknown table {name!r}. Registered tables: {known}")
        if spec not in selected:
            selected.append(spec)
    return selected


def parse_clock(value: str) -> datetime:
    """Parse a simulated clock such as 2016-01-01 or 2016-01-01T06:00:00 (no time zone)."""
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is not None:
        raise ValueError(f"Use a clock without a time zone, got {value!r}")
    return parsed


@dataclass(frozen=True)
class Settings:
    sql_server: str
    source_database: str
    ops_database: str
    adls_account: str | None
    adls_container: str
    odbc_driver: str
    replay_end: datetime
    step_days: int
    batch_rows: int
    image_tag: str

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Settings":
        server = env.get("SQL_SERVER", "").strip()
        if not server:
            raise ValueError("SQL_SERVER is not set (for example sql-scip-bjj.database.windows.net).")
        settings = cls(
            sql_server=server,
            source_database=env.get("SOURCE_DATABASE", "wwi_source"),
            ops_database=env.get("OPS_DATABASE", "wwi_dw"),
            adls_account=env.get("ADLS_ACCOUNT") or None,
            adls_container=env.get("ADLS_CONTAINER", "raw"),
            odbc_driver=env.get("ODBC_DRIVER", "ODBC Driver 18 for SQL Server"),
            replay_end=parse_clock(env.get("REPLAY_END", "2016-06-03")),
            step_days=int(env.get("STEP_DAYS", "7")),
            batch_rows=int(env.get("BATCH_ROWS", "50000")),
            image_tag=env.get("IMAGE_TAG", "local"),
        )
        if settings.step_days <= 0 or settings.batch_rows <= 0:
            raise ValueError("STEP_DAYS and BATCH_ROWS must be positive.")
        return settings
