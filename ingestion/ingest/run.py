"""Plan a run (one window per table) and execute it: extract -> land -> manifest -> commit.

Every run has one simulated clock. Each table's window is [its watermark, clock):
half-open, so consecutive runs neither overlap nor leave gaps, and re-running the
same window returns the same rows because the source does not change.
"""

from __future__ import annotations

import io
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, ContextManager, Iterator, Mapping, Protocol, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from .config import TableSpec
from .logs import ctx

log = logging.getLogger(__name__)

MANIFEST_VERSION = 1


class PlanningError(ValueError):
    """The requested run does not make sense given what is already loaded."""


class Source(Protocol):
    def read_batches(self, spec: TableSpec, window_start: datetime | None, window_end: datetime) -> Iterator[pa.Table]: ...


class Sink(Protocol):
    def write(self, path: str, data: bytes) -> None: ...

    def location(self, path: str) -> str: ...


class Ops(Protocol):
    def ensure_schema(self) -> None: ...

    def acquire_lock(self) -> None: ...

    def get_watermarks(self) -> dict[str, datetime]: ...

    def start_run(self, run_id: str, clock: datetime, started_at: datetime, image_tag: str) -> None: ...

    def commit_run(self, run_id: str, completed_at: datetime, results: Sequence["TableResult"], manifest_path: str) -> None: ...

    def fail_run(self, run_id: str, completed_at: datetime, error: str) -> None: ...


@dataclass(frozen=True)
class TableWindow:
    spec: TableSpec
    start: datetime | None  # inclusive; None = from the beginning
    end: datetime  # exclusive; always the run clock


@dataclass(frozen=True)
class Plan:
    clock: datetime
    windows: tuple[TableWindow, ...]


@dataclass(frozen=True)
class TableResult:
    table: str
    bronze_table: str
    watermark_column: str
    window_start: datetime | None
    window_end: datetime
    folder: str
    row_count: int
    files: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class RunOutcome:
    status: str  # "succeeded" or "nothing_to_do"
    run_id: str | None = None
    clock: datetime | None = None
    rows_total: int = 0
    manifest_path: str | None = None


def plan_run(
    tables: Sequence[TableSpec],
    watermarks: Mapping[str, datetime],
    *,
    until: datetime | None,
    step: timedelta,
    end: datetime,
) -> Plan | None:
    """Decide the run clock and the window per table. None means the replay is complete.

    The current replay clock is the highest committed watermark. Without --until the
    clock advances by one step, capped at the replay end. A table that has never been
    loaded gets the window (beginning, clock), so a newly registered table catches up
    in its first run.
    """
    current = max(watermarks.values(), default=None)
    if until is None:
        if current is None:
            raise PlanningError(
                "Nothing has been loaded yet. Run the initial load first with --until, "
                "for example --until 2016-01-01."
            )
        if current >= end:
            return None
        clock = min(current + step, end)
    else:
        if until > end:
            raise PlanningError(f"--until {until:%Y-%m-%d} is after REPLAY_END {end:%Y-%m-%d}.")
        if current is not None and until <= current:
            raise PlanningError(
                f"--until {until:%Y-%m-%d} must be after the current replay clock {current:%Y-%m-%d}."
            )
        clock = until

    windows = tuple(
        TableWindow(spec=spec, start=watermarks.get(spec.name), end=clock)
        for spec in tables
        if watermarks.get(spec.name) is None or watermarks[spec.name] < clock
    )
    return Plan(clock=clock, windows=windows) if windows else None


def new_run_id(started_at: datetime) -> str:
    return f"{started_at:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"


def table_folder(spec: TableSpec, clock: datetime, run_id: str) -> str:
    return f"{spec.folder}/load_date={clock:%Y-%m-%d}/run_id={run_id}"


def manifest_path(clock: datetime, run_id: str) -> str:
    return f"_runs/load_date={clock:%Y-%m-%d}/run_id={run_id}/_SUCCESS.json"


def add_metadata(batch: pa.Table, *, run_id: str, extracted_at: datetime, window: TableWindow) -> pa.Table:
    """Append the bronze metadata columns, identical on every row of the batch."""
    rows = batch.num_rows
    timestamp = pa.timestamp("us")
    metadata = {
        "_run_id": pa.array([run_id] * rows, pa.string()),
        "_extracted_at_utc": pa.array([extracted_at] * rows, timestamp),
        "_window_start": pa.array([window.start] * rows, timestamp),
        "_window_end": pa.array([window.end] * rows, timestamp),
        "_scenario_id": pa.nulls(rows, pa.string()),  # set by injected scenarios, NULL for baseline data
    }
    for name, values in metadata.items():
        batch = batch.append_column(name, values)
    return batch


def to_parquet_bytes(table: pa.Table) -> bytes:
    buffer = io.BytesIO()
    # Data Factory's Copy activity reads INT96 timestamps as DateTime but INT64
    # TIMESTAMP_MICROS as a plain integer, so timestamps are written as INT96.
    pq.write_table(table, buffer, compression="snappy", use_deprecated_int96_timestamps=True)
    return buffer.getvalue()


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()


def build_manifest(
    *,
    run_id: str,
    clock: datetime,
    started_at: datetime,
    completed_at: datetime,
    image_tag: str,
    results: Sequence[TableResult],
) -> dict[str, Any]:
    return {
        "manifest_version": MANIFEST_VERSION,
        "run_id": run_id,
        "clock": _iso(clock),
        "started_at_utc": _iso(started_at),
        "completed_at_utc": _iso(completed_at),
        "image_tag": image_tag,
        "scenario_id": None,
        "rows_total": sum(r.row_count for r in results),
        "tables": [
            {
                "table": r.table,
                "bronze_table": r.bronze_table,
                "watermark_column": r.watermark_column,
                "window_start": _iso(r.window_start),
                "window_end": _iso(r.window_end),
                "row_count": r.row_count,
                "folder": r.folder,
                "files": list(r.files),
            }
            for r in results
        ],
    }


def _extract_table(
    source: Source, sink: Sink, window: TableWindow, *, run_id: str, clock: datetime, extracted_at: datetime
) -> TableResult:
    folder = table_folder(window.spec, clock, run_id)
    files: list[dict[str, Any]] = []
    for index, batch in enumerate(source.read_batches(window.spec, window.start, window.end)):
        data = to_parquet_bytes(add_metadata(batch, run_id=run_id, extracted_at=extracted_at, window=window))
        path = f"{folder}/part-{index:05d}.parquet"
        sink.write(path, data)
        files.append({"path": path, "rows": batch.num_rows, "bytes": len(data)})
    result = TableResult(
        table=window.spec.name,
        bronze_table=window.spec.bronze_table,
        watermark_column=window.spec.watermark_column,
        window_start=window.start,
        window_end=window.end,
        folder=folder,
        row_count=sum(f["rows"] for f in files),
        files=tuple(files),
    )
    log.info(
        "table_extracted",
        extra=ctx(
            run_id=run_id,
            table=result.table,
            window_start=_iso(result.window_start),
            window_end=_iso(result.window_end),
            rows=result.row_count,
            files=len(files),
            folder=sink.location(folder),
        ),
    )
    return result


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def run(
    *,
    tables: Sequence[TableSpec],
    ops: Ops,
    sink: Sink,
    open_source: Callable[[], ContextManager[Source]],
    until: datetime | None,
    step: timedelta,
    end: datetime,
    image_tag: str,
    now: Callable[[], datetime] = _utcnow,
    make_run_id: Callable[[datetime], str] = new_run_id,
) -> RunOutcome:
    ops.ensure_schema()
    ops.acquire_lock()
    plan = plan_run(tables, ops.get_watermarks(), until=until, step=step, end=end)
    if plan is None:
        log.info("replay_complete", extra=ctx(replay_end=_iso(end)))
        return RunOutcome(status="nothing_to_do")

    started_at = now()
    run_id = make_run_id(started_at)
    log.info(
        "ingest_run_started",
        extra=ctx(run_id=run_id, clock=_iso(plan.clock), tables=[w.spec.name for w in plan.windows]),
    )
    ops.start_run(run_id, plan.clock, started_at, image_tag)
    try:
        with open_source() as source:
            results = [
                _extract_table(source, sink, window, run_id=run_id, clock=plan.clock, extracted_at=started_at)
                for window in plan.windows
            ]
        completed_at = now()
        manifest = build_manifest(
            run_id=run_id,
            clock=plan.clock,
            started_at=started_at,
            completed_at=completed_at,
            image_tag=image_tag,
            results=results,
        )
        path = manifest_path(plan.clock, run_id)
        # Written last: its arrival signals that every file of the run is complete,
        # and it is what triggers the Data Factory pipeline.
        sink.write(path, json.dumps(manifest, indent=2).encode("utf-8"))
        ops.commit_run(run_id, completed_at, results, path)
    except Exception as exc:
        try:
            ops.fail_run(run_id, now(), f"{type(exc).__name__}: {exc}")
        except Exception:
            log.exception("run_failure_not_recorded", extra=ctx(run_id=run_id))
        raise

    rows_total = manifest["rows_total"]
    log.info(
        "ingest_run_finished",
        extra=ctx(
            run_id=run_id,
            status="succeeded",
            clock=_iso(plan.clock),
            rows_total=rows_total,
            manifest=sink.location(path),
        ),
    )
    return RunOutcome(
        status="succeeded", run_id=run_id, clock=plan.clock, rows_total=rows_total, manifest_path=path
    )
