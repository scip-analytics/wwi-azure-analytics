"""Run log, run lock and watermarks in the ops schema of wwi_dw."""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Sequence

if TYPE_CHECKING:
    from .run import TableResult

_SCHEMA_SQL = Path(__file__).with_name("ops_schema.sql").read_text(encoding="utf-8")
_GO = re.compile(r"^\s*GO\s*$", re.IGNORECASE | re.MULTILINE)


class LockNotAcquired(RuntimeError):
    """Another ingest run holds the lock."""


class SqlOps:
    """ops.* in wwi_dw.

    read_only=True is used for dry runs: watermarks are read if the tables exist,
    nothing is created or written, and no lock is taken.
    """

    def __init__(self, conn: Any, read_only: bool = False) -> None:
        self._conn = conn
        self.read_only = read_only

    def ensure_schema(self) -> None:
        if self.read_only:
            return
        cursor = self._conn.cursor()
        for batch in _GO.split(_SCHEMA_SQL):
            if batch.strip():
                cursor.execute(batch)
        self._conn.commit()

    def acquire_lock(self) -> None:
        """Session-level app lock: held until this connection closes, so runs never overlap."""
        if self.read_only:
            return
        cursor = self._conn.cursor()
        cursor.execute(
            "SET NOCOUNT ON; DECLARE @rc int; "
            "EXEC @rc = sp_getapplock @Resource = N'wwi_ingest', @LockMode = 'Exclusive', "
            "@LockOwner = 'Session', @LockTimeout = 0; "
            "SELECT @rc;"
        )
        result = cursor.fetchone()[0]
        self._conn.commit()
        if result < 0:
            raise LockNotAcquired("Another ingest run is in progress (app lock wwi_ingest is held).")

    def get_watermarks(self) -> dict[str, datetime]:
        cursor = self._conn.cursor()
        cursor.execute("SELECT OBJECT_ID(N'ops.ingest_watermark', N'U')")
        if cursor.fetchone()[0] is None:
            self._conn.commit()
            return {}
        cursor.execute("SELECT table_name, high_watermark FROM ops.ingest_watermark")
        watermarks = {row[0]: row[1] for row in cursor.fetchall()}
        self._conn.commit()
        return watermarks

    def start_run(self, run_id: str, clock: datetime, started_at: datetime, image_tag: str) -> None:
        if self.read_only:
            return
        cursor = self._conn.cursor()
        cursor.execute(
            "INSERT INTO ops.ingest_run (run_id, clock, status, started_at, image_tag) "
            "VALUES (?, ?, 'running', ?, ?)",
            run_id, clock, started_at, image_tag,
        )
        self._conn.commit()

    def commit_run(
        self,
        run_id: str,
        completed_at: datetime,
        results: Sequence["TableResult"],
        manifest_path: str,
    ) -> None:
        """Record the tables, advance the watermarks and mark the run succeeded, in one transaction."""
        if self.read_only:
            return
        cursor = self._conn.cursor()
        try:
            for result in results:
                cursor.execute(
                    "INSERT INTO ops.ingest_run_table "
                    "(run_id, table_name, window_start, window_end, row_count, file_count, folder_path) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    run_id, result.table, result.window_start, result.window_end,
                    result.row_count, len(result.files), result.folder,
                )
                cursor.execute(
                    "UPDATE ops.ingest_watermark "
                    "SET watermark_column = ?, high_watermark = ?, last_run_id = ?, updated_at = ? "
                    "WHERE table_name = ?; "
                    "IF @@ROWCOUNT = 0 "
                    "INSERT INTO ops.ingest_watermark "
                    "(table_name, watermark_column, high_watermark, last_run_id, updated_at) "
                    "VALUES (?, ?, ?, ?, ?);",
                    result.watermark_column, result.window_end, run_id, completed_at, result.table,
                    result.table, result.watermark_column, result.window_end, run_id, completed_at,
                )
            cursor.execute(
                "UPDATE ops.ingest_run "
                "SET status = 'succeeded', completed_at = ?, rows_total = ?, manifest_path = ? "
                "WHERE run_id = ?",
                completed_at, sum(r.row_count for r in results), manifest_path, run_id,
            )
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise

    def fail_run(self, run_id: str, completed_at: datetime, error: str) -> None:
        if self.read_only:
            return
        self._conn.rollback()
        cursor = self._conn.cursor()
        cursor.execute(
            "UPDATE ops.ingest_run SET status = 'failed', completed_at = ?, error_message = ? WHERE run_id = ?",
            completed_at, error[:4000], run_id,
        )
        self._conn.commit()
