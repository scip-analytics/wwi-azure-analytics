"""Command line: python -m ingest [--until DATE] [--tables NAME ...] [--dry-run]

Without --until, each run advances the replay clock by STEP_DAYS (default 7).
Exit codes: 0 done or nothing to do, 1 run failed, 2 invalid request or
configuration, 3 another run holds the lock.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import timedelta
from pathlib import Path

from .config import Settings, parse_clock, select_tables
from .logs import configure_logging, ctx
from .ops import LockNotAcquired, SqlOps
from .run import PlanningError, run

log = logging.getLogger("ingest")

EXIT_OK, EXIT_FAILED, EXIT_USAGE, EXIT_LOCKED = 0, 1, 2, 3
DRY_RUN_DIR = Path("_dry_run")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m ingest", description=__doc__.splitlines()[0])
    parser.add_argument(
        "--until",
        type=parse_clock,
        help="Target replay clock (exclusive), e.g. 2016-01-01 for the initial load. "
        "Without it, the clock advances by STEP_DAYS.",
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        metavar="NAME",
        help="Tables to extract, e.g. Sales.Orders (default: every registered table).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help=f"Write files to ./{DRY_RUN_DIR} instead of ADLS and change nothing in wwi_dw.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging()
    try:
        from dotenv import load_dotenv  # optional, for local development
    except ImportError:
        pass
    else:
        load_dotenv()

    try:
        settings = Settings.from_env()
        tables = select_tables(args.tables)
        if not args.dry_run and not settings.adls_account:
            raise ValueError("ADLS_ACCOUNT is not set (for example datalakesbjj). Use --dry-run to write locally.")
    except ValueError as exc:
        log.error("invalid_configuration", extra=ctx(error=str(exc)))
        return EXIT_USAGE

    from azure.identity import DefaultAzureCredential

    from .db import connect
    from .extract import SqlSource
    from .sinks import BlobSink, LocalSink

    credential = DefaultAzureCredential(process_timeout=60)

    def open_db(database: str):
        return connect(settings.sql_server, database, credential, driver=settings.odbc_driver)

    try:
        ops_conn = open_db(settings.ops_database)
    except Exception:
        log.exception("ingest_run_failed", extra=ctx(stage="connect_ops_database"))
        return EXIT_FAILED

    try:
        sink = (
            LocalSink(DRY_RUN_DIR / settings.adls_container)
            if args.dry_run
            else BlobSink(settings.adls_account, settings.adls_container, credential)
        )
        outcome = run(
            tables=tables,
            ops=SqlOps(ops_conn, read_only=args.dry_run),
            sink=sink,
            open_source=lambda: SqlSource(open_db(settings.source_database), settings.batch_rows),
            until=args.until,
            step=timedelta(days=settings.step_days),
            end=settings.replay_end,
            image_tag=settings.image_tag,
        )
    except PlanningError as exc:
        log.error("ingest_not_started", extra=ctx(reason=str(exc)))
        return EXIT_USAGE
    except LockNotAcquired as exc:
        log.error("ingest_not_started", extra=ctx(reason=str(exc)))
        return EXIT_LOCKED
    except Exception:
        log.exception("ingest_run_failed")
        return EXIT_FAILED
    finally:
        ops_conn.close()

    if args.dry_run and outcome.status == "succeeded":
        log.info(
            "dry_run_written",
            extra=ctx(folder=str(DRY_RUN_DIR.resolve()), note="watermarks in wwi_dw were not changed"),
        )
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
