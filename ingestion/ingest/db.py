"""Azure SQL connections authenticated with a Microsoft Entra token (no passwords).

Locally the token comes from `az login`; in the Container Apps job it comes from the
user-assigned managed identity id-scip-jobs (AZURE_CLIENT_ID is set on the job).
"""

from __future__ import annotations

import logging
import struct
import time
from typing import Any, Callable

from .logs import ctx

log = logging.getLogger(__name__)

SQL_COPT_SS_ACCESS_TOKEN = 1256  # msodbcsql connection attribute that carries the token
SQL_SCOPE = "https://database.windows.net/.default"

# A login failure does not improve by retrying. Everything else gets a few more
# attempts, mainly because a free serverless database that has auto-paused answers
# the first connection with error 40613 while it resumes.
_NO_RETRY_MARKERS = ("18456",)


def connect(
    server: str,
    database: str,
    credential: Any,
    *,
    driver: str,
    attempts: int = 6,
    first_delay: float = 10.0,
    max_delay: float = 60.0,
    sleep: Callable[[float], None] = time.sleep,
) -> Any:
    import pyodbc  # imported here so the rest of the package (and its tests) need no ODBC driver

    conn_str = (
        f"Driver={{{driver}}};Server=tcp:{server},1433;Database={database};"
        "Encrypt=yes;TrustServerCertificate=no;"
    )
    delay = first_delay
    for attempt in range(1, attempts + 1):
        token = credential.get_token(SQL_SCOPE).token.encode("utf-16-le")
        token_struct = struct.pack(f"<I{len(token)}s", len(token), token)
        try:
            conn = pyodbc.connect(
                conn_str,
                attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct},
                timeout=60,  # login timeout, seconds
                autocommit=False,
            )
        except pyodbc.Error as exc:
            message = str(exc)
            if attempt == attempts or any(marker in message for marker in _NO_RETRY_MARKERS):
                raise
            log.warning(
                "sql_connect_retry",
                extra=ctx(database=database, attempt=attempt, wait_seconds=delay, error=message[:300]),
            )
            sleep(delay)
            delay = min(delay * 2, max_delay)
        else:
            conn.timeout = 600  # query timeout, seconds
            return conn
    raise AssertionError("unreachable")
