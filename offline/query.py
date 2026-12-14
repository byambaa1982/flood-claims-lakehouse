"""Run one query on the local DuckDB file, in the shape `ai/athena.py` returns.

The API reads its marts through this when QUERY_BACKEND=duckdb, so the same
routes serve the AWS deployment and the offline one.
"""

from __future__ import annotations

import datetime
import os
import time

import duckdb

from api.results import QueryFailed, QueryResult

DEFAULT_DATABASE = "data/offline/lakehouse.duckdb"


def _as_text(value) -> str | None:
    """Athena returns every cell as text; do the same so callers need one code path."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    return str(value)


def run_query(sql: str, database: str | None = None) -> QueryResult:
    path = database or os.environ.get("DUCKDB_PATH", DEFAULT_DATABASE)
    started = time.monotonic()
    try:
        # A fresh read-only connection per query: safe from any worker thread,
        # and it sees the file a new pipeline run has just written.
        connection = duckdb.connect(path, read_only=True)
        try:
            cursor = connection.execute(sql)
            columns = [column[0] for column in cursor.description]
            rows = [[_as_text(cell) for cell in row] for row in cursor.fetchall()]
        finally:
            connection.close()
    except duckdb.Error as error:
        raise QueryFailed(str(error)) from error
    return QueryResult(
        columns=columns,
        rows=rows,
        bytes_scanned=0,
        milliseconds=int((time.monotonic() - started) * 1000),
    )
