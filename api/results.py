"""What a query backend hands back to the API, whichever engine ran the query."""

from __future__ import annotations

from dataclasses import dataclass


class QueryFailed(RuntimeError):
    """The engine rejected the query or it did not finish in time."""


@dataclass
class QueryResult:
    columns: list[str]
    rows: list[list[str | None]]
    bytes_scanned: int
    milliseconds: int
