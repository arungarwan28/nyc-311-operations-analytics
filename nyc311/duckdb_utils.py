"""Small shared DuckDB helpers for analytical modules."""

from __future__ import annotations

import duckdb


def sql_path_list(paths: list[str]) -> str:
    """Return a safely quoted DuckDB file list for a CREATE VIEW literal."""

    return "[" + ", ".join(
        "'" + path.replace("'", "''") + "'" for path in paths
    ) + "]"


def scalar(
    connection: duckdb.DuckDBPyConnection,
    sql: str,
    params: list | None = None,
) -> int:
    """Return one non-negative integer scalar, or zero for null/empty."""

    row = connection.execute(sql, params or []).fetchone()
    if row is None or row[0] is None:
        return 0
    return int(row[0])
