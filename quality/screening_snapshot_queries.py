"""Chunked read-only query helpers for offline snapshot reports."""

from __future__ import annotations

import sqlite3
from typing import Any, Callable, Sequence

DEFAULT_IN_CHUNK_SIZE = 500


def chunked_in_rows(
    conn: sqlite3.Connection,
    sql_template: str,
    values: Sequence[Any],
    *,
    prefix_params: Sequence[Any] = (),
    suffix_params: Sequence[Any] = (),
    order_key: Callable[[sqlite3.Row], Any] | None = None,
    chunk_size: int = DEFAULT_IN_CHUNK_SIZE,
) -> list[sqlite3.Row]:
    """Execute a query whose single ``{placeholders}`` placeholder expands to an IN list."""
    items = tuple(values)
    if not items:
        return []
    rows: list[sqlite3.Row] = []
    for start in range(0, len(items), chunk_size):
        chunk = items[start : start + chunk_size]
        placeholders = ",".join("?" for _ in chunk)
        rows.extend(
            conn.execute(
                sql_template.format(placeholders=placeholders),
                (*prefix_params, *chunk, *suffix_params),
            ).fetchall()
        )
    if order_key is not None:
        rows.sort(key=order_key)
    return rows
