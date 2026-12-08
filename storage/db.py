"""SQLite connection factory and explicit transaction helpers."""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from storage.config import get_db_path
from storage.schema import TARGET_SCHEMA_VERSION


class DatabaseNotInitializedError(RuntimeError):
    """Raised when conn() is called before initialize_database() has migrated the DB."""


def assert_sqlite_capabilities() -> None:
    """Verify SQLite >= 3.35 with UPDATE ... RETURNING and json_each support."""
    if sqlite3.sqlite_version_info < (3, 35, 0):
        raise RuntimeError(
            f"SQLite >= 3.35.0 is required, found {sqlite3.sqlite_version}"
        )
    probe = sqlite3.connect(":memory:")
    try:
        probe.execute("CREATE TABLE _cap (id INTEGER PRIMARY KEY, val TEXT)")
        probe.execute("INSERT INTO _cap (id, val) VALUES (1, 'a')")
        row = probe.execute(
            "UPDATE _cap SET val='b' WHERE id=1 RETURNING id, val"
        ).fetchone()
        if not row or tuple(row) != (1, "b"):
            raise RuntimeError("SQLite UPDATE ... RETURNING check failed")
        jrows = probe.execute(
            "SELECT value FROM json_each('[\"x\",\"y\"]') ORDER BY key"
        ).fetchall()
        if [tuple(r) for r in jrows] != [("x",), ("y",)]:
            raise RuntimeError("SQLite json_each check failed")
    finally:
        probe.close()


def configure_connection(
    c: sqlite3.Connection,
    *,
    busy_timeout_ms: int = 15000,
    foreign_keys: bool = True,
) -> None:
    c.row_factory = sqlite3.Row
    c.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    c.execute(f"PRAGMA foreign_keys={'ON' if foreign_keys else 'OFF'}")
    c.execute("PRAGMA cache_size=-16000")
    c.execute("PRAGMA mmap_size=0")
    c.execute("PRAGMA temp_store=FILE")


def conn(
    db_path: str | os.PathLike[str] | None = None,
    *,
    store_dir: str | os.PathLike[str] | None = None,
    busy_timeout_ms: int = 15000,
    timeout: float = 15.0,
) -> sqlite3.Connection:
    """Open a configured SQLite connection without performing any DDL or migration."""
    path = get_db_path(db_path=db_path, store_dir=store_dir)
    if not Path(path).is_file():
        raise DatabaseNotInitializedError(
            f"Database does not exist at {path}; run initialize_database() first"
        )

    c = sqlite3.connect(str(path), timeout=timeout, isolation_level=None)
    try:
        configure_connection(c, busy_timeout_ms=busy_timeout_ms, foreign_keys=True)
        has_meta = c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_meta'"
        ).fetchone()
        if not has_meta:
            raise DatabaseNotInitializedError(
                f"Database at {path} is missing schema_meta; run initialize_database() first"
            )
        ver_row = c.execute(
            "SELECT value FROM schema_meta WHERE key='target_schema_version'"
        ).fetchone()
        if not ver_row or ver_row["value"] != TARGET_SCHEMA_VERSION:
            found = ver_row["value"] if ver_row else None
            raise DatabaseNotInitializedError(
                f"Database at {path} schema version {found!r} != {TARGET_SCHEMA_VERSION!r}; "
                "run initialize_database() first"
            )
    except Exception:
        c.close()
        raise
    return c


@contextmanager
def read_tx(c: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Execute a snapshot read transaction (DEFERRED)."""
    c.execute("BEGIN")
    try:
        yield c
        if c.in_transaction:
            c.execute("COMMIT")
    except BaseException:
        if c.in_transaction:
            c.execute("ROLLBACK")
        raise


@contextmanager
def write_tx(c: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Execute an immediate write transaction (BEGIN IMMEDIATE)."""
    c.execute("BEGIN IMMEDIATE")
    try:
        yield c
        if c.in_transaction:
            c.execute("COMMIT")
    except BaseException:
        if c.in_transaction:
            c.execute("ROLLBACK")
        raise
