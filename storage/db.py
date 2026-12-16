"""SQLite connection factory and explicit transaction helpers."""

from __future__ import annotations

import os
import shutil
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Iterator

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


def remaining_budget_ms(
    deadline_mono: float | None,
    *,
    cap_ms: int | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> int | None:
    """Return remaining monotonic budget in whole milliseconds or raise OperationalError when expired."""
    if deadline_mono is None:
        return int(cap_ms) if cap_ms is not None else None
    rem_ms = int((deadline_mono - float(mono_fn())) * 1000.0)
    if rem_ms <= 0:
        raise sqlite3.OperationalError("SQLite monotonic stage budget exhausted")
    return min(rem_ms, int(cap_ms)) if cap_ms is not None else rem_ms


def apply_busy_timeout(
    c: sqlite3.Connection,
    deadline_mono: float | None,
    *,
    cap_ms: int | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> int | None:
    """Clamp PRAGMA busy_timeout on an open connection to remaining monotonic budget."""
    rem_ms = remaining_budget_ms(deadline_mono, cap_ms=cap_ms, mono_fn=mono_fn)
    if rem_ms is not None:
        c.execute(f"PRAGMA busy_timeout={max(1, int(rem_ms))}")
    return rem_ms


def conn(
    db_path: str | os.PathLike[str] | None = None,
    *,
    store_dir: str | os.PathLike[str] | None = None,
    busy_timeout_ms: int = 15000,
    timeout: float = 15.0,
    deadline_mono: float | None = None,
) -> sqlite3.Connection:
    """Open a configured SQLite connection without performing any DDL or migration."""
    path = get_db_path(db_path=db_path, store_dir=store_dir)
    if not Path(path).is_file():
        raise DatabaseNotInitializedError(
            f"Database does not exist at {path}; run initialize_database() first"
        )

    eff_busy_ms = remaining_budget_ms(deadline_mono, cap_ms=int(busy_timeout_ms))
    assert eff_busy_ms is not None
    eff_busy_ms = max(1, int(eff_busy_ms))
    eff_timeout = min(float(timeout), max(0.001, eff_busy_ms / 1000.0))

    c = sqlite3.connect(
        str(path),
        timeout=eff_timeout,
        isolation_level=None,
        check_same_thread=False,
    )
    try:
        configure_connection(c, busy_timeout_ms=eff_busy_ms, foreign_keys=True)
        has_meta = c.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' "
            "AND name='schema_meta' COLLATE NOCASE"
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
        apply_busy_timeout(c, deadline_mono, cap_ms=eff_busy_ms)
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
def write_tx(
    c: sqlite3.Connection,
    *,
    deadline_mono: float | None = None,
    busy_cap_ms: int | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> Iterator[sqlite3.Connection]:
    """Execute an immediate write transaction (BEGIN IMMEDIATE) bounded by optional monotonic deadline."""
    prev_busy: int | None = None
    if deadline_mono is not None or busy_cap_ms is not None:
        prev_busy = int(c.execute("PRAGMA busy_timeout").fetchone()[0])
    try:
        apply_busy_timeout(c, deadline_mono, cap_ms=busy_cap_ms, mono_fn=mono_fn)
        c.execute("BEGIN IMMEDIATE")
        try:
            yield c
            if c.in_transaction:
                apply_busy_timeout(c, deadline_mono, cap_ms=busy_cap_ms, mono_fn=mono_fn)
                c.execute("COMMIT")
        except BaseException:
            if c.in_transaction:
                try:
                    c.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise
    finally:
        if prev_busy is not None:
            try:
                c.execute(f"PRAGMA busy_timeout={prev_busy}")
            except sqlite3.Error:
                pass


def _stat_sig(p: Path) -> tuple[bool, int, int, int]:
    try:
        st = p.stat()
        return (True, st.st_ino, st.st_size, st.st_mtime_ns)
    except FileNotFoundError:
        return (False, 0, 0, 0)


def _cleanup_paths(*paths: Path) -> None:
    for p in paths:
        try:
            p.unlink()
        except FileNotFoundError:
            pass


def copy_sqlite_snapshot_verified(
    src_db: str | os.PathLike[str],
    dst_dir: str | os.PathLike[str],
    *,
    max_attempts: int = 8,
) -> Path:
    """Copy a SQLite DB and its WAL/SHM sidecars into dst_dir with pre/post stat verification."""
    supplied_main = Path(src_db)
    supplied_parent_abs = Path(os.path.abspath(os.fspath(supplied_main))).parent
    supplied_parent_resolved = supplied_main.parent.resolve()
    src_main = supplied_main.resolve()
    out_dir = Path(dst_dir)
    out_dir_resolved = out_dir.resolve()
    dst_main = out_dir / src_main.name
    dst_main_resolved = out_dir_resolved / src_main.name
    dst_supplied_resolved = out_dir_resolved / supplied_main.name

    if (
        out_dir_resolved == src_main.parent
        or out_dir_resolved == supplied_parent_abs
        or out_dir_resolved == supplied_parent_resolved
        or dst_main_resolved == src_main
        or dst_supplied_resolved == src_main
    ):
        raise ValueError(
            f"Snapshot destination {out_dir} aliases source database location {src_main}"
        )

    src_wal = Path(f"{src_main}-wal")
    src_shm = Path(f"{src_main}-shm")
    if not _stat_sig(src_main)[0]:
        raise FileNotFoundError(f"Source database does not exist: {src_main}")

    out_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    dst_wal = Path(f"{dst_main}-wal")
    dst_shm = Path(f"{dst_main}-shm")

    for attempt in range(1, max_attempts + 1):
        _cleanup_paths(dst_main, dst_wal, dst_shm)

        pre_main = _stat_sig(src_main)
        pre_wal = _stat_sig(src_wal)
        pre_shm = _stat_sig(src_shm)
        if not pre_main[0]:
            raise FileNotFoundError(f"Source database does not exist: {src_main}")

        vanished_exc: FileNotFoundError | None = None
        try:
            shutil.copy2(src_main, dst_main)
            if pre_wal[0]:
                shutil.copy2(src_wal, dst_wal)
            if pre_shm[0]:
                shutil.copy2(src_shm, dst_shm)
        except FileNotFoundError as exc:
            vanished_exc = exc

        post_main = _stat_sig(src_main)
        post_wal = _stat_sig(src_wal)
        post_shm = _stat_sig(src_shm)

        if (
            vanished_exc is None
            and pre_main == post_main
            and pre_wal == post_wal
            and pre_shm == post_shm
        ):
            return dst_main

        _cleanup_paths(dst_main, dst_wal, dst_shm)

        if (
            vanished_exc is not None
            and (pre_main, pre_wal, pre_shm) == (post_main, post_wal, post_shm)
        ):
            raise vanished_exc

        if attempt < max_attempts:
            time.sleep(0.01 * attempt)

    _cleanup_paths(dst_main, dst_wal, dst_shm)
    raise RuntimeError(
        f"Failed to capture a consistent SQLite snapshot of {src_main} after {max_attempts} attempts"
    )
