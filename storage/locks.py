"""File locking with fcntl.flock and strict lock-ordering guards."""

from __future__ import annotations

import fcntl
import os
import secrets
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from storage.config import get_lock_path


class LockAcquisitionError(RuntimeError):
    """Raised when a file lock cannot be acquired within timeout or non-blocking mode."""


class LockOrderError(RuntimeError):
    """Raised when lock acquisition violates the global lock hierarchy."""


_lock_state = threading.local()

# Allowed nesting edges: outer_lock -> set of allowed inner locks.
# schema_migration.lock and consumer-scheduler.lock never nest with business locks.
# publish.lock and codex-account.lock never nest with each other.
_ALLOWED_NESTING: dict[str, set[str]] = {
    "producer": {"publish"},
    "consumer": {"codex-account", "publish"},
    "publish": set(),
    "codex-account": set(),
    "schema_migration": set(),
    "consumer-scheduler": set(),
}


def _held_locks() -> list[str]:
    held = getattr(_lock_state, "held", None)
    if held is None:
        held = []
        _lock_state.held = held
    return held


def _canonical_lock_name(lock_name_or_path: str | os.PathLike[str]) -> str:
    name = Path(lock_name_or_path).name
    if name.endswith(".lock"):
        name = name[:-5]
    return name


def _check_lock_order(lock_name: str) -> None:
    held = _held_locks()
    if lock_name in held:
        raise LockOrderError(f"Re-entrant/nested acquisition of lock {lock_name!r} is forbidden")
    for outer in held:
        allowed = _ALLOWED_NESTING.get(outer, set())
        if lock_name not in allowed:
            raise LockOrderError(
                f"Forbidden lock nesting: cannot acquire {lock_name!r} while holding {held!r}"
            )


def _publish_private_dir(comp: Path, dir_mode: int) -> None:
    """Create missing directory comp atomically with dir_mode already applied before exposing comp."""
    parent = comp.parent
    tmp_dir = parent / f".dir.{comp.name}.{os.getpid()}.{secrets.token_hex(6)}"
    tmp_dir.mkdir(mode=dir_mode)
    try:
        os.chmod(tmp_dir, dir_mode)
        if comp.exists():
            if not comp.is_dir():
                raise NotADirectoryError(f"Expected directory at {comp}")
            return
        try:
            os.rename(tmp_dir, comp)
        except OSError:
            if not comp.is_dir():
                raise
    finally:
        if tmp_dir.exists():
            try:
                tmp_dir.rmdir()
            except OSError:
                pass


def ensure_private_dir_tree(
    target_dir: str | os.PathLike[str],
    *,
    dir_mode: int = 0o700,
    chmod_final_existing: bool = True,
) -> Path:
    """Create missing directories from the nearest existing ancestor without altering existing ancestors."""
    resolved = Path(target_dir).resolve()
    missing: list[Path] = []
    cur = resolved
    while not cur.exists():
        missing.append(cur)
        parent = cur.parent
        if parent == cur:
            break
        cur = parent

    for comp in reversed(missing):
        if comp.exists():
            if not comp.is_dir():
                raise NotADirectoryError(f"Expected directory at {comp}")
            continue
        _publish_private_dir(comp, dir_mode)

    if not resolved.is_dir():
        raise NotADirectoryError(f"Expected directory at {resolved}")
    if chmod_final_existing:
        os.chmod(resolved, dir_mode)
    return resolved


def _open_private_lock_file(p: Path) -> int:
    """Open lock file with mode 0600, publishing new inodes atomically after fchmod."""
    for _ in range(16):
        try:
            fd = os.open(p, os.O_RDWR)
            try:
                os.fchmod(fd, 0o600)
            except BaseException:
                os.close(fd)
                raise
            return fd
        except FileNotFoundError:
            pass

        tmp_path = p.parent / f".{p.name}.{os.getpid()}.{secrets.token_hex(6)}.tmp"
        tmp_fd = os.open(tmp_path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        linked = False
        try:
            os.fchmod(tmp_fd, 0o600)
            try:
                os.link(tmp_path, p)
                linked = True
            except FileExistsError:
                pass
            tmp_path.unlink()
            if linked:
                fd_to_return = tmp_fd
                tmp_fd = -1
                return fd_to_return
        finally:
            if not linked:
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
            if tmp_fd >= 0:
                try:
                    os.close(tmp_fd)
                except OSError:
                    pass

    raise LockAcquisitionError(f"Failed to open or create lock file cleanly: {p}")


@contextmanager
def file_lock(
    lock_name_or_path: str | os.PathLike[str],
    *,
    timeout: float | None = None,
    blocking: bool = True,
    store_dir: str | os.PathLike[str] | None = None,
    poll_interval: float = 0.05,
) -> Iterator[int]:
    """Acquire an exclusive advisory lock via fcntl.flock without unlinking lock files."""
    p = Path(lock_name_or_path)
    if len(p.parts) == 1 and not p.is_absolute():
        p = get_lock_path(str(p), store_dir=store_dir)
    else:
        p = p.resolve()

    canonical = _canonical_lock_name(p)
    _check_lock_order(canonical)

    ensure_private_dir_tree(p.parent, dir_mode=0o700, chmod_final_existing=False)
    fd = _open_private_lock_file(p)
    acquired = False
    try:
        if not blocking:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except BlockingIOError as exc:
                raise LockAcquisitionError(f"Lock busy: {p}") from exc
        elif timeout is None:
            fcntl.flock(fd, fcntl.LOCK_EX)
            acquired = True
        else:
            deadline = time.monotonic() + max(0.0, float(timeout))
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    acquired = True
                    break
                except BlockingIOError as exc:
                    if time.monotonic() >= deadline:
                        raise LockAcquisitionError(
                            f"Timed out after {timeout}s waiting for lock: {p}"
                        ) from exc
                    time.sleep(min(poll_interval, max(0.005, deadline - time.monotonic())))

        _held_locks().append(canonical)
        yield fd
    finally:
        if acquired:
            held = _held_locks()
            if canonical in held:
                held.remove(canonical)
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
        else:
            os.close(fd)
