"""File locking with fcntl.flock and strict lock-ordering guards."""

from __future__ import annotations

import fcntl
import os
import secrets
import stat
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


def is_lock_held(lock_name_or_path: str | os.PathLike[str]) -> bool:
    """Return True iff the current thread currently holds the canonical lock."""
    return _canonical_lock_name(lock_name_or_path) in _held_locks()


def _validate_single_segment(name: str, *, label: str) -> str:
    raw = str(name or "")
    if (
        not raw
        or raw in (".", "..")
        or "/" in raw
        or "\\" in raw
        or "\x00" in raw
    ):
        raise ValueError(f"Invalid {label}: {name!r}")
    return raw


def _validate_relative_subpath(rel_path: str) -> tuple[str, ...]:
    raw = str(rel_path or "").strip()
    if not raw or "\x00" in raw:
        raise ValueError(f"Empty or NUL path: {rel_path!r}")
    p_rel = Path(raw)
    if p_rel.is_absolute():
        raise ValueError(f"Absolute path forbidden outside confined root: {rel_path!r}")
    parts = p_rel.parts
    if not parts or any(part in ("", ".", "..") or "\\" in part for part in parts):
        raise ValueError(f"Traversing or invalid relative path forbidden: {rel_path!r}")
    return parts


@contextmanager
def open_confined_private_subdir(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    *,
    create: bool = True,
    dir_mode: int = 0o700,
) -> Iterator[tuple[Path, int]]:
    """Open a verified non-symlink private store subdirectory (refusing symlinked roots before chmod/IO)."""
    sub = _validate_single_segment(subdir_name, label="private subdirectory")
    base_input = Path(store_dir)
    if create and not base_input.exists():
        ensure_private_dir_tree(base_input, dir_mode=dir_mode, chmod_final_existing=False)
    canon_store = base_input.resolve()
    if not canon_store.is_dir():
        raise NotADirectoryError(f"Expected private store directory at {canon_store}")

    target = canon_store / sub
    try:
        st = os.lstat(target)
    except FileNotFoundError:
        if not create:
            raise
        _publish_private_dir(target, dir_mode)
        st = os.lstat(target)

    if stat.S_ISLNK(st.st_mode):
        raise ValueError(f"Refusing symlink at private store subdirectory {target}")
    if not stat.S_ISDIR(st.st_mode):
        raise NotADirectoryError(f"Expected directory at {target}")

    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        dir_fd = os.open(target, flags)
    except OSError as exc:
        raise ValueError(f"Failed O_NOFOLLOW directory open for {target}: {exc}") from exc
    try:
        if create:
            os.fchmod(dir_fd, dir_mode)
        yield target, dir_fd
    finally:
        os.close(dir_fd)


def _walk_parent_dir_fds(root_fd: int, parts: tuple[str, ...]) -> list[int]:
    """Open intermediate directories strictly via O_DIRECTORY | O_NOFOLLOW, returning new fds."""
    opened: list[int] = []
    cur_fd = root_fd
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        for seg in parts[:-1]:
            nxt = os.open(seg, flags, dir_fd=cur_fd)
            opened.append(nxt)
            cur_fd = nxt
        return opened
    except BaseException:
        for fd in opened:
            try:
                os.close(fd)
            except OSError:
                pass
        raise


def resolve_confined_store_subpath(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    rel_path: str,
) -> Path:
    """Resolve rel_path strictly inside store_dir/subdir_name without following root or child symlinks."""
    sub = _validate_single_segment(subdir_name, label="private subdirectory")
    parts = _validate_relative_subpath(rel_path)

    canon_store = Path(store_dir).resolve()
    base_dir = canon_store / sub
    try:
        st_root = os.lstat(base_dir)
    except FileNotFoundError:
        st_root = None

    if st_root is not None:
        if stat.S_ISLNK(st_root.st_mode):
            raise ValueError(f"Refusing symlink at private store subdirectory {base_dir}")
        if not stat.S_ISDIR(st_root.st_mode):
            raise NotADirectoryError(f"Expected directory at {base_dir}")

    cur = base_dir
    for seg in parts:
        cur = cur / seg
        try:
            st = os.lstat(cur)
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(st.st_mode):
            raise ValueError(f"Symlink component rejected in confined path {rel_path!r}: {cur}")

    resolved_base = base_dir.resolve()
    resolved = cur.resolve()
    try:
        resolved.relative_to(resolved_base)
    except ValueError as exc:
        raise ValueError(f"Escaped confined path {rel_path!r}") from exc
    return resolved


def write_confined_file(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    filename: str,
    data: bytes,
    *,
    dir_mode: int = 0o700,
    file_mode: int = 0o600,
) -> Path:
    """Atomically write filename inside a verified non-symlink store subdirectory using dir_fd."""
    safe_name = _validate_single_segment(filename, label="filename")
    with open_confined_private_subdir(
        store_dir, subdir_name, create=True, dir_mode=dir_mode
    ) as (base_dir, dir_fd):
        try:
            st_leaf = os.lstat(safe_name, dir_fd=dir_fd)
            if stat.S_ISLNK(st_leaf.st_mode):
                raise ValueError(f"Refusing overwrite of symlink leaf {base_dir / safe_name}")
        except FileNotFoundError:
            pass
        tmp_name = f".{safe_name}.{os.getpid()}.{secrets.token_hex(6)}.tmp"
        fd = os.open(
            tmp_name,
            os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
            file_mode,
            dir_fd=dir_fd,
        )
        replaced = False
        try:
            try:
                os.fchmod(fd, file_mode)
                view = memoryview(data)
                written = 0
                while written < len(view):
                    written += os.write(fd, view[written:])
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp_name, safe_name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
            replaced = True
            os.fsync(dir_fd)
        finally:
            if not replaced:
                try:
                    os.unlink(tmp_name, dir_fd=dir_fd)
                except OSError:
                    pass
        return base_dir / safe_name


def read_confined_file_bytes(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    rel_path: str,
) -> bytes:
    """Read a regular file strictly inside store_dir/subdir_name using O_NOFOLLOW dir_fds."""
    parts = _validate_relative_subpath(rel_path)
    with open_confined_private_subdir(store_dir, subdir_name, create=False) as (_base, root_fd):
        parent_fds = _walk_parent_dir_fds(root_fd, parts)
        leaf_dir_fd = parent_fds[-1] if parent_fds else root_fd
        try:
            fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=leaf_dir_fd)
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode):
                    raise ValueError(f"Expected regular file for {rel_path!r}")
                chunks: list[bytes] = []
                while True:
                    buf = os.read(fd, 65536)
                    if not buf:
                        break
                    chunks.append(buf)
                return b"".join(chunks)
            finally:
                os.close(fd)
        finally:
            for pfd in parent_fds:
                os.close(pfd)


def list_confined_files(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    *,
    suffix: str | None = None,
) -> list[str]:
    """List non-symlink regular file names inside a verified store_dir/subdir_name."""
    try:
        with open_confined_private_subdir(store_dir, subdir_name, create=False) as (base_dir, dir_fd):
            names: list[str] = []
            for entry in os.scandir(base_dir):
                name = entry.name
                if name.startswith("."):
                    continue
                if suffix is not None and not name.endswith(suffix):
                    continue
                try:
                    st = os.lstat(name, dir_fd=dir_fd)
                except FileNotFoundError:
                    continue
                if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
                    continue
                names.append(name)
            return sorted(names)
    except FileNotFoundError:
        return []


def unlink_confined_file(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    rel_path: str,
) -> bool:
    """Safely unlink a confined regular file (treating ENOENT as False and refusing symlinks)."""
    parts = _validate_relative_subpath(rel_path)
    try:
        with open_confined_private_subdir(store_dir, subdir_name, create=False) as (_base, root_fd):
            parent_fds = _walk_parent_dir_fds(root_fd, parts)
            leaf_dir_fd = parent_fds[-1] if parent_fds else root_fd
            try:
                leaf = parts[-1]
                st = os.lstat(leaf, dir_fd=leaf_dir_fd)
                if stat.S_ISLNK(st.st_mode):
                    raise ValueError(f"Refusing to unlink symlink {rel_path!r}")
                if not stat.S_ISREG(st.st_mode):
                    raise ValueError(f"Refusing to unlink non-regular entry {rel_path!r}")
                os.unlink(leaf, dir_fd=leaf_dir_fd)
                return True
            except FileNotFoundError:
                return False
            finally:
                for pfd in parent_fds:
                    os.close(pfd)
    except FileNotFoundError:
        return False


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
