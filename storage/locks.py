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
from typing import Any, Callable, Iterator, TypeVar

from storage.config import get_lock_path


_T = TypeVar("_T")


class LockAcquisitionError(RuntimeError):
    """Raised when a file lock cannot be acquired within timeout or non-blocking mode."""


class LockOrderError(RuntimeError):
    """Raised when lock acquisition violates the global lock hierarchy."""


class BoundedIOTimeoutError(TimeoutError):
    """Raised when a bounded confined filesystem I/O operation exceeds its monotonic deadline."""


class BoundedIOHandle:
    """Thread handle tracking an in-flight bounded filesystem operation."""

    def __init__(self) -> None:
        self._done = threading.Event()
        self._val: Any = None
        self._err: BaseException | None = None

    def set_result(self, val: Any) -> None:
        self._val = val
        self._done.set()

    def set_exception(self, err: BaseException) -> None:
        self._err = err
        self._done.set()

    def done(self) -> bool:
        return self._done.is_set()

    def wait(
        self,
        *,
        deadline_mono: float | None = None,
        mono_fn: Callable[[], float] = time.monotonic,
        op_name: str = "confined_io",
    ) -> Any:
        if not self._done.is_set():
            if deadline_mono is None:
                self._done.wait()
            else:
                while not self._done.is_set():
                    rem = float(deadline_mono) - float(mono_fn())
                    if rem <= 0:
                        raise BoundedIOTimeoutError(f"{op_name} exceeded deadline")
                    self._done.wait(timeout=min(rem, 0.05))
        if self._err is not None:
            raise self._err
        return self._val


def run_io_bounded(
    fn: Callable[[], _T],
    *,
    deadline_mono: float | None,
    mono_fn: Callable[[], float] = time.monotonic,
    op_name: str = "confined_io",
    on_timeout: Callable[[BoundedIOHandle], None] | None = None,
    on_not_started: Callable[[], None] | None = None,
) -> _T:
    """Execute fn on a daemon worker under deadline_mono, raising BoundedIOTimeoutError on timeout."""
    if deadline_mono is None:
        return fn()
    rem = float(deadline_mono) - float(mono_fn())
    if rem <= 0:
        if on_not_started is not None:
            on_not_started()
        raise BoundedIOTimeoutError(f"{op_name} deadline already expired")
    handle = BoundedIOHandle()

    def _worker() -> None:
        try:
            handle.set_result(fn())
        except BaseException as exc:
            handle.set_exception(exc)

    t = threading.Thread(target=_worker, name=f"bounded-io-{op_name}", daemon=True)
    try:
        t.start()
    except BaseException:
        if on_not_started is not None:
            on_not_started()
        raise
    try:
        return handle.wait(deadline_mono=deadline_mono, mono_fn=mono_fn, op_name=op_name)
    except BoundedIOTimeoutError:
        if on_timeout is not None:
            on_timeout(handle)
        raise


_lock_state = threading.local()

# Allowed nesting edges: outer_lock -> set of allowed inner locks.
# schema_migration.lock and consumer-scheduler.lock never nest with business locks.
# publish.lock and codex-account.lock never nest with each other.
_ALLOWED_NESTING: dict[str, set[str]] = {
    "producer": {"publish", "arxiv-admission"},
    "consumer": {"codex-account", "publish"},
    "publish": set(),
    "codex-account": set(),
    "schema_migration": set(),
    "consumer-scheduler": set(),
    "arxiv-admission": set(),
    "collector": set(),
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


def _validate_relative_subpath(rel_path: str, *, strip: bool = True) -> tuple[str, ...]:
    raw = str(rel_path or "")
    if strip:
        raw = raw.strip()
    if not raw or "\x00" in raw:
        raise ValueError(f"Empty or NUL path: {rel_path!r}")
    p_rel = Path(raw)
    if p_rel.is_absolute():
        raise ValueError(f"Absolute path forbidden outside confined root: {rel_path!r}")
    parts = p_rel.parts
    if not parts or any(part in ("", ".", "..") or "\\" in part for part in parts):
        raise ValueError(f"Traversing or invalid relative path forbidden: {rel_path!r}")
    return parts


def canonical_confined_relpath(rel_path: str, *, strip: bool = True) -> str:
    """Return the canonical slash form for a confined relative path (collapsing repeated separators)."""
    return "/".join(_validate_relative_subpath(rel_path, strip=strip))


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


def _open_or_create_confined_subpath_fds(
    root_fd: int,
    base_dir: Path,
    sub_parts: tuple[str, ...],
    *,
    dir_mode: int,
) -> tuple[list[int], Path]:
    """Open or create relative directory segments strictly inside root_fd without following symlinks."""
    opened: list[int] = []
    cur_fd = root_fd
    cur_path = base_dir
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        for seg in sub_parts:
            created = False
            try:
                st = os.lstat(seg, dir_fd=cur_fd)
            except FileNotFoundError:
                try:
                    os.mkdir(seg, dir_mode, dir_fd=cur_fd)
                    created = True
                except FileExistsError:
                    pass
                st = os.lstat(seg, dir_fd=cur_fd)
            if stat.S_ISLNK(st.st_mode):
                raise ValueError(f"Refusing symlink at confined subdirectory {cur_path / seg}")
            if not stat.S_ISDIR(st.st_mode):
                raise NotADirectoryError(f"Expected directory at {cur_path / seg}")
            nxt_fd = os.open(seg, flags, dir_fd=cur_fd)
            opened.append(nxt_fd)
            os.fchmod(nxt_fd, dir_mode)
            if created:
                os.fsync(cur_fd)
            cur_fd = nxt_fd
            cur_path = cur_path / seg
        return opened, cur_path
    except BaseException:
        for fd in opened:
            try:
                os.close(fd)
            except OSError:
                pass
        raise


def write_confined_file(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    filename: str,
    data: bytes,
    *,
    subdir_rel: str | None = None,
    dir_mode: int = 0o700,
    file_mode: int = 0o600,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
    on_timeout: Callable[[BoundedIOHandle], None] | None = None,
    handoff_lock_fd: int | None = None,
) -> Path:
    """Atomically write filename inside a verified non-symlink store subdirectory using dir_fd."""
    try:
        safe_name = _validate_single_segment(filename, label="filename")
        sub_parts = _validate_relative_subpath(subdir_rel) if subdir_rel is not None else ()
    except BaseException:
        if handoff_lock_fd is not None:
            release_handoff_lock_fd(handoff_lock_fd)
        raise

    def _do_write() -> Path:
        try:
            with open_confined_private_subdir(
                store_dir, subdir_name, create=True, dir_mode=dir_mode
            ) as (base_dir, root_fd):
                sub_fds: list[int] = []
                target_dir = base_dir
                dir_fd = root_fd
                try:
                    if sub_parts:
                        sub_fds, target_dir = _open_or_create_confined_subpath_fds(
                            root_fd, base_dir, sub_parts, dir_mode=dir_mode
                        )
                        dir_fd = sub_fds[-1]
                    try:
                        st_leaf = os.lstat(safe_name, dir_fd=dir_fd)
                        if stat.S_ISLNK(st_leaf.st_mode):
                            raise ValueError(f"Refusing overwrite of symlink leaf {target_dir / safe_name}")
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
                    return target_dir / safe_name
                finally:
                    for sfd in sub_fds:
                        try:
                            os.close(sfd)
                        except OSError:
                            pass
        finally:
            if handoff_lock_fd is not None:
                release_handoff_lock_fd(handoff_lock_fd)

    return run_io_bounded(
        _do_write,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
        op_name="write_confined_file",
        on_timeout=on_timeout,
        on_not_started=(
            (lambda: release_handoff_lock_fd(handoff_lock_fd))
            if handoff_lock_fd is not None
            else None
        ),
    )


def read_confined_file_bytes(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    rel_path: str,
    *,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> bytes:
    """Read a regular file strictly inside store_dir/subdir_name using O_NOFOLLOW dir_fds."""
    parts = _validate_relative_subpath(rel_path)

    def _do_read() -> bytes:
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

    return run_io_bounded(
        _do_read,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
        op_name="read_confined_file_bytes",
    )


def _scan_dir_regular_files(
    dir_fd: int,
    prefix: str,
    suffix: str | None,
    *,
    include_hidden: bool = False,
) -> tuple[list[str], list[str]]:
    """Return (matching regular file rel_paths, child dir names) inside dir_fd via O_NOFOLLOW."""
    files: list[str] = []
    dirs: list[str] = []
    for entry in os.scandir(dir_fd):
        name = entry.name
        hidden = name.startswith(".")
        if hidden and not include_hidden:
            continue
        try:
            st = os.lstat(name, dir_fd=dir_fd)
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(st.st_mode):
            continue
        if stat.S_ISDIR(st.st_mode):
            if not hidden:
                dirs.append(name)
            continue
        if not stat.S_ISREG(st.st_mode):
            continue
        if suffix is not None and not name.endswith(suffix):
            continue
        files.append(f"{prefix}{name}")
    return files, dirs


def list_confined_files(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    *,
    suffix: str | None = None,
    subdir_rel: str | None = None,
    recursive: bool = True,
    include_hidden: bool = False,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> list[str]:
    """List non-symlink regular file relative paths inside a verified store_dir/subdir_name."""
    sub_parts = _validate_relative_subpath(subdir_rel) if subdir_rel is not None else ()

    def _do_list() -> list[str]:
        try:
            with open_confined_private_subdir(store_dir, subdir_name, create=False) as (_base_dir, root_fd):
                scan_fd = root_fd
                opened: list[int] = []
                prefix = ""
                try:
                    if sub_parts:
                        opened = _walk_parent_dir_fds(root_fd, sub_parts + ("_",))
                        scan_fd = opened[-1]
                        prefix = "/".join(sub_parts) + "/"
                    names, child_dirs = _scan_dir_regular_files(
                        scan_fd, prefix, suffix, include_hidden=include_hidden
                    )
                    if recursive and not sub_parts:
                        dflags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
                        for dname in child_dirs:
                            try:
                                cfd = os.open(dname, dflags, dir_fd=scan_fd)
                            except (FileNotFoundError, NotADirectoryError):
                                continue
                            try:
                                child_files, _ = _scan_dir_regular_files(
                                    cfd,
                                    f"{prefix}{dname}/",
                                    suffix,
                                    include_hidden=include_hidden,
                                )
                                names.extend(child_files)
                            finally:
                                os.close(cfd)
                    return sorted(names)
                finally:
                    for fd in opened:
                        try:
                            os.close(fd)
                        except OSError:
                            pass
        except FileNotFoundError:
            return []

    return run_io_bounded(
        _do_list,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
        op_name="list_confined_files",
    )


def stat_confined_file(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    rel_path: str,
    *,
    preserve_whitespace: bool = False,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> os.stat_result | None:
    """Return lstat metadata for a confined regular file, or None when it is absent."""
    parts = _validate_relative_subpath(rel_path, strip=not preserve_whitespace)

    def _do_stat() -> os.stat_result | None:
        try:
            with open_confined_private_subdir(store_dir, subdir_name, create=False) as (_base, root_fd):
                parent_fds = _walk_parent_dir_fds(root_fd, parts)
                leaf_dir_fd = parent_fds[-1] if parent_fds else root_fd
                try:
                    st = os.lstat(parts[-1], dir_fd=leaf_dir_fd)
                    if stat.S_ISLNK(st.st_mode):
                        raise ValueError(f"Refusing symlink {rel_path!r}")
                    if not stat.S_ISREG(st.st_mode):
                        raise ValueError(f"Refusing non-regular entry {rel_path!r}")
                    return st
                except FileNotFoundError:
                    return None
                finally:
                    for pfd in parent_fds:
                        os.close(pfd)
        except FileNotFoundError:
            return None

    return run_io_bounded(
        _do_stat,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
        op_name="stat_confined_file",
    )


def unlink_confined_file(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    rel_path: str,
    *,
    preserve_whitespace: bool = False,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
) -> bool:
    """Safely unlink a confined regular file (treating ENOENT as False and refusing symlinks)."""
    parts = _validate_relative_subpath(rel_path, strip=not preserve_whitespace)

    def _do_unlink() -> bool:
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

    return run_io_bounded(
        _do_unlink,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
        op_name="unlink_confined_file",
    )


def dispatch_confined_unlink_async(
    store_dir: str | os.PathLike[str],
    subdir_name: str,
    rel_paths: list[str] | tuple[str, ...],
) -> None:
    """Best-effort asynchronous removal of committed confined records off latency-sensitive paths."""
    paths = [str(p) for p in rel_paths if str(p or "").strip()]
    if not paths:
        return
    resolved_store = str(store_dir)

    def _bg() -> None:
        for rel in paths:
            try:
                unlink_confined_file(resolved_store, subdir_name, rel)
            except Exception:
                pass

    t = threading.Thread(target=_bg, name=f"async-unlink-{subdir_name}", daemon=True)
    t.start()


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


def acquire_handoff_lock_fd(
    lock_name_or_path: str | os.PathLike[str],
    *,
    store_dir: str | os.PathLike[str] | None = None,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
    poll_interval: float = 0.02,
) -> int:
    """Acquire an exclusive flock fd for cross-process bounded handoffs without altering thread-local stacks."""
    p = Path(lock_name_or_path)
    if len(p.parts) == 1 and not p.is_absolute():
        p = get_lock_path(str(p), store_dir=store_dir)
    else:
        p = p.resolve()

    ensure_private_dir_tree(p.parent, dir_mode=0o700, chmod_final_existing=False)
    fd = _open_private_lock_file(p)
    acquired = False
    try:
        if deadline_mono is None:
            fcntl.flock(fd, fcntl.LOCK_EX)
            acquired = True
        else:
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    acquired = True
                    break
                except BlockingIOError as exc:
                    rem = float(deadline_mono) - float(mono_fn())
                    if rem <= 0:
                        raise BoundedIOTimeoutError(
                            f"{_canonical_lock_name(p)} handoff lock exceeded deadline"
                        ) from exc
                    time.sleep(min(poll_interval, max(0.005, rem)))
        return fd
    finally:
        if not acquired:
            os.close(fd)


def release_handoff_lock_fd(fd: int | None) -> None:
    """Release and close an exclusive handoff flock fd acquired by acquire_handoff_lock_fd."""
    if fd is None:
        return
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def wait_handoff_lock_released(
    lock_name_or_path: str | os.PathLike[str],
    *,
    store_dir: str | os.PathLike[str] | None = None,
    deadline_mono: float | None = None,
    mono_fn: Callable[[], float] = time.monotonic,
    poll_interval: float = 0.02,
) -> None:
    """Wait until any cross-process handoff flock holder finishes under deadline_mono."""
    p = Path(lock_name_or_path)
    if len(p.parts) == 1 and not p.is_absolute():
        p = get_lock_path(str(p), store_dir=store_dir)
    else:
        p = p.resolve()
    if not p.exists():
        return
    fd = acquire_handoff_lock_fd(
        p,
        store_dir=store_dir,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
        poll_interval=poll_interval,
    )
    release_handoff_lock_fd(fd)
