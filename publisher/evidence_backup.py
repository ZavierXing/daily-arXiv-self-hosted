"""Executable offline backup and staged restore for plaintext/digest publication."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import stat
import sys
import tempfile
from pathlib import Path
from typing import Any, Callable, Mapping

from publisher.delivery import (
    DeliveryError,
    detect_active_manifest,
    install_object,
    read_bounded_manifest_bytes,
    read_object_bytes,
    referenced_digests,
    sync_objects_dir,
    verify_manifest_objects,
)
from storage.db import write_tx
from storage.jsonl import (
    StrictJsonlError,
    iter_jsonl_file_lines,
    validate_and_parse_historical_line,
)
from storage.locks import LockAcquisitionError, file_lock
from storage.schema import is_valid_date_str, parse_json_strict

BACKUP_FORMAT_VERSION = 1
BACKUP_META_NAME = "backup.json"
_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z")
_PLAINTEXT_NAME_RE = re.compile(
    r"\A(?:data/)?(?P<name>(?P<date>[0-9]{4}-[0-9]{2}-[0-9]{2})"
    r"_AI_enhanced_(?:English|Chinese)\.jsonl)\Z"
)
_SIDECAR_RE = re.compile(
    r"\A(?P<date>[0-9]{4}-[0-9]{2}-[0-9]{2})_AI_enhanced_Evidence\.json\Z"
)
_MAX_BACKUP_META_BYTES = 4 * 1024 * 1024
_MAX_SMALL_FILE_BYTES = 64 * 1024 * 1024


class BackupError(RuntimeError):
    """Raised when a backup or restore cannot be completed safely."""


def _sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _is_digest(value: Any) -> bool:
    return isinstance(value, str) and _SHA256_RE.match(value) is not None


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _ensure_regular_file(path: Path, description: str) -> None:
    try:
        st = os.lstat(path)
    except OSError as exc:
        raise BackupError(f"missing {description}: {path}") from exc
    if not stat.S_ISREG(st.st_mode):
        raise BackupError(f"{description} is not a regular file: {path}")


def _read_file(path: Path, description: str, *, max_bytes: int | None = None) -> bytes:
    _ensure_regular_file(path, description)
    try:
        size = path.stat().st_size
        if max_bytes is not None and size > max_bytes:
            raise BackupError(f"{description} exceeds size limit: {path}")
        return path.read_bytes()
    except OSError as exc:
        raise BackupError(f"cannot read {description}: {path}") from exc


def _validate_managed_jsonl(path: Path, name: str, description: str) -> None:
    match = _PLAINTEXT_NAME_RE.match(name)
    file_date = match.group("date") if match is not None else None
    try:
        for line_no, raw_line in iter_jsonl_file_lines(path):
            validate_and_parse_historical_line(
                raw_line,
                path,
                line_no,
                file_date=file_date,
            )
    except StrictJsonlError as exc:
        raise BackupError(f"{description} is not valid managed JSONL: {exc}") from exc
    except OSError as exc:
        raise BackupError(f"cannot validate {description}: {exc}") from exc


def _ensure_restore_directory(path: Path, description: str, *, mode: int) -> None:
    if path.exists():
        if not path.is_dir():
            raise BackupError(f"{description} is not a directory: {path}")
        return
    try:
        path.mkdir(mode=mode, parents=True)
        os.chmod(path, mode)
    except OSError as exc:
        raise BackupError(f"cannot create {description}: {exc}") from exc


def _write_new_file(path: Path, payload: bytes, *, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
    try:
        os.fchmod(fd, mode)
        view = memoryview(payload)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write")
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)


def _paths_overlap(first: Path, second: Path) -> bool:
    return (
        first == second
        or first.is_relative_to(second)
        or second.is_relative_to(first)
    )


def _atomic_write(
    path: Path,
    payload: bytes,
    *,
    mode: int = 0o644,
    on_replaced: Callable[[], None] | None = None,
) -> None:
    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    for _ in range(32):
        candidate = parent / f".tmp-evidence-{os.getpid()}-{os.urandom(6).hex()}"
        try:
            fd = os.open(
                candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode
            )
        except FileExistsError:
            continue
        tmp_path = candidate
        try:
            os.fchmod(fd, mode)
            view = memoryview(payload)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("short write")
                view = view[written:]
            os.fsync(fd)
        except BaseException:
            os.close(fd)
            try:
                candidate.unlink()
            except OSError:
                pass
            raise
        os.close(fd)
        break
    if tmp_path is None:
        raise BackupError(f"cannot allocate temporary file for {path}")
    try:
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            st = None
        if st is not None and not stat.S_ISREG(st.st_mode):
            raise BackupError(f"destination is not a regular file: {path}")
        os.replace(tmp_path, path)
        tmp_path = None
        if on_replaced is not None:
            on_replaced()
        _fsync_dir(parent)
    finally:
        if tmp_path is not None:
            try:
                tmp_path.unlink()
            except OSError:
                pass


def _replace_manifest(
    path: Path,
    payload: bytes,
    *,
    on_replaced: Callable[[], None] | None = None,
) -> None:
    _atomic_write(path, payload, mode=0o644, on_replaced=on_replaced)


def _plaintext_manifest_names(raw: bytes) -> list[str]:
    try:
        text = raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise BackupError("plaintext manifest is not valid UTF-8") from exc
    names: list[str] = []
    seen: set[str] = set()
    for line in text.splitlines():
        token = line.strip()
        if not token:
            continue
        match = _PLAINTEXT_NAME_RE.match(token)
        if match is None or not is_valid_date_str(match.group("date")):
            raise BackupError(f"invalid plaintext manifest entry: {token!r}")
        name = match.group("name")
        if name not in seen:
            seen.add(name)
            names.append(name)
    return names


def _sqlite_snapshot(src_db: Path, dst_path: Path) -> None:
    if not src_db.is_file() or src_db.is_symlink():
        raise BackupError(f"store database is missing or unsafe: {src_db}")
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    created_dst = not dst_path.exists()
    src = None
    dst = None
    try:
        src = sqlite3.connect(
            str(src_db), timeout=30.0, isolation_level=None
        )
        src.execute("PRAGMA busy_timeout=30000")
        dst = sqlite3.connect(str(dst_path), isolation_level=None)
        src.backup(dst)
        dst.execute("PRAGMA journal_mode=DELETE")
        dst.close()
        dst = None
        os.chmod(dst_path, 0o600)
        with open(dst_path, "rb") as handle:
            os.fsync(handle.fileno())
    except (sqlite3.Error, OSError) as exc:
        if created_dst:
            try:
                dst_path.unlink()
            except OSError:
                pass
        raise BackupError(f"cannot capture SQLite snapshot: {exc}") from exc
    finally:
        if dst is not None:
            dst.close()
        if src is not None:
            src.close()


def _verify_sqlite_file(path: Path) -> None:
    _ensure_regular_file(path, "SQLite backup")
    conn = None
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        rows = conn.execute("PRAGMA integrity_check").fetchall()
        if [tuple(row) for row in rows] != [("ok",)]:
            raise BackupError(f"SQLite integrity check failed: {path}")
    except sqlite3.Error as exc:
        raise BackupError(f"cannot verify SQLite backup: {exc}") from exc
    finally:
        if conn is not None:
            conn.close()


def _verify_plaintext_backup(
    backup_dir: Path, raw: bytes, files: Mapping[str, str]
) -> list[str]:
    names = _plaintext_manifest_names(raw)
    for name in names:
        rel = f"data/{name}"
        if rel not in files:
            raise BackupError(f"plaintext manifest target missing from backup: {name}")
        payload = _read_file(backup_dir / rel, f"backup summary {name}")
        if _sha256(payload) != files[rel]:
            raise BackupError(f"backup summary checksum mismatch: {name}")
        try:
            payload.decode("utf-8", errors="strict")
        except UnicodeDecodeError as exc:
            raise BackupError(f"backup summary is not valid UTF-8: {name}") from exc
        _validate_managed_jsonl(
            backup_dir / rel,
            name,
            f"backup summary {name}",
        )
    dates: set[str] = set()
    for name in names:
        match = _PLAINTEXT_NAME_RE.match(name)
        if match is not None:
            dates.add(match.group("date"))
    for date_str in sorted(dates):
        sidecar = f"{date_str}_AI_enhanced_Evidence.json"
        rel = f"data/{sidecar}"
        if rel in files:
            payload = _read_file(backup_dir / rel, f"backup evidence {sidecar}")
            if _sha256(payload) != files[rel]:
                raise BackupError(f"backup evidence checksum mismatch: {sidecar}")
            try:
                payload.decode("utf-8", errors="strict")
            except UnicodeDecodeError as exc:
                raise BackupError(
                    f"backup evidence is not valid UTF-8: {sidecar}"
                ) from exc
    return names


def _validate_file_list(raw: bytes) -> list[str]:
    names = _plaintext_manifest_names(raw)
    return names


def _backup_file_entries(stage: Path) -> dict[str, str]:
    entries: dict[str, str] = {}
    for path in sorted(stage.rglob("*")):
        if not path.is_file() or path.is_symlink():
            continue
        rel = path.relative_to(stage).as_posix()
        if rel == BACKUP_META_NAME:
            continue
        payload = _read_file(path, f"staged file {rel}")
        entries[rel] = _sha256(payload)
    return entries


def _validate_meta(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise BackupError("corrupt backup metadata")
    expected = {
        "format_version",
        "manifest_format",
        "manifest_sha256",
        "store_sha256",
        "files",
    }
    if set(raw.keys()) != expected or raw.get("format_version") != BACKUP_FORMAT_VERSION:
        raise BackupError("corrupt backup metadata")
    manifest_format = raw.get("manifest_format")
    if manifest_format not in ("plaintext", "digest"):
        raise BackupError("corrupt backup manifest format")
    if not _is_digest(raw.get("manifest_sha256")) or not _is_digest(
        raw.get("store_sha256")
    ):
        raise BackupError("corrupt backup checksums")
    files = raw.get("files")
    if not isinstance(files, Mapping) or not files:
        raise BackupError("corrupt backup file list")
    normalized: dict[str, str] = {}
    for rel, digest in files.items():
        if not isinstance(rel, str) or not isinstance(digest, str):
            raise BackupError("corrupt backup file list")
        if not _is_digest(digest) or rel.startswith("/") or "\\" in rel:
            raise BackupError("corrupt backup file list")
        parts = rel.split("/")
        if any(part in ("", ".", "..") for part in parts):
            raise BackupError("corrupt backup file list")
        if rel not in ("store.sqlite3", "file-list.txt") and not rel.startswith(
            "data/"
        ):
            raise BackupError("corrupt backup file list")
        normalized[rel] = digest
    if "store.sqlite3" not in normalized or "file-list.txt" not in normalized:
        raise BackupError("backup is missing store or manifest")
    if normalized["store.sqlite3"] != raw["store_sha256"]:
        raise BackupError("corrupt backup store checksum")
    if normalized["file-list.txt"] != raw["manifest_sha256"]:
        raise BackupError("corrupt backup manifest checksum")
    return {
        "format_version": BACKUP_FORMAT_VERSION,
        "manifest_format": manifest_format,
        "manifest_sha256": str(raw["manifest_sha256"]),
        "store_sha256": str(raw["store_sha256"]),
        "files": normalized,
    }


def _load_and_verify_backup(backup_dir: Path) -> tuple[dict[str, Any], bytes, list[str]]:
    meta_path = backup_dir / BACKUP_META_NAME
    meta_raw = _read_file(meta_path, "backup metadata", max_bytes=_MAX_BACKUP_META_BYTES)
    try:
        parsed = parse_json_strict(meta_raw.decode("utf-8", errors="strict"))
    except Exception as exc:
        raise BackupError("corrupt backup metadata") from exc
    meta = _validate_meta(parsed)
    files: dict[str, str] = meta["files"]
    for rel, digest in files.items():
        path = backup_dir / rel
        _ensure_regular_file(path, f"backup file {rel}")
        if path.resolve().is_relative_to(backup_dir.resolve()) is False:
            raise BackupError("backup file escapes backup root")
        payload = _read_file(path, f"backup file {rel}")
        if _sha256(payload) != digest:
            raise BackupError(f"backup file checksum mismatch: {rel}")
    manifest_path = backup_dir / "file-list.txt"
    manifest_raw = _read_file(
        manifest_path, "backup manifest", max_bytes=4 * 1024 * 1024
    )
    if _sha256(manifest_raw) != meta["manifest_sha256"]:
        raise BackupError("backup manifest checksum mismatch")
    try:
        active = detect_active_manifest(manifest_path)
    except DeliveryError as exc:
        raise BackupError("invalid backup manifest") from exc
    if active.format != meta["manifest_format"]:
        raise BackupError("backup manifest format mismatch")
    if active.raw != manifest_raw:
        raise BackupError("backup manifest bytes differ")
    data_dir = backup_dir / "data"
    if active.format == "digest":
        manifest = active.digest
        referenced = referenced_digests(manifest)
        for digest in sorted(referenced):
            rel = f"data/objects/{digest}"
            if rel not in files:
                raise BackupError(f"backup missing object {digest}")
            payload = _read_file(backup_dir / rel, f"backup object {digest}")
            if _sha256(payload) != digest or files[rel] != digest:
                raise BackupError(f"backup object checksum mismatch: {digest}")
        try:
            verify_manifest_objects(data_dir, manifest)
        except DeliveryError as exc:
            raise BackupError("backup manifest reference verification failed") from exc
        names: list[str] = []
    else:
        names = _verify_plaintext_backup(backup_dir, manifest_raw, files)
    _verify_sqlite_file(backup_dir / "store.sqlite3")
    return meta, manifest_raw, names


def _remove_path(path: Path) -> None:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return
    if stat.S_ISDIR(st.st_mode):
        shutil.rmtree(path)
    else:
        path.unlink()


def backup_publication(
    *,
    store_dir: str | os.PathLike[str],
    data_dir: str | os.PathLike[str],
    assets_dir: str | os.PathLike[str],
    backup_dir: str | os.PathLike[str],
    lock_timeout: float = 10.0,
) -> dict[str, Any]:
    store = Path(store_dir).resolve()
    data = Path(data_dir).resolve()
    assets = Path(assets_dir).resolve()
    destination = Path(backup_dir).resolve()
    if not store.is_dir():
        raise BackupError(f"store directory does not exist: {store}")
    if not data.is_dir():
        raise BackupError(f"data directory does not exist: {data}")
    if not assets.is_dir():
        raise BackupError(f"assets directory does not exist: {assets}")
    if any(
        _paths_overlap(destination, live) for live in (store, data, assets)
    ):
        raise BackupError("backup destination overlaps live deployment")
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        if not destination.is_dir() or any(destination.iterdir()):
            raise BackupError("backup destination already exists and is not empty")
    stage: Path | None = None
    try:
        with file_lock("publish", store_dir=store, timeout=lock_timeout):
            if destination.exists():
                if not destination.is_dir() or any(destination.iterdir()):
                    raise BackupError("backup destination became non-empty")
                destination.rmdir()
            stage = Path(
                tempfile.mkdtemp(
                    prefix=f".{destination.name}.tmp-", dir=str(destination.parent)
                )
            )
            os.chmod(stage, 0o700)
            manifest_path = assets / "file-list.txt"
            _ensure_regular_file(manifest_path, "active publication manifest")
            active = detect_active_manifest(manifest_path)
            manifest_raw = active.raw or b""
            if active.format == "digest":
                if active.digest is None:
                    raise BackupError("digest manifest missing")
                manifest = active.digest
            else:
                manifest = None
            _write_new_file(stage / "file-list.txt", manifest_raw)
            _sqlite_snapshot(store / "store.sqlite3", stage / "store.sqlite3")
            _verify_sqlite_file(stage / "store.sqlite3")
            stage_data = stage / "data"
            stage_data.mkdir(mode=0o700)
            if active.format == "digest":
                assert manifest is not None
                objects_dir = stage_data / "objects"
                objects_dir.mkdir(mode=0o700)
                for digest in sorted(referenced_digests(manifest)):
                    try:
                        payload = read_object_bytes(data, digest)
                    except DeliveryError as exc:
                        raise BackupError(
                            f"live digest object unreadable or corrupt: {digest}"
                        ) from exc
                    if _sha256(payload) != digest:
                        raise BackupError(f"live digest object corrupt: {digest}")
                    _write_new_file(objects_dir / digest, payload)
            else:
                names = _plaintext_manifest_names(manifest_raw)
                dates: set[str] = set()
                for name in names:
                    payload = _read_file(
                        data / name, f"live summary {name}", max_bytes=_MAX_SMALL_FILE_BYTES
                    )
                    if len(payload) > _MAX_SMALL_FILE_BYTES:
                        raise BackupError(f"live summary exceeds size limit: {name}")
                    try:
                        payload.decode("utf-8", errors="strict")
                    except UnicodeDecodeError as exc:
                        raise BackupError(f"live summary is not valid UTF-8: {name}") from exc
                    _write_new_file(stage_data / name, payload)
                    _validate_managed_jsonl(
                        stage_data / name,
                        name,
                        f"live summary {name}",
                    )
                    match = _PLAINTEXT_NAME_RE.match(name)
                    if match is not None:
                        dates.add(match.group("date"))
                for date_str in sorted(dates):
                    sidecar = f"{date_str}_AI_enhanced_Evidence.json"
                    live_sidecar = data / sidecar
                    if not live_sidecar.exists():
                        continue
                    payload = _read_file(
                        live_sidecar, f"live evidence {sidecar}"
                    )
                    try:
                        payload.decode("utf-8", errors="strict")
                    except UnicodeDecodeError as exc:
                        raise BackupError(
                            f"live evidence is not valid UTF-8: {sidecar}"
                        ) from exc
                    _write_new_file(stage_data / sidecar, payload)
            files = _backup_file_entries(stage)
            metadata = {
                "format_version": BACKUP_FORMAT_VERSION,
                "manifest_format": active.format,
                "manifest_sha256": files["file-list.txt"],
                "store_sha256": files["store.sqlite3"],
                "files": files,
            }
            meta_payload = (
                json.dumps(metadata, sort_keys=True, separators=(",", ":")) + "\n"
            ).encode("utf-8")
            _write_new_file(stage / BACKUP_META_NAME, meta_payload)
            _fsync_dir(stage)
            os.replace(stage, destination)
            stage = None
            _fsync_dir(destination.parent)
            return {
                "ok": True,
                "backup_dir": str(destination),
                "manifest_format": active.format,
                "manifest_sha256": metadata["manifest_sha256"],
                "store_sha256": metadata["store_sha256"],
                "file_count": len(files),
                "object_count": sum(
                    1 for rel in files if rel.startswith("data/objects/")
                ),
                "summary_count": sum(
                    1
                    for rel in files
                    if rel.startswith("data/")
                    and not rel.startswith("data/objects/")
                    and rel.endswith(".jsonl")
                ),
            }
    except (BackupError, LockAcquisitionError, DeliveryError, OSError) as exc:
        if isinstance(exc, BackupError):
            raise
        raise BackupError(str(exc)) from exc
    finally:
        if stage is not None:
            try:
                shutil.rmtree(stage)
            except OSError:
                pass


def _copy_tree_files(src: Path, dst: Path, rels: list[str]) -> None:
    for rel in rels:
        target = dst / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        payload = _read_file(src / rel, f"backup file {rel}")
        _write_new_file(target, payload)


def _live_manifest_equals(path: Path, manifest_raw: bytes) -> bool:
    try:
        return path.is_file() and path.read_bytes() == manifest_raw
    except OSError:
        return False


def _restore_report(
    meta: Mapping[str, Any], *, manifest_sha: str, store_sha: str
) -> dict[str, Any]:
    files = meta["files"]
    return {
        "ok": True,
        "manifest_format": meta["manifest_format"],
        "manifest_sha256": manifest_sha,
        "store_sha256": store_sha,
        "file_count": len(files),
        "summary_count": sum(
            1
            for rel in files
            if rel.startswith("data/")
            and not rel.startswith("data/objects/")
            and rel.endswith(".jsonl")
        ),
        "object_count": sum(
            1 for rel in files if rel.startswith("data/objects/")
        ),
    }


def restore_publication(
    *,
    backup_dir: str | os.PathLike[str],
    store_dir: str | os.PathLike[str],
    data_dir: str | os.PathLike[str],
    assets_dir: str | os.PathLike[str],
    lock_timeout: float = 10.0,
    fail_point: str | None = None,
) -> dict[str, Any]:
    backup = Path(backup_dir).resolve()
    store = Path(store_dir).resolve()
    data = Path(data_dir).resolve()
    assets = Path(assets_dir).resolve()
    if not backup.is_dir():
        raise BackupError(f"backup directory does not exist: {backup}")
    if any(_paths_overlap(backup, live) for live in (store, data, assets)):
        raise BackupError("backup directory overlaps live deployment")
    meta, manifest_raw, plaintext_names = _load_and_verify_backup(backup)
    for path, description in (
        (store, "store directory"),
        (data, "data directory"),
        (assets, "assets directory"),
    ):
        if path.exists() and not path.is_dir():
            raise BackupError(f"{description} is not a directory: {path}")
    stage: Path | None = None
    rollback: Path | None = None
    manifest_swapped = False
    swap_flag = [False]
    store_replaced = [False]
    created_objects: list[Path] = []
    replaced_files: list[tuple[Path, Path | None]] = []
    rollback_db_saved = False
    preserve_stage = False
    try:
        try:
            if not store.exists():
                store.mkdir(mode=0o700, parents=True)
                os.chmod(store, 0o700)
        except OSError as exc:
            raise BackupError(f"cannot create store directory: {exc}") from exc
        try:
            with file_lock("publish", store_dir=store, timeout=lock_timeout):
                try:
                    _ensure_restore_directory(
                        data, "data directory", mode=0o755
                    )
                    _ensure_restore_directory(
                        assets, "assets directory", mode=0o755
                    )
                    stage = Path(
                        tempfile.mkdtemp(
                            prefix=".evidence-restore-stage-", dir=str(store.parent)
                        )
                    )
                    os.chmod(stage, 0o700)
                    _copy_tree_files(
                        backup,
                        stage,
                        ["file-list.txt", "store.sqlite3"]
                        + [
                            rel
                            for rel in meta["files"]
                            if rel.startswith("data/")
                        ],
                    )
                    staged_meta = stage / "store.sqlite3"
                    if _sha256(_read_file(staged_meta, "staged store")) != meta["store_sha256"]:
                        raise BackupError("staged store checksum mismatch")
                    _verify_sqlite_file(staged_meta)
                    staged_manifest = _read_file(stage / "file-list.txt", "staged manifest")
                    if _sha256(staged_manifest) != meta["manifest_sha256"]:
                        raise BackupError("staged manifest checksum mismatch")
                    staged_active = detect_active_manifest(stage / "file-list.txt")
                    if staged_active.format != meta["manifest_format"]:
                        raise BackupError("staged manifest format mismatch")
                    if staged_active.format == "digest":
                        assert staged_active.digest is not None
                        try:
                            verify_manifest_objects(stage / "data", staged_active.digest)
                        except DeliveryError as exc:
                            raise BackupError("staged digest reference verification failed") from exc
                        referenced = referenced_digests(staged_active.digest)
                        for digest in sorted(referenced):
                            rel = f"data/objects/{digest}"
                            if rel not in meta["files"]:
                                raise BackupError(f"staged object missing metadata: {digest}")
                            live_obj = data / "objects" / digest
                            if live_obj.exists():
                                payload = _read_file(live_obj, f"live object {digest}")
                                if _sha256(payload) != digest:
                                    raise BackupError(
                                        f"existing live object is corrupt: {digest}"
                                    )
                    else:
                        _verify_plaintext_backup(stage, staged_manifest, meta["files"])
                    rollback = stage / "rollback"
                    rollback.mkdir(mode=0o700)
                    live_db = store / "store.sqlite3"
                    if live_db.exists():
                        _sqlite_snapshot(live_db, rollback / "store.sqlite3")
                        _verify_sqlite_file(rollback / "store.sqlite3")
                        rollback_db_saved = True
                    live_manifest = assets / "file-list.txt"
                    old_manifest = (
                        _read_file(live_manifest, "live manifest")
                        if live_manifest.exists()
                        else None
                    )
                    mutable_relatives = [
                        rel
                        for rel in meta["files"]
                        if rel.startswith("data/") and not rel.startswith("data/objects/")
                    ]
                    old_mutable: dict[str, Path | None] = {}
                    for rel in mutable_relatives:
                        live_path = data / Path(rel).relative_to("data")
                        if live_path.exists():
                            saved = rollback / rel
                            saved.parent.mkdir(parents=True, exist_ok=True)
                            _write_new_file(
                                saved,
                                _read_file(live_path, f"live mutable file {rel}"),
                            )
                            old_mutable[rel] = saved
                        else:
                            old_mutable[rel] = None
                    manifest_dates = sorted(
                        {
                            match.group("date")
                            for name in plaintext_names
                            if (match := _PLAINTEXT_NAME_RE.match(name)) is not None
                        }
                    )
                    stale_sidecars: list[tuple[Path, Path]] = []
                    if meta["manifest_format"] == "plaintext":
                        for date_str in manifest_dates:
                            sidecar_rel = f"data/{date_str}_AI_enhanced_Evidence.json"
                            if sidecar_rel in meta["files"]:
                                continue
                            live_sidecar = data / f"{date_str}_AI_enhanced_Evidence.json"
                            if not live_sidecar.exists():
                                continue
                            saved_sidecar = rollback / sidecar_rel
                            saved_sidecar.parent.mkdir(parents=True, exist_ok=True)
                            _write_new_file(
                                saved_sidecar,
                                _read_file(
                                    live_sidecar,
                                    f"live stale evidence {date_str}",
                                ),
                            )
                            stale_sidecars.append((live_sidecar, saved_sidecar))
                    # Apply in dependency order: immutable objects/data, store, manifest last.
                    if meta["manifest_format"] == "digest":
                        for rel in sorted(
                            r for r in meta["files"] if r.startswith("data/objects/")
                        ):
                            digest = rel[len("data/objects/") :]
                            live_obj = data / "objects" / digest
                            if live_obj.exists():
                                continue
                            payload = _read_file(stage / rel, f"staged object {digest}")
                            if _sha256(payload) != digest:
                                raise BackupError(f"staged object corrupt: {digest}")
                            try:
                                install_object(data, payload)
                            except DeliveryError as exc:
                                raise BackupError(str(exc)) from exc
                            created_objects.append(live_obj)
                        sync_objects_dir(data)
                    else:
                        for rel in sorted(mutable_relatives):
                            live_path = data / Path(rel).relative_to("data")
                            payload = _read_file(stage / rel, f"staged mutable {rel}")

                            def _register_replaced(
                                path: Path = live_path,
                                saved: Path | None = old_mutable.get(rel),
                            ) -> None:
                                replaced_files.append((path, saved))

                            _atomic_write(
                                live_path,
                                payload,
                                on_replaced=_register_replaced,
                            )
                        for live_sidecar, saved_sidecar in stale_sidecars:
                            try:
                                live_sidecar.unlink()
                            except FileNotFoundError:
                                pass
                            replaced_files.append((live_sidecar, saved_sidecar))
                    # Restore store database.
                    store_payload = _read_file(staged_meta, "staged store database")
                    if _sha256(store_payload) != meta["store_sha256"]:
                        raise BackupError("staged store checksum mismatch")
                    _atomic_write(
                        live_db,
                        store_payload,
                        mode=0o600,
                        on_replaced=lambda: store_replaced.__setitem__(0, True),
                    )
                    for sidecar_suffix in ("-wal", "-shm"):
                        try:
                            os.unlink(str(live_db) + sidecar_suffix)
                        except FileNotFoundError:
                            pass
                    if fail_point == "before_manifest":
                        raise BackupError("injected failure before manifest replacement")

                    def _on_replaced() -> None:
                        swap_flag[0] = True

                    _replace_manifest(
                        live_manifest, manifest_raw, on_replaced=_on_replaced
                    )
                    if not swap_flag[0] or not _live_manifest_equals(
                        live_manifest, manifest_raw
                    ):
                        raise BackupError("manifest replacement did not become visible")
                    manifest_swapped = True
                    if fail_point == "after_manifest":
                        raise BackupError("injected failure after manifest replacement")
                    live_active = detect_active_manifest(live_manifest)
                    if live_active.format != meta["manifest_format"]:
                        raise BackupError("restored manifest format mismatch")
                    if live_active.format == "digest":
                        assert live_active.digest is not None
                        try:
                            verify_manifest_objects(data, live_active.digest)
                        except DeliveryError as exc:
                            raise BackupError("restored digest verification failed") from exc
                        for digest in sorted(referenced_digests(live_active.digest)):
                            if f"data/objects/{digest}" not in meta["files"]:
                                raise BackupError(
                                    "restored manifest references unknown object"
                                )
                    else:
                        for rel, digest in sorted(meta["files"].items()):
                            if not rel.startswith("data/"):
                                continue
                            live_path = data / Path(rel).relative_to("data")
                            live_payload = _read_file(
                                live_path, f"restored file {rel}"
                            )
                            if _sha256(live_payload) != digest:
                                raise BackupError(
                                    f"restored file checksum mismatch: {rel}"
                                )
                        for date_str in manifest_dates:
                            sidecar_rel = f"data/{date_str}_AI_enhanced_Evidence.json"
                            if sidecar_rel in meta["files"]:
                                continue
                            if (
                                data / f"{date_str}_AI_enhanced_Evidence.json"
                            ).exists():
                                raise BackupError(
                                    f"stale evidence sidecar survived restore: {date_str}"
                                )
                    return _restore_report(
                        meta,
                        manifest_sha=meta["manifest_sha256"],
                        store_sha=meta["store_sha256"],
                    )
                except BaseException as exc:
                    swapped_now = bool(manifest_swapped or swap_flag[0])
                    rollback_errors: list[str] = []
                    if not swapped_now and rollback is not None and stage is not None:
                        # Pre-swap failure: restore previously live store and mutable files
                        # while still holding publish.lock. Attempt every recovery step so
                        # one failure does not abandon later files.
                        live_db = store / "store.sqlite3"
                        saved_db = rollback / "store.sqlite3"
                        if store_replaced[0]:
                            try:
                                if rollback_db_saved:
                                    _atomic_write(
                                        live_db,
                                        _read_file(saved_db, "rollback store"),
                                        mode=0o600,
                                    )
                                else:
                                    try:
                                        live_db.unlink()
                                    except FileNotFoundError:
                                        pass
                                for suffix in ("-wal", "-shm"):
                                    try:
                                        os.unlink(str(live_db) + suffix)
                                    except FileNotFoundError:
                                        pass
                            except BaseException as rollback_exc:
                                rollback_errors.append(
                                    f"store rollback failed: {rollback_exc}"
                                )
                        for live_path, saved in reversed(replaced_files):
                            try:
                                if saved is not None and saved.is_file():
                                    _atomic_write(
                                        live_path,
                                        _read_file(saved, "rollback file"),
                                    )
                                else:
                                    try:
                                        live_path.unlink()
                                    except FileNotFoundError:
                                        pass
                            except BaseException as rollback_exc:
                                rollback_errors.append(
                                    f"{live_path} rollback failed: {rollback_exc}"
                                )
                        for path in created_objects:
                            try:
                                path.unlink()
                            except FileNotFoundError:
                                pass
                            except BaseException as rollback_exc:
                                rollback_errors.append(
                                    f"{path} rollback failed: {rollback_exc}"
                                )
                    if rollback_errors:
                        preserve_stage = True
                        raise BackupError(
                            "incomplete rollback after restore failure; recovery "
                            f"directory preserved at {rollback}: "
                            + "; ".join(rollback_errors)
                            + f"; original error: {exc}"
                        ) from exc
                    if isinstance(exc, BackupError):
                        raise
                    if swapped_now and not manifest_swapped:
                        raise BackupError(
                            "restore reached the manifest swap before failing; restored state is active"
                        ) from exc
                    if isinstance(exc, (LockAcquisitionError, DeliveryError, OSError)):
                        raise BackupError(str(exc)) from exc
                    raise
        except LockAcquisitionError as exc:
            raise BackupError(str(exc)) from exc
    finally:
        if stage is not None and not preserve_stage:
            try:
                shutil.rmtree(stage)
            except OSError:
                pass

def main(argv: list[str] | None = None) -> int:
    from storage.config import get_assets_dir, get_data_dir, get_store_dir

    parser = argparse.ArgumentParser(
        description="Backup or restore plaintext/digest evidence publication"
    )
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("backup", "restore"):
        p = sub.add_parser(name)
        p.add_argument("--store-dir", default=None)
        p.add_argument("--data-dir", default=None)
        p.add_argument("--assets-dir", default=None)
        p.add_argument("--backup-dir", required=True)
        p.add_argument("--lock-timeout", type=float, default=10.0)
    args = parser.parse_args(argv)
    store_dir = args.store_dir or str(get_store_dir())
    data_dir = args.data_dir or str(get_data_dir())
    assets_dir = args.assets_dir or str(get_assets_dir())
    try:
        if args.command == "backup":
            report = backup_publication(
                store_dir=store_dir,
                data_dir=data_dir,
                assets_dir=assets_dir,
                backup_dir=args.backup_dir,
                lock_timeout=args.lock_timeout,
            )
        else:
            report = restore_publication(
                backup_dir=args.backup_dir,
                store_dir=store_dir,
                data_dir=data_dir,
                assets_dir=assets_dir,
                lock_timeout=args.lock_timeout,
            )
        print(json.dumps(report, sort_keys=True, default=str))
        return 0
    except Exception as exc:
        print(
            json.dumps(
                {"ok": False, "error": str(exc)},
                sort_keys=True,
            )
        )
        return 2


__all__ = [
    "BACKUP_FORMAT_VERSION",
    "BackupError",
    "backup_publication",
    "main",
    "restore_publication",
]


if __name__ == "__main__":
    raise SystemExit(main())
