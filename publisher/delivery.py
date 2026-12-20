"""Format-aware immutable publication objects and digest manifest delivery."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import sqlite3
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

from publisher.manifest import (
    ManifestError,
    manifest_object_path,
    manifest_object_relpath,
    parse_digest_manifest,
    validate_digest_manifest,
)
from quality.models import MAX_MANIFEST_JSON_BYTES
from storage.schema import is_valid_date_str, parse_json_strict

OBJECTS_DIRNAME = "objects"
UNREFERENCED_OBJECTS_KEY = "quality_unreferenced_objects_v1"
UNREFERENCED_STATE_VERSION = 1
DEFAULT_OBJECT_GRACE_MS = 7 * 24 * 60 * 60 * 1000
_SHA256_HEX = frozenset("0123456789abcdef")


class DeliveryError(RuntimeError):
    """Raised when digest manifest/object delivery state is invalid or unsafe."""


@dataclass(frozen=True)
class ActiveManifest:
    format: str
    digest: dict[str, Any] | None
    raw: bytes | None = None


def _sha256_hex(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _is_digest(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(ch in _SHA256_HEX for ch in value)
    )


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _ensure_directory(path: Path) -> None:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        path.mkdir(parents=True, exist_ok=True)
        return
    if not stat.S_ISDIR(st.st_mode):
        raise DeliveryError(f"publication path is not a directory: {path}")


def _ensure_regular_or_absent(path: Path) -> None:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return
    if not stat.S_ISREG(st.st_mode):
        raise DeliveryError(f"refusing non-regular publication object: {path}")


def _read_manifest_bytes_bounded(file_list_path: Path) -> bytes:
    _ensure_regular_or_absent(file_list_path)
    if not file_list_path.exists():
        return b""
    try:
        size = file_list_path.stat().st_size
    except OSError as exc:
        raise DeliveryError(f"cannot read manifest {file_list_path}: {exc}") from exc
    if size > MAX_MANIFEST_JSON_BYTES:
        raise DeliveryError("manifest exceeds wire size limit")
    try:
        with file_list_path.open("rb") as handle:
            raw = handle.read(MAX_MANIFEST_JSON_BYTES + 1)
    except OSError as exc:
        raise DeliveryError(f"cannot read manifest {file_list_path}: {exc}") from exc
    if len(raw) > MAX_MANIFEST_JSON_BYTES:
        raise DeliveryError("manifest exceeds wire size limit")
    return raw


def read_bounded_manifest_bytes(file_list_path: Path) -> bytes:
    """Read the active manifest with the wire-size limit applied before allocation."""
    return _read_manifest_bytes_bounded(Path(file_list_path))


def detect_active_manifest(file_list_path: Path) -> ActiveManifest:
    """Resolve the active manifest format from file-list.txt under publish lock."""
    _ensure_regular_or_absent(file_list_path)
    if not file_list_path.exists():
        return ActiveManifest(format="plaintext", digest=None, raw=b"")
    raw = _read_manifest_bytes_bounded(file_list_path)
    try:
        text = raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise DeliveryError(
            f"Invalid UTF-8 encoding in {file_list_path}: {exc}"
        ) from exc
    if text.lstrip().startswith("{"):
        try:
            manifest = parse_digest_manifest(raw)
        except ManifestError as exc:
            raise DeliveryError("invalid digest manifest") from exc
        return ActiveManifest(format="digest", digest=manifest, raw=raw)
    return ActiveManifest(format="plaintext", digest=None, raw=raw)


def digest_manifest_bytes(manifest: Mapping[str, Any]) -> bytes:
    """Serialize once and validate the exact emitted wire bytes."""
    try:
        normalized = validate_digest_manifest(dict(manifest))
        payload = (
            json.dumps(
                normalized,
                ensure_ascii=False,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n"
        ).encode("utf-8")
    except (ManifestError, TypeError, ValueError, UnicodeEncodeError) as exc:
        raise DeliveryError("invalid digest manifest") from exc
    if len(payload) > MAX_MANIFEST_JSON_BYTES:
        raise DeliveryError("invalid digest manifest")
    try:
        parse_digest_manifest(payload)
    except ManifestError as exc:
        raise DeliveryError("invalid digest manifest") from exc
    return payload


def manifest_bytes_sha256(payload: bytes) -> str:
    return _sha256_hex(payload)


def active_manifest_identity(
    file_list_path: str | os.PathLike[str], active: ActiveManifest
) -> str:
    """Return the stable identity for comparing persisted retirement intents."""
    if active.format == "digest":
        if active.digest is None:
            raise DeliveryError("invalid digest manifest")
        return _sha256_hex(digest_manifest_bytes(active.digest))
    if active.raw is not None:
        return _sha256_hex(active.raw)
    raw = read_bounded_manifest_bytes(Path(file_list_path))
    return _sha256_hex(raw)


def build_digest_manifest(
    active_manifest: Mapping[str, Any] | None,
    *,
    affected_dates: Iterable[str],
    rendered_summaries: Mapping[str, str],
    rendered_evidence: Mapping[str, str],
    replace_all: bool,
    preserved_dates: Iterable[str] = (),
) -> dict[str, Any]:
    """Construct the next digest manifest for rendered and carried dates."""
    active_dates = (
        active_manifest.get("dates", {})
        if isinstance(active_manifest, Mapping)
        else {}
    )
    if not isinstance(active_dates, Mapping):
        active_dates = {}
    affected = set(str(d) for d in affected_dates)
    preserved = set(str(d) for d in preserved_dates)
    if replace_all:
        next_dates: dict[str, Any] = {}
        dates_to_process = sorted(affected)
    else:
        next_dates = {
            str(date_str): {
                "summaries": {
                    locale: dict(summary)
                    for locale, summary in entry.get("summaries", {}).items()
                },
                **(
                    {"evidence_digest": entry["evidence_digest"]}
                    if "evidence_digest" in entry
                    else {}
                ),
            }
            for date_str, entry in active_dates.items()
        }
        dates_to_process = sorted(affected)
    for date_str in dates_to_process:
        active_entry = active_dates.get(date_str, {})
        active_summaries = (
            active_entry.get("summaries", {})
            if isinstance(active_entry, Mapping)
            else {}
        )
        summaries: dict[str, Any] = {}
        for locale in ("Chinese", "English"):
            current = active_summaries.get(locale)
            if locale == "Chinese":
                if isinstance(current, Mapping):
                    summaries[locale] = {
                        "digest": current["digest"],
                        "provenance": current.get(
                            "provenance", "preserved_snapshot"
                        ),
                    }
                continue
            rendered_digest = rendered_summaries.get(date_str)
            if rendered_digest is not None:
                summaries[locale] = {
                    "digest": rendered_digest,
                    "provenance": "db_published",
                }
            elif (
                isinstance(current, Mapping)
                and (
                    current.get("provenance") == "preserved_snapshot"
                    or date_str in preserved
                )
            ):
                summaries[locale] = {
                    "digest": current["digest"],
                    "provenance": current.get("provenance", "preserved_snapshot"),
                }
        if not summaries:
            next_dates.pop(date_str, None)
            continue
        entry_out: dict[str, Any] = {"summaries": summaries}
        rendered_ev = rendered_evidence.get(date_str)
        if rendered_ev is not None:
            entry_out["evidence_digest"] = rendered_ev
        elif (not replace_all or date_str in preserved) and "evidence_digest" in active_entry:
            entry_out["evidence_digest"] = active_entry["evidence_digest"]
        next_dates[date_str] = entry_out
    try:
        return validate_digest_manifest(
            {"schema_version": 1, "dates": next_dates}
        )
    except ManifestError as exc:
        raise DeliveryError("invalid digest manifest") from exc


def referenced_digests(manifest: Mapping[str, Any] | None) -> set[str]:
    if not manifest:
        return set()
    dates = manifest.get("dates", {})
    if not isinstance(dates, Mapping):
        return set()
    referenced: set[str] = set()
    for entry in dates.values():
        if not isinstance(entry, Mapping):
            continue
        summaries = entry.get("summaries", {})
        if isinstance(summaries, Mapping):
            for summary in summaries.values():
                if isinstance(summary, Mapping):
                    digest = summary.get("digest")
                    if _is_digest(digest):
                        referenced.add(str(digest))
        evidence = entry.get("evidence_digest")
        if _is_digest(evidence):
            referenced.add(str(evidence))
    return referenced


def object_path(data_dir: str | os.PathLike[str], digest: str) -> Path:
    try:
        rel = manifest_object_relpath(digest)
    except ManifestError as exc:
        raise DeliveryError("invalid object digest") from exc
    return Path(data_dir) / rel


def _verify_existing_object(path: Path, payload: bytes, digest: str) -> None:
    _ensure_regular_or_absent(path)
    if not path.exists():
        raise DeliveryError("object disappeared during install")
    try:
        existing = path.read_bytes()
    except OSError as exc:
        raise DeliveryError(f"cannot read existing object {digest}") from exc
    if existing != payload or _sha256_hex(existing) != digest:
        raise DeliveryError(
            f"existing object {digest} bytes do not match digest"
        )


def install_object(data_dir: str | os.PathLike[str], payload: bytes) -> str:
    """Install exact UTF-8 bytes under objects/<sha256> without overwriting."""
    if not isinstance(payload, (bytes, bytearray)):
        raise DeliveryError("object payload must be bytes")
    data = bytes(payload)
    digest = _sha256_hex(data)
    objects_dir = Path(data_dir) / OBJECTS_DIRNAME
    _ensure_directory(objects_dir)
    final_path = manifest_object_path(data_dir, digest)
    _ensure_regular_or_absent(final_path)
    if final_path.exists():
        _verify_existing_object(final_path, data, digest)
        return digest
    tmp_path: Path | None = None
    try:
        for _ in range(16):
            candidate = objects_dir / f".tmp-{digest[:16]}-{secrets.token_hex(6)}"
            try:
                fd = os.open(
                    candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644
                )
            except FileExistsError:
                continue
            tmp_path = candidate
            try:
                os.fchmod(fd, 0o644)
                view = memoryview(data)
                while view:
                    written = os.write(fd, view)
                    if written <= 0:
                        raise OSError("short object write")
                    view = view[written:]
                os.fsync(fd)
            finally:
                os.close(fd)
            break
        if tmp_path is None:
            raise DeliveryError("could not create exclusive object temp file")
        try:
            os.link(tmp_path, final_path)
        except FileExistsError:
            _verify_existing_object(final_path, data, digest)
    except OSError as exc:
        raise DeliveryError(f"failed to install object {digest}: {exc}") from exc
    finally:
        if tmp_path is not None:
            try:
                tmp_path.unlink()
            except FileNotFoundError:
                pass
            except OSError:
                pass
    return digest


def sync_objects_dir(data_dir: str | os.PathLike[str]) -> None:
    objects_dir = Path(data_dir) / OBJECTS_DIRNAME
    if objects_dir.is_dir():
        _fsync_dir(objects_dir)


def read_object_bytes(data_dir: str | os.PathLike[str], digest: str) -> bytes:
    path = object_path(data_dir, digest)
    _ensure_regular_or_absent(path)
    if not path.exists():
        raise DeliveryError(f"missing publication object {digest}")
    try:
        payload = path.read_bytes()
    except OSError as exc:
        raise DeliveryError(f"cannot read publication object {digest}") from exc
    if _sha256_hex(payload) != digest:
        raise DeliveryError(f"publication object {digest} digest mismatch")
    return payload


def verify_manifest_objects(
    data_dir: str | os.PathLike[str], manifest: Mapping[str, Any] | None
) -> None:
    """Verify every summary/evidence reference in a manifest before visibility."""
    for digest in sorted(referenced_digests(manifest)):
        read_object_bytes(data_dir, digest)


def reconcile_object_tracking(
    conn: sqlite3.Connection,
    *,
    data_dir: str | os.PathLike[str],
    manifest: Mapping[str, Any] | None,
    now_ms: int,
) -> None:
    """Recover unreferenced-object tracking from the active manifest and object store."""
    if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms < 0:
        raise DeliveryError("object tracking time must be a non-negative integer")
    referenced = referenced_digests(manifest)
    tracked = _load_unreferenced_map(conn)
    changed = False
    for digest in list(tracked):
        if digest in referenced:
            del tracked[digest]
            changed = True
    objects_dir = Path(data_dir) / OBJECTS_DIRNAME
    present: set[str] = set()
    if objects_dir.is_dir():
        for entry in sorted(objects_dir.iterdir(), key=lambda p: p.name):
            name = entry.name
            if not _is_digest(name):
                continue
            _ensure_regular_or_absent(entry)
            if not entry.is_file():
                continue
            present.add(name)
    for digest in list(tracked):
        if digest not in present:
            del tracked[digest]
            changed = True
    for digest in sorted(present - referenced):
        if digest not in tracked:
            tracked[digest] = int(now_ms)
            changed = True
    if changed:
        _save_unreferenced_map(conn, tracked)


OBJECT_RETIREMENT_INTENT_KEY = "quality_object_retirement_intent_v1"
OBJECT_INTENT_VERSION = 1


def _load_object_intent(conn: sqlite3.Connection) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?",
        (OBJECT_RETIREMENT_INTENT_KEY,),
    ).fetchone()
    if row is None:
        return None
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise DeliveryError("corrupt object retirement intent") from exc
    if not isinstance(payload, dict) or set(payload.keys()) != {
        "version",
        "old_manifest_sha256",
        "new_manifest_sha256",
        "old_refs",
        "new_refs",
        "retired_digests",
    } or payload.get("version") != OBJECT_INTENT_VERSION:
        raise DeliveryError("corrupt object retirement intent")
    for key in ("old_manifest_sha256", "new_manifest_sha256"):
        value = payload.get(key)
        if not _is_digest(value):
            raise DeliveryError("corrupt object retirement intent")
    result: dict[str, Any] = {
        "version": OBJECT_INTENT_VERSION,
        "old_manifest_sha256": str(payload["old_manifest_sha256"]),
        "new_manifest_sha256": str(payload["new_manifest_sha256"]),
    }
    for key in ("old_refs", "new_refs", "retired_digests"):
        values = payload.get(key)
        if not isinstance(values, list) or any(not _is_digest(v) for v in values):
            raise DeliveryError("corrupt object retirement intent")
        result[key] = sorted({str(v) for v in values})
    return result


def _delete_object_intent(conn: sqlite3.Connection) -> None:
    conn.execute(
        "DELETE FROM schema_meta WHERE key=?", (OBJECT_RETIREMENT_INTENT_KEY,)
    )


def _save_object_intent(conn: sqlite3.Connection, intent: Mapping[str, Any]) -> None:
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (OBJECT_RETIREMENT_INTENT_KEY, json.dumps(dict(intent), sort_keys=True)),
    )


def begin_object_retirement(
    conn: sqlite3.Connection,
    *,
    old_manifest: Mapping[str, Any] | None,
    new_manifest: Mapping[str, Any] | None,
    old_manifest_sha256: str,
    new_manifest_sha256: str,
) -> None:
    """Persist manifest identities and retirement intent before replacement."""
    if not _is_digest(old_manifest_sha256) or not _is_digest(new_manifest_sha256):
        raise DeliveryError("invalid manifest identity")
    old_ref = referenced_digests(old_manifest)
    new_ref = referenced_digests(new_manifest)
    tracked = _load_unreferenced_map(conn)
    changed = False
    for digest in sorted(new_ref):
        if digest in tracked:
            del tracked[digest]
            changed = True
    if changed:
        _save_unreferenced_map(conn, tracked)
    intent = {
        "version": OBJECT_INTENT_VERSION,
        "old_manifest_sha256": old_manifest_sha256,
        "new_manifest_sha256": new_manifest_sha256,
        "old_refs": sorted(old_ref),
        "new_refs": sorted(new_ref),
        "retired_digests": sorted(old_ref - new_ref),
    }
    _save_object_intent(conn, intent)


def finalize_object_retirement(
    conn: sqlite3.Connection,
    *,
    new_manifest: Mapping[str, Any] | None,
    new_manifest_sha256: str,
    now_ms: int,
) -> bool:
    """Finalize retirement timestamps after the replacement and directory sync."""
    if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms < 0:
        raise DeliveryError("object tracking time must be a non-negative integer")
    intent = _load_object_intent(conn)
    if intent is None:
        return False
    if intent["new_manifest_sha256"] != new_manifest_sha256:
        raise DeliveryError("object retirement intent does not match replacement")
    new_ref = referenced_digests(new_manifest)
    tracked = _load_unreferenced_map(conn)
    changed = False
    for digest in sorted(new_ref):
        if digest in tracked:
            del tracked[digest]
            changed = True
    for digest in intent["retired_digests"]:
        if digest in new_ref:
            continue
        if tracked.get(digest) != int(now_ms):
            tracked[digest] = int(now_ms)
            changed = True
    if changed:
        _save_unreferenced_map(conn, tracked)
    _delete_object_intent(conn)
    return True


def resolve_object_retirement(
    conn: sqlite3.Connection,
    *,
    data_dir: str | os.PathLike[str],
    active_manifest_identity: str,
    manifest: Mapping[str, Any] | None,
    now_ms: int,
) -> bool:
    """Resolve an interrupted replacement intent against the active manifest."""
    if not _is_digest(active_manifest_identity):
        raise DeliveryError("invalid active manifest identity")
    intent = _load_object_intent(conn)
    if intent is None:
        return False
    if intent["new_manifest_sha256"] == active_manifest_identity:
        finalize_object_retirement(
            conn,
            new_manifest=manifest,
            new_manifest_sha256=active_manifest_identity,
            now_ms=now_ms,
        )
    else:
        _delete_object_intent(conn)
    reconcile_object_tracking(
        conn,
        data_dir=data_dir,
        manifest=manifest,
        now_ms=now_ms,
    )
    return True


def sync_manifest_object_state(
    conn: sqlite3.Connection,
    *,
    data_dir: str | os.PathLike[str],
    file_list_path: str | os.PathLike[str],
    active: ActiveManifest,
    now_ms: int,
) -> None:
    """Resolve interrupted retirement intent and reconcile object tracking."""
    identity = active_manifest_identity(file_list_path, active)
    manifest = active.digest if active.format == "digest" else None
    resolve_object_retirement(
        conn,
        data_dir=data_dir,
        active_manifest_identity=identity,
        manifest=manifest,
        now_ms=now_ms,
    )
    reconcile_object_tracking(
        conn,
        data_dir=data_dir,
        manifest=manifest,
        now_ms=now_ms,
    )


def _load_unreferenced_map(conn: sqlite3.Connection) -> dict[str, int]:
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (UNREFERENCED_OBJECTS_KEY,)
    ).fetchone()
    if row is None:
        return {}
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise DeliveryError("corrupt unreferenced object state") from exc
    if (
        not isinstance(payload, dict)
        or set(payload.keys()) != {"version", "objects"}
        or payload.get("version") != UNREFERENCED_STATE_VERSION
        or not isinstance(payload.get("objects"), dict)
    ):
        raise DeliveryError("corrupt unreferenced object state")
    result: dict[str, int] = {}
    for digest, timestamp in payload["objects"].items():
        if not _is_digest(digest):
            raise DeliveryError("corrupt unreferenced object state")
        if (
            isinstance(timestamp, bool)
            or not isinstance(timestamp, int)
            or timestamp < 0
        ):
            raise DeliveryError("corrupt unreferenced object state")
        result[str(digest)] = int(timestamp)
    return result


def _save_unreferenced_map(
    conn: sqlite3.Connection, tracked: Mapping[str, int]
) -> None:
    payload = {
        "version": UNREFERENCED_STATE_VERSION,
        "objects": {
            digest: int(tracked[digest]) for digest in sorted(tracked)
        },
    }
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (UNREFERENCED_OBJECTS_KEY, json.dumps(payload, sort_keys=True)),
    )


def update_unreferenced_objects(
    conn: sqlite3.Connection,
    *,
    old_manifest: Mapping[str, Any] | None,
    new_manifest: Mapping[str, Any] | None,
    now_ms: int,
) -> None:
    """Track removal time for newly unreferenced digests and reset reused ones."""
    old_ref = referenced_digests(old_manifest)
    new_ref = referenced_digests(new_manifest)
    tracked = _load_unreferenced_map(conn)
    changed = False
    for digest in list(tracked):
        if digest in new_ref:
            del tracked[digest]
            changed = True
    for digest in sorted(old_ref - new_ref):
        if digest not in tracked:
            tracked[digest] = int(now_ms)
            changed = True
    if changed:
        _save_unreferenced_map(conn, tracked)


def prune_unreferenced_objects(
    conn: sqlite3.Connection,
    *,
    data_dir: str | os.PathLike[str],
    file_list_path: str | os.PathLike[str],
    now_ms: int,
    grace_ms: int,
) -> list[str]:
    """Prune unreferenced digest objects after grace, rechecking the active manifest."""
    if isinstance(grace_ms, bool) or not isinstance(grace_ms, int) or grace_ms < 0:
        raise DeliveryError("object grace period must be a non-negative integer")
    if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms < 0:
        raise DeliveryError("object prune time must be a non-negative integer")
    active = detect_active_manifest(Path(file_list_path))
    resolve_object_retirement(
        conn,
        data_dir=data_dir,
        active_manifest_identity=active_manifest_identity(file_list_path, active),
        manifest=active.digest if active.format == "digest" else None,
        now_ms=now_ms,
    )
    if active.format != "digest" or active.digest is None:
        return []
    referenced = referenced_digests(active.digest)
    tracked = _load_unreferenced_map(conn)
    changed = False
    pruned: list[str] = []
    objects_dir = Path(data_dir) / OBJECTS_DIRNAME
    for digest in sorted(tracked):
        if digest in referenced:
            del tracked[digest]
            changed = True
            continue
        if int(now_ms) - int(tracked[digest]) < int(grace_ms):
            continue
        path = manifest_object_path(data_dir, digest)
        _ensure_regular_or_absent(path)
        if path.exists():
            try:
                path.unlink()
            except OSError as exc:
                raise DeliveryError(
                    f"failed to prune publication object {digest}: {exc}"
                ) from exc
            pruned.append(digest)
        del tracked[digest]
        changed = True
    if pruned and objects_dir.is_dir():
        _fsync_dir(objects_dir)
    if changed:
        _save_unreferenced_map(conn, tracked)
    return pruned


__all__ = [
    "ActiveManifest",
    "DEFAULT_OBJECT_GRACE_MS",
    "DeliveryError",
    "OBJECTS_DIRNAME",
    "UNREFERENCED_OBJECTS_KEY",
    "build_digest_manifest",
    "detect_active_manifest",
    "digest_manifest_bytes",
    "install_object",
    "OBJECT_RETIREMENT_INTENT_KEY",
    "active_manifest_identity",
    "begin_object_retirement",
    "finalize_object_retirement",
    "manifest_bytes_sha256",
    "object_path",
    "prune_unreferenced_objects",
    "read_bounded_manifest_bytes",
    "read_object_bytes",
    "reconcile_object_tracking",
    "referenced_digests",
    "resolve_object_retirement",
    "sync_manifest_object_state",
    "sync_objects_dir",
    "update_unreferenced_objects",
    "verify_manifest_objects",
]
