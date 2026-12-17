"""Coordinated direct plaintext manifest writer for legacy shell entry points."""

from __future__ import annotations

import argparse
import os
import re
import secrets
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

from publisher.delivery import DeliveryError, detect_active_manifest
from quality.models import MAX_MANIFEST_JSON_BYTES
from storage.config import get_store_dir
from storage.locks import file_lock
from storage.schema import is_valid_date_str

_MAX_INPUT_BYTES = MAX_MANIFEST_JSON_BYTES
_MANAGED_ENTRY_RE = re.compile(
    r"\A(?:data/)?(?P<name>(?P<date>[0-9]{4}-[0-9]{2}-[0-9]{2})"
    r"_AI_enhanced_(?:English|Chinese)\.jsonl)\Z"
)


def managed_manifest_names(payload: bytes) -> list[str]:
    """Return unique managed summary filenames listed by a plaintext manifest."""
    try:
        text = payload.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise DeliveryError("plaintext manifest is not valid UTF-8") from exc
    names: list[str] = []
    seen: set[str] = set()
    for line in text.splitlines():
        match = _MANAGED_ENTRY_RE.match(line.strip())
        if match is None or not is_valid_date_str(match.group("date")):
            continue
        name = match.group("name")
        if name not in seen:
            seen.add(name)
            names.append(name)
    return names


def _require_regular_file(path: Path, description: str) -> bytes:
    try:
        st = os.lstat(path)
    except OSError as exc:
        raise DeliveryError(f"missing {description}: {path}") from exc
    if not stat.S_ISREG(st.st_mode):
        raise DeliveryError(f"{description} is not a regular file: {path}")
    try:
        return path.read_bytes()
    except OSError as exc:
        raise DeliveryError(f"cannot read {description}: {path}") from exc


def validate_manifest_targets(
    payload: bytes,
    *,
    data_dir: Path | None = None,
    source_data_dir: Path | None = None,
) -> list[str]:
    """Validate listed managed summaries exist, matching source bytes when given."""
    names = managed_manifest_names(payload)
    source_bytes: dict[str, bytes] = {}
    if source_data_dir is not None:
        for name in names:
            source_bytes[name] = _require_regular_file(
                Path(source_data_dir) / name, f"staged manifest target {name}"
            )
    if data_dir is not None:
        for name in names:
            target_bytes = _require_regular_file(
                Path(data_dir) / name, f"manifest target {name}"
            )
            if name in source_bytes and target_bytes != source_bytes[name]:
                raise DeliveryError(
                    f"manifest target bytes do not match staged bytes: {name}"
                )
    return names


def verify_git_revision_targets(
    repo_dir: Path,
    revision: str,
    manifest_payload: bytes,
    source_data_dir: Path,
) -> None:
    """Validate a committed manifest and every managed blob against staging."""
    repo = Path(repo_dir)
    names = managed_manifest_names(manifest_payload)

    def git_blob(spec: str, description: str) -> bytes:
        proc = subprocess.run(
            ["git", "-C", str(repo), "show", spec],
            capture_output=True,
            timeout=30,
        )
        if proc.returncode != 0:
            raise DeliveryError(f"missing committed Git {description}: {spec}")
        return proc.stdout

    if git_blob(f"{revision}:assets/file-list.txt", "manifest") != manifest_payload:
        raise DeliveryError("committed manifest differs from staged manifest")
    source_dir = Path(source_data_dir)
    for name in names:
        source_bytes = _require_regular_file(
            source_dir / name, f"staged manifest target {name}"
        )
        if git_blob(f"{revision}:data/{name}", "summary blob") != source_bytes:
            raise DeliveryError(
                f"committed Git blob differs from staged bytes: data/{name}"
            )


def verify_git_index_targets(
    repo_dir: Path, manifest_path: Path, source_data_dir: Path
) -> None:
    """Validate the staged Git tree manifest and every managed blob byte."""
    repo = Path(repo_dir)
    try:
        manifest_rel = Path(manifest_path).resolve().relative_to(
            repo.resolve()
        ).as_posix()
    except ValueError as exc:
        raise DeliveryError("manifest is outside the Git worktree") from exc
    payload = _require_regular_file(
        Path(manifest_path), "published plaintext manifest"
    )
    names = managed_manifest_names(payload)

    def git_blob(spec: str, description: str) -> bytes:
        proc = subprocess.run(
            ["git", "-C", str(repo), "show", spec],
            capture_output=True,
            timeout=30,
        )
        if proc.returncode != 0:
            raise DeliveryError(f"missing staged Git {description}: {spec}")
        return proc.stdout

    if git_blob(f":{manifest_rel}", "manifest blob") != payload:
        raise DeliveryError("staged manifest blob differs from working manifest")
    source_dir = Path(source_data_dir)
    for name in names:
        source_bytes = _require_regular_file(
            source_dir / name, f"staged manifest target {name}"
        )
        target_bytes = _require_regular_file(
            repo / "data" / name, f"manifest target {name}"
        )
        if target_bytes != source_bytes:
            raise DeliveryError(
                f"worktree manifest target differs from staged bytes: {name}"
            )
        if git_blob(f":data/{name}", "summary blob") != source_bytes:
            raise DeliveryError(
                f"staged Git blob differs from staged bytes: data/{name}"
            )


def _ensure_regular_or_absent(path: Path) -> None:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return
    if not stat.S_ISREG(st.st_mode):
        raise DeliveryError(f"manifest path is not a regular file: {path}")


def _write_bounded(path: Path, payload: bytes) -> None:
    if len(payload) > _MAX_INPUT_BYTES:
        raise DeliveryError("plaintext manifest exceeds wire size limit")
    if payload.lstrip().startswith(b"{"):
        raise DeliveryError("refusing to write a digest manifest as plaintext")
    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        for _ in range(16):
            candidate = parent / f".tmp-file-list-{secrets.token_hex(6)}.txt"
            try:
                fd = os.open(
                    candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644
                )
            except FileExistsError:
                continue
            tmp_path = candidate
            try:
                os.fchmod(fd, 0o644)
                view = memoryview(payload)
                while view:
                    written = os.write(fd, view)
                    if written <= 0:
                        raise OSError("short write")
                    view = view[written:]
                os.fsync(fd)
            finally:
                os.close(fd)
            break
        if tmp_path is None:
            raise DeliveryError("could not create temporary manifest file")
        _ensure_regular_or_absent(path)
        os.replace(tmp_path, path)
        tmp_path = None
        dir_fd = os.open(parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        if tmp_path is not None:
            try:
                tmp_path.unlink()
            except OSError:
                pass


def _read_lines_payload(stdin: Any) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = stdin.read(min(65536, _MAX_INPUT_BYTES + 1 - total))
        if chunk in ("", b""):
            break
        if isinstance(chunk, str):
            encoded = chunk.encode("utf-8")
        else:
            encoded = bytes(chunk)
        total += len(encoded)
        if total > _MAX_INPUT_BYTES:
            raise DeliveryError("plaintext manifest input exceeds wire size limit")
        chunks.append(encoded)
    encoded = b"".join(chunks)
    lines = [
        line.strip()
        for line in encoded.decode("utf-8", errors="strict").splitlines()
        if line.strip()
    ]
    if not lines:
        return b""
    return ("\n".join(lines) + "\n").encode("utf-8")


def _default_target_data_dir(path: Path) -> Path:
    if path.parent.name == "assets":
        return path.parent.parent / "data"
    return path.parent / "data"


def update_plaintext_manifest(
    manifest_path: str | os.PathLike[str],
    *,
    store_dir: str | os.PathLike[str] | None = None,
    payload: bytes | None = None,
    copy_from: str | os.PathLike[str] | None = None,
    remove: bool = False,
    stdin: Any = None,
    data_dir: str | os.PathLike[str] | None = None,
    source_data_dir: str | os.PathLike[str] | None = None,
) -> bool:
    path = Path(manifest_path)
    with file_lock("publish", store_dir=get_store_dir(store_dir)):
        _ensure_regular_or_absent(path)
        active = detect_active_manifest(path)
        if active.format != "plaintext":
            raise DeliveryError(
                "active digest manifest cannot be overwritten by a plaintext writer"
            )
        if remove:
            if path.exists():
                path.unlink()
                dir_fd = os.open(path.parent, os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            return True
        target_data_dir = (
            Path(data_dir)
            if data_dir is not None
            else _default_target_data_dir(path)
        )
        source_dir = Path(source_data_dir) if source_data_dir is not None else None
        if copy_from is not None:
            source = Path(copy_from)
            _ensure_regular_or_absent(source)
            if not source.is_file():
                return False
            if source.stat().st_size > _MAX_INPUT_BYTES:
                raise DeliveryError("copy source exceeds wire size limit")
            data = source.read_bytes()
            if len(data) > _MAX_INPUT_BYTES:
                raise DeliveryError("copy source exceeds wire size limit")
            if data.lstrip().startswith(b"{"):
                raise DeliveryError(
                    "refusing to copy a digest manifest through a plaintext writer"
                )
            validate_manifest_targets(
                data,
                data_dir=target_data_dir,
                source_data_dir=source_dir,
            )
            _write_bounded(path, data)
            return True
        if payload is None:
            payload = _read_lines_payload(stdin)
        validate_manifest_targets(
            payload,
            data_dir=target_data_dir,
            source_data_dir=source_dir,
        )
        _write_bounded(path, payload)
        return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Atomically update a plaintext publication manifest under publish.lock"
    )
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--store-dir", default=None)
    parser.add_argument("--copy-from", default=None)
    parser.add_argument("--data-dir", default=None)
    parser.add_argument("--source-data-dir", default=None)
    parser.add_argument("--remove-plaintext", action="store_true")
    args = parser.parse_args(argv)
    try:
        changed = update_plaintext_manifest(
            args.manifest,
            store_dir=args.store_dir,
            copy_from=args.copy_from,
            remove=args.remove_plaintext,
            stdin=sys.stdin,
            data_dir=args.data_dir,
            source_data_dir=args.source_data_dir,
        )
    except (DeliveryError, OSError, UnicodeError) as exc:
        print(f"manifest update refused: {exc}", file=sys.stderr)
        return 1
    return 0 if changed else 1


if __name__ == "__main__":
    raise SystemExit(main())
