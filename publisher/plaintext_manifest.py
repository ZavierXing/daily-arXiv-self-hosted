"""Coordinated direct plaintext manifest writer for legacy shell entry points."""

from __future__ import annotations

import argparse
import os
import secrets
import stat
import sys
from pathlib import Path
from typing import Any

from publisher.delivery import DeliveryError, detect_active_manifest
from quality.models import MAX_MANIFEST_JSON_BYTES
from storage.config import get_store_dir
from storage.locks import file_lock

_MAX_INPUT_BYTES = MAX_MANIFEST_JSON_BYTES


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


def update_plaintext_manifest(
    manifest_path: str | os.PathLike[str],
    *,
    store_dir: str | os.PathLike[str] | None = None,
    payload: bytes | None = None,
    copy_from: str | os.PathLike[str] | None = None,
    remove: bool = False,
    stdin: Any = None,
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
            _write_bounded(path, data)
            return True
        if payload is None:
            payload = _read_lines_payload(stdin)
        _write_bounded(path, payload)
        return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Atomically update a plaintext publication manifest under publish.lock"
    )
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--store-dir", default=None)
    parser.add_argument("--copy-from", default=None)
    parser.add_argument("--remove-plaintext", action="store_true")
    args = parser.parse_args(argv)
    try:
        changed = update_plaintext_manifest(
            args.manifest,
            store_dir=args.store_dir,
            copy_from=args.copy_from,
            remove=args.remove_plaintext,
            stdin=sys.stdin,
        )
    except (DeliveryError, OSError, UnicodeError) as exc:
        print(f"manifest update refused: {exc}", file=sys.stderr)
        return 1
    return 0 if changed else 1


if __name__ == "__main__":
    raise SystemExit(main())
