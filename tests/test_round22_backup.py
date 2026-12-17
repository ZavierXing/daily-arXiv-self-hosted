"""Round 22 restore overlap, stale sidecar, lock rollback, and exact-swap drills."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import pytest

import publisher.evidence_backup as backup_mod
from publisher.evidence_backup import BackupError, backup_publication, restore_publication
from tests.test_round21_backup import (
    DATE,
    _live_snapshot,
    _seed_plaintext,
    _set_store_marker,
    _store_marker,
)


def _stage_backup(env: dict[str, Path]) -> Path:
    backup_dir = env["root"] / "evidence-backup"
    backup_publication(
        store_dir=env["store_dir"],
        data_dir=env["data_dir"],
        assets_dir=env["assets_dir"],
        backup_dir=backup_dir,
        lock_timeout=2.0,
    )
    return backup_dir


def test_restore_removes_stale_sidecar_and_restores_it_on_pre_swap_failure(
    isolated_env: dict[str, Path],
) -> None:
    expected = _seed_plaintext(isolated_env)
    sidecar = isolated_env["data_dir"] / f"{DATE}_AI_enhanced_Evidence.json"
    sidecar.unlink()
    backup_dir = _stage_backup(isolated_env)
    stale_bytes = b'{"schema_version":1,"members":{"stale":true}}\n'
    sidecar.write_bytes(stale_bytes)
    with pytest.raises(BackupError, match="injected failure before manifest"):
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            fail_point="before_manifest",
        )
    # Pre-swap rollback restored the live stale sidecar removed during staging.
    assert sidecar.exists() and sidecar.read_bytes() == stale_bytes
    assert (isolated_env["assets_dir"] / "file-list.txt").read_bytes() == expected["manifest"]

    restored = restore_publication(
        backup_dir=backup_dir,
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
    )
    assert restored["ok"] is True
    assert not sidecar.exists()
    assert (isolated_env["assets_dir"] / "file-list.txt").read_bytes() == expected["manifest"]
    assert _store_marker(isolated_env) == "plain-store"


def test_restore_plaintext_post_swap_verifies_sidecar_checksums(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    expected = _seed_plaintext(isolated_env)
    backup_dir = _stage_backup(isolated_env)
    sidecar = isolated_env["data_dir"] / f"{DATE}_AI_enhanced_Evidence.json"
    orig_replace = backup_mod._replace_manifest

    def corrupt_after_manifest(path: Path, payload: bytes, **kwargs: Any) -> None:
        orig_replace(path, payload, **kwargs)
        sidecar.write_bytes(b"corrupt-sidecar-bytes")

    monkeypatch.setattr(backup_mod, "_replace_manifest", corrupt_after_manifest)
    with pytest.raises(BackupError, match="restored file checksum mismatch"):
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
        )
    # Post-swap verification failed after the manifest became visible; restored state remains active.
    assert (isolated_env["assets_dir"] / "file-list.txt").read_bytes() == expected["manifest"]
    assert sidecar.read_bytes() == b"corrupt-sidecar-bytes"


def test_restore_rejects_overlapping_backup_and_creates_missing_store_0700(
    isolated_env: dict[str, Path],
) -> None:
    expected = _seed_plaintext(isolated_env)
    backup_dir = _stage_backup(isolated_env)
    live_before = _live_snapshot(isolated_env)
    for overlap in (
        isolated_env["store_dir"],
        isolated_env["data_dir"],
        isolated_env["assets_dir"],
        isolated_env["data_dir"] / "nested",
    ):
        if overlap != isolated_env["data_dir"] and overlap != isolated_env["assets_dir"] and overlap != isolated_env["store_dir"]:
            overlap.mkdir(parents=True, exist_ok=True)
        with pytest.raises(BackupError, match="overlaps"):
            restore_publication(
                backup_dir=overlap,
                store_dir=isolated_env["store_dir"],
                data_dir=isolated_env["data_dir"],
                assets_dir=isolated_env["assets_dir"],
            )
    assert _live_snapshot(isolated_env) == live_before

    # Restore into a fresh missing store directory creates it 0700 before locking.
    target_root = isolated_env["root"] / "fresh-target"
    target = {
        "root": target_root,
        "store_dir": target_root / "new-store",
        "data_dir": target_root / "data",
        "assets_dir": target_root / "assets",
    }
    restored = restore_publication(
        backup_dir=backup_dir,
        store_dir=target["store_dir"],
        data_dir=target["data_dir"],
        assets_dir=target["assets_dir"],
    )
    assert restored["ok"] is True
    assert target["store_dir"].is_dir()
    assert target["store_dir"].stat().st_mode & 0o777 == 0o700
    assert _store_marker(target) == "plain-store"
    assert (target["assets_dir"] / "file-list.txt").read_bytes() == expected["manifest"]
    assert (target["data_dir"] / "2026-12-01_AI_enhanced_Chinese.jsonl").read_bytes() == expected[
        "data/2026-12-01_AI_enhanced_Chinese.jsonl"
    ]


def test_restore_pre_swap_rollback_holds_publish_lock_and_handles_unchanged_manifest(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    expected = _seed_plaintext(isolated_env)
    backup_dir = _stage_backup(isolated_env)
    live_english = isolated_env["data_dir"] / f"{DATE}_AI_enhanced_English.jsonl"
    live_manifest = isolated_env["assets_dir"] / "file-list.txt"
    live_english.write_bytes(b"live-diverged-english")
    _set_store_marker(isolated_env, "live-diverged-store")
    before = {
        "english": live_english.read_bytes(),
        "marker": _store_marker(isolated_env),
        "manifest": live_manifest.read_bytes(),
    }

    # Pause inside rollback's live-store read while it runs under publish.lock.
    orig_read = backup_mod._read_file
    entered = threading.Event()
    release = threading.Event()

    def blocking_read(path: Path, description: str, **kwargs: Any) -> bytes:
        if description == "rollback store":
            entered.set()
            assert release.wait(timeout=5.0)
        return orig_read(path, description, **kwargs)

    monkeypatch.setattr(backup_mod, "_read_file", blocking_read)
    box: dict[str, Any] = {}

    def run_restore() -> None:
        try:
            restore_publication(
                backup_dir=backup_dir,
                store_dir=isolated_env["store_dir"],
                data_dir=isolated_env["data_dir"],
                assets_dir=isolated_env["assets_dir"],
                fail_point="before_manifest",
            )
        except BaseException as exc:
            box["error"] = exc

    thread = threading.Thread(target=run_restore)
    thread.start()
    try:
        assert entered.wait(timeout=5.0)
        probe = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import fcntl, sys\n"
                    "f = open(sys.argv[1], 'a+')\n"
                    "try:\n"
                    "    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                    "except BlockingIOError:\n"
                    "    sys.exit(1)\n"
                ),
                str(isolated_env["store_dir"] / "publish.lock"),
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert probe.returncode == 1, "child acquired publish.lock during pre-swap rollback"
    finally:
        release.set()
        thread.join(timeout=10)
    assert not thread.is_alive()
    assert isinstance(box.get("error"), BackupError)
    assert live_english.read_bytes() == before["english"]
    assert _store_marker(isolated_env) == before["marker"]
    assert live_manifest.read_bytes() == before["manifest"]

    monkeypatch.setattr(backup_mod, "_read_file", orig_read)
    # Now make live manifest bytes identical to backup and fail before os.replace.
    live_manifest.write_bytes(expected["manifest"])
    live_english.write_bytes(b"live-before-replace-failure")
    _set_store_marker(isolated_env, "store-before-replace-failure")
    orig_os_replace = backup_mod.os.replace

    def fail_manifest_replace(src: Any, dst: Any) -> None:
        if Path(dst).resolve() == live_manifest.resolve():
            raise OSError("ENOSPC")
        orig_os_replace(src, dst)

    monkeypatch.setattr(backup_mod.os, "replace", fail_manifest_replace)
    with pytest.raises(BackupError, match="ENOSPC"):
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
        )
    assert live_manifest.read_bytes() == expected["manifest"]
    assert live_english.read_bytes() == b"live-before-replace-failure"
    assert _store_marker(isolated_env) == "store-before-replace-failure"

def test_restore_ignores_interrupted_rollback_snapshot_and_preserves_live_database(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _seed_plaintext(isolated_env)
    backup_dir = _stage_backup(isolated_env)
    live_db = isolated_env["store_dir"] / "store.sqlite3"
    before_bytes = live_db.read_bytes()

    def interrupted_snapshot(src: Path, dst: Path) -> None:
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(b"")
        raise BackupError("injected snapshot interruption")

    monkeypatch.setattr(backup_mod, "_sqlite_snapshot", interrupted_snapshot)
    with pytest.raises(BackupError, match="injected snapshot interruption"):
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
        )
    assert live_db.read_bytes() == before_bytes
    assert _store_marker(isolated_env) == "plain-store"


def test_restore_incomplete_rollback_preserves_recovery_directory(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _seed_plaintext(isolated_env)
    backup_dir = _stage_backup(isolated_env)
    live_english = isolated_env["data_dir"] / f"{DATE}_AI_enhanced_English.jsonl"
    live_manifest = isolated_env["assets_dir"] / "file-list.txt"
    live_english.write_bytes(b"old-diverged-english")
    live_manifest.write_bytes(b"old-diverged-manifest\n")
    orig_atomic_write = backup_mod._atomic_write
    english_writes = {"count": 0}

    def fail_rollback_write(path: Path, payload: bytes, **kwargs: Any) -> None:
        if Path(path).resolve() == live_english.resolve():
            english_writes["count"] += 1
            if english_writes["count"] >= 2:
                raise OSError("injected rollback write failure")
        orig_atomic_write(path, payload, **kwargs)

    monkeypatch.setattr(backup_mod, "_atomic_write", fail_rollback_write)
    with pytest.raises(BackupError, match="incomplete rollback") as excinfo:
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            fail_point="before_manifest",
        )
    message = str(excinfo.value)
    assert "recovery directory preserved at" in message
    stages = list(isolated_env["root"].glob(".evidence-restore-stage-*"))
    assert len(stages) == 1
    rollback = stages[0] / "rollback"
    assert (rollback / "store.sqlite3").is_file()
    saved_summaries = list(rollback.rglob("*_AI_enhanced_English.jsonl"))
    assert any(path.read_bytes() == b"old-diverged-english" for path in saved_summaries)
    assert live_manifest.read_bytes() == b"old-diverged-manifest\n"
    shutil.rmtree(stages[0])


def test_restore_directory_sync_failure_reverts_replaced_summary(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _seed_plaintext(isolated_env)
    backup_dir = _stage_backup(isolated_env)
    live_english = isolated_env["data_dir"] / f"{DATE}_AI_enhanced_English.jsonl"
    live_manifest = isolated_env["assets_dir"] / "file-list.txt"
    old_english = b"old-sync-english"
    old_manifest = b"old-sync-manifest\n"
    live_english.write_bytes(old_english)
    live_manifest.write_bytes(old_manifest)
    orig_fsync_dir = backup_mod._fsync_dir
    failed = {"data": False}

    def fail_once(path: Path) -> None:
        if (
            not failed["data"]
            and Path(path).resolve() == isolated_env["data_dir"].resolve()
        ):
            failed["data"] = True
            raise OSError("injected data dir sync failure")
        orig_fsync_dir(path)

    monkeypatch.setattr(backup_mod, "_fsync_dir", fail_once)
    with pytest.raises(BackupError, match="injected data dir sync failure"):
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
        )
    assert failed["data"] is True
    assert live_english.read_bytes() == old_english
    assert live_manifest.read_bytes() == old_manifest
    assert _store_marker(isolated_env) == "plain-store"


def test_backup_requires_existing_active_manifest(
    isolated_env: dict[str, Path],
) -> None:
    _seed_plaintext(isolated_env)
    (isolated_env["assets_dir"] / "file-list.txt").unlink()
    destination = isolated_env["root"] / "missing-manifest-backup"
    with pytest.raises(BackupError, match="manifest"):
        backup_publication(
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            backup_dir=destination,
        )
    assert not destination.exists()


def test_backup_rejects_malformed_plaintext_jsonl(
    isolated_env: dict[str, Path],
) -> None:
    _seed_plaintext(isolated_env)
    english = isolated_env["data_dir"] / f"{DATE}_AI_enhanced_English.jsonl"
    english.write_bytes(b'{"id":')
    destination = isolated_env["root"] / "truncated-jsonl-backup"
    with pytest.raises(BackupError, match="JSONL"):
        backup_publication(
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            backup_dir=destination,
        )
    assert not destination.exists()


def test_restore_fresh_public_directories_are_traversable(
    isolated_env: dict[str, Path],
) -> None:
    _seed_plaintext(isolated_env)
    backup_dir = _stage_backup(isolated_env)
    target_root = isolated_env["root"] / "fresh-public-target"
    target = {
        "root": target_root,
        "store_dir": target_root / "store",
        "data_dir": target_root / "public-data",
        "assets_dir": target_root / "public-assets",
    }
    restored = restore_publication(
        backup_dir=backup_dir,
        store_dir=target["store_dir"],
        data_dir=target["data_dir"],
        assets_dir=target["assets_dir"],
    )
    assert restored["ok"] is True
    assert target["store_dir"].stat().st_mode & 0o777 == 0o700
    assert target["data_dir"].stat().st_mode & 0o777 == 0o755
    assert target["assets_dir"].stat().st_mode & 0o777 == 0o755
