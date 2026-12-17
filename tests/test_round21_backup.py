"""Round 21 executable plaintext/digest backup and staged restore drills."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import threading
from pathlib import Path
from typing import Any

import pytest

import publisher.evidence_backup as backup_module
from publisher.delivery import (
    digest_manifest_bytes,
    install_object,
    parse_digest_manifest,
)
from publisher.evidence_backup import (
    BackupError,
    backup_publication,
    restore_publication,
)
from storage.db import conn as db_conn, write_tx
from storage.locks import file_lock
from storage.migrate import initialize_database

REPO_ROOT = Path(__file__).resolve().parent.parent
DATE = "2026-12-01"


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _make_store(env: dict[str, Path], marker: str = "initial-store") -> Path:
    db_path = env["store_dir"] / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=env["store_dir"])
    os.chmod(db_path, 0o600)
    c = db_conn(db_path=db_path, store_dir=env["store_dir"])
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO schema_meta(key, value) VALUES (?, ?)
                   ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
                ("round21_backup_marker", marker),
            )
    finally:
        c.close()
    return db_path


def _store_marker(env: dict[str, Path]) -> str:
    c = db_conn(
        db_path=env["store_dir"] / "store.sqlite3",
        store_dir=env["store_dir"],
    )
    try:
        row = c.execute(
            "SELECT value FROM schema_meta WHERE key='round21_backup_marker'"
        ).fetchone()
        return str(row["value"])
    finally:
        c.close()


def _set_store_marker(env: dict[str, Path], marker: str) -> None:
    c = db_conn(
        db_path=env["store_dir"] / "store.sqlite3",
        store_dir=env["store_dir"],
    )
    try:
        with write_tx(c):
            c.execute(
                """INSERT INTO schema_meta(key, value) VALUES (?, ?)
                   ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
                ("round21_backup_marker", marker),
            )
    finally:
        c.close()


def _seed_plaintext(env: dict[str, Path], marker: str = "plain-store") -> dict[str, bytes]:
    _make_store(env, marker)
    data = env["data_dir"]
    assets = env["assets_dir"]
    en = (
        '{"id":"2612.99001","categories":["cs.LG"],"summary":"English backed up ✓"}\n'
    ).encode("utf-8")
    zh = (
        '{"id":"2612.99001","categories":["cs.LG"],"summary":"中文摘要与历史必须完整保留"}\n'
    ).encode("utf-8")
    evidence = b'{"schema_version":1,"members":{}}\n'
    names = [
        f"{DATE}_AI_enhanced_English.jsonl",
        f"{DATE}_AI_enhanced_Chinese.jsonl",
    ]
    payloads = {
        names[0]: en,
        names[1]: zh,
        f"{DATE}_AI_enhanced_Evidence.json": evidence,
    }
    for name, payload in payloads.items():
        (data / name).write_bytes(payload)
    manifest = "".join(f"{name}\n" for name in names).encode("utf-8")
    (assets / "file-list.txt").write_bytes(manifest)
    return {
        "manifest": manifest,
        "data/" + names[0]: en,
        "data/" + names[1]: zh,
        "data/" + f"{DATE}_AI_enhanced_Evidence.json": evidence,
    }


def _seed_digest(env: dict[str, Path], marker: str = "digest-store") -> dict[str, bytes]:
    _make_store(env, marker)
    data = env["data_dir"]
    assets = env["assets_dir"]
    en = b'{"id":"2612.99002","summary":"Digest English"}\n'
    zh = ('{"id":"2612.99002","summary":"摘要对象原文"}\n').encode("utf-8")
    evidence = b'{"schema_version":1,"members":{"2612.99002":{"retained":true}}}\n'
    digests: dict[str, str] = {}
    for name, payload in (
        ("English", en),
        ("Chinese", zh),
        ("evidence", evidence),
    ):
        digests[name] = install_object(data, payload)
    manifest_obj = {
        "schema_version": 1,
        "dates": {
            DATE: {
                "summaries": {
                    "English": {
                        "digest": digests["English"],
                        "provenance": "db_published",
                    },
                    "Chinese": {
                        "digest": digests["Chinese"],
                        "provenance": "preserved_snapshot",
                    },
                },
                "evidence_digest": digests["evidence"],
            }
        },
    }
    manifest = digest_manifest_bytes(manifest_obj)
    (assets / "file-list.txt").write_bytes(manifest)
    return {
        "manifest": manifest,
        "objects/" + digests["English"]: en,
        "objects/" + digests["Chinese"]: zh,
        "objects/" + digests["evidence"]: evidence,
    }


def _live_snapshot(env: dict[str, Path]) -> dict[str, bytes]:
    root = env["root"]
    files = {}
    for key in ("store_dir", "data_dir", "assets_dir"):
        base = env[key]
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*")):
            if not path.is_file() or path.name.endswith(".lock"):
                continue
            rel = path.relative_to(root).as_posix()
            files[rel] = path.read_bytes()
    return files


def test_plaintext_backup_and_restore_preserves_chinese_and_store(
    isolated_env: dict[str, Path],
) -> None:
    expected = _seed_plaintext(isolated_env)
    backup_dir = isolated_env["root"] / "evidence-backup"
    report = backup_publication(
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        backup_dir=backup_dir,
        lock_timeout=2.0,
    )
    assert report["ok"] is True
    assert report["manifest_format"] == "plaintext"
    assert report["summary_count"] == 2
    assert (backup_dir / "backup.json").is_file()
    meta = json.loads((backup_dir / "backup.json").read_text(encoding="utf-8"))
    assert meta["files"]["file-list.txt"] == _sha(expected["manifest"])
    assert meta["files"]["data/2026-12-01_AI_enhanced_Chinese.jsonl"] == _sha(
        expected["data/2026-12-01_AI_enhanced_Chinese.jsonl"]
    )
    # Backup destination pins every file and refuses a second fill of it.
    with pytest.raises(BackupError):
        backup_publication(
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            backup_dir=backup_dir,
        )

    # Simulate damage and divergent live state after the backup was taken.
    (isolated_env["data_dir"] / "2026-12-01_AI_enhanced_Chinese.jsonl").unlink()
    (isolated_env["data_dir"] / "2026-12-01_AI_enhanced_English.jsonl").write_bytes(
        b"corrupt"
    )
    (isolated_env["assets_dir"] / "file-list.txt").write_bytes(
        b"2026-12-02_AI_enhanced_English.jsonl\n"
    )
    _set_store_marker(isolated_env, "mutated-store")
    # The old sidecar had non-backup bytes that restore must replace.
    (isolated_env["data_dir"] / "2026-12-01_AI_enhanced_Evidence.json").write_bytes(
        b'{"schema_version":1,"members":{"mutated":true}}\n'
    )

    restored = restore_publication(
        backup_dir=backup_dir,
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        lock_timeout=2.0,
    )
    assert restored["ok"] is True
    assert restored["manifest_format"] == "plaintext"
    assert restored["summary_count"] == 2
    assert (isolated_env["assets_dir"] / "file-list.txt").read_bytes() == expected[
        "manifest"
    ]
    for rel, payload in expected.items():
        if rel.startswith("data/"):
            assert (isolated_env["data_dir"] / rel.removeprefix("data/")).read_bytes() == payload
    assert _store_marker(isolated_env) == "plain-store"
    assert "中文摘要与历史必须完整保留".encode("utf-8") in (
        isolated_env["data_dir"] / "2026-12-01_AI_enhanced_Chinese.jsonl"
    ).read_bytes()


def test_digest_backup_and_restore_installs_objects_through_verifier(
    isolated_env: dict[str, Path],
) -> None:
    expected = _seed_digest(isolated_env)
    backup_dir = isolated_env["root"] / "evidence-backup"
    report = backup_publication(
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        backup_dir=backup_dir,
    )
    assert report["manifest_format"] == "digest"
    assert report["object_count"] == 3
    manifest = parse_digest_manifest(expected["manifest"])
    object_rels = [rel for rel in expected if rel.startswith("objects/")]
    assert len(object_rels) == 3

    # Remove all live objects and make the live manifest stale/divergent.
    for rel in object_rels:
        (isolated_env["data_dir"] / rel).unlink()
    (isolated_env["assets_dir"] / "file-list.txt").write_bytes(
        digest_manifest_bytes({"schema_version": 1, "dates": {}})
    )
    _set_store_marker(isolated_env, "mutated-digest-store")
    restored = restore_publication(
        backup_dir=backup_dir,
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
    )
    assert restored["manifest_format"] == "digest"
    assert restored["object_count"] == 3
    assert (isolated_env["assets_dir"] / "file-list.txt").read_bytes() == expected[
        "manifest"
    ]
    for rel, payload in expected.items():
        if rel.startswith("objects/"):
            path = isolated_env["data_dir"] / rel
            assert path.is_file()
            assert path.read_bytes() == payload
            assert path.stat().st_mode & 0o777 == 0o644
    assert _store_marker(isolated_env) == "digest-store"
    assert manifest["dates"][DATE]["evidence_digest"]

    # A corrupt existing immutable object is rejected before any live mutation.
    manifest_bytes = (isolated_env["assets_dir"] / "file-list.txt").read_bytes()
    first_rel = sorted(object_rels)[0]
    corrupt_digest = first_rel.removeprefix("objects/")
    live_obj = isolated_env["data_dir"] / first_rel
    original_obj = live_obj.read_bytes()
    live_obj.write_bytes(b"not-the-object")
    with pytest.raises(BackupError, match="existing live object is corrupt"):
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
        )
    assert (isolated_env["assets_dir"] / "file-list.txt").read_bytes() == manifest_bytes
    assert live_obj.read_bytes() == b"not-the-object"
    live_obj.write_bytes(original_obj)
    assert hashlib.sha256(live_obj.read_bytes()).hexdigest() == corrupt_digest


@pytest.mark.parametrize("corruption", ["missing", "corrupt", "manifest", "meta", "store"])
def test_backup_validation_rejects_missing_and_corrupt_bytes_before_live_change(
    isolated_env: dict[str, Path], corruption: str
) -> None:
    _seed_digest(isolated_env)
    backup_dir = isolated_env["root"] / "evidence-backup"
    backup_publication(
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        backup_dir=backup_dir,
    )
    live_before = _live_snapshot(isolated_env)
    object_files = sorted((backup_dir / "data" / "objects").iterdir())
    if corruption == "missing":
        object_files[0].unlink()
    elif corruption == "corrupt":
        object_files[0].write_bytes(b"tampered")
    elif corruption == "manifest":
        (backup_dir / "file-list.txt").write_bytes(b"not manifest")
    elif corruption == "meta":
        (backup_dir / "backup.json").write_bytes(b"{")
    else:
        store = backup_dir / "store.sqlite3"
        store.chmod(0o600)
        store.write_bytes(b"not sqlite")
    with pytest.raises(BackupError):
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
        )
    assert _live_snapshot(isolated_env) == live_before


def test_backup_rejects_missing_or_corrupt_live_bytes_and_overlap(
    isolated_env: dict[str, Path],
) -> None:
    _seed_plaintext(isolated_env)
    backup_parent = isolated_env["root"] / "backups"
    backup_parent.mkdir()
    summary = isolated_env["data_dir"] / "2026-12-01_AI_enhanced_Chinese.jsonl"
    original = summary.read_bytes()
    summary.unlink()
    with pytest.raises(BackupError, match="missing live summary"):
        backup_publication(
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            backup_dir=backup_parent / "missing",
        )
    assert not (backup_parent / "missing").exists()
    summary.write_bytes(b"\xff\xfe invalid utf8")
    with pytest.raises(BackupError, match="not valid UTF-8"):
        backup_publication(
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            backup_dir=backup_parent / "corrupt",
        )
    summary.write_bytes(original)

    # Overlapping destinations are rejected before creating anything.
    for bad in (
        isolated_env["store_dir"],
        isolated_env["store_dir"] / "nested-backup",
        isolated_env["data_dir"] / "backup",
        isolated_env["assets_dir"] / "backup",
        isolated_env["root"],
    ):
        with pytest.raises(BackupError, match="overlaps"):
            backup_publication(
                store_dir=isolated_env["store_dir"],
                data_dir=isolated_env["data_dir"],
                assets_dir=isolated_env["assets_dir"],
                backup_dir=bad,
            )
    nonempty = backup_parent / "occupied"
    nonempty.mkdir()
    (nonempty / "existing").write_text("keep", encoding="utf-8")
    with pytest.raises(BackupError, match="already exists"):
        backup_publication(
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            backup_dir=nonempty,
        )
    assert (nonempty / "existing").read_text(encoding="utf-8") == "keep"

    # Digest missing/corrupt live objects fail backup instead of pinning bad bytes.
    digest_env = {
        "root": isolated_env["root"] / "digest-case",
        "store_dir": isolated_env["root"] / "digest-case" / "var",
        "data_dir": isolated_env["root"] / "digest-case" / "data",
        "assets_dir": isolated_env["root"] / "digest-case" / "assets",
    }
    for key in ("store_dir", "data_dir", "assets_dir"):
        digest_env[key].mkdir(parents=True, exist_ok=True)
    _seed_digest(digest_env)
    obj = next((digest_env["data_dir"] / "objects").iterdir())
    obj.unlink()
    with pytest.raises(BackupError, match="unreadable or corrupt"):
        backup_publication(
            store_dir=digest_env["store_dir"],
            data_dir=digest_env["data_dir"],
            assets_dir=digest_env["assets_dir"],
            backup_dir=isolated_env["root"] / "digest-missing-backup",
        )


def test_backup_and_restore_coordinate_with_publication_lock(
    isolated_env: dict[str, Path],
) -> None:
    _seed_plaintext(isolated_env)
    backup_dir = isolated_env["root"] / "locked-backup"
    held = threading.Event()
    release = threading.Event()

    def holder() -> None:
        with file_lock("publish", store_dir=isolated_env["store_dir"]):
            held.set()
            assert release.wait(timeout=5)

    thread = threading.Thread(target=holder)
    thread.start()
    try:
        assert held.wait(timeout=5)
        with pytest.raises(BackupError):
            backup_publication(
                store_dir=isolated_env["store_dir"],
                data_dir=isolated_env["data_dir"],
                assets_dir=isolated_env["assets_dir"],
                backup_dir=backup_dir,
                lock_timeout=0.05,
            )
        assert not backup_dir.exists()
    finally:
        release.set()
        thread.join(timeout=5)
    backup_publication(
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        backup_dir=backup_dir,
    )
    live_before = _live_snapshot(isolated_env)

    held2 = threading.Event()
    release2 = threading.Event()

    def holder2() -> None:
        with file_lock("publish", store_dir=isolated_env["store_dir"]):
            held2.set()
            assert release2.wait(timeout=5)

    writer = threading.Thread(target=holder2)
    writer.start()
    try:
        assert held2.wait(timeout=5)
        with pytest.raises(BackupError):
            restore_publication(
                backup_dir=backup_dir,
                store_dir=isolated_env["store_dir"],
                data_dir=isolated_env["data_dir"],
                assets_dir=isolated_env["assets_dir"],
                lock_timeout=0.05,
            )
    finally:
        release2.set()
        writer.join(timeout=5)
    assert _live_snapshot(isolated_env) == live_before


def test_interrupted_restore_pre_swap_rolls_back_and_post_swap_keeps_restored(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    expected = _seed_plaintext(isolated_env)
    backup_dir = isolated_env["root"] / "evidence-backup"
    backup_publication(
        store_dir=isolated_env["store_dir"],
        data_dir=isolated_env["data_dir"],
        assets_dir=isolated_env["assets_dir"],
        backup_dir=backup_dir,
    )
    # Diverge the live root so rollback has observable work to restore.
    (isolated_env["data_dir"] / "2026-12-01_AI_enhanced_English.jsonl").write_bytes(
        b"live-different"
    )
    (isolated_env["assets_dir"] / "file-list.txt").write_bytes(
        b"2026-12-02_AI_enhanced_English.jsonl\n"
    )
    _set_store_marker(isolated_env, "live-before-interrupted")
    before = _live_snapshot(isolated_env)
    with pytest.raises(BackupError, match="injected failure before manifest"):
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            fail_point="before_manifest",
        )
    after_rollback = _live_snapshot(isolated_env)
    assert after_rollback["assets/file-list.txt"] == before["assets/file-list.txt"]
    assert (
        after_rollback["data/2026-12-01_AI_enhanced_English.jsonl"]
        == b"live-different"
    )
    assert _store_marker(isolated_env) == "live-before-interrupted"

    # A failure immediately after manifest swap keeps the restored active state.
    with pytest.raises(BackupError, match="injected failure after manifest"):
        restore_publication(
            backup_dir=backup_dir,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            fail_point="after_manifest",
        )
    assert (isolated_env["assets_dir"] / "file-list.txt").read_bytes() == expected[
        "manifest"
    ]
    assert (
        isolated_env["data_dir"] / "2026-12-01_AI_enhanced_English.jsonl"
    ).read_bytes() == expected["data/2026-12-01_AI_enhanced_English.jsonl"]
    assert _store_marker(isolated_env) == "plain-store"

    # Digest pre-swap failure removes newly installed immutable objects.
    digest_env = {
        "root": isolated_env["root"] / "digest-interrupt",
        "store_dir": isolated_env["root"] / "digest-interrupt" / "var",
        "data_dir": isolated_env["root"] / "digest-interrupt" / "data",
        "assets_dir": isolated_env["root"] / "digest-interrupt" / "assets",
    }
    for key in ("store_dir", "data_dir", "assets_dir"):
        digest_env[key].mkdir(parents=True, exist_ok=True)
    _seed_digest(digest_env)
    digest_backup_dir = isolated_env["root"] / "digest-backup"
    backup_publication(
        store_dir=digest_env["store_dir"],
        data_dir=digest_env["data_dir"],
        assets_dir=digest_env["assets_dir"],
        backup_dir=digest_backup_dir,
    )
    object_files = sorted((digest_env["data_dir"] / "objects").iterdir())
    removed_payloads = {path.name: path.read_bytes() for path in object_files}
    for path in object_files:
        path.unlink()
    # Restore installs objects, then fails before the manifest swap; rollback
    # must remove them so the old (empty-of-objects) live state is intact.
    with pytest.raises(BackupError, match="injected failure before manifest"):
        restore_publication(
            backup_dir=digest_backup_dir,
            store_dir=digest_env["store_dir"],
            data_dir=digest_env["data_dir"],
            assets_dir=digest_env["assets_dir"],
            fail_point="before_manifest",
        )
    assert not (digest_env["data_dir"] / "objects").exists() or not any(
        (digest_env["data_dir"] / "objects").iterdir()
    )
    # Retry restores all objects and manifest.
    restored = restore_publication(
        backup_dir=digest_backup_dir,
        store_dir=digest_env["store_dir"],
        data_dir=digest_env["data_dir"],
        assets_dir=digest_env["assets_dir"],
    )
    assert restored["ok"] is True
    for name, payload in removed_payloads.items():
        assert (digest_env["data_dir"] / "objects" / name).read_bytes() == payload


def test_executable_scripts_run_backup_and_restore(
    isolated_env: dict[str, Path],
) -> None:
    expected = _seed_plaintext(isolated_env)
    backup_dir = isolated_env["root"] / "script-backup"
    common = [
        "--store-dir",
        str(isolated_env["store_dir"]),
        "--data-dir",
        str(isolated_env["data_dir"]),
        "--assets-dir",
        str(isolated_env["assets_dir"]),
        "--backup-dir",
        str(backup_dir),
    ]
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/tmp"),
        "LANG": "C.UTF-8",
    }
    backup = subprocess.run(
        ["bash", str(REPO_ROOT / "scripts" / "evidence-backup.sh"), "backup", *common],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert backup.returncode == 0, backup.stderr + backup.stdout
    payload = json.loads(backup.stdout)
    assert payload["ok"] is True and payload["manifest_format"] == "plaintext"
    (isolated_env["data_dir"] / "2026-12-01_AI_enhanced_Chinese.jsonl").unlink()
    restore = subprocess.run(
        ["bash", str(REPO_ROOT / "scripts" / "evidence-backup.sh"), "restore", *common],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert restore.returncode == 0, restore.stderr + restore.stdout
    restored = json.loads(restore.stdout)
    assert restored["ok"] is True
    assert (
        isolated_env["data_dir"] / "2026-12-01_AI_enhanced_Chinese.jsonl"
    ).read_bytes() == expected["data/2026-12-01_AI_enhanced_Chinese.jsonl"]
    # A missing backup directory is a visible non-zero failure payload.
    missing = subprocess.run(
        [
            "bash",
            str(REPO_ROOT / "scripts" / "evidence-backup.sh"),
            "restore",
            *common,
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    # Restore still works because backup_dir is unchanged; instead test a bogus id.
    bad_common = list(common)
    bad_common[bad_common.index(str(backup_dir))] = str(
        isolated_env["root"] / "does-not-exist"
    )
    bad = subprocess.run(
        ["bash", str(REPO_ROOT / "scripts" / "evidence-backup.sh"), "restore", *bad_common],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert missing.returncode == 0
    assert bad.returncode == 2
    assert json.loads(bad.stdout)["ok"] is False
