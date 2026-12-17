"""Round 17 retention object clocks, workflow completeness, and helper targets."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher.delivery import (
    OBJECT_RETIREMENT_INTENT_KEY,
    UNREFERENCED_OBJECTS_KEY,
    begin_object_retirement,
    digest_manifest_bytes,
    object_path,
    prune_unreferenced_objects,
    referenced_digests,
)
from publisher.manifest import parse_digest_manifest
from publisher.publisher import rebuild_all_from_db
from storage.db import write_tx
from storage.locks import file_lock
from tests.test_round12_publication import (
    DATE,
    NOW,
    _add_analysis,
    _init_store,
    _seed_version,
)
from tests.test_round13_publication import _policy
from tests.test_round14_delivery import _write_digest_manifest
from tests.test_round16_delivery import (
    _seed_digest_root,
    _seed_workflow_repos,
    _tracked,
    _workflow_step_script,
)


def _seed_digest_publication(
    isolated_env: dict[str, Path], *, old_date: str = "2025-01-02"
) -> tuple[Any, str, Any]:
    c = _init_store(isolated_env)
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    policy = _policy()
    keep_id = "2612.28001"
    old_id = "2501.28002"
    _seed_version(c, keep_id, version=1, paper_date=DATE, now_ms=NOW)
    _add_analysis(c, keep_id, 1, relevance=9, now_ms=NOW)
    _seed_version(
        c, old_id, version=1, paper_date=old_date, now_ms=1_735_689_600_000
    )
    _add_analysis(c, old_id, 1, relevance=9, now_ms=1_735_689_600_000)
    _write_digest_manifest(assets_dir, {"schema_version": 1, "dates": {}})
    rebuild_all_from_db(
        c,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile="prof_curr",
        legacy_profiles=["legacy_import_v1"],
        now_ms=NOW + 100,
        policy=policy,
    )
    return c, old_id, policy


def _hold_lock(
    store_dir: Path, entered: threading.Event, release: threading.Event
) -> None:
    with file_lock("publish", store_dir=store_dir):
        entered.set()
        assert release.wait(timeout=5)


def test_task8a_live_retention_uses_fresh_lock_rebuild_and_prune_clocks(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from retention import retention as retention_module

    c, old_id, _policy_value = _seed_digest_publication(isolated_env)
    lock_release = threading.Event()
    holder_started = threading.Event()
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        file_list = assets_dir / "file-list.txt"
        old_manifest = parse_digest_manifest(file_list.read_bytes())
        old_digests = referenced_digests(old_manifest)
        assert old_digests

        clock = {"ms": NOW + 1000}
        samples: list[int] = []

        def now_fn() -> int:
            value = int(clock["ms"])
            samples.append(value)
            return value

        monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
        monkeypatch.setenv("ARXIV_RETENTION_SKIP_CONSUMER_RECONCILE", "1")
        holder = threading.Thread(
            target=_hold_lock,
            args=(isolated_env["store_dir"], holder_started, lock_release),
        )
        holder.start()
        assert holder_started.wait(timeout=2)
        result_box: dict[str, Any] = {}

        def run_retention() -> None:
            result_box["result"] = retention_module.run_retention(
                dry_run=False,
                store_dir=isolated_env["store_dir"],
                db_path=isolated_env["db_path"],
                data_dir=data_dir,
                assets_dir=assets_dir,
                current_profile="prof_curr",
                object_grace_ms=100,
                run_cmd=lambda cmd, **kwargs: subprocess.CompletedProcess(
                    cmd, 0, stdout="", stderr=""
                ),
                now_ms_fn=now_fn,
            )

        ret_thread = threading.Thread(target=run_retention)
        ret_thread.start()
        wait_deadline = time.monotonic() + 2
        while not samples:
            assert time.monotonic() < wait_deadline
            time.sleep(0.005)
        assert ret_thread.is_alive()
        advanced = NOW + 1000 + 200
        clock["ms"] = advanced
        lock_release.set()
        holder.join(timeout=5)
        ret_thread.join(timeout=15)
        assert not ret_thread.is_alive()
        rc, report = result_box["result"]
        assert rc == 0, report
        assert report["status"] == "ok"
        assert report["deleted_papers"] >= 1
        assert c.execute(
            "SELECT COUNT(*) FROM papers WHERE arxiv_id=?", (old_id,)
        ).fetchone()[0] == 0

        new_manifest = parse_digest_manifest(file_list.read_bytes())
        retired = old_digests - referenced_digests(new_manifest)
        assert retired
        tracked = _tracked(c)
        assert retired <= set(tracked)
        assert min(tracked[digest] for digest in retired) >= advanced
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key=?", (OBJECT_RETIREMENT_INTENT_KEY,)
        ).fetchone() is None

        retirement = min(tracked[digest] for digest in retired)
        assert prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=retirement + 99,
            grace_ms=100,
        ) == []
        pruned = prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=retirement + 100,
            grace_ms=100,
        )
        assert retired <= set(pruned)
        for digest in retired:
            assert not object_path(data_dir, digest).exists()
    finally:
        lock_release.set()
        c.close()


def test_task8a_retention_resolves_interrupted_retirement_at_lock_clock(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from publisher.delivery import active_manifest_identity
    from retention import retention as retention_module

    c, _aid, _policy_value = _seed_digest_root(isolated_env)
    lock_release = threading.Event()
    holder_started = threading.Event()
    try:
        assets_dir = isolated_env["assets_dir"]
        file_list = assets_dir / "file-list.txt"
        old_manifest = parse_digest_manifest(file_list.read_bytes())
        old_digests = referenced_digests(old_manifest)
        assert old_digests
        from publisher.delivery import detect_active_manifest

        active = detect_active_manifest(file_list)
        old_identity = active_manifest_identity(file_list, active)
        new_manifest = {"schema_version": 1, "dates": {}}
        new_bytes = digest_manifest_bytes(new_manifest)
        new_identity = hashlib.sha256(new_bytes).hexdigest()
        with write_tx(c):
            begin_object_retirement(
                c,
                old_manifest=old_manifest,
                new_manifest=new_manifest,
                old_manifest_sha256=old_identity,
                new_manifest_sha256=new_identity,
            )
        file_list.write_bytes(new_bytes)

        clock = {"ms": NOW + 2000}
        samples: list[int] = []

        def now_fn() -> int:
            value = int(clock["ms"])
            samples.append(value)
            return value

        monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
        monkeypatch.setenv("ARXIV_RETENTION_SKIP_CONSUMER_RECONCILE", "1")
        holder = threading.Thread(
            target=_hold_lock,
            args=(isolated_env["store_dir"], holder_started, lock_release),
        )
        holder.start()
        assert holder_started.wait(timeout=2)
        result_box: dict[str, Any] = {}

        def run_retention() -> None:
            result_box["result"] = retention_module.run_retention(
                dry_run=False,
                store_dir=isolated_env["store_dir"],
                db_path=isolated_env["db_path"],
                data_dir=isolated_env["data_dir"],
                assets_dir=assets_dir,
                current_profile="prof_curr",
                object_grace_ms=100,
                run_cmd=lambda cmd, **kwargs: subprocess.CompletedProcess(
                    cmd, 0, stdout="", stderr=""
                ),
                now_ms_fn=now_fn,
            )

        ret_thread = threading.Thread(target=run_retention)
        ret_thread.start()
        wait_deadline = time.monotonic() + 2
        while not samples:
            assert time.monotonic() < wait_deadline
            time.sleep(0.005)
        advanced = NOW + 2000 + 200
        clock["ms"] = advanced
        lock_release.set()
        holder.join(timeout=5)
        ret_thread.join(timeout=15)
        assert not ret_thread.is_alive()
        rc, report = result_box["result"]
        assert rc == 0, report
        tracked = _tracked(c)
        assert old_digests <= set(tracked)
        assert min(tracked[digest] for digest in old_digests) == advanced
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key=?", (OBJECT_RETIREMENT_INTENT_KEY,)
        ).fetchone() is None
    finally:
        lock_release.set()
        c.close()


def _workflow_env(tmp_path: Path) -> tuple[dict[str, str], Path]:
    runner_temp = tmp_path / "runner"
    runner_temp.mkdir(exist_ok=True)
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    env = dict(os.environ)
    env.update(
        {
            "HOME": str(home),
            "RUNNER_TEMP": str(runner_temp),
            "ARXIV_STORE_DIR": str(tmp_path / "var"),
            "PATH": f"{Path(sys.executable).parent}:{env.get('PATH', '')}",
        }
    )
    return env, runner_temp


def _run_workflow_step(
    code_repo: Path,
    env: dict[str, str],
    step: str,
    staging: Path,
    crawl_date: str = "2026-12-05",
) -> subprocess.CompletedProcess[str]:
    script = _workflow_step_script(
        step,
        {
            "${{ vars.EMAIL }}": "t@example.com",
            "${{ vars.NAME }}": "Test",
            "${{ steps.crawl_step.outputs.crawl_date }}": crawl_date,
            "/tmp/data_files": str(staging),
        },
    )
    return subprocess.run(
        ["bash", "-e", "-c", script],
        cwd=str(code_repo),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_task8a_workflow_missing_staged_data_leaves_remote_unchanged(
    tmp_path: Path,
) -> None:
    code_repo, origin, _seed = _seed_workflow_repos(
        tmp_path, data_manifest=b"old-file.jsonl\n"
    )
    staging = tmp_path / "data_files"
    (staging / "data").mkdir(parents=True)
    (staging / "assets").mkdir(parents=True)
    new_name = "2026-12-05_AI_enhanced_English.jsonl"
    (staging / "assets" / "file-list.txt").write_text(
        f"{new_name}\n", encoding="utf-8"
    )
    env, _runner_temp = _workflow_env(tmp_path)
    before = subprocess.run(
        ["git", "-C", str(code_repo), "ls-remote", "origin", "refs/heads/data"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    result = _run_workflow_step(code_repo, env, "Setup and commit to data branch", staging)
    assert result.returncode != 0
    after = subprocess.run(
        ["git", "-C", str(code_repo), "ls-remote", "origin", "refs/heads/data"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert after == before
    assert subprocess.run(
        [
            "git",
            "--git-dir",
            str(origin),
            "cat-file",
            "-e",
            f"refs/heads/data:data/{new_name}",
        ],
        capture_output=True,
    ).returncode != 0


def test_task8a_workflow_failed_replacement_keeps_existing_remote_blob(
    tmp_path: Path,
) -> None:
    code_repo, origin, seed = _seed_workflow_repos(
        tmp_path, data_manifest=b"old-file.jsonl\n"
    )
    existing_name = "2026-12-05_AI_enhanced_English.jsonl"
    old_bytes = b'{"id":"old"}\n'
    (seed / "data" / existing_name).write_bytes(old_bytes)
    subprocess.run(
        ["git", "-C", str(seed), "add", f"data/{existing_name}"], check=True
    )
    subprocess.run(
        ["git", "-C", str(seed), "commit", "-m", "seed existing summary"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(seed), "push", "origin", "data"],
        check=True,
        capture_output=True,
    )
    staging = tmp_path / "data_files"
    (staging / "data").mkdir(parents=True)
    (staging / "assets").mkdir(parents=True)
    (staging / "assets" / "file-list.txt").write_text(
        f"{existing_name}\n", encoding="utf-8"
    )
    env, _runner_temp = _workflow_env(tmp_path)
    before = subprocess.run(
        ["git", "-C", str(code_repo), "ls-remote", "origin", "refs/heads/data"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    result = _run_workflow_step(code_repo, env, "Setup and commit to data branch", staging)
    assert result.returncode != 0
    after = subprocess.run(
        ["git", "-C", str(code_repo), "ls-remote", "origin", "refs/heads/data"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert after == before
    blob = subprocess.run(
        [
            "git",
            "--git-dir",
            str(origin),
            "show",
            f"refs/heads/data:data/{existing_name}",
        ],
        capture_output=True,
        check=True,
    ).stdout
    assert blob == old_bytes


def test_task8a_workflow_success_pushes_actual_staged_blobs(
    tmp_path: Path,
) -> None:
    code_repo, origin, _seed = _seed_workflow_repos(
        tmp_path, data_manifest=b"old-file.jsonl\n"
    )
    staging = tmp_path / "data_files"
    (staging / "data").mkdir(parents=True)
    (staging / "assets").mkdir(parents=True)
    new_name = "2026-12-05_AI_enhanced_English.jsonl"
    new_bytes = b'{"id":"2612.28099","title":"staged"}\n'
    (staging / "data" / new_name).write_bytes(new_bytes)
    manifest_bytes = f"{new_name}\n".encode("utf-8")
    (staging / "assets" / "file-list.txt").write_bytes(manifest_bytes)
    env, _runner_temp = _workflow_env(tmp_path)
    setup = _run_workflow_step(code_repo, env, "Setup and commit to data branch", staging)
    assert setup.returncode == 0, setup.stderr
    pushed = _run_workflow_step(code_repo, env, "Push data changes to data branch", staging)
    assert pushed.returncode == 0, pushed.stderr
    blob = subprocess.run(
        [
            "git",
            "--git-dir",
            str(origin),
            "show",
            f"refs/heads/data:data/{new_name}",
        ],
        capture_output=True,
        check=True,
    ).stdout
    assert blob == new_bytes
    manifest_blob = subprocess.run(
        [
            "git",
            "--git-dir",
            str(origin),
            "show",
            "refs/heads/data:assets/file-list.txt",
        ],
        capture_output=True,
        check=True,
    ).stdout
    assert manifest_blob == manifest_bytes


def test_task8a_workflow_prepare_uses_fresh_staging_and_propagates_copy_failure(
    tmp_path: Path,
) -> None:
    code_repo, _origin, _seed = _seed_workflow_repos(
        tmp_path, data_manifest=b"old-file.jsonl\n"
    )
    (code_repo / "data").mkdir()
    (code_repo / "data" / "today.jsonl").write_text(
        '{"id":"today"}\n', encoding="utf-8"
    )
    managed_name = "2026-12-05_AI_enhanced_English.jsonl"
    (code_repo / "data" / managed_name).write_text(
        '{"id":"managed"}\n', encoding="utf-8"
    )
    (code_repo / "assets").mkdir()
    manifest_bytes = (managed_name + "\n").encode("utf-8")
    (code_repo / "assets" / "file-list.txt").write_bytes(manifest_bytes)
    staging = tmp_path / "data_files"
    (staging / "data").mkdir(parents=True)
    (staging / "data" / "stale.jsonl").write_text("stale", encoding="utf-8")
    env, _runner_temp = _workflow_env(tmp_path)
    result = _run_workflow_step(
        code_repo, env, "Prepare data files for data branch", staging
    )
    assert result.returncode == 0, result.stderr
    assert not (staging / "data" / "stale.jsonl").exists()
    assert (staging / "data" / "today.jsonl").read_text(encoding="utf-8") == '{"id":"today"}\n'
    assert (staging / "assets" / "file-list.txt").read_bytes() == manifest_bytes

    (code_repo / "data" / "today.jsonl").unlink()
    (code_repo / "data" / managed_name).unlink()
    (code_repo / "data").rmdir()
    (code_repo / "assets" / "file-list.txt").unlink()
    (code_repo / "assets").rmdir()
    failed = _run_workflow_step(
        code_repo, env, "Prepare data files for data branch", staging
    )
    assert failed.returncode != 0
