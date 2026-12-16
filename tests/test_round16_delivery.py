"""Round 16 object grace intent/recovery and workflow restore regressions."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

import publisher.publisher as publisher_module
from publisher.delivery import (
    OBJECT_RETIREMENT_INTENT_KEY,
    UNREFERENCED_OBJECTS_KEY,
    digest_manifest_bytes,
    object_path,
    prune_unreferenced_objects,
    read_object_bytes,
    referenced_digests,
)
from publisher.manifest import parse_digest_manifest
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
from quality.storage import record_citation_observation
from storage.config import LEGACY_IMPORT_PROFILE
from storage.db import write_tx
from tests.test_round12_publication import (
    DATE,
    NOW,
    _add_analysis,
    _bump_fetch,
    _dirty_rows,
    _init_store,
    _seed_version,
)
from tests.test_round13_publication import _policy
from tests.test_round14_delivery import _write_digest_manifest


def _tracked(c: Any) -> dict[str, int]:
    row = c.execute(
        "SELECT value FROM schema_meta WHERE key=?", (UNREFERENCED_OBJECTS_KEY,)
    ).fetchone()
    if row is None:
        return {}
    return {
        str(k): int(v) for k, v in json.loads(str(row["value"]))["objects"].items()
    }


def _seed_digest_root(isolated_env: dict[str, Path]) -> tuple[Any, str, Any]:
    c = _init_store(isolated_env)
    data_dir = isolated_env["data_dir"]
    assets_dir = isolated_env["assets_dir"]
    aid = "2612.26401"
    _seed_version(c, aid, version=1, paper_date=DATE, now_ms=NOW)
    _add_analysis(c, aid, 1, relevance=9, now_ms=NOW)
    policy = _policy()
    _write_digest_manifest(assets_dir, {"schema_version": 1, "dates": {}})
    rebuild_all_from_db(
        c,
        data_dir=data_dir,
        assets_dir=assets_dir,
        current_profile="prof_curr",
        legacy_profiles=[LEGACY_IMPORT_PROFILE],
        now_ms=NOW + 100,
        policy=policy,
    )
    return c, aid, policy


def test_task8a_grace_starts_after_stalled_manifest_replacement(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c, aid, policy = _seed_digest_root(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        file_list = assets_dir / "file-list.txt"
        old_manifest = parse_digest_manifest(file_list.read_bytes())
        old_digests = referenced_digests(old_manifest)
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=5,
            returned_arxiv_id=aid,
            now_ms=NOW + 200,
            fetch_token=_bump_fetch(c, NOW + 200),
            policy=policy,
        ).accepted
        original_replace = publisher_module._atomic_replace_text

        def stalled_replace(tmp_path: Path, target_path: Path) -> None:
            time.sleep(0.16)
            original_replace(tmp_path, target_path)

        monkeypatch.setattr(publisher_module, "_atomic_replace_text", stalled_replace)
        drain_as_of = NOW + 300
        drain_dirty_from_db(
            c,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=drain_as_of,
            policy=policy,
        )
        monkeypatch.setattr(publisher_module, "_atomic_replace_text", original_replace)
        tracked = _tracked(c)
        retirement = min(tracked[d] for d in old_digests)
        assert retirement >= drain_as_of + 140
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key=?", (OBJECT_RETIREMENT_INTENT_KEY,)
        ).fetchone() is None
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
        assert old_digests <= set(pruned)
        for digest in old_digests:
            assert not object_path(data_dir, digest).exists()
    finally:
        c.close()


def test_task8a_interrupted_after_swap_recovers_intent_at_recovery_time(
    isolated_env: dict[str, Path],
) -> None:
    c, aid, policy = _seed_digest_root(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        file_list = assets_dir / "file-list.txt"
        old_manifest_bytes = file_list.read_bytes()
        old_manifest = parse_digest_manifest(old_manifest_bytes)
        old_digests = referenced_digests(old_manifest)
        assert record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=6,
            returned_arxiv_id=aid,
            now_ms=NOW + 200,
            fetch_token=_bump_fetch(c, NOW + 200),
            policy=policy,
        ).accepted
        crash_script = '''
import os, sys
sys.path.insert(0, sys.argv[1])
import publisher.publisher as pp
def _crash(*args, **kwargs):
    os._exit(97)
pp.finalize_object_retirement = _crash
pp.drain_dirty_from_db(
    db_path=sys.argv[2], store_dir=sys.argv[3],
    data_dir=sys.argv[4], assets_dir=sys.argv[5],
    current_profile="prof_curr", legacy_profiles=["legacy_import_v1"],
    now_ms=int(sys.argv[6]), policy=None,
)
'''
        repo_root = Path(__file__).resolve().parent.parent
        proc = subprocess.run(
            [
                sys.executable,
                "-c",
                crash_script,
                str(repo_root),
                str(isolated_env["db_path"]),
                str(isolated_env["store_dir"]),
                str(data_dir),
                str(assets_dir),
                str(NOW + 300),
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc.returncode == 97, proc.stderr
        new_manifest_bytes = file_list.read_bytes()
        assert new_manifest_bytes != old_manifest_bytes
        new_manifest = parse_digest_manifest(new_manifest_bytes)
        for digest in referenced_digests(new_manifest):
            assert object_path(data_dir, digest).exists()
        assert c.execute(
            "SELECT value FROM schema_meta WHERE key=?",
            (OBJECT_RETIREMENT_INTENT_KEY,),
        ).fetchone() is not None
        assert not (old_digests & set(_tracked(c)))
        recovery_ms = NOW + 1000
        # Recovery via prune resolves the intent against the active manifest and
        # starts retirement grace at the recovery time.
        assert prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=recovery_ms,
            grace_ms=100,
        ) == []
        assert c.execute(
            "SELECT 1 FROM schema_meta WHERE key=?", (OBJECT_RETIREMENT_INTENT_KEY,)
        ).fetchone() is None
        tracked = _tracked(c)
        assert old_digests <= set(tracked)
        assert min(tracked[d] for d in old_digests) == recovery_ms
        assert prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=recovery_ms + 99,
            grace_ms=100,
        ) == []
        pruned = prune_unreferenced_objects(
            c,
            data_dir=data_dir,
            file_list_path=file_list,
            now_ms=recovery_ms + 100,
            grace_ms=100,
        )
        assert old_digests <= set(pruned)
    finally:
        c.close()


def _workflow_step_script(step_name: str, replacements: dict[str, str]) -> str:
    root = Path(__file__).resolve().parent.parent
    lines = (root / ".github" / "workflows" / "run.yml").read_text(
        encoding="utf-8"
    ).splitlines()
    marker = f"    - name: {step_name}"
    start = lines.index(marker)
    end = len(lines)
    for i in range(start + 1, len(lines)):
        if lines[i].startswith("    - name: "):
            end = i
            break
    block = lines[start:end]
    run_index = next(i for i, line in enumerate(block) if line.strip() == "run: |")
    base_indent = len(block[run_index]) - len(block[run_index].lstrip())
    script_lines: list[str] = []
    for line in block[run_index + 1 :]:
        if not line.strip():
            script_lines.append("")
            continue
        if len(line) - len(line.lstrip()) <= base_indent:
            break
        script_lines.append(line[base_indent + 2 :])
    script = "\n".join(script_lines)
    for old, new in replacements.items():
        script = script.replace(old, new)
    return script


def _seed_workflow_repos(
    root: Path, *, data_manifest: bytes
) -> tuple[Path, Path, Path]:
    source_root = Path(__file__).resolve().parent.parent
    code_repo = root / "code"
    code_repo.mkdir()
    for pkg in ("publisher", "quality", "storage"):
        shutil.copytree(
            source_root / pkg,
            code_repo / pkg,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
        )
    subprocess.run(["git", "init", "-b", "main", str(code_repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(code_repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(code_repo), "config", "user.name", "Test"], check=True)
    subprocess.run(["git", "-C", str(code_repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(code_repo), "commit", "-m", "code"], check=True, capture_output=True)
    origin = root / "origin.git"
    subprocess.run(["git", "init", "--bare", str(origin)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(code_repo), "remote", "add", "origin", str(origin)], check=True)
    subprocess.run(["git", "-C", str(code_repo), "push", "origin", "main"], check=True, capture_output=True)

    seed = root / "seed"
    subprocess.run(["git", "clone", str(origin), str(seed)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(seed), "config", "user.name", "Test"], check=True)
    subprocess.run(["git", "-C", str(seed), "checkout", "--orphan", "data"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "rm", "-rf", "--ignore-unmatch", "."], capture_output=True)
    for entry in list(seed.iterdir()):
        if entry.name == ".git":
            continue
        if entry.is_dir():
            shutil.rmtree(entry)
        else:
            entry.unlink()
    (seed / "assets").mkdir(parents=True, exist_ok=True)
    (seed / "data").mkdir(parents=True, exist_ok=True)
    (seed / "README.md").write_text("# Data Branch\n", encoding="utf-8")
    (seed / "assets" / "file-list.txt").write_bytes(data_manifest)
    (seed / "data" / "old.jsonl").write_text("{}\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(seed), "add", "."], check=True)
    subprocess.run(["git", "-C", str(seed), "commit", "-m", "data seed"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "push", "origin", "data"], check=True, capture_output=True)
    return code_repo, origin, seed


def test_task8a_commit_finalizes_grace_from_own_clock_without_caller_start(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from publisher.delivery import (
        active_manifest_identity,
        detect_active_manifest,
    )
    from publisher.guarded import commit_digest_manifest

    c, _aid, _policy_value = _seed_digest_root(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        file_list = assets_dir / "file-list.txt"
        old_manifest = parse_digest_manifest(file_list.read_bytes())
        old_digests = referenced_digests(old_manifest)
        assert old_digests
        active = detect_active_manifest(file_list)
        old_identity = active_manifest_identity(file_list, active)
        original_replace = publisher_module._atomic_replace_text

        def stalled_replace(tmp_path: Path, target_path: Path) -> None:
            time.sleep(0.15)
            original_replace(tmp_path, target_path)

        monkeypatch.setattr(
            publisher_module, "_atomic_replace_text", stalled_replace
        )
        as_of = NOW + 400
        commit_digest_manifest(
            c,
            resolved_data_dir=data_dir,
            file_list_path=file_list,
            active_manifest=active,
            new_manifest={"schema_version": 1, "dates": {}},
            as_of_ms=as_of,
            operation_start_mono=None,
            observed_dirty=[],
            clear_rebuild_pending=False,
            old_manifest_identity=old_identity,
        )
        tracked = _tracked(c)
        assert old_digests <= set(tracked)
        assert min(tracked[d] for d in old_digests) >= as_of + 100
        assert parse_digest_manifest(file_list.read_bytes())["dates"] == {}
    finally:
        c.close()


def test_task8a_workflow_worktree_restores_manifest_without_losing_package(
    tmp_path: Path,
) -> None:
    code_repo, origin, _seed = _seed_workflow_repos(
        tmp_path,
        data_manifest=b"old-file.jsonl\n",
    )
    temp_files = tmp_path / "data_files"
    (temp_files / "data").mkdir(parents=True)
    (temp_files / "assets").mkdir(parents=True)
    new_name = "2026-12-05_AI_enhanced_English.jsonl"
    (temp_files / "data" / new_name).write_text('{"id":"x"}\n', encoding="utf-8")
    (temp_files / "assets" / "file-list.txt").write_text(
        f"{new_name}\n", encoding="utf-8"
    )
    runner_temp = tmp_path / "runner"
    runner_temp.mkdir()
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    env = dict(os.environ)
    env.update(
        {
            "HOME": str(home),
            "RUNNER_TEMP": str(runner_temp),
            "ARXIV_STORE_DIR": str(tmp_path / "var"),
            "PATH": f"{Path(sys.executable).parent}:{env.get('PATH','')}",
        }
    )
    script = _workflow_step_script(
        "Setup and commit to data branch",
        {
            "${{ vars.EMAIL }}": "t@example.com",
            "${{ vars.NAME }}": "Test",
            "${{ steps.crawl_step.outputs.crawl_date }}": "2026-12-05",
            "/tmp/data_files": str(temp_files),
        },
    )
    result = subprocess.run(
        ["bash", "-e", "-c", script],
        cwd=str(code_repo),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert subprocess.run(
        ["git", "-C", str(code_repo), "rev-parse", "--abbrev-ref", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip() == "main"
    assert (code_repo / "publisher" / "plaintext_manifest.py").exists()
    worktree = runner_temp / "arxiv-data-worktree"
    assert (worktree / "assets" / "file-list.txt").read_text(
        encoding="utf-8"
    ) == f"{new_name}\n"
    assert (worktree / "data" / new_name).is_file()
    assert subprocess.run(
        ["git", "-C", str(worktree), "rev-parse", "--abbrev-ref", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip() == "data"
    push_script = _workflow_step_script(
        "Push data changes to data branch",
        {
            "${{ vars.EMAIL }}": "t@example.com",
            "${{ vars.NAME }}": "Test",
            "/tmp/data_files": str(temp_files),
        },
    )
    pushed = subprocess.run(
        ["bash", "-e", "-c", push_script],
        cwd=str(code_repo),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert pushed.returncode == 0, pushed.stderr
    assert subprocess.run(
        ["git", "-C", str(code_repo), "ls-remote", "--heads", "origin", "data"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip() != ""


def test_task8a_workflow_restores_propagates_digest_refusal(
    tmp_path: Path,
) -> None:
    digest_bytes = digest_manifest_bytes({"schema_version": 1, "dates": {}})
    code_repo, origin, _seed = _seed_workflow_repos(
        tmp_path,
        data_manifest=digest_bytes,
    )
    temp_files = tmp_path / "data_files"
    (temp_files / "data").mkdir(parents=True)
    (temp_files / "assets").mkdir(parents=True)
    (temp_files / "assets" / "file-list.txt").write_text(
        "2026-12-05_AI_enhanced_English.jsonl\n", encoding="utf-8"
    )
    runner_temp = tmp_path / "runner"
    runner_temp.mkdir()
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    env = dict(os.environ)
    env.update(
        {
            "HOME": str(home),
            "RUNNER_TEMP": str(runner_temp),
            "ARXIV_STORE_DIR": str(tmp_path / "var"),
            "PATH": f"{Path(sys.executable).parent}:{env.get('PATH','')}",
        }
    )
    script = _workflow_step_script(
        "Setup and commit to data branch",
        {
            "${{ vars.EMAIL }}": "t@example.com",
            "${{ vars.NAME }}": "Test",
            "${{ steps.crawl_step.outputs.crawl_date }}": "2026-12-05",
            "/tmp/data_files": str(temp_files),
        },
    )
    result = subprocess.run(
        ["bash", "-e", "-c", script],
        cwd=str(code_repo),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    worktree = runner_temp / "arxiv-data-worktree"
    assert (worktree / "assets" / "file-list.txt").read_bytes() == digest_bytes
    assert (code_repo / "publisher" / "plaintext_manifest.py").exists()


def test_task8a_shell_manifest_commands_refuse_active_digest_manifest(
    tmp_path: Path,
) -> None:
    root = Path(__file__).resolve().parent.parent
    digest_bytes = digest_manifest_bytes({"schema_version": 1, "dates": {}})
    repo = tmp_path / "repo"
    (repo / "assets").mkdir(parents=True)
    (repo / "data").mkdir(parents=True)
    (repo / "assets" / "file-list.txt").write_bytes(digest_bytes)
    (repo / "data" / "2026-12-05_AI_enhanced_English.jsonl").write_text("{}\n", encoding="utf-8")
    (repo / "data" / "2026-12-05.jsonl").write_text("{}\n", encoding="utf-8")
    env = dict(os.environ)
    env.update(
        {
            "ARXIV_STORE_DIR": str(tmp_path / "var"),
            "PATH": f"{Path(sys.executable).parent}:{env.get('PATH', '')}",
            "PYTHONPATH": str(root),
        }
    )
    for script_name in ("run.sh", "run-local.sh"):
        text = (root / script_name).read_text(encoding="utf-8")
        command = next(
            line.split("if ! ", 1)[1].split("; then", 1)[0]
            for line in text.splitlines()
            if "publisher.plaintext_manifest" in line and "if ! " in line
        )
        result = subprocess.run(
            ["bash", "-e", "-c", command],
            cwd=str(repo),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode != 0, (script_name, result.stdout, result.stderr)
        assert (repo / "assets" / "file-list.txt").read_bytes() == digest_bytes
