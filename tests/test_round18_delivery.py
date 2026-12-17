"""Round 18 workflow branch validation and divergence regressions."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from tests.test_round16_delivery import _seed_workflow_repos
from tests.test_round17_delivery import _run_workflow_step, _workflow_env


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _remote_ref(code_repo: Path) -> str:
    return subprocess.run(
        ["git", "-C", str(code_repo), "ls-remote", "origin", "refs/heads/data"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def _commit_and_push_seed(
    seed: Path,
    *,
    day1_name: str,
    day1_bytes: bytes,
    manifest_bytes: bytes,
) -> None:
    (seed / "data" / day1_name).write_bytes(day1_bytes)
    (seed / "assets" / "file-list.txt").write_bytes(manifest_bytes)
    _git(seed, "add", f"data/{day1_name}", "assets/file-list.txt")
    _git(seed, "commit", "-m", "seed day1 summary")
    _git(seed, "push", "origin", "data")


def test_task8a_workflow_absent_branch_invalid_inputs_create_no_ref(
    tmp_path: Path,
) -> None:
    code_repo, origin, _seed = _seed_workflow_repos(
        tmp_path, data_manifest=b"old-file.jsonl\n"
    )
    _git(origin, "update-ref", "-d", "refs/heads/data")
    staging = tmp_path / "data_files"
    (staging / "data").mkdir(parents=True)
    (staging / "assets").mkdir(parents=True)
    new_name = "2026-12-05_AI_enhanced_English.jsonl"
    (staging / "assets" / "file-list.txt").write_text(
        f"{new_name}\n", encoding="utf-8"
    )
    env, _runner_temp = _workflow_env(tmp_path)

    prepare = _run_workflow_step(
        code_repo, env, "Prepare data files for data branch", staging
    )
    assert prepare.returncode != 0
    assert _remote_ref(code_repo) == ""

    setup = _run_workflow_step(
        code_repo, env, "Setup and commit to data branch", staging
    )
    assert setup.returncode != 0
    assert _remote_ref(code_repo) == ""

    push = _run_workflow_step(
        code_repo, env, "Push data changes to data branch", staging
    )
    assert push.returncode != 0
    assert _remote_ref(code_repo) == ""


def test_task8a_workflow_absent_branch_success_pushes_verified_commit(
    tmp_path: Path,
) -> None:
    code_repo, origin, _seed = _seed_workflow_repos(
        tmp_path, data_manifest=b"old-file.jsonl\n"
    )
    _git(origin, "update-ref", "-d", "refs/heads/data")
    new_name = "2026-12-05_AI_enhanced_English.jsonl"
    new_bytes = b'{"id":"2612.51001","title":"fresh branch"}\n'
    manifest_bytes = f"{new_name}\n".encode("utf-8")
    (code_repo / "data").mkdir()
    (code_repo / "data" / new_name).write_bytes(new_bytes)
    (code_repo / "assets").mkdir()
    (code_repo / "assets" / "file-list.txt").write_bytes(manifest_bytes)
    staging = tmp_path / "data_files"
    env, _runner_temp = _workflow_env(tmp_path)
    prepared = _run_workflow_step(
        code_repo, env, "Prepare data files for data branch", staging
    )
    assert prepared.returncode == 0, prepared.stderr
    setup = _run_workflow_step(
        code_repo, env, "Setup and commit to data branch", staging
    )
    assert setup.returncode == 0, setup.stderr
    assert _remote_ref(code_repo) == ""
    pushed = _run_workflow_step(
        code_repo, env, "Push data changes to data branch", staging
    )
    assert pushed.returncode == 0, pushed.stderr
    ref = _remote_ref(code_repo)
    assert ref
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
    manifest = subprocess.run(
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
    assert manifest == manifest_bytes


def test_task8a_workflow_competing_writer_rejects_and_reruns_fresh(
    tmp_path: Path,
) -> None:
    code_repo, origin, seed = _seed_workflow_repos(
        tmp_path, data_manifest=b"old-file.jsonl\n"
    )
    day1 = "2026-12-04_AI_enhanced_English.jsonl"
    day1_bytes = b'{"id":"2612.51002","title":"day one"}\n'
    day2 = "2026-12-05_AI_enhanced_English.jsonl"
    day2_bytes = b'{"id":"2612.51003","title":"day two"}\n'
    manifest = (f"{day1}\n{day2}\n").encode("utf-8")
    _commit_and_push_seed(
        seed,
        day1_name=day1,
        day1_bytes=day1_bytes,
        manifest_bytes=f"{day1}\n".encode("utf-8"),
    )
    staging = tmp_path / "data_files"
    (staging / "data").mkdir(parents=True)
    (staging / "assets").mkdir(parents=True)
    (staging / "data" / day1).write_bytes(day1_bytes)
    (staging / "data" / day2).write_bytes(day2_bytes)
    (staging / "assets" / "file-list.txt").write_bytes(manifest)
    env, _runner_temp = _workflow_env(tmp_path)
    setup = _run_workflow_step(
        code_repo, env, "Setup and commit to data branch", staging
    )
    assert setup.returncode == 0, setup.stderr
    worktree = tmp_path / "runner" / "arxiv-data-worktree"
    our_head = _git(worktree, "rev-parse", "HEAD")

    competitor = tmp_path / "competitor"
    subprocess.run(
        ["git", "clone", "-b", "data", str(origin), str(competitor)],
        check=True,
        capture_output=True,
    )
    _git(competitor, "config", "user.email", "other@example.com")
    _git(competitor, "config", "user.name", "Other")
    (competitor / "data" / day1).unlink()
    _git(
        competitor,
        "add",
        "-A",
        "--",
        "data",
    )
    _git(competitor, "commit", "-m", "competitor deletes first summary")
    _git(competitor, "push", "origin", "data")
    competitor_head = _git(origin, "rev-parse", "refs/heads/data")

    pushed = _run_workflow_step(
        code_repo, env, "Push data changes to data branch", staging
    )
    assert pushed.returncode != 0
    assert _git(origin, "rev-parse", "refs/heads/data") == competitor_head
    assert _git(worktree, "rev-parse", "HEAD") == our_head

    fresh = tmp_path / "fresh_data_files"
    (fresh / "data").mkdir(parents=True)
    (fresh / "assets").mkdir(parents=True)
    (fresh / "data" / day1).write_bytes(day1_bytes)
    (fresh / "data" / day2).write_bytes(day2_bytes)
    (fresh / "assets" / "file-list.txt").write_bytes(manifest)
    assert _run_workflow_step(
        code_repo, env, "Setup and commit to data branch", fresh
    ).returncode == 0
    rerun = _run_workflow_step(
        code_repo, env, "Push data changes to data branch", fresh
    )
    assert rerun.returncode == 0, rerun.stderr
    new_ref = _git(origin, "rev-parse", "refs/heads/data")
    assert new_ref != competitor_head
    for name, expected in ((day1, day1_bytes), (day2, day2_bytes)):
        blob = subprocess.run(
            [
                "git",
                "--git-dir",
                str(origin),
                "show",
                f"refs/heads/data:data/{name}",
            ],
            capture_output=True,
            check=True,
        ).stdout
        assert blob == expected
