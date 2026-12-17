"""Round 19 task9a/task9b browser store and real-page evidence tests."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_task9a_task9b_real_page_browser_cases() -> None:
    node = shutil.which("node")
    assert node, "node is required for Round 19 browser tests"
    proc = subprocess.run(
        [
            node,
            str(REPO_ROOT / "tests" / "fixtures" / "round19_browser_cases.js"),
            str(REPO_ROOT),
        ],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout
    assert "round19 browser cases ok" in proc.stdout


def test_task9b_combined_worker_publication_fixture_through_real_page(
    isolated_env: dict[str, Path],
    monkeypatch,
) -> None:
    import json

    from publisher import plaintext_manifest as plaintext_manifest_module
    from publisher.cutover import cutover_to_digest
    from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
    from quality.models import SEMANTIC_SCHOLAR_SOURCE
    from quality.targets import create_target_set
    from quality.worker import (
        SOURCE_ARXIV,
        SOURCE_CITATION,
        SOURCE_REPOSITORY,
        WORK_OUTCOME_ACCEPTED,
        WorkerFetchResult,
        WorkerSettlement,
        initialize_worker_run,
        run_quality_worker,
    )
    from storage.db import conn
    from tests.test_round13_publication import _policy
    from tests.test_worker import (
        NOW,
        _add_analysis,
        _context,
        _init_store,
        _seed_versioned_paper,
    )

    node = shutil.which("node")
    assert node
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        data_dir = isolated_env["data_dir"]
        assets_dir = isolated_env["assets_dir"]
        store_dir = isolated_env["store_dir"]
        old_id = "2612.80001"
        policy = _policy()
        _seed_versioned_paper(c, old_id, version=1, now_ms=NOW)
        _add_analysis(c, old_id, 1, relevance=9, now_ms=NOW + 1)
        zh_name = "2026-12-01_AI_enhanced_Chinese.jsonl"
        zh_bytes = (
            json.dumps(
                {"id": old_id, "title": "中文浏览器快照", "summary": "中文保留摘要"},
                ensure_ascii=False,
            )
            + "\n"
        ).encode("utf-8")
        (data_dir / zh_name).write_bytes(zh_bytes)
        plaintext_manifest_module.update_plaintext_manifest(
            assets_dir / "file-list.txt",
            store_dir=store_dir,
            payload=f"{zh_name}\n".encode("utf-8"),
        )
        drain_dirty_from_db(
            c,
            store_dir=store_dir,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=["legacy_js"],
            now_ms=NOW + 6,
            policy=policy,
        )
        rebuild_all_from_db(
            c,
            store_dir=store_dir,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=["legacy_js"],
            now_ms=NOW + 7,
            policy=policy,
        )
        create_target_set(c, _context(), targets=[old_id])
        initialize_worker_run(
            c,
            run_id="round19_browser",
            now_ms=NOW + 10,
            lease_ms=1000,
            budgets={SEMANTIC_SCHOLAR_SOURCE: 4},
        )

        def citation_handler(ctx):
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=NOW + 10,
                        outcome="accepted_count",
                        citation_count=7,
                        returned_arxiv_id=old_id,
                    ),
                ),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        def arxiv_handler(ctx):
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            comments = (
                "Accepted at MLSys 2026. "
                "Code: https://github.com/Org/Browser"
            )
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=NOW + 10,
                        outcome="observed",
                        returned_arxiv_id=f"{old_id}v1",
                        comments=comments,
                    ),
                ),
            )

        def repository_handler(ctx):
            assert ctx.consume_send() is True
            token = ctx.fetch_token
            association_id, repo_key = ctx.item.bindings[0]
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_ACCEPTED,
                settlements=(
                    WorkerSettlement(
                        fetch_token=token,
                        received_at_ms=NOW + 10,
                        outcome="accessible",
                        returned_repo=repo_key,
                        stars=11,
                        forks=2,
                        pushed_at="2026-12-01T12:00:00Z",
                    ),
                ),
                fetch_token=token,
                received_at_ms=NOW + 10,
            )

        worker = run_quality_worker(
            c,
            store_dir=store_dir,
            handlers={
                SOURCE_CITATION: citation_handler,
                SOURCE_ARXIV: arxiv_handler,
                SOURCE_REPOSITORY: repository_handler,
            },
            run_id="round19_browser",
            owner_id="fixture-owner",
            now_ms=NOW + 10,
            max_claims=10,
            policy=policy,
        )
        assert worker.settled_count == 3
        first = drain_dirty_from_db(
            c,
            store_dir=store_dir,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=["legacy_js"],
            now_ms=NOW + 20,
            policy=policy,
        )
        assert first.dates_written == ["2026-12-01"]
        cutover_to_digest(
            c,
            store_dir=store_dir,
            data_dir=data_dir,
            assets_dir=assets_dir,
            current_profile="prof_curr",
            legacy_profiles=["legacy_js"],
            now_ms=NOW + 30,
            policy=policy,
        )
        assert (assets_dir / "file-list.txt").read_text(encoding="utf-8").strip().startswith("{")
        proc = subprocess.run(
            [
                node,
                str(REPO_ROOT / "tests" / "fixtures" / "round19_combined_page.js"),
                str(data_dir),
                str(assets_dir),
                str(NOW + 25),
            ],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert proc.returncode == 0, proc.stderr + proc.stdout
        assert "combined browser fixture ok" in proc.stdout
    finally:
        c.close()
