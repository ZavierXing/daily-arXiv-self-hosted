"""Round 21 collector threaded parity with parent-owned SQLite admission."""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

import quality.collector as collector_module
from acquisition.arxiv import ArxivAttemptConfig
from acquisition.github import GitHubConfig
from acquisition.semantic_scholar import SemanticScholarConfig
from acquisition.transport import HttpResponse
from quality.collector import CollectorConfig, run_quality_collection
from quality.models import GITHUB_SOURCE, SEMANTIC_SCHOLAR_SOURCE
from quality.storage import (
    list_arxiv_metadata_observations,
    list_citation_observations,
    list_repository_observations,
)
from quality.worker import SOURCE_ARXIV, SOURCE_CITATION, SOURCE_REPOSITORY, inspect_worker_run
from storage.db import conn as db_conn
from tests.test_arxiv_attempts import _client_with_adapter
from tests.test_producer import _atom_entry_xml, _atom_feed_xml
from tests.test_worker import _add_analysis, _context, _init_store, _seed_versioned_paper


def _feed(aid: str) -> bytes:
    published = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
    entry = _atom_entry_xml(
        f"{aid}v1",
        f"Title {aid}",
        f"Summary {aid}",
        ["cs.LG"],
        published,
        published,
        authors=["Alice"],
        comment=(
            "Accepted at MLSys 2026. Code: https://github.com/Org/Collector"
        ),
    )
    return _atom_feed_xml(
        total_results=1,
        start_index=0,
        items_per_page=1,
        entries_xml=[entry],
    )


def _semantic_ok(base: str, count: int) -> HttpResponse:
    return HttpResponse(
        status=200,
        body=json.dumps(
            {"externalIds": {"ArXiv": base}, "citationCount": count}
        ).encode("utf-8"),
    )


def _github_ok(stars: int = 5) -> HttpResponse:
    return HttpResponse(
        status=200,
        body=json.dumps(
            {
                "full_name": "Org/Collector",
                "visibility": "public",
                "private": False,
                "archived": False,
                "stargazers_count": stars,
                "forks_count": 1,
                "pushed_at": "2026-12-01T12:00:00Z",
            }
        ).encode("utf-8"),
    )


def _run_case(env: dict[str, Path], *, thread: bool) -> tuple[dict[str, Any], list[str], dict[str, Any], Path]:
    c = _init_store(env)
    aid = "2612.87501"
    _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
    _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
    log_path = env["root"] / "transport.log"
    log_path.write_text("", encoding="utf-8")

    def record(line: str) -> None:
        with open(log_path, "a", encoding="utf-8") as handle:
            handle.write(line + "\n")
            handle.flush()

    def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
        record("semantic:" + request.path)
        return _semantic_ok(aid, 7)

    def github_transport(request: Any, timeout_ms: int) -> HttpResponse:
        record("github:" + request.path)
        if ":hop1" not in log_path.read_text(encoding="utf-8"):
            record("github:hop1")
            return HttpResponse(
                status=301,
                headers={"Location": "https://api.github.com/repos/org/collector"},
            )
        return _github_ok(stars=9)

    arxiv_urls: list[str] = []

    def responder(url: str) -> tuple[int, bytes, dict[str, str]]:
        from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

        record("arxiv:" + url)
        arxiv_urls.append(url)
        if len(arxiv_urls) == 1:
            parts = urlsplit(url)
            query = dict(parse_qsl(parts.query))
            query["max_results"] = str(int(query.get("max_results", "1")) + 1)
            location = urlunsplit(
                (parts.scheme, parts.netloc, parts.path, urlencode(query), "")
            )
            return 302, b"", {"Location": location}
        return 200, _feed(aid), {}

    client, _adapter = _client_with_adapter(responder)
    config = CollectorConfig(
        enabled=True,
        run_id="threaded_parity",
        lease_ms=5000,
        retry_delay_ms=1000,
        budget_retry_ms=2000,
        citation_budget=2,
        arxiv_budget=2,
        repository_budget=2,
        cleanup_max_runs=0,
        cleanup_max_cache=0,
        semantic_config=SemanticScholarConfig(api_key="ss-key", timeout_ms=1000),
        github_config=GitHubConfig(token="gh-key", timeout_ms=1000, total_timeout_ms=3000),
        arxiv_config=ArxivAttemptConfig(
            spacing_ms=0,
            timeout_ms=1000,
            backfill_wait_ms=1000,
            poll_interval_ms=5,
            max_redirects=3,
        ),
    )
    clock = [1_765_200_000_010]
    kwargs: dict[str, Any] = dict(
        config=config,
        store_dir=env["store_dir"],
        context=_context(),
        transports={
            SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
            GITHUB_SOURCE: github_transport,
        },
        arxiv_client=client,
        clock_ms=lambda: clock[0],
    )
    if thread:
        box: dict[str, Any] = {}

        def worker() -> None:
            try:
                box["report"] = run_quality_collection(c, **kwargs)
            except BaseException as exc:  # pragma: no cover - surfaced below
                box["error"] = exc

        t = threading.Thread(target=worker)
        t.start()
        t.join(timeout=30)
        assert not t.is_alive(), "threaded collector did not finish"
        if "error" in box:
            raise AssertionError(f"threaded collector failed: {box['error']!r}") from box["error"]
        report = box["report"]
    else:
        report = run_quality_collection(c, **kwargs)
    reopened = db_conn(db_path=env["db_path"], store_dir=env["store_dir"])
    try:
        state = inspect_worker_run(reopened, report["run_id"])
        observations = {
            "citation": [obs.citation_count for obs in list_citation_observations(reopened, aid)],
            "arxiv": len(list_arxiv_metadata_observations(reopened, aid, 1)),
            "repository": len(list_repository_observations(reopened, "org/collector")),
        }
    finally:
        reopened.close()
        c.close()
    log = log_path.read_text(encoding="utf-8").splitlines()
    comparable_state = {
        item.work_id: {
            "source": item.source,
            "provider": item.provider,
            "status": item.status,
            "last_outcome": item.last_outcome,
            "error_class": item.error_class,
            "attempt_count": item.attempt_count,
            "send_tokens": len(item.send_tokens),
            "started_grants": sum(
                1 for grant in item.send_grants if grant.started_at_ms is not None
            ),
        }
        for item in state.items
    }
    comparable_report = {
        "ok": report["ok"],
        "status": report["status"],
        "execution_ok": report["execution_ok"],
        "maintenance_ok": report["maintenance_ok"],
        "targets": [
            {
                "arxiv_id": target["arxiv_id"],
                "outcome": target["outcome"],
                "jobs": [
                    {
                        "source": job["source"],
                        "status": job["status"],
                        "last_outcome": job["last_outcome"],
                        "error_class": job["error_class"],
                        "evidence_state": job["evidence_state"],
                    }
                    for job in target["jobs"]
                ],
            }
            for target in report["targets"]
        ],
        "budgets": report["backlog"]["budgets"],
        "stale_coverage": report["stale_coverage"],
        "job_completion": report["job_completion"],
        "errors": report["errors"],
    }
    return comparable_report, log, {"state": comparable_state, "observations": observations}, log_path


def test_threaded_collector_matches_main_thread_outcomes_sends_and_charges(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    monkeypatch.setattr(
        collector_module.arxiv_backfill,
        "fetch_exact_arxiv_version",
        collector_module.arxiv_backfill.fetch_exact_arxiv_version,
    )
    main_env = {
        "root": isolated_env["root"] / "main",
        "store_dir": isolated_env["root"] / "main" / "var",
        "db_path": isolated_env["root"] / "main" / "var" / "store.sqlite3",
        "data_dir": isolated_env["root"] / "main" / "data",
        "assets_dir": isolated_env["root"] / "main" / "assets",
        "focus_file": isolated_env["focus_file"],
    }
    thread_env = {
        "root": isolated_env["root"] / "thread",
        "store_dir": isolated_env["root"] / "thread" / "var",
        "db_path": isolated_env["root"] / "thread" / "var" / "store.sqlite3",
        "data_dir": isolated_env["root"] / "thread" / "data",
        "assets_dir": isolated_env["root"] / "thread" / "assets",
        "focus_file": isolated_env["focus_file"],
    }
    for env in (main_env, thread_env):
        for key in ("store_dir", "data_dir", "assets_dir"):
            env[key].mkdir(parents=True, exist_ok=True)
    report_main, log_main, db_main, _ = _run_case(main_env, thread=False)
    assert not any("error" in entry.lower() for entry in report_main["errors"])
    assert report_main["execution_ok"] is True
    assert report_main["job_completion"]["incomplete_items"] == 0
    assert sorted(log_main) == sorted(
        [
            entry
            for entry in log_main
            if entry.startswith(("semantic:", "github:", "arxiv:"))
        ]
    )
    assert sum(1 for e in log_main if e.startswith("semantic:")) == 1
    assert sum(1 for e in log_main if e.startswith("github:/repos/")) == 2
    assert sum(1 for e in log_main if e.startswith("arxiv:")) == 2
    assert db_main["observations"] == {"citation": [7], "arxiv": 1, "repository": 1}
    assert db_main["state"]["0:arxiv"]["status"] == "terminal"
    assert db_main["state"]["0:citation"]["status"] == "terminal"
    assert db_main["state"]["0:repository"]["status"] == "terminal"
    assert db_main["state"]["0:arxiv"]["send_tokens"] == 2
    assert db_main["state"]["0:repository"]["send_tokens"] == 2

    report_thread, log_thread, db_thread, _ = _run_case(thread_env, thread=True)
    assert report_thread == report_main
    assert db_thread == db_main
    assert sorted(log_thread) == sorted(log_main)
    # No handler fell back to adapter_error/handler_error in either mode.
    assert all(not entry.startswith("error") for entry in report_thread["errors"])
    assert all(
        job["last_outcome"] in ("accepted", "fresh")
        for target in report_thread["targets"]
        for job in target["jobs"]
    )


def test_threaded_child_admission_and_refund_rpc_restores_budget(
    isolated_env: dict[str, Path],
) -> None:
    from quality.targets import create_target_set
    from quality.worker import run_quality_worker
    from quality.worker_init import initialize_worker_run_from_target_set
    from quality.worker_state import (
        WORK_OUTCOME_RETRYABLE,
        WorkerFetchResult,
    )

    c = _init_store(isolated_env)
    try:
        aid = "2612.87601"
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        targets = create_target_set(
            c, _context(), targets=[f"{aid}@1"], max_targets=10
        )
        budgets = {
            SEMANTIC_SCHOLAR_SOURCE: 5,
            "arxiv": 5,
            GITHUB_SOURCE: 5,
        }
        initialize_worker_run_from_target_set(
            c,
            targets,
            run_id="thread_refund",
            now_ms=1_765_200_000_010,
            lease_ms=5000,
            retry_delay_ms=1000,
            budgets=budgets,
        )

        def handler(ctx: Any) -> WorkerFetchResult:
            first = ctx.admit_send()
            assert first["allowed"] is True and first["token"] > 0
            assert ctx.refund_attempt(first["token"]) is True
            # Refund restores the budget, so a second admission is allowed and
            # can also be refunded without leaving a charged token behind.
            second = ctx.admit_send()
            assert second["allowed"] is True and second["token"] > first["token"]
            assert ctx.refund_attempt(second["token"]) is True
            return WorkerFetchResult(
                outcome=WORK_OUTCOME_RETRYABLE,
                error_class="cancelled_after_refund",
                retry_after_ms=100,
            )

        handlers = {
            SOURCE_ARXIV: handler,
            SOURCE_CITATION: handler,
            SOURCE_REPOSITORY: handler,
        }
        result_box: dict[str, Any] = {}

        def run() -> None:
            try:
                result_box["result"] = run_quality_worker(
                    c,
                    store_dir=isolated_env["store_dir"],
                    handlers=handlers,
                    run_id="thread_refund",
                    clock_ms=lambda: 1_765_200_000_010,
                    max_claims=1,
                )
            except BaseException as exc:  # pragma: no cover
                result_box["error"] = exc

        thread = threading.Thread(target=run)
        thread.start()
        thread.join(timeout=20)
        assert not thread.is_alive()
        if "error" in result_box:
            raise AssertionError(result_box["error"])
        result = result_box["result"]
        assert result.claimed_count == 1
        state = inspect_worker_run(c, "thread_refund")
        claimed = state.items[0]
        assert claimed.last_outcome == "retryable"
        assert claimed.error_class == "cancelled_after_refund"
        assert claimed.send_tokens == ()
        assert claimed.send_grants == ()
        for provider in ("semantic_scholar", "arxiv", "github"):
            assert state.budgets[provider].used == 0
    finally:
        c.close()
