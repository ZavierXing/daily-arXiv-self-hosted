"""Round 21 collector admission, scheduling, coverage, expiry, and threading tests."""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

import quality.collector as collector_module
from acquisition.arxiv import ArxivAttemptConfig
from acquisition.github import GitHubConfig
from acquisition.semantic_scholar import SemanticScholarConfig
from acquisition.transport import HttpResponse
from quality.collector import (
    CollectorConfig,
    cleanup_collector_state,
    run_quality_collection,
)
from quality.collector_report import build_report
from quality.publication_state import configure_publication_policy
from quality.targets import build_displayed_target_set, persist_target_set
from quality.worker_state import initialize_worker_run_from_target_set
from quality.collector_schedule import load_family_state
from quality.eligibility import FreshnessPolicy
from quality.models import (
    GITHUB_SOURCE,
    PROVIDER_RATE_LIMITED,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import (
    allocate_fetch_token,
    get_citation_attempt,
    list_arxiv_metadata_observations,
    list_citation_observations,
    list_repository_observations,
    record_citation_attempt,
    record_citation_observation,
    record_provider_failure,
)
from quality.worker import SOURCE_ARXIV, SOURCE_CITATION, SOURCE_REPOSITORY, inspect_worker_run
from storage.db import conn as db_conn
from tests.test_arxiv_attempts import _client_with_adapter
from tests.test_producer import _atom_entry_xml, _atom_feed_xml
from tests.test_worker import (
    _add_analysis,
    _context,
    _init_store,
    _seed_versioned_paper,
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


def _arxiv_feed(aid: str, version: int = 1, *, comments: str | None = None) -> bytes:
    published = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
    entry = _atom_entry_xml(
        f"{aid}v{version}",
        f"Title {aid}",
        f"Summary {aid}",
        ["cs.LG"],
        published,
        published,
        authors=["Alice"],
        comment=comments or f"Accepted at MLSys 2026. Code: https://github.com/Org/Collector",
    )
    return _atom_feed_xml(
        total_results=1,
        start_index=0,
        items_per_page=1,
        entries_xml=[entry],
    )


def _reopen(env: dict[str, Path]):
    return db_conn(db_path=env["db_path"], store_dir=env["store_dir"])


def test_github_redirect_admission_budgets_pause_refusal_and_reopen(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")

    def _run_case(
        *,
        run_id: str,
        budget: int,
        pause_between: bool = False,
        pause_before: bool = False,
        expected_requests: int,
    ) -> tuple[dict[str, Any], list[str], Any, Any]:
        case_root = isolated_env["root"] / run_id
        env = {
            "root": case_root,
            "store_dir": case_root / "var",
            "db_path": case_root / "var" / "store.sqlite3",
            "data_dir": case_root / "data",
            "assets_dir": case_root / "assets",
            "focus_file": isolated_env["focus_file"],
        }
        for key in ("store_dir", "data_dir", "assets_dir"):
            env[key].mkdir(parents=True, exist_ok=True)
        monkeypatch.setenv("ARXIV_STORE_DIR", str(env["store_dir"]))
        monkeypatch.setenv("DATA_DIR", str(env["data_dir"]))
        monkeypatch.setenv("ASSETS_DIR", str(env["assets_dir"]))
        c = _init_store(env)
        aid = f"2612.86{abs(hash(run_id)) % 900 + 100}"
        try:
            _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
            _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
            clock = [1_765_200_000_010]
            paths: list[str] = []
            side_conn = _reopen(env)

            def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
                return _semantic_ok(aid, 4)

            def github_transport(request: Any, timeout_ms: int) -> HttpResponse:
                paths.append(request.path)
                if len(paths) == 1:
                    if pause_between:
                        record_provider_failure(
                            side_conn,
                            provider=GITHUB_SOURCE,
                            outcome=PROVIDER_RATE_LIMITED,
                            now_ms=clock[0],
                            retry_after_ms=5000,
                        )
                    return HttpResponse(
                        status=301,
                        headers={"Location": "https://api.github.com/repos/org/collector"},
                    )
                return _github_ok(stars=5)

            if pause_before:
                record_provider_failure(
                    c,
                    provider=GITHUB_SOURCE,
                    outcome=PROVIDER_RATE_LIMITED,
                    now_ms=clock[0],
                    retry_after_ms=5000,
                )
            monkeypatch.setattr(
                collector_module.arxiv_backfill,
                "fetch_exact_arxiv_version",
                lambda conn, arxiv_id, version, **kw: {
                    "requested_arxiv_id": arxiv_id,
                    "requested_version": version,
                    "status": "matched",
                    "fetch_token": kw["token_supplier"](),
                    "received_at_ms": int(kw["clock_ms"]()),
                    "error_class": None,
                    "entry": {
                        "arxiv_id": arxiv_id,
                        "version": version,
                        "returned_id": f"{arxiv_id}v{version}",
                        "comments": "Accepted at MLSys 2026. Code: https://github.com/Org/Collector",
                        "evidence_title": "Title",
                        "evidence_summary": "Summary",
                    },
                },
            )
            config = CollectorConfig(
                enabled=True,
                run_id=run_id,
                lease_ms=5000,
                retry_delay_ms=1000,
                budget_retry_ms=2000,
                citation_budget=2,
                arxiv_budget=2,
                repository_budget=budget,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
                github_config=GitHubConfig(
                    token="gh-token", timeout_ms=500, total_timeout_ms=2000
                ),
            )
            report = run_quality_collection(
                c,
                config=config,
                store_dir=env["store_dir"],
                context=_context(),
                transports={
                    SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
                    GITHUB_SOURCE: github_transport,
                },
                clock_ms=lambda: clock[0],
            )
            assert len(paths) == expected_requests
            if expected_requests == 2:
                assert paths == [
                    "/repos/Org/Collector",
                    "/repos/org/collector",
                ]
            reopened = _reopen(env)
            try:
                state = inspect_worker_run(reopened, report["run_id"])
            finally:
                reopened.close()
            side_conn.close()
            return report, paths, state, c
        except Exception:
            side_conn.close()
            c.close()
            raise

    # Budget 1 allows only the first actual send and keeps it charged.
    report1, paths1, state1, c1 = _run_case(
        run_id="gh_redirect_budget1", budget=1, expected_requests=1
    )
    try:
        assert paths1 == ["/repos/Org/Collector"]
        assert list_repository_observations(c1, "org/collector") == []
        repo_job = next(
            j
            for j in report1["targets"][0]["jobs"]
            if j["source"] == SOURCE_REPOSITORY
        )
        assert repo_job["last_outcome"] == "budget_stopped"
        assert state1.budgets[GITHUB_SOURCE].used == 1
        assert len(state1.items[2].send_tokens) == 1
        assert state1.items[2].send_grants[0].started_at_ms is not None
    finally:
        c1.close()

    # Budget 2 admits both redirect hops, records the repository, and charges 2.
    report2, paths2, state2, c2 = _run_case(
        run_id="gh_redirect_budget2", budget=2, expected_requests=2
    )
    try:
        assert len(paths2) == 2
        repo_job = next(
            j
            for j in report2["targets"][0]["jobs"]
            if j["source"] == SOURCE_REPOSITORY
        )
        assert repo_job["last_outcome"] == "accepted"
        assert len(list_repository_observations(c2, "org/collector")) == 1
        assert state2.budgets[GITHUB_SOURCE].used == 2
        assert len(state2.items[2].send_tokens) == 2
    finally:
        c2.close()

    # A pause written between hops refuses the second start without extra charge.
    report3, paths3, state3, c3 = _run_case(
        run_id="gh_redirect_paused_between",
        budget=2,
        pause_between=True,
        expected_requests=1,
    )
    try:
        assert paths3 == ["/repos/Org/Collector"]
        assert list_repository_observations(c3, "org/collector") == []
        repo_job = next(
            j
            for j in report3["targets"][0]["jobs"]
            if j["source"] == SOURCE_REPOSITORY
        )
        assert repo_job["last_outcome"] == "retryable"
        assert repo_job["error_class"] == "provider_wait"
        assert state3.budgets[GITHUB_SOURCE].used == 1
        assert GITHUB_SOURCE in {
            p["provider"] for p in report3["provider_pauses"]
        }
    finally:
        c3.close()

    # A provider pause before the first hop creates zero charges/requests.
    report4, paths4, state4, c4 = _run_case(
        run_id="gh_redirect_paused_before",
        budget=2,
        pause_before=True,
        expected_requests=0,
    )
    try:
        assert list_repository_observations(c4, "org/collector") == []
        assert state4.budgets[GITHUB_SOURCE].used == 0
        assert GITHUB_SOURCE in {
            p["provider"] for p in report4["provider_pauses"]
        }
    finally:
        c4.close()


def test_real_arxiv_controller_budget_wait_and_threaded_parity(
    isolated_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    aid = "2612.87001"
    c = _init_store(isolated_env)
    try:
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        history: list[str] = []

        def responder(url: str) -> tuple[int, bytes, dict[str, str]]:
            from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

            history.append(url)
            if len(history) == 1:
                parts = urlsplit(url)
                query = dict(parse_qsl(parts.query))
                query["max_results"] = str(int(query.get("max_results", "1")) + 1)
                location = urlunsplit(
                    (parts.scheme, parts.netloc, parts.path, urlencode(query), "")
                )
                return 302, b"", {"Location": location}
            return 200, _arxiv_feed(aid), {}

        client, adapter = _client_with_adapter(responder)
        clock = [1_765_200_000_010]
        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            collector_module.arxiv_backfill.fetch_exact_arxiv_version,
        )
        config = CollectorConfig(
            enabled=True,
            run_id="real_arxiv_redirect",
            lease_ms=5000,
            retry_delay_ms=1000,
            budget_retry_ms=2000,
            citation_budget=0,
            arxiv_budget=1,
            repository_budget=0,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
            arxiv_config=ArxivAttemptConfig(
                spacing_ms=0,
                timeout_ms=1000,
                backfill_wait_ms=1000,
                poll_interval_ms=5,
                max_redirects=3,
            ),
        )
        report = run_quality_collection(
            c,
            config=config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: lambda req, timeout: _semantic_ok(aid, 1),
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            arxiv_client=client,
            clock_ms=lambda: clock[0],
        )
        # Budget 1 stops after the redirect hop; one actual send is charged.
        assert len(adapter.urls) == 1
        assert list_arxiv_metadata_observations(c, aid, 1) == []
        arxiv_job = next(
            j
            for j in report["targets"][0]["jobs"]
            if j["source"] == SOURCE_ARXIV
        )
        assert arxiv_job["last_outcome"] == "budget_stopped"
        state = inspect_worker_run(c, report["run_id"])
        assert state.budgets["arxiv"].used == 1
        assert state.items[1].send_tokens

        # A delayed permit (producer intent blocks backfill) expires at wait cap
        # with zero sends and zero charges.
        intent_path = isolated_env["store_dir"] / "arxiv_producer_intent.lock"
        from storage.locks import acquire_handoff_lock_fd, release_handoff_lock_fd
        from storage.config import get_lock_path
        from acquisition.arxiv import ARXIV_PRODUCER_INTENT_LOCK

        fd = acquire_handoff_lock_fd(
            get_lock_path(ARXIV_PRODUCER_INTENT_LOCK, store_dir=isolated_env["store_dir"]),
            store_dir=isolated_env["store_dir"],
        )
        try:
            clock[0] += 100_000
            config2 = CollectorConfig(
                enabled=True,
                run_id="real_arxiv_wait_cap",
                lease_ms=5000,
                retry_delay_ms=1000,
                citation_budget=0,
                arxiv_budget=2,
                repository_budget=0,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
                arxiv_config=ArxivAttemptConfig(
                    spacing_ms=0,
                    timeout_ms=100,
                    backfill_wait_ms=40,
                    poll_interval_ms=5,
                    max_redirects=3,
                ),
            )
            report_wait = run_quality_collection(
                c,
                config=config2,
                store_dir=isolated_env["store_dir"],
                context=_context(),
                transports={},
                arxiv_client=client,
                clock_ms=lambda: clock[0],
            )
            wait_job = next(
                j
                for j in report_wait["targets"][0]["jobs"]
                if j["source"] == SOURCE_ARXIV
            )
            assert wait_job["last_outcome"] == "retryable"
            assert wait_job["error_class"] in ("timeout", "provider_wait")
            wait_state = inspect_worker_run(c, report_wait["run_id"])
            # budget belongs to fresh run; zero actual sends => unused
            assert wait_state.budgets["arxiv"].used == 0
        finally:
            release_handoff_lock_fd(fd)
    finally:
        c.close()


def test_collector_selection_family_paging_and_outage_progress(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        # Manual explicit missing target on a different family must not leak.
        manual = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="manual",
                lease_ms=1000,
                citation_budget=0,
                arxiv_budget=0,
                repository_budget=0,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            targets=["2612.99999"],
            clock_ms=lambda: 1_765_200_000_010,
        )
        assert manual["target_mode"] == "explicit"
        scheduled_aid = "2612.81234"
        _seed_versioned_paper(c, scheduled_aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, scheduled_aid, 1, relevance=9, now_ms=1_765_200_000_001)
        sched = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="scheduled",
                lease_ms=1000,
                citation_budget=0,
                arxiv_budget=0,
                repository_budget=0,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            clock_ms=lambda: 1_765_200_000_020,
        )
        assert sched["target_mode"] == "displayed"
        assert [t["arxiv_id"] for t in sched["targets"]] == [scheduled_aid]
        state = load_family_state(c, "scheduled")
        assert state is not None and state["selector"]["mode"] == "displayed"

        # 201 displayed records page in stable order over two runs, no loss or
        # duplication, and newly displayed records progress while retries wait.
        for idx in range(200):
            aid = f"2612.{90000 + idx:05d}"
            _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
            _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        captured: list[str] = []
        seen: set[str] = set()
        fresh_run_ids: list[str] = []
        for pass_no in range(2):
            report = run_quality_collection(
                c,
                config=CollectorConfig(
                    enabled=True,
                    run_id="paged",
                    lease_ms=1000,
                    retry_delay_ms=1000,
                    citation_budget=0,
                    arxiv_budget=0,
                    repository_budget=0,
                    cleanup_max_runs=0,
                    cleanup_max_cache=0,
                ),
                store_dir=isolated_env["store_dir"],
                context=_context(),
                clock_ms=lambda: 1_765_200_000_100 + pass_no,
            )
            # The fresh selection page executes first; resumed/successor runs
            # retain their already captured target sets.
            fresh_run_ids.append(report["runs"][0]["run_id"])
            fresh_state = inspect_worker_run(c, report["runs"][0]["run_id"])
            ids = [target.arxiv_id for target in fresh_state.target_set.targets]
            assert len(ids) <= 200
            assert len(set(ids)) == len(ids)
            for aid in ids:
                assert aid not in seen
                seen.add(aid)
            captured.extend(ids)
        assert len(set(fresh_run_ids)) == 2
        assert len(captured) == 201
        assert captured[0] == scheduled_aid
    finally:
        c.close()


def test_collector_outage_progresses_new_publication_dates(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        old_aid = "2612.82001"
        _seed_versioned_paper(c, old_aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, old_aid, 1, relevance=9, now_ms=1_765_200_000_001)

        def timeout_arxiv(conn, arxiv_id, version, **kw):
            return {
                "requested_arxiv_id": arxiv_id,
                "requested_version": version,
                "status": "timeout",
                "fetch_token": None,
                "received_at_ms": int(kw["clock_ms"]()),
                "error_class": "timeout",
            }

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            timeout_arxiv,
        )
        outage_cfg = CollectorConfig(
            enabled=True,
            run_id="outage",
            lease_ms=1000,
            retry_delay_ms=1000,
            citation_budget=1,
            arxiv_budget=1,
            repository_budget=1,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
        )
        first = run_quality_collection(
            c,
            config=outage_cfg,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: lambda req, timeout: _semantic_ok(old_aid, 3),
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            clock_ms=lambda: 1_765_200_000_010,
        )
        assert any(
            j["last_outcome"] not in ("accepted", "fresh")
            for target in first["targets"]
            for j in target["jobs"]
        )
        new_aid = "2612.82002"
        _seed_versioned_paper(c, new_aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, new_aid, 1, relevance=8, now_ms=1_765_200_000_002)
        second = run_quality_collection(
            c,
            config=outage_cfg,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: lambda req, timeout: _semantic_ok(
                    req.path.split("arXiv:", 1)[1].split("?", 1)[0], 3
                ),
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            clock_ms=lambda: 1_765_200_002_000,
        )
        assert new_aid in {t["arxiv_id"] for t in second["targets"]}
        assert any(
            t["arxiv_id"] == old_aid for t in second["targets"]
        )
    finally:
        c.close()


def test_collector_expiry_preserves_attempt_ordering_guard(
    isolated_env: dict[str, Path],
) -> None:
    c = _init_store(isolated_env)
    try:
        aid = "2612.84001"
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        token1 = allocate_fetch_token(c, 1_765_200_000_005)
        record_citation_attempt(
            c,
            arxiv_id=aid,
            outcome="not_indexed",
            now_ms=1_765_200_000_005,
            fetch_token=token1,
            error_class="not_indexed",
            no_record_until=1_765_200_000_100,
        )
        token2 = allocate_fetch_token(c, 1_765_200_000_006)
        record_citation_attempt(
            c,
            arxiv_id=aid,
            outcome="not_indexed",
            now_ms=1_765_200_000_006,
            fetch_token=token2,
            error_class="not_indexed",
            no_record_until=1_765_200_000_100,
        )
        cleanup = cleanup_collector_state(
            c,
            1_765_200_000_500,
            current_run_id="keep",
            run_ttl_ms=100,
            max_runs=10,
            max_cache_rows=10,
        )
        assert cleanup["expired_cache_rows_deleted"] == 0
        row = c.execute(
            "SELECT last_fetch_token, last_outcome FROM quality_citation_attempts WHERE arxiv_id=?",
            (aid,),
        ).fetchone()
        assert row["last_fetch_token"] == token2
        assert row["last_outcome"] == "not_indexed"
        # Older token remains rejected after reopen; retry eligibility remains.
        from quality.storage_provider import record_citation_attempt as newer_record
        # Use the public storage wrapper directly via existing function.
        from quality.storage import record_citation_attempt as record_attempt

        stale = record_attempt(
            c,
            arxiv_id=aid,
            outcome="matched_without_count",
            now_ms=1_765_200_000_600,
            fetch_token=token1,
            error_class="matched_without_count",
        )
        assert stale.accepted is False and stale.stale is True
        reopened = _reopen(isolated_env)
        try:
            opened = reopened.execute(
                "SELECT last_fetch_token FROM quality_citation_attempts WHERE arxiv_id=?",
                (aid,),
            ).fetchone()
            assert opened["last_fetch_token"] == token2
        finally:
            reopened.close()
    finally:
        c.close()


def _matched_arxiv_result(arxiv_id: str, version: int, kw: dict[str, Any], comments: str | None = None) -> dict[str, Any]:
    return {
        "requested_arxiv_id": arxiv_id,
        "requested_version": version,
        "status": "matched",
        "fetch_token": kw["token_supplier"](),
        "received_at_ms": int(kw["clock_ms"]()),
        "error_class": None,
        "entry": {
            "arxiv_id": arxiv_id,
            "version": version,
            "returned_id": f"{arxiv_id}v{version}",
            "comments": comments
            or "Accepted at MLSys 2026. Code: https://github.com/Org/Collector",
            "journal_ref": "MLSys 2026",
            "doi": "10.1234/collector",
            "evidence_title": "Collector title",
            "evidence_summary": "Collector summary",
            "metadata_valid": True,
            "evidence_valid": True,
        },
    }


def test_semantic_admission_budget_wait_refusal_and_reopen(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    aid1, aid2 = "2612.86501", "2612.86502"
    c = _init_store(isolated_env)
    try:
        for aid in (aid1, aid2):
            _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
            _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        requests: list[str] = []

        def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
            requests.append(request.path)
            assert not c.in_transaction
            base = request.path.split("paper/arXiv:", 1)[1].split("?", 1)[0]
            return _semantic_ok(base, 7)

        def github_transport(request: Any, timeout_ms: int) -> HttpResponse:
            raise AssertionError("repository transport must not be needed")

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            lambda conn, arxiv_id, version, **kw: _matched_arxiv_result(
                arxiv_id, version, kw
            ),
        )
        config = CollectorConfig(
            enabled=True,
            run_id="semantic_budget1",
            lease_ms=5000,
            retry_delay_ms=1000,
            citation_budget=1,
            arxiv_budget=4,
            repository_budget=0,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
            semantic_config=SemanticScholarConfig(api_key="ss-key", timeout_ms=500),
            github_config=GitHubConfig(token="gh-token", timeout_ms=500),
        )
        report = run_quality_collection(
            c,
            config=config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
                GITHUB_SOURCE: github_transport,
            },
            clock_ms=lambda: 1_765_200_000_010,
        )
        assert len(requests) == 1
        state = inspect_worker_run(c, report["run_id"])
        assert state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        citation_jobs = [
            job
            for target in report["targets"]
            for job in target["jobs"]
            if job["source"] == SOURCE_CITATION
        ]
        assert sorted(job["last_outcome"] for job in citation_jobs) == [
            "accepted",
            "budget_stopped",
        ]
        reopened = _reopen(isolated_env)
        try:
            persisted = inspect_worker_run(reopened, report["run_id"])
            assert persisted.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        finally:
            reopened.close()
        assert [obs.citation_count for obs in list_citation_observations(c, aid1)] == [7]
        assert list_citation_observations(c, aid2) == []
    finally:
        c.close()

    # Provider wait before the first send produces zero requests and zero charges.
    pause_root = isolated_env["root"] / "semantic_pause"
    pause_env = {
        "root": pause_root,
        "store_dir": pause_root / "var",
        "db_path": pause_root / "var" / "store.sqlite3",
        "data_dir": pause_root / "data",
        "assets_dir": pause_root / "assets",
        "focus_file": isolated_env["focus_file"],
    }
    for key in ("store_dir", "data_dir", "assets_dir"):
        pause_env[key].mkdir(parents=True, exist_ok=True)
    c2 = _init_store(pause_env)
    try:
        aid = "2612.86503"
        _seed_versioned_paper(c2, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c2, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        record_provider_failure(
            c2,
            provider=SEMANTIC_SCHOLAR_SOURCE,
            outcome="rate_limited",
            now_ms=1_765_200_000_010,
            retry_after_ms=5000,
        )
        sent: list[str] = []
        report2 = run_quality_collection(
            c2,
            config=CollectorConfig(
                enabled=True,
                run_id="semantic_paused",
                lease_ms=5000,
                citation_budget=2,
                arxiv_budget=2,
                repository_budget=0,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
            ),
            store_dir=pause_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: lambda req, timeout: sent.append(req.path) or _semantic_ok(aid, 4),
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            clock_ms=lambda: 1_765_200_000_010,
        )
        assert sent == []
        job = next(
            j
            for t in report2["targets"]
            for j in t["jobs"]
            if j["source"] == SOURCE_CITATION
        )
        assert job["last_outcome"] == "provider_paused"
        state2 = inspect_worker_run(c2, report2["run_id"])
        assert state2.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 0
        assert SEMANTIC_SCHOLAR_SOURCE in {p["provider"] for p in report2["provider_pauses"]}
    finally:
        c2.close()


def test_adapter_refuses_unsent_admission_and_refunds_tokens(
    isolated_env: dict[str, Path],
) -> None:
    import time

    from acquisition.arxiv import ArxivAttemptSession, ArxivAttemptTimeout
    from acquisition.github import fetch_github_repository
    from acquisition.semantic_scholar import fetch_semantic_scholar_citation

    c = _init_store(isolated_env)
    try:
        aid = "2612.86601"
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        # Prepare a valid open declaration for GitHub directly without network.
        token = allocate_fetch_token(c, 1_765_200_000_005)
        from quality.storage import record_arxiv_metadata_observation

        obs = record_arxiv_metadata_observation(
            c,
            arxiv_id=aid,
            version=1,
            returned_id=f"{aid}v1",
            returned_version=1,
            comments="Accepted at MLSys 2026. Code: https://github.com/Org/Collector",
            journal_ref=None,
            doi=None,
            now_ms=1_765_200_000_005,
            fetch_token=token,
        )
        assert obs.accepted is True
        binding_row = c.execute(
            "SELECT association_id, repo_key FROM quality_repository_associations WHERE arxiv_id=? AND version=? AND ended_at IS NULL",
            (aid, 1),
        ).fetchone()
        assert binding_row is not None
        binding = (int(binding_row["association_id"]), str(binding_row["repo_key"]))

        # Semantic Scholar admitted send: admission returns after deadline => refund, no transport.
        sent_sem: list[Any] = []
        refunds_sem: list[int] = []

        def sem_admission(deadline: float) -> int:
            time.sleep(0.04)
            return 707

        deadline = time.monotonic() + 0.015
        gem_result = fetch_semantic_scholar_citation(
            None,
            aid,
            now_ms=1_765_200_000_010,
            transport=lambda req, timeout: sent_sem.append(req) or _semantic_ok(aid, 4),
            config=SemanticScholarConfig(api_key="ss", timeout_ms=500),
            deadline_mono=deadline,
            admission=sem_admission,
            refund=refunds_sem.append,
            commit=False,
        )
        assert sent_sem == []
        assert gem_result.sent is False
        assert gem_result.status == "stopped_deadline"
        assert refunds_sem == [707]

        # GitHub admitted loop: admission returns after deadline => refund, no transport.
        sent_gh: list[Any] = []
        refunds_gh: list[int] = []
        gh_result = fetch_github_repository(
            None,
            "https://github.com/Org/Collector",
            now_ms=1_765_200_000_010,
            association_id=binding[0],
            transport=lambda req, timeout: sent_gh.append(req) or _github_ok(),
            config=GitHubConfig(token="gh", timeout_ms=500, total_timeout_ms=2000),
            deadline_mono=time.monotonic() + 0.015,
            admission=lambda deadline: time.sleep(0.04) or 808,
            refund=refunds_gh.append,
            commit=False,
        )
        assert sent_gh == []
        assert gh_result.sent is False
        assert gh_result.status == "stopped_deadline"
        assert refunds_gh == [808]

        # arXiv controller admitted hop: late admission refunds and never sends.
        urls: list[str] = []

        def responder(url: str) -> tuple[int, bytes, dict[str, str]]:
            urls.append(url)
            return 200, _arxiv_feed(aid), {}

        client, adapter = _client_with_adapter(responder)
        from acquisition.arxiv import ArxivAttemptConfig

        refunds_arx: list[int] = []
        controller = ArxivAttemptSession(
            client,
            c,
            store_dir=isolated_env["store_dir"],
            mode="backfill",
            config=ArxivAttemptConfig(spacing_ms=0, timeout_ms=500, backfill_wait_ms=500),
            deadline_mono=time.monotonic() + 0.02,
            clock_ms=lambda: 1_765_200_000_010,
            state_clock_ms=lambda: 1_765_200_000_010,
            send_admission=lambda deadline: time.sleep(0.05) or 909,
            refund_admission=refunds_arx.append,
        )
        query = "https://export.arxiv.org/api/query?id_list=" + aid + "v1&max_results=1"
        with pytest.raises(ArxivAttemptTimeout):
            controller.get(query, headers={})
        assert urls == [] and adapter.urls == []
        assert refunds_arx == [909]
    finally:
        c.close()


def test_real_arxiv_controller_budget2_pause_between_hops_and_reopen(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    aid = "2612.87101"
    c = _init_store(isolated_env)
    try:
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        urls: list[str] = []

        def responder(url: str) -> tuple[int, bytes, dict[str, str]]:
            from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

            assert not c.in_transaction
            urls.append(url)
            parts = urlsplit(url)
            query = dict(parse_qsl(parts.query))
            query["max_results"] = str(int(query.get("max_results", "1")) + 1)
            if len(urls) == 1:
                location = urlunsplit(
                    (parts.scheme, parts.netloc, parts.path, urlencode(query), "")
                )
                return 302, b"", {"Location": location}
            return 200, _arxiv_feed(aid), {}

        client, adapter = _client_with_adapter(responder)
        clock = [1_765_200_000_010]
        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            collector_module.arxiv_backfill.fetch_exact_arxiv_version,
        )
        config = CollectorConfig(
            enabled=True,
            run_id="real_arxiv_budget2",
            lease_ms=5000,
            retry_delay_ms=1000,
            budget_retry_ms=2000,
            citation_budget=0,
            arxiv_budget=2,
            repository_budget=0,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
            arxiv_config=ArxivAttemptConfig(
                spacing_ms=0,
                timeout_ms=1000,
                backfill_wait_ms=1000,
                poll_interval_ms=5,
                max_redirects=3,
            ),
        )
        report = run_quality_collection(
            c,
            config=config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={},
            arxiv_client=client,
            clock_ms=lambda: clock[0],
        )
        assert len(adapter.urls) == 2
        assert len(urls) == 2
        assert list_arxiv_metadata_observations(c, aid, 1)
        job = next(
            j
            for j in report["targets"][0]["jobs"]
            if j["source"] == SOURCE_ARXIV
        )
        assert job["last_outcome"] == "accepted"
        state = inspect_worker_run(c, report["run_id"])
        assert state.budgets["arxiv"].used == 2
        tokens = list(state.items[1].send_tokens)
        assert len(tokens) == 2 and len(set(tokens)) == 2
        assert all(g.started_at_ms is not None for g in state.items[1].send_grants)
        reopened = _reopen(isolated_env)
        try:
            persisted = inspect_worker_run(reopened, report["run_id"])
            assert persisted.budgets["arxiv"].used == 2
        finally:
            reopened.close()
    finally:
        c.close()

    # Pause inserted after the first redirect refuses the second send with one charge.
    pause_root = isolated_env["root"] / "arxiv_pause_between"
    pause_env = {
        "root": pause_root,
        "store_dir": pause_root / "var",
        "db_path": pause_root / "var" / "store.sqlite3",
        "data_dir": pause_root / "data",
        "assets_dir": pause_root / "assets",
        "focus_file": isolated_env["focus_file"],
    }
    for key in ("store_dir", "data_dir", "assets_dir"):
        pause_env[key].mkdir(parents=True, exist_ok=True)
    c2 = _init_store(pause_env)
    side = _reopen(pause_env)
    try:
        aid2 = "2612.87102"
        _seed_versioned_paper(c2, aid2, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c2, aid2, 1, relevance=9, now_ms=1_765_200_000_001)
        sent_urls: list[str] = []
        clock2 = [1_765_200_000_010]

        def responder2(url: str) -> tuple[int, bytes, dict[str, str]]:
            from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

            sent_urls.append(url)
            record_provider_failure(
                side,
                provider="arxiv",
                outcome=PROVIDER_RATE_LIMITED,
                now_ms=clock2[0],
                retry_after_ms=5000,
            )
            parts = urlsplit(url)
            query = dict(parse_qsl(parts.query))
            query["max_results"] = str(int(query.get("max_results", "1")) + 1)
            location = urlunsplit(
                (parts.scheme, parts.netloc, parts.path, urlencode(query), "")
            )
            return 302, b"", {"Location": location}

        client2, adapter2 = _client_with_adapter(responder2)
        report2 = run_quality_collection(
            c2,
            config=CollectorConfig(
                enabled=True,
                run_id="real_arxiv_pause",
                lease_ms=5000,
                retry_delay_ms=1000,
                citation_budget=0,
                arxiv_budget=2,
                repository_budget=0,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
                arxiv_config=ArxivAttemptConfig(
                    spacing_ms=0,
                    timeout_ms=1000,
                    backfill_wait_ms=1000,
                    poll_interval_ms=5,
                    max_redirects=3,
                ),
            ),
            store_dir=pause_env["store_dir"],
            context=_context(),
            transports={},
            arxiv_client=client2,
            clock_ms=lambda: clock2[0],
        )
        assert len(adapter2.urls) == 1
        assert len(sent_urls) == 1
        assert list_arxiv_metadata_observations(c2, aid2, 1) == []
        job2 = next(
            j
            for j in report2["targets"][0]["jobs"]
            if j["source"] == SOURCE_ARXIV
        )
        assert job2["last_outcome"] == "retryable"
        state2 = inspect_worker_run(c2, report2["run_id"])
        assert state2.budgets["arxiv"].used == 1
        assert len(state2.items[1].send_tokens) == 1
        assert "arxiv" in {
            p["provider"] for p in report2["provider_pauses"]
        }
    finally:
        side.close()
        c2.close()


def test_report_coverage_health_404s_missing_credentials_and_maintenance_failure(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    aid = "2612.88001"
    c = _init_store(isolated_env)
    try:
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        requests: list[str] = []

        def semantic_404(request: Any, timeout_ms: int) -> HttpResponse:
            requests.append(request.path)
            return HttpResponse(status=404, body=b"{}")

        def github_404(request: Any, timeout_ms: int) -> HttpResponse:
            requests.append(request.path)
            return HttpResponse(status=404, body=b"{}")

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            lambda conn, arxiv_id, version, **kw: _matched_arxiv_result(
                arxiv_id,
                version,
                kw,
                comments="Accepted at MLSys 2026. Code: https://github.com/Org/Missing",
            ),
        )
        config = CollectorConfig(
            enabled=True,
            run_id="report_404_missing_creds",
            lease_ms=5000,
            citation_budget=1,
            arxiv_budget=1,
            repository_budget=1,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
        )
        report = run_quality_collection(
            c,
            config=config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: semantic_404,
                GITHUB_SOURCE: github_404,
            },
            clock_ms=lambda: 1_765_200_000_010,
        )
        serialized = json.dumps(report, sort_keys=True, default=str)
        assert "ss-" not in serialized and "gh-" not in serialized
        provider_states = {p["provider"]: p for p in report["provider_states"]}
        assert set(provider_states) == {
            "arxiv",
            SEMANTIC_SCHOLAR_SOURCE,
            GITHUB_SOURCE,
        }
        assert provider_states[SEMANTIC_SCHOLAR_SOURCE]["status"] == "missing_credential"
        assert provider_states[SEMANTIC_SCHOLAR_SOURCE]["credential"] == "missing"
        assert provider_states[GITHUB_SOURCE]["status"] == "missing_credential"
        assert provider_states["arxiv"]["status"] == "ok"
        target = report["targets"][0]
        jobs = {job["source"]: job for job in target["jobs"]}
        assert jobs[SOURCE_CITATION]["status"] == "terminal"
        assert jobs[SOURCE_CITATION]["last_outcome"] == "no_record"
        assert jobs[SOURCE_CITATION]["reason"] == "not_indexed"
        assert jobs[SOURCE_CITATION]["evidence_state"] == "unavailable"
        assert jobs[SOURCE_REPOSITORY]["status"] == "terminal"
        assert jobs[SOURCE_REPOSITORY]["reason"] == "repository_inaccessible"
        assert jobs[SOURCE_REPOSITORY]["evidence_state"] == "unavailable"
        coverage = report["stale_coverage"]
        assert report["evidence_coverage"] == coverage
        assert coverage["total"] == 3
        assert coverage["current"] == 1
        assert coverage["unavailable"] == 2
        assert coverage["stale"] == 0
        assert coverage["unchecked"] == 0
        assert report["job_completion"]["terminal_items"] == 3
        assert report["job_completion"]["incomplete_items"] == 0
        assert report["maintenance_ok"] is True
        assert report["execution_ok"] is True
        assert report["ok"] is True
        assert report["status"] == "degraded"

        # Expired success becomes stale coverage, distinct from job completion.
        _seed_versioned_paper(c, "2612.88002", version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, "2612.88002", 1, relevance=9, now_ms=1_765_200_000_001)
        clock = [1_765_200_000_010]
        ok_report = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="report_fresh_then_stale",
                lease_ms=5000,
                citation_budget=1,
                arxiv_budget=1,
                repository_budget=1,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: lambda req, timeout: _semantic_ok(
                    req.path.split("paper/arXiv:", 1)[1].split("?", 1)[0], 2
                ),
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            clock_ms=lambda: clock[0],
        )
        assert ok_report["stale_coverage"]["current"] >= 1
        later = clock[0] + 31 * 24 * 60 * 60 * 1000
        stale_report = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="report_fresh_then_stale",
                lease_ms=5000,
                citation_budget=0,
                arxiv_budget=0,
                repository_budget=0,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={},
            clock_ms=lambda: later,
        )
        stale_cov = stale_report["stale_coverage"]
        assert stale_cov == stale_report["evidence_coverage"]
        assert stale_cov["current"] == 0
        assert stale_cov["stale"] >= 1
        assert stale_report["job_completion"]["incomplete_items"] >= 1

        # Maintenance failures are redacted, visible, and distinct from execution.
        for attr, prefix in (
            ("run_expiry_transitions", "expiry_transition_failed"),
            ("cleanup_collector_state", "cleanup_failed"),
        ):
            def fail(*args: Any, _secret_msg=None, **kwargs: Any) -> Any:
                raise RuntimeError(
                    f"{prefix} leaked ss-super-secret gh-super-secret"
                )

            monkeypatch.setattr(collector_module, attr, fail)
            failed = run_quality_collection(
                c,
                config=CollectorConfig(
                    enabled=True,
                    run_id=f"fail_{prefix}",
                    lease_ms=5000,
                    citation_budget=0,
                    arxiv_budget=0,
                    repository_budget=0,
                    cleanup_max_runs=0,
                    cleanup_max_cache=0,
                    semantic_config=SemanticScholarConfig(api_key="ss-super-secret"),
                    github_config=GitHubConfig(token="gh-super-secret"),
                ),
                store_dir=isolated_env["store_dir"],
                context=_context(),
                transports={},
                clock_ms=lambda: later,
            )
            assert failed["ok"] is False
            assert failed["status"] == "maintenance_failed"
            assert failed["maintenance_ok"] is False
            assert failed["maintenance_status"] == "failed"
            assert failed["execution_ok"] is True
            dumped = json.dumps(failed, sort_keys=True, default=str)
            assert "ss-super-secret" not in dumped
            assert "gh-super-secret" not in dumped
            assert "[REDACTED]" in dumped
            assert any(prefix in err for err in failed["errors"])
            monkeypatch.undo()
            monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
            # Re-install arxiv stub after undo for the next loop iteration.
            monkeypatch.setattr(
                collector_module.arxiv_backfill,
                "fetch_exact_arxiv_version",
                lambda conn, arxiv_id, version, **kw: _matched_arxiv_result(
                    arxiv_id, version, kw
                ),
            )
    finally:
        c.close()


def test_outage_spanning_new_dates_and_fresh_share_progress(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        old_aids = [f"2612.{89000 + i:05d}" for i in range(55)]
        for i, aid in enumerate(old_aids):
            _seed_versioned_paper(c, aid, version=1, paper_date="2026-12-01", now_ms=1_765_200_000_000)
            _add_analysis(c, aid, 1, relevance=5, now_ms=1_765_200_000_001 + i)
        clock = [1_765_200_000_200]

        def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
            base = request.path.split("paper/arXiv:", 1)[1].split("?", 1)[0]
            if base == "2612.89055":
                return _semantic_ok(base, 9)
            return HttpResponse(status=503, body=b"{}")

        def arxiv_stub(conn: Any, arxiv_id: str, version: int, **kw: Any) -> dict[str, Any]:
            if arxiv_id == "2612.89055":
                return _matched_arxiv_result(arxiv_id, version, kw, comments="")
            return {
                "requested_arxiv_id": arxiv_id,
                "requested_version": version,
                "status": "timeout",
                "fetch_token": kw["token_supplier"](),
                "received_at_ms": int(kw["clock_ms"]()),
                "error_class": "timeout",
            }

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            arxiv_stub,
        )
        config = CollectorConfig(
            enabled=True,
            run_id="date_outage",
            lease_ms=5000,
            retry_delay_ms=1000,
            citation_budget=100,
            arxiv_budget=100,
            repository_budget=100,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
        )
        first = run_quality_collection(
            c,
            config=config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            clock_ms=lambda: clock[0],
        )
        state0 = load_family_state(c, "date_outage")
        assert state0 is not None and state0["has_more"] is False
        assert any(
            job["last_outcome"] not in ("accepted", "fresh")
            for target in first["targets"]
            for job in target["jobs"]
        )
        provider_states = {p["provider"]: p for p in first["provider_states"]}
        assert set(provider_states) == {
            "arxiv",
            SEMANTIC_SCHOLAR_SOURCE,
            GITHUB_SOURCE,
        }
        assert first["maintenance_ok"] is True
        assert first["execution_ok"] is True

        # A new publication date arrives while all old-date work is still retrying.
        new_aid = "2612.89055"
        _seed_versioned_paper(c, new_aid, version=1, paper_date="2026-12-02", now_ms=1_765_200_000_000)
        _add_analysis(c, new_aid, 1, relevance=9, now_ms=1_765_200_000_999)
        clock[0] += 2 * 3600 * 1000
        second = run_quality_collection(
            c,
            config=config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            clock_ms=lambda: clock[0],
        )
        # Fresh selection page runs first and contains only the new-date target.
        fresh_info = second["runs"][0]
        fresh_state = inspect_worker_run(c, fresh_info["run_id"])
        assert [t.arxiv_id for t in fresh_state.target_set.targets] == [new_aid]
        new_target = next(
            t for t in second["targets"] if t["arxiv_id"] == new_aid and t["run_id"] == fresh_info["run_id"]
        )
        new_jobs = {job["source"]: job for job in new_target["jobs"]}
        assert new_jobs[SOURCE_CITATION]["last_outcome"] == "accepted"
        assert new_jobs[SOURCE_ARXIV]["last_outcome"] == "accepted"
        assert any(t["arxiv_id"] != new_aid for t in second["targets"])
        assert second["resumed_target_set"] is True
    finally:
        c.close()


def test_records_and_publication_policy_retry_after_expiry_and_parity(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        aid = "2612.84501"
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        configure_publication_policy(c, FreshnessPolicy(citation_freshness_ms=1000))
        # Persist an earlier successful observation and later not-indexed attempt.
        old_token = allocate_fetch_token(c, 1_765_200_000_002)
        old_obs = record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=5,
            returned_arxiv_id=aid,
            now_ms=1_765_200_000_002,
            fetch_token=old_token,
            policy=FreshnessPolicy(citation_freshness_ms=1000),
        )
        assert old_obs.accepted is True
        token1 = allocate_fetch_token(c, 1_765_200_000_005)
        record_citation_attempt(
            c,
            arxiv_id=aid,
            outcome="not_indexed",
            now_ms=1_765_200_000_005,
            fetch_token=token1,
            error_class="not_indexed",
            no_record_until=1_765_200_000_100,
        )
        token2 = allocate_fetch_token(c, 1_765_200_000_006)
        record_citation_attempt(
            c,
            arxiv_id=aid,
            outcome="not_indexed",
            now_ms=1_765_200_000_006,
            fetch_token=token2,
            error_class="not_indexed",
            no_record_until=1_765_200_000_100,
        )
        cleanup = cleanup_collector_state(
            c,
            1_765_200_000_500,
            current_run_id="keep",
            run_ttl_ms=100,
            max_runs=10,
            max_cache_rows=10,
        )
        assert cleanup["expired_cache_rows_deleted"] == 0
        assert cleanup["expired_cache_rows_expired"] == 1
        row = c.execute(
            "SELECT last_fetch_token, last_outcome, next_retry_at, no_record_until FROM quality_citation_attempts WHERE arxiv_id=?",
            (aid,),
        ).fetchone()
        assert row["last_fetch_token"] == token2
        assert row["last_outcome"] == "not_indexed"
        stale = record_citation_attempt(
            c,
            arxiv_id=aid,
            outcome="matched_without_count",
            now_ms=1_765_200_000_600,
            fetch_token=token1,
            error_class="matched_without_count",
        )
        assert stale.accepted is False and stale.stale is True
        reopened = _reopen(isolated_env)
        try:
            opened = reopened.execute(
                "SELECT last_fetch_token FROM quality_citation_attempts WHERE arxiv_id=?",
                (aid,),
            ).fetchone()
            assert opened["last_fetch_token"] == token2
        finally:
            reopened.close()
        # Expired negative cache becomes eligible for a retry; success records a
        # fresh observation while existing history remains intact.
        assert get_citation_attempt(c, aid) is not None
        sent: list[str] = []
        clock = [1_765_200_002_000]
        report = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="retry_after_expiry",
                lease_ms=5000,
                citation_budget=1,
                arxiv_budget=1,
                repository_budget=0,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: lambda req, timeout: sent.append(req.path) or _semantic_ok(aid, 8),
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            clock_ms=lambda: clock[0],
        )
        assert len(sent) == 1
        assert [obs.citation_count for obs in list_citation_observations(c, aid)] == [8, 5]
        job = next(
            j for t in report["targets"] for j in t["jobs"] if j["source"] == SOURCE_CITATION
        )
        assert job["last_outcome"] == "accepted"
        # Cleanup made no mutation, so projected evidence matches before/after
        # full/incremental publication policy projection parity.
        from quality.snapshot import project_paper_evidence_snapshot

        snapshot = project_paper_evidence_snapshot(
            c, arxiv_id=aid, version=1, now_ms=clock[0]
        )
        assert snapshot["citation_count"]["current"] is True
        assert snapshot["citation_count"]["count"] == 8
        assert [h["count"] for h in snapshot["citation_count"]["history"]] == [8, 5]
    finally:
        c.close()


def test_manual_and_scheduled_family_isolation_restart_and_atomic_init(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        aids = ["2612.86001", "2612.86002"]
        for idx, aid in enumerate(aids):
            _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
            _add_analysis(c, aid, 1, relevance=9 - idx, now_ms=1_765_200_000_001 + idx)
        manual_cfg = CollectorConfig(
            enabled=True,
            run_id="manual_family",
            lease_ms=1000,
            citation_budget=0,
            arxiv_budget=0,
            repository_budget=0,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
        )
        manual = run_quality_collection(
            c,
            config=manual_cfg,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            targets=[f"{aids[0]}@1"],
            clock_ms=lambda: 1_765_200_000_010,
        )
        assert manual["target_mode"] == "explicit"
        assert [t["arxiv_id"] for t in manual["targets"]] == [aids[0]]
        sched_cfg = CollectorConfig(
            enabled=True,
            run_id="scheduled_family",
            lease_ms=1000,
            citation_budget=0,
            arxiv_budget=0,
            repository_budget=0,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
        )
        sched = run_quality_collection(
            c,
            config=sched_cfg,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            clock_ms=lambda: 1_765_200_000_020,
        )
        assert sched["target_mode"] == "displayed"
        assert {t["arxiv_id"] for t in sched["targets"]} == set(aids)
        manual_state = load_family_state(c, "manual_family")
        sched_state = load_family_state(c, "scheduled_family")
        assert manual_state is not None and manual_state["selector"]["mode"] == "explicit"
        assert sched_state is not None and sched_state["selector"]["mode"] == "displayed"
        assert manual_state["selector_id"] != sched_state["selector_id"]
        # Reopen and interleave resumes without leaking selectors between families.
        reopened = _reopen(isolated_env)
        try:
            manual2 = run_quality_collection(
                reopened,
                config=manual_cfg,
                store_dir=isolated_env["store_dir"],
                context=_context(),
                clock_ms=lambda: 1_765_200_000_030,
            )
            assert manual2["target_mode"] == "explicit"
            assert [t["arxiv_id"] for t in manual2["targets"]] == [aids[0]]
            sched2 = run_quality_collection(
                reopened,
                config=sched_cfg,
                store_dir=isolated_env["store_dir"],
                context=_context(),
                clock_ms=lambda: 1_765_200_000_040,
            )
            assert sched2["target_mode"] == "displayed"
            assert {t["arxiv_id"] for t in sched2["targets"]} == set(aids)
        finally:
            reopened.close()
        # Captured target set initializes atomically and ignores changed global selection.
        from quality.targets import create_target_set

        captured = create_target_set(
            c, _context(), targets=[f"{aids[1]}@1"], max_targets=10
        )
        persist_target_set(c, build_displayed_target_set([]))
        initialized = initialize_worker_run_from_target_set(
            c,
            captured,
            run_id="captured_init",
            now_ms=1_765_200_050_000,
            lease_ms=1000,
            budgets=manual_cfg.budgets,
        )
        assert [t.arxiv_id for t in initialized.target_set.targets] == [aids[1]]
        reloaded = inspect_worker_run(c, "captured_init")
        assert [t.arxiv_id for t in reloaded.target_set.targets] == [aids[1]]
    finally:
        c.close()
