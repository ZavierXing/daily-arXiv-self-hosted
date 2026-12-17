"""Round 22 collector budget, selector atomicity, deadline, and reporting regressions."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest

import quality.collector as collector_module
from acquisition.arxiv import ArxivAttemptConfig
from acquisition.github import GitHubConfig
from acquisition.semantic_scholar import (
    SemanticScholarConfig,
    fetch_semantic_scholar_citation,
)
from acquisition.transport import HttpResponse
from quality.collector import (
    CollectorConfig,
    _CollectorSendGate,
    run_quality_collection,
)
from quality.collector_report import provider_snapshot
from quality.collector_schedule import load_family_state
from quality.eligibility import DEFAULT_FRESHNESS_POLICY
from quality.models import (
    GITHUB_SOURCE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import get_provider_state
from quality.targets import load_target_set
from quality.worker import SOURCE_ARXIV, SOURCE_CITATION, SOURCE_REPOSITORY, inspect_worker_run
from quality.worker_state import WORKER_NAMESPACE, WORK_STATUS_TERMINAL
from tests.test_arxiv_attempts import _client_with_adapter
from tests.test_round21_collector import (
    _github_ok,
    _matched_arxiv_result,
    _reopen,
    _semantic_ok,
)
from tests.test_worker import (
    _add_analysis,
    _context,
    _init_store,
    _seed_versioned_paper,
)


def _make_env(root: Path, name: str, focus_file: Path) -> dict[str, Path]:
    base = root / name
    env = {
        "root": base,
        "store_dir": base / "var",
        "db_path": base / "var" / "store.sqlite3",
        "data_dir": base / "data",
        "assets_dir": base / "assets",
        "focus_file": focus_file,
    }
    for key in ("store_dir", "data_dir", "assets_dir"):
        env[key].mkdir(parents=True, exist_ok=True)
    return env


def _base_config(run_id: str, *, citation: int = 2, arxiv: int = 20, repo: int = 20) -> CollectorConfig:
    return CollectorConfig(
        enabled=True,
        run_id=run_id,
        lease_ms=5000,
        retry_delay_ms=1000,
        budget_retry_ms=1000,
        citation_budget=citation,
        arxiv_budget=arxiv,
        repository_budget=repo,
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


def test_pass_wide_provider_budget_ceiling_across_fresh_and_successor_runs(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    for budget in (1, 2):
        env = _make_env(isolated_env["root"], f"pass_budget_{budget}", isolated_env["focus_file"])
        c = _init_store(env)
        try:
            old_ids = [f"2612.{92000 + budget * 100 + i:05d}" for i in range(budget + 1)]
            for aid in old_ids:
                _seed_versioned_paper(
                    c, aid, version=1, paper_date="2026-12-01", now_ms=1_765_200_000_000
                )
                _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
            requests: list[str] = []

            def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
                requests.append(request.path)
                base = request.path.split("paper/arXiv:", 1)[1].split("?", 1)[0]
                return _semantic_ok(base, 3)

            def github_transport(request: Any, timeout_ms: int) -> HttpResponse:
                raise AssertionError("repository transport should not be called")

            monkeypatch.setattr(
                collector_module.arxiv_backfill,
                "fetch_exact_arxiv_version",
                lambda conn, arxiv_id, version, **kw: _matched_arxiv_result(
                    arxiv_id, version, kw, comments="Accepted at MLSys 2026."
                ),
            )
            config = _base_config(f"pass_budget_{budget}", citation=budget)
            clock = [1_765_200_000_010]
            first = run_quality_collection(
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
            assert len(requests) == budget
            assert first["backlog"]["budgets"][SEMANTIC_SCHOLAR_SOURCE] == {
                "limit": budget,
                "used": budget,
                "remaining": 0,
            }

            new_ids = [f"2612.{93000 + budget * 100 + i:05d}" for i in range(budget)]
            for aid in new_ids:
                _seed_versioned_paper(
                    c, aid, version=1, paper_date="2026-12-02", now_ms=1_765_200_000_000
                )
                _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_002)
            requests.clear()
            clock[0] += 2 * 3600 * 1000
            second = run_quality_collection(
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
            # Fresh and successor runs together may make at most one pass budget of
            # actual provider sends and report the pass budget without multiplying.
            assert len(requests) == budget
            pass_budget = second["backlog"]["budgets"][SEMANTIC_SCHOLAR_SOURCE]
            assert pass_budget["limit"] == budget
            assert pass_budget["used"] <= budget
            assert pass_budget["used"] == budget
            assert pass_budget["remaining"] == 0
            assert len(second["runs"]) >= 2
            fresh_state = inspect_worker_run(c, second["runs"][0]["run_id"])
            assert fresh_state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == budget
        finally:
            c.close()


def test_date_selector_does_not_pin_future_default_scheduled_runs(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    env = _make_env(isolated_env["root"], "date_reset", isolated_env["focus_file"])
    c = _init_store(env)
    try:
        aid1, aid2 = "2612.94001", "2612.94002"
        _seed_versioned_paper(c, aid1, version=1, paper_date="2026-12-01", now_ms=1_765_200_000_000)
        _add_analysis(c, aid1, 1, relevance=9, now_ms=1_765_200_000_001)
        _seed_versioned_paper(c, aid2, version=1, paper_date="2026-12-02", now_ms=1_765_200_000_000)
        _add_analysis(c, aid2, 1, relevance=8, now_ms=1_765_200_000_002)
        sent: list[str] = []

        def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
            sent.append(request.path)
            base = request.path.split("paper/arXiv:", 1)[1].split("?", 1)[0]
            return _semantic_ok(base, 2)

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            lambda conn, arxiv_id, version, **kw: _matched_arxiv_result(
                arxiv_id, version, kw, comments="Accepted at MLSys 2026."
            ),
        )
        config = _base_config("dated_family", citation=4)
        clock = [1_765_200_000_010]
        dated = run_quality_collection(
            c,
            config=config,
            store_dir=env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            paper_date="2026-12-01",
            clock_ms=lambda: clock[0],
        )
        assert dated["selector"]["paper_date"] == "2026-12-01"
        assert {t["arxiv_id"] for t in dated["targets"]} == {aid1}
        clock[0] += 60_000
        default = run_quality_collection(
            c,
            config=config,
            store_dir=env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            clock_ms=lambda: clock[0],
        )
        assert default["selector"]["paper_date"] is None
        assert {t["arxiv_id"] for t in default["targets"]} == {aid1, aid2}
        family_state = load_family_state(c, "dated_family")
        assert family_state is not None
        assert family_state["selector"]["paper_date"] is None
    finally:
        c.close()


def test_selection_cursor_run_init_and_family_binding_are_atomic_on_failure(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    # Failure during fresh run initialization leaves no cursor, target set, run, or family.
    env = _make_env(isolated_env["root"], "atomic_init", isolated_env["focus_file"])
    c = _init_store(env)
    try:
        aids = ["2612.95001", "2612.95002", "2612.95003"]
        for aid in aids:
            _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
            _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        config = _base_config("atomic_init", citation=0, arxiv=0, repo=0)
        with monkeypatch.context() as mp:
            def fail_init(*args: Any, **kwargs: Any) -> Any:
                raise RuntimeError("injected initialize failure")

            mp.setattr(collector_module, "initialize_worker_run_from_target_set", fail_init)
            with pytest.raises(RuntimeError, match="injected initialize failure"):
                run_quality_collection(
                    c,
                    config=config,
                    store_dir=env["store_dir"],
                    context=_context(),
                    clock_ms=lambda: 1_765_200_000_010,
                )
        assert load_family_state(c, "atomic_init") is None
        assert load_target_set(c) is None
        assert c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE key LIKE ?",
            (f"{WORKER_NAMESPACE}:run:%",),
        ).fetchone()[0] == 0
        ok = run_quality_collection(
            c,
            config=config,
            store_dir=env["store_dir"],
            context=_context(),
            clock_ms=lambda: 1_765_200_000_020,
        )
        assert {t["arxiv_id"] for t in ok["targets"]} == set(aids)
        assert load_family_state(c, "atomic_init") is not None
    finally:
        c.close()

    # Failure recording run-family binding rolls back the initialized run and selection.
    env2 = _make_env(isolated_env["root"], "atomic_family", isolated_env["focus_file"])
    c2 = _init_store(env2)
    try:
        for aid in ("2612.95101", "2612.95102"):
            _seed_versioned_paper(c2, aid, version=1, now_ms=1_765_200_000_000)
            _add_analysis(c2, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        config2 = _base_config("atomic_family", citation=0, arxiv=0, repo=0)
        with monkeypatch.context() as mp:
            def fail_family(*args: Any, **kwargs: Any) -> None:
                raise RuntimeError("injected family failure")

            mp.setattr(collector_module, "record_run_family", fail_family)
            with pytest.raises(RuntimeError, match="injected family failure"):
                run_quality_collection(
                    c2,
                    config=config2,
                    store_dir=env2["store_dir"],
                    context=_context(),
                    clock_ms=lambda: 1_765_200_000_010,
                )
        assert load_family_state(c2, "atomic_family") is None
        assert load_target_set(c2) is None
        assert c2.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE key LIKE ?",
            (f"{WORKER_NAMESPACE}:run:%",),
        ).fetchone()[0] == 0
        ok2 = run_quality_collection(
            c2,
            config=config2,
            store_dir=env2["store_dir"],
            context=_context(),
            clock_ms=lambda: 1_765_200_000_020,
        )
        assert len(ok2["targets"]) == 2
    finally:
        c2.close()

    # With >200 records, a failed second page initialization rolls back its
    # advanced cursor so retry selects the remaining record without a gap.
    env3 = _make_env(isolated_env["root"], "atomic_cursor", isolated_env["focus_file"])
    c3 = _init_store(env3)
    try:
        all_ids = [f"2612.{96000 + i:05d}" for i in range(201)]
        for aid in all_ids:
            _seed_versioned_paper(c3, aid, version=1, now_ms=1_765_200_000_000)
            _add_analysis(c3, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        config3 = _base_config("atomic_cursor", citation=0, arxiv=0, repo=0)
        first = run_quality_collection(
            c3,
            config=config3,
            store_dir=env3["store_dir"],
            context=_context(),
            clock_ms=lambda: 1_765_200_000_010,
        )
        first_state = inspect_worker_run(c3, first["runs"][0]["run_id"])
        first_ids = [t.arxiv_id for t in first_state.target_set.targets]
        assert len(first_ids) == 200
        saved_family = load_family_state(c3, "atomic_cursor")
        assert saved_family is not None and saved_family["has_more"] is True
        saved_target = load_target_set(c3)
        assert saved_target is not None and len(saved_target.targets) == 200
        run_meta_count = c3.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE key LIKE ? AND key LIKE '%:meta'",
            (f"{WORKER_NAMESPACE}:run:%",),
        ).fetchone()[0]
        with monkeypatch.context() as mp:
            def fail_init2(*args: Any, **kwargs: Any) -> Any:
                raise RuntimeError("injected page init failure")

            mp.setattr(collector_module, "initialize_worker_run_from_target_set", fail_init2)
            with pytest.raises(RuntimeError, match="injected page init failure"):
                run_quality_collection(
                    c3,
                    config=config3,
                    store_dir=env3["store_dir"],
                    context=_context(),
                    clock_ms=lambda: 1_765_200_000_020,
                )
        assert load_family_state(c3, "atomic_cursor") == saved_family
        reloaded_target = load_target_set(c3)
        assert reloaded_target is not None
        assert [t.arxiv_id for t in reloaded_target.targets] == first_ids
        assert c3.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE key LIKE ? AND key LIKE '%:meta'",
            (f"{WORKER_NAMESPACE}:run:%",),
        ).fetchone()[0] == run_meta_count
        retried = run_quality_collection(
            c3,
            config=config3,
            store_dir=env3["store_dir"],
            context=_context(),
            clock_ms=lambda: 1_765_200_000_030,
        )
        fresh_state = inspect_worker_run(c3, retried["runs"][0]["run_id"])
        fresh_ids = [t.arxiv_id for t in fresh_state.target_set.targets]
        assert fresh_ids == [all_ids[200]]
        assert len(set(first_ids) | set(fresh_ids)) == 201
    finally:
        c3.close()


def test_semantic_admitted_timeout_and_gate_refund_retain_correct_deadline_and_token() -> None:
    sample_calls: list[int] = []
    refunds: list[int] = []

    def slow_admission(deadline: float) -> int:
        time.sleep(0.12)
        return 707

    res = fetch_semantic_scholar_citation(
        None,
        "2612.97001",
        now_ms=1_765_200_000_010,
        transport=lambda req, timeout_ms: sample_calls.append(timeout_ms) or _semantic_ok("2612.97001", 4),
        config=SemanticScholarConfig(api_key="ss", timeout_ms=500),
        admission=slow_admission,
        refund=refunds.append,
        commit=False,
    )
    assert res.sent is True and res.status == "dispatched"
    assert len(sample_calls) == 1
    assert 100 <= sample_calls[0] <= 430
    assert refunds == []

    expired_calls: list[int] = []
    expired_refunds: list[int] = []

    def late_admission(deadline: float) -> int:
        time.sleep(0.08)
        return 808

    expired = fetch_semantic_scholar_citation(
        None,
        "2612.97002",
        now_ms=1_765_200_000_010,
        transport=lambda req, timeout_ms: expired_calls.append(timeout_ms) or _semantic_ok("2612.97002", 4),
        config=SemanticScholarConfig(api_key="ss", timeout_ms=50),
        admission=late_admission,
        refund=expired_refunds.append,
        commit=False,
    )
    assert expired.sent is False and expired.status == "stopped_deadline"
    assert expired_calls == []
    assert expired_refunds == [808]

    class FakeCtx:
        def __init__(self) -> None:
            self.next_token = 1
            self.live: list[int] = []

        def admit_send(self, **kwargs: Any) -> dict[str, Any]:
            token = self.next_token
            self.next_token += 1
            self.live.append(token)
            return {"allowed": True, "token": token}

        def refund_attempt(self, token: int) -> bool:
            if token in self.live:
                self.live.remove(token)
                return True
            return False

    ctx = FakeCtx()
    gate = _CollectorSendGate(ctx, GITHUB_SOURCE)
    first = gate.admit()
    second = gate.admit()
    assert gate.last_token == second and gate.tokens == [first, second]
    assert gate.refund(second) is True
    assert gate.tokens == [first]
    assert gate.last_token == first
    assert ctx.live == [first]


def test_arxiv_429_retry_after_pauses_provider_and_no_declared_repo_bucket(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    env = _make_env(isolated_env["root"], "arxiv_429", isolated_env["focus_file"])
    c = _init_store(env)
    try:
        aid = "2612.98001"
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        clock = [1_765_200_000_010]
        client, adapter = _client_with_adapter(
            lambda url: (429, b"", {"Retry-After": "30"})
        )
        config = _base_config("arxiv_429", citation=0, arxiv=2, repo=0)
        report = run_quality_collection(
            c,
            config=config,
            store_dir=env["store_dir"],
            context=_context(),
            transports={},
            arxiv_client=client,
            clock_ms=lambda: clock[0],
        )
        assert len(adapter.urls) == 1
        arxiv_job = next(
            j
            for t in report["targets"]
            for j in t["jobs"]
            if j["source"] == SOURCE_ARXIV
        )
        assert arxiv_job["last_outcome"] == "provider_paused"
        assert arxiv_job["error_class"] == "rate_limited"
        states = {p["provider"]: p for p in report["provider_states"]}
        assert states["arxiv"]["status"] == "paused"
        assert states["arxiv"]["paused_until"] == clock[0] + 30_000
        assert "arxiv" in {p["provider"] for p in report["provider_pauses"]}
        assert "arxiv" in {w["provider"] for w in report["waits"]}
        state = inspect_worker_run(c, report["run_id"])
        assert state.budgets["arxiv"].used == 1
        provider = get_provider_state(c, "arxiv")
        assert provider is not None and provider.health == "paused"
        assert provider.paused_until == clock[0] + 30_000

        # A cooldown-honoring second run at the same clock sends nothing/charges nothing.
        client2, adapter2 = _client_with_adapter(lambda url: (200, b"", {}))
        clock2 = [clock[0]]
        second = run_quality_collection(
            c,
            config=_base_config("arxiv_429_cooldown", citation=0, arxiv=1, repo=0),
            store_dir=env["store_dir"],
            context=_context(),
            transports={},
            arxiv_client=client2,
            clock_ms=lambda: clock2[0],
        )
        assert adapter2.urls == []
        assert inspect_worker_run(c, second["run_id"]).budgets["arxiv"].used == 0

        # Expired pause no longer reports active paused status or provider_pauses entry.
        later = clock[0] + 40_000
        snapshot = provider_snapshot(c, config, later)
        later_states = {p["provider"]: p for p in snapshot["providers"]}
        assert later_states["arxiv"]["status"] == "degraded"
        assert later_states["arxiv"]["health"] == "degraded"
        assert "arxiv" not in {p["provider"] for p in snapshot["pauses"]}
        assert "arxiv" not in {w["provider"] for w in snapshot["waits"]}
    finally:
        c.close()

    # no_declared_repository is an unavailable repository coverage state, not unchecked.
    env2 = _make_env(isolated_env["root"], "no_declared_repo", isolated_env["focus_file"])
    c2 = _init_store(env2)
    try:
        aid2 = "2612.98101"
        _seed_versioned_paper(c2, aid2, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c2, aid2, 1, relevance=9, now_ms=1_765_200_000_001)
        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            lambda conn, arxiv_id, version, **kw: _matched_arxiv_result(
                arxiv_id, version, kw, comments="Accepted at MLSys 2026."
            ),
        )
        report2 = run_quality_collection(
            c2,
            config=_base_config("no_declared_repo", citation=1, arxiv=1, repo=1),
            store_dir=env2["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: lambda req, timeout: _semantic_ok(aid2, 2),
                GITHUB_SOURCE: lambda req, timeout: _github_ok(),
            },
            clock_ms=lambda: 1_765_200_000_010,
        )
        repo_counts = report2["stale_coverage"]["by_source"]["repository"]
        assert repo_counts["unavailable"] == 1
        assert repo_counts["unchecked"] == 0
        evidence = report2["targets"][0]["evidence"]["repository"]
        assert evidence["state"] == "unavailable"
        assert evidence["reason"] == "no_declared_repository"
        jobs = {j["source"]: j for j in report2["targets"][0]["jobs"]}
        assert jobs[SOURCE_REPOSITORY]["reason"] == "no_declared_repository"
        assert jobs[SOURCE_CITATION]["last_outcome"] == "accepted"
        assert jobs[SOURCE_ARXIV]["last_outcome"] == "accepted"
    finally:
        c2.close()

def test_arxiv_http_500_without_retry_after_uses_policy_transient_retry(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    env = _make_env(isolated_env["root"], "arxiv_500_no_retry", isolated_env["focus_file"])
    c = _init_store(env)
    try:
        aid = "2612.99001"
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        clock = [1_765_200_000_010]
        client, adapter = _client_with_adapter(lambda url: (500, b"server error", {}))
        config = _base_config("arxiv_500_no_retry", citation=0, arxiv=3, repo=0)
        report = run_quality_collection(
            c,
            config=config,
            store_dir=env["store_dir"],
            context=_context(),
            transports={},
            arxiv_client=client,
            clock_ms=lambda: clock[0],
        )
        assert len(adapter.urls) == 1
        provider = get_provider_state(c, "arxiv")
        expected_retry = clock[0] + DEFAULT_FRESHNESS_POLICY.transient_retry_ms
        assert provider is not None
        assert provider.health == "degraded"
        assert provider.retry_at == expected_retry
        assert provider.retry_at > clock[0]
        states = {p["provider"]: p for p in report["provider_states"]}
        assert states["arxiv"]["status"] == "degraded"
        assert report["provider_health"]["arxiv"] == "degraded"
        arxiv_job = next(
            j
            for t in report["targets"]
            for j in t["jobs"]
            if j["source"] == SOURCE_ARXIV
        )
        assert arxiv_job["next_retry_at"] is not None
        assert arxiv_job["next_retry_at"] > clock[0]
        state = inspect_worker_run(c, report["run_id"])
        arxiv_item = next(item for item in state.items if item.source == SOURCE_ARXIV)
        assert arxiv_item.next_retry_at is not None
        assert arxiv_item.next_retry_at > clock[0]
        assert state.budgets["arxiv"].used == 1
    finally:
        c.close()


def test_arxiv_429_retry_after_zero_pauses_provider_without_tight_loop(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    env = _make_env(isolated_env["root"], "arxiv_429_zero", isolated_env["focus_file"])
    c = _init_store(env)
    try:
        aid = "2612.99101"
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        clock = [1_765_200_000_010]
        client, adapter = _client_with_adapter(
            lambda url: (429, b"", {"Retry-After": "0"})
        )
        config = _base_config("arxiv_429_zero", citation=0, arxiv=3, repo=0)
        report = run_quality_collection(
            c,
            config=config,
            store_dir=env["store_dir"],
            context=_context(),
            transports={},
            arxiv_client=client,
            clock_ms=lambda: clock[0],
        )
        assert len(adapter.urls) == 1
        expected_pause = clock[0] + int(config.arxiv_config.cooldown_429_ms)
        assert expected_pause > clock[0]
        state = inspect_worker_run(c, report["run_id"])
        assert state.budgets["arxiv"].used == 1
        provider = get_provider_state(c, "arxiv")
        assert provider is not None
        assert provider.health == "paused"
        assert provider.paused_until == expected_pause
        states = {p["provider"]: p for p in report["provider_states"]}
        assert states["arxiv"]["status"] == "paused"
        assert states["arxiv"]["paused_until"] == expected_pause
        assert "arxiv" in {p["provider"] for p in report["provider_pauses"]}
        assert "arxiv" in {w["provider"] for w in report["waits"]}
        arxiv_job = next(
            j
            for t in report["targets"]
            for j in t["jobs"]
            if j["source"] == SOURCE_ARXIV
        )
        assert arxiv_job["next_retry_at"] is not None
        assert arxiv_job["next_retry_at"] > clock[0]
    finally:
        c.close()


def test_semantic_429_retry_after_zero_pauses_provider_without_tight_loop(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    env = _make_env(isolated_env["root"], "semantic_429_zero", isolated_env["focus_file"])
    c = _init_store(env)
    try:
        aid = "2612.99201"
        _seed_versioned_paper(c, aid, version=1, now_ms=1_765_200_000_000)
        _add_analysis(c, aid, 1, relevance=9, now_ms=1_765_200_000_001)
        clock = [1_765_200_000_010]
        requests: list[str] = []

        def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
            requests.append(request.path)
            return HttpResponse(
                status=429, headers={"Retry-After": "0"}, body=b"{}"
            )

        config = _base_config("semantic_429_zero", citation=3, arxiv=0, repo=0)
        report = run_quality_collection(
            c,
            config=config,
            store_dir=env["store_dir"],
            context=_context(),
            transports={SEMANTIC_SCHOLAR_SOURCE: semantic_transport},
            clock_ms=lambda: clock[0],
        )
        assert len(requests) == 1
        expected_pause = clock[0] + int(
            DEFAULT_FRESHNESS_POLICY.rate_limit_pause_ms
        )
        assert expected_pause > clock[0]
        state = inspect_worker_run(c, report["run_id"])
        assert state.budgets[SEMANTIC_SCHOLAR_SOURCE].used == 1
        provider = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
        assert provider is not None
        assert provider.health == "paused"
        assert provider.paused_until == expected_pause
        states = {p["provider"]: p for p in report["provider_states"]}
        assert states[SEMANTIC_SCHOLAR_SOURCE]["status"] == "paused"
        assert states[SEMANTIC_SCHOLAR_SOURCE]["paused_until"] == expected_pause
        assert SEMANTIC_SCHOLAR_SOURCE in {
            p["provider"] for p in report["provider_pauses"]
        }
        assert SEMANTIC_SCHOLAR_SOURCE in {
            w["provider"] for w in report["waits"]
        }
        citation_job = next(
            j
            for t in report["targets"]
            for j in t["jobs"]
            if j["source"] == SOURCE_CITATION
        )
        assert citation_job["next_retry_at"] is not None
        assert citation_job["next_retry_at"] > clock[0]
    finally:
        c.close()


def test_date_reset_resumes_existing_unfinished_default_selector_run(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    env = _make_env(isolated_env["root"], "date_resume_unfinished", isolated_env["focus_file"])
    c = _init_store(env)
    try:
        aid1, aid2 = "2612.99301", "2612.99302"
        _seed_versioned_paper(
            c, aid1, version=1, paper_date="2026-12-01", now_ms=1_765_200_000_000
        )
        _add_analysis(c, aid1, 1, relevance=9, now_ms=1_765_200_000_001)
        _seed_versioned_paper(
            c, aid2, version=1, paper_date="2026-12-02", now_ms=1_765_200_000_000
        )
        _add_analysis(c, aid2, 1, relevance=8, now_ms=1_765_200_000_002)

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            lambda conn, arxiv_id, version, **kw: _matched_arxiv_result(
                arxiv_id, version, kw, comments="Accepted at MLSys 2026."
            ),
        )

        def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
            base = request.path.split("paper/arXiv:", 1)[1].split("?", 1)[0]
            return _semantic_ok(base, 2)

        transports = {
            SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
            GITHUB_SOURCE: lambda request, timeout_ms: _github_ok(),
        }
        clock = [1_765_200_000_010]
        first_config = _base_config(
            "date_resume_unfinished", citation=10, arxiv=10, repo=10
        )
        first_config.max_claims = 1
        first = run_quality_collection(
            c,
            config=first_config,
            store_dir=env["store_dir"],
            context=_context(),
            transports=transports,
            clock_ms=lambda: clock[0],
        )
        assert first["run_id"] == "date_resume_unfinished"
        assert first["resumed_target_set"] is False
        first_state = inspect_worker_run(c, first["run_id"])
        assert any(
            item.status != WORK_STATUS_TERMINAL for item in first_state.items
        )

        clock[0] += 60_000
        dated_config = _base_config(
            "date_resume_unfinished", citation=10, arxiv=10, repo=10
        )
        dated = run_quality_collection(
            c,
            config=dated_config,
            store_dir=env["store_dir"],
            context=_context(),
            transports=transports,
            paper_date="2026-12-01",
            clock_ms=lambda: clock[0],
        )
        assert dated["selector"]["paper_date"] == "2026-12-01"
        assert {t["arxiv_id"] for t in dated["targets"]} == {aid1}
        assert dated["run_id"] != first["run_id"]
        dated_state = inspect_worker_run(c, dated["run_id"])
        assert all(
            item.status == WORK_STATUS_TERMINAL for item in dated_state.items
        )

        clock[0] += 60_000
        default_config = _base_config(
            "date_resume_unfinished", citation=10, arxiv=10, repo=10
        )
        default = run_quality_collection(
            c,
            config=default_config,
            store_dir=env["store_dir"],
            context=_context(),
            transports=transports,
            clock_ms=lambda: clock[0],
        )
        assert default["selector"]["paper_date"] is None
        assert default["resumed_target_set"] is True
        assert any(
            run["run_id"] == first["run_id"] for run in default["runs"]
        )
        assert {aid1, aid2}.issubset(
            {target["arxiv_id"] for target in default["targets"]}
        )
    finally:
        c.close()
