"""Round 20 task10a independent collector composition, reporting, and cleanup tests."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import pytest

import quality.collector as collector_module
from acquisition.github import GitHubConfig
from acquisition.semantic_scholar import SemanticScholarConfig
from quality.eligibility import FreshnessPolicy
from acquisition.transport import HttpResponse
from publisher.publisher import rebuild_all_from_db
from quality.collector import (
    CollectorConfig,
    CollectorError,
    cleanup_collector_state,
    run_expiry_transitions,
    run_quality_collection,
)
from quality.models import (
    ARXIV_SOURCE,
    GITHUB_SOURCE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage import (
    allocate_fetch_token,
    list_citation_observations,
    list_repository_observations,
    record_arxiv_metadata_observation,
    record_citation_attempt,
    record_citation_observation,
)
from quality.targets import create_target_set, load_target_set
from storage.config import LEGACY_IMPORT_PROFILE
from tests.test_round13_publication import _policy
from tests.test_worker import (
    NOW,
    _add_analysis,
    _context,
    _init_store,
    _seed_versioned_paper,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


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


def _fake_arxiv_matched(conn: Any, arxiv_id: str, version: int, **kwargs: Any) -> dict[str, Any]:
    token = kwargs["token_supplier"]()
    assert kwargs["deadline_mono"] is not None
    assert token > 0
    return {
        "requested_arxiv_id": arxiv_id,
        "requested_version": version,
        "status": "matched",
        "fetch_token": token,
        "received_at_ms": int(kwargs["clock_ms"]()),
        "error_class": None,
        "entry": {
            "arxiv_id": arxiv_id,
            "version": version,
            "returned_id": f"{arxiv_id}v{version}",
            "comments": "Accepted at MLSys 2026. Code: https://github.com/Org/Collector",
            "journal_ref": "MLSys 2026",
            "doi": "10.1234/collector",
            "evidence_title": "Collector title",
            "evidence_summary": "Collector summary",
            "metadata_valid": True,
            "evidence_valid": True,
        },
    }


def test_collector_config_validation_redaction_and_disabled_wrapper() -> None:
    disabled = CollectorConfig.from_env({})
    assert disabled.enabled is False
    assert disabled.budgets == {
        SEMANTIC_SCHOLAR_SOURCE: 100,
        ARXIV_SOURCE: 100,
        GITHUB_SOURCE: 100,
    }
    with pytest.raises(CollectorError):
        CollectorConfig.from_env({"QUALITY_COLLECTOR_ENABLED": "maybe"})
    with pytest.raises(CollectorError):
        CollectorConfig.from_env({"SEMANTIC_SCHOLAR_TIMEOUT_MS": "not-an-int"})
    with pytest.raises(CollectorError):
        CollectorConfig.from_env({"SEMANTIC_SCHOLAR_API_KEY": "secret\nline"})
    with pytest.raises(CollectorError):
        CollectorConfig.from_env({"GITHUB_TOKEN": "has space"})
    with pytest.raises(CollectorError):
        CollectorConfig.from_env({"QUALITY_COLLECTOR_MAX_CLAIMS": "0"})
    with pytest.raises(CollectorError):
        CollectorConfig.from_env({"SEMANTIC_SCHOLAR_API_KEY": 123})
    assert CollectorConfig.from_env(
        {"QUALITY_COLLECTOR_RUN_ID": "  "}
    ).run_id == "quality-collector"
    configured = CollectorConfig.from_env(
        {
            "QUALITY_COLLECTOR_ENABLED": "1",
            "SEMANTIC_SCHOLAR_API_KEY": "ss-secret-value",
            "GITHUB_TOKEN": "gh-secret-value",
            "QUALITY_COLLECTOR_CITATION_BUDGET": "7",
            "QUALITY_COLLECTOR_ARXIV_BUDGET": "8",
            "QUALITY_COLLECTOR_REPOSITORY_BUDGET": "9",
        }
    )
    assert configured.enabled is True
    assert configured.budgets[SEMANTIC_SCHOLAR_SOURCE] == 7
    assert configured.budgets[ARXIV_SOURCE] == 8
    assert configured.budgets[GITHUB_SOURCE] == 9
    assert "ss-secret-value" not in repr(configured)
    assert "gh-secret-value" not in repr(configured)
    assert "ss-secret-value" not in json.dumps(collector_module.disabled_report(configured))
    proc = subprocess.run(
        ["bash", str(REPO_ROOT / "scripts" / "quality-collector-wrapper.sh")],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        env={"PATH": "/usr/bin:/bin", "HOME": str(Path.home())},
        timeout=20,
    )
    assert proc.returncode == 0, proc.stderr
    payload = json.loads(proc.stdout)
    assert payload["enabled"] is False and payload["skipped"] == "disabled"
    service = (REPO_ROOT / "deploy" / "systemd" / "arxiv-quality-collector.service").read_text(
        encoding="utf-8"
    )
    assert "Slice=daily-arxiv.slice" in service
    assert "sl/check-env.sh" not in service
    assert "scripts/check-env.sh" in service
    assert "quality-collector-wrapper.sh --once" in service
    timer = (REPO_ROOT / "deploy" / "systemd" / "arxiv-quality-collector.timer").read_text(
        encoding="utf-8"
    )
    assert "Unit=arxiv-quality-collector.service" in timer
    assert "netservice" not in (service + timer).lower()
    source = (REPO_ROOT / "quality" / "collector.py").read_text(encoding="utf-8")
    assert "ai.llm" not in source and "codex" not in source.lower()
    invalid_wrapper = subprocess.run(
        ["bash", str(REPO_ROOT / "scripts" / "quality-collector-wrapper.sh")],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        env={
            "PATH": "/usr/bin:/bin",
            "HOME": str(Path.home()),
            "QUALITY_COLLECTOR_ENABLED": "maybe",
        },
        timeout=20,
    )
    assert invalid_wrapper.returncode == 2
    assert "invalid QUALITY_COLLECTOR_ENABLED" in invalid_wrapper.stderr


def test_collector_default_displayed_selection_and_persisted_resume(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        aid = "2612.81001"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW + 1)
        clock = [NOW + 10]
        config = CollectorConfig(
            enabled=True,
            run_id="select_default",
            citation_budget=0,
            arxiv_budget=0,
            repository_budget=0,
            lease_ms=1000,
            max_claims=10,
        )
        report = run_quality_collection(
            c,
            config=config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            clock_ms=lambda: clock[0],
        )
        assert report["target_mode"] == "displayed"
        assert report["resumed_target_set"] is False
        assert [t["arxiv_id"] for t in report["targets"]] == [aid]
        assert report["targets"][0]["outcome"] == "displayed"
        assert report["backlog"]["work_count"] >= 2
        assert report["stale_coverage"]["targets"] == 1
        assert report["job_completion"]["incomplete_items"] >= 1
        persisted = load_target_set(c)
        assert persisted is not None and persisted.mode == "displayed"
        # A second call resumes the unfinished family work and may also select
        # newly displayed records within its bounded fresh share.
        _seed_versioned_paper(c, "2612.81002", version=1, now_ms=NOW)
        _add_analysis(c, "2612.81002", 1, relevance=8, now_ms=NOW + 2)
        clock[0] = NOW + 100_000
        second = run_quality_collection(
            c,
            config=config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            clock_ms=lambda: clock[0],
        )
        assert second["resumed_target_set"] is True
        assert second["target_mode"] == "displayed"
        assert {t["arxiv_id"] for t in second["targets"]} == {aid, "2612.81002"}

        # Explicit bounded targets (including missing) are persisted and resumed; no rows inserted.
        explicit = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="select_explicit",
                citation_budget=0,
                arxiv_budget=0,
                repository_budget=0,
                lease_ms=1000,
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            targets=["2612.99999", "2612.81001@1"],
            clock_ms=lambda: clock[0],
        )
        assert explicit["target_mode"] == "explicit"
        assert [(t["arxiv_id"], t["requested_version"], t["outcome"]) for t in explicit["targets"]] == [
            ("2612.99999", None, "missing_paper"),
            ("2612.81001", 1, "displayed"),
        ]
        assert c.execute("SELECT 1 FROM papers WHERE arxiv_id='2612.99999'").fetchone() is None
        resumed = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="select_explicit",
                citation_budget=0,
                arxiv_budget=0,
                repository_budget=0,
                lease_ms=1000,
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            clock_ms=lambda: clock[0],
        )
        assert resumed["resumed_target_set"] is True
        assert resumed["target_mode"] == "explicit"
        assert len(resumed["targets"]) == 2
    finally:
        c.close()


def test_collector_adapters_trace_redirects_redaction_and_typed_settlement(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        aid = "2612.82001"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW + 1)
        clock = [NOW + 10]
        requests: list[tuple[Any, int, bool]] = []
        github_requests: list[tuple[Any, int, bool]] = []

        def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
            requests.append((request, timeout_ms, c.in_transaction))
            return _semantic_ok(aid, 7)

        def github_transport(request: Any, timeout_ms: int) -> HttpResponse:
            github_requests.append((request, timeout_ms, c.in_transaction))
            if len(github_requests) == 1:
                return HttpResponse(
                    status=301,
                    headers={"Location": "https://api.github.com/repos/org/collector"},
                )
            return _github_ok(stars=5)

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            _fake_arxiv_matched,
        )
        config = CollectorConfig(
            enabled=True,
            run_id="adapters_success",
            lease_ms=5000,
            retry_delay_ms=1000,
            citation_budget=2,
            arxiv_budget=2,
            repository_budget=2,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
            semantic_config=SemanticScholarConfig(
                api_key="ss-super-secret", timeout_ms=500
            ),
            github_config=GitHubConfig(
                token="gh-super-secret", timeout_ms=500, total_timeout_ms=2000
            ),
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
            clock_ms=lambda: clock[0],
        )
        serialized = json.dumps(report, sort_keys=True, default=str)
        assert "ss-super-secret" not in serialized
        assert "gh-super-secret" not in serialized
        assert report["ok"] is True
        assert report["run"]["claimed_count"] >= 3
        assert report["run"]["settled_count"] >= 3
        assert report["backlog"]["remaining_items"] == 0
        assert report["job_completion"]["incomplete_items"] == 0
        assert report["credentials"] == {
            "semantic_scholar_configured": True,
            "github_configured": True,
        }
        targets = report["targets"]
        assert len(targets) == 1
        jobs = {job["source"]: job for job in targets[0]["jobs"]}
        assert jobs["citation"]["status"] == "terminal"
        assert jobs["citation"]["last_outcome"] == "accepted"
        assert jobs["arxiv"]["last_outcome"] == "accepted"
        assert jobs["repository"]["last_outcome"] == "accepted"
        assert len(requests) == 1
        request, timeout_ms, in_tx = requests[0]
        assert request.host == "api.semanticscholar.org"
        assert "fields=externalIds,citationCount" in request.path
        assert request.headers.get("x-api-key") == "ss-super-secret"
        assert timeout_ms <= 500
        assert in_tx is False
        assert [r[0].path for r in github_requests] == [
            "/repos/Org/Collector",
            "/repos/org/collector",
        ]
        assert all(r[2] is False for r in github_requests)
        assert github_requests[0][0].headers["Authorization"] == "Bearer gh-super-secret"
        assert [obs.citation_count for obs in list_citation_observations(c, aid)] == [7]
        assert len(list_repository_observations(c, "org/collector")) == 1
        assert report["backlog"]["budgets"][SEMANTIC_SCHOLAR_SOURCE]["used"] == 1
        assert report["backlog"]["budgets"][GITHUB_SOURCE]["used"] == 2
    finally:
        c.close()


def test_collector_all_provider_failures_report_pauses_and_core_publication(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        aid = "2612.83001"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW + 1)
        clock = [NOW + 10]
        requests: list[Any] = []

        def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
            requests.append(request)
            return HttpResponse(
                status=429,
                headers={"Retry-After": "60"},
                body=b"{}",
            )

        def github_transport(request: Any, timeout_ms: int) -> HttpResponse:
            requests.append(request)
            return HttpResponse(status=401, body=b"{}")

        def arxiv_timeout(conn: Any, arxiv_id: str, version: int, **kwargs: Any) -> dict[str, Any]:
            assert kwargs["deadline_mono"] is not None
            return {
                "requested_arxiv_id": arxiv_id,
                "requested_version": version,
                "status": "timeout",
                "entry": None,
                "fetch_token": None,
                "received_at_ms": int(kwargs["clock_ms"]()),
                "error_class": "timeout",
            }

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            arxiv_timeout,
        )
        config = CollectorConfig(
            enabled=True,
            run_id="all_fail",
            lease_ms=5000,
            retry_delay_ms=1000,
            citation_budget=1,
            arxiv_budget=1,
            repository_budget=1,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
            semantic_config=SemanticScholarConfig(timeout_ms=500),
            github_config=GitHubConfig(timeout_ms=500, total_timeout_ms=2000),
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
            clock_ms=lambda: clock[0],
        )
        assert report["ok"] is True
        jobs = {job["source"]: job for job in report["targets"][0]["jobs"]}
        assert jobs["citation"]["last_outcome"] == "provider_paused"
        assert jobs["arxiv"]["last_outcome"] == "retryable"
        # Repository work depends on the arXiv declaration job, so it remains unclaimed.
        assert jobs["repository"]["last_outcome"] is None
        paused = {p["provider"] for p in report["provider_pauses"]}
        assert SEMANTIC_SCHOLAR_SOURCE in paused
        assert GITHUB_SOURCE not in paused
        assert report["waits"]
        assert list_citation_observations(c, aid) == []
        assert list_repository_observations(c, "org/collector") == []
        assert c.execute(
            "SELECT COUNT(*) FROM quality_arxiv_metadata_observations"
        ).fetchone()[0] == 0
        # A second pass with a matching arXiv response reaches GitHub and records its auth pause.
        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            _fake_arxiv_matched,
        )
        clock[0] = NOW + 10_000
        github_report = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="all_fail_github",
                lease_ms=5000,
                retry_delay_ms=1000,
                citation_budget=1,
                arxiv_budget=1,
                repository_budget=1,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
                semantic_config=SemanticScholarConfig(timeout_ms=500),
                github_config=GitHubConfig(timeout_ms=500, total_timeout_ms=2000),
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={
                SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
                GITHUB_SOURCE: github_transport,
            },
            clock_ms=lambda: clock[0],
        )
        github_jobs = {job["source"]: job for job in github_report["targets"][0]["jobs"]}
        assert github_jobs["arxiv"]["last_outcome"] == "accepted"
        assert github_jobs["repository"]["last_outcome"] == "provider_paused"
        assert GITHUB_SOURCE in {p["provider"] for p in github_report["provider_pauses"]}
        assert list_repository_observations(c, "org/collector") == []
        # Only fixed metadata endpoints were touched; no paper body/LLM requests.
        assert all(r.host in ("api.semanticscholar.org", "api.github.com") for r in requests)
        assert all("/abs/" not in r.path and "/pdf/" not in r.path for r in requests)
        # Core publication still works after all providers failed.
        rebuild_all_from_db(
            c,
            store_dir=isolated_env["store_dir"],
            data_dir=isolated_env["data_dir"],
            assets_dir=isolated_env["assets_dir"],
            current_profile="prof_curr",
            legacy_profiles=[LEGACY_IMPORT_PROFILE],
            now_ms=NOW + 100,
            policy=_policy(),
        )
        assert (isolated_env["data_dir"] / "2026-12-01_AI_enhanced_English.jsonl").is_file()
    finally:
        c.close()


def test_collector_retry_resume_expiry_and_bounded_cleanup(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c = _init_store(isolated_env)
    try:
        aid = "2612.84001"
        _seed_versioned_paper(c, aid, version=1, now_ms=NOW)
        _add_analysis(c, aid, 1, relevance=9, now_ms=NOW + 1)
        # Schedule a future freshness transition through a stored citation observation.
        token = allocate_fetch_token(c, NOW + 5)
        obs = record_citation_observation(
            c,
            arxiv_id=aid,
            citation_count=4,
            returned_arxiv_id=aid,
            now_ms=NOW + 5,
            fetch_token=token,
            policy=FreshnessPolicy(citation_freshness_ms=1000),
        )
        assert obs.accepted is True
        expiry = run_expiry_transitions(c, NOW + 5000, sweep_limit=100, max_batches=10)
        assert "2026-12-01" in expiry["dates_marked"]

        # Expired negative-cache row is cleaned up without touching observations.
        cache_token = allocate_fetch_token(c, NOW + 10)
        record_citation_attempt(
            c,
            arxiv_id=aid,
            outcome="not_indexed",
            now_ms=NOW + 10,
            fetch_token=cache_token,
            error_class="not_indexed",
            no_record_until=NOW + 100,
        )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_citation_attempts WHERE last_outcome='not_indexed'"
        ).fetchone()[0] == 1
        cleaned = cleanup_collector_state(
            c,
            NOW + 500,
            current_run_id="keep",
            run_ttl_ms=100,
            max_runs=10,
            max_cache_rows=10,
        )
        assert cleaned["expired_cache_rows_deleted"] == 0
        assert cleaned["expired_cache_rows_expired"] == 1
        # Logical expiry keeps the durable latest attempt/token ordering guard.
        assert c.execute(
            "SELECT COUNT(*) FROM quality_citation_attempts WHERE last_outcome='not_indexed'"
        ).fetchone()[0] == 1
        assert len(list_citation_observations(c, aid)) == 1

        # Transient failure then resume on retry settles the same persisted targets.
        retry_aid = "2612.84002"
        _seed_versioned_paper(c, retry_aid, version=1, now_ms=NOW)
        _add_analysis(c, retry_aid, 1, relevance=9, now_ms=NOW + 1)
        clock = [NOW + 10]
        attempts = {"n": 0}

        def flaky_transport(request: Any, timeout_ms: int) -> HttpResponse:
            attempts["n"] += 1
            if attempts["n"] == 1:
                return HttpResponse(status=503, headers={"Retry-After": "1"}, body=b"{}")
            return _semantic_ok(retry_aid, 9)

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            lambda conn, arxiv_id, version, **kw: {
                "requested_arxiv_id": arxiv_id,
                "requested_version": version,
                "status": "timeout",
                "entry": None,
                "fetch_token": None,
                "received_at_ms": int(kw["clock_ms"]()),
                "error_class": "timeout",
            },
        )
        base_config = CollectorConfig(
            enabled=True,
            run_id="retry_resume",
            lease_ms=5000,
            retry_delay_ms=1000,
            citation_budget=2,
            arxiv_budget=2,
            repository_budget=1,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
        )
        first = run_quality_collection(
            c,
            config=base_config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            targets=[f"{retry_aid}@1"],
            transports={SEMANTIC_SCHOLAR_SOURCE: flaky_transport},
            clock_ms=lambda: clock[0],
        )
        jobs = {job["source"]: job for job in first["targets"][0]["jobs"]}
        assert jobs["citation"]["last_outcome"] == "retryable"
        assert attempts["n"] == 1
        # Advance beyond retry delay; second call resumes same target set and settles citation.
        clock[0] = NOW + 2 * 3600 * 1000
        second = run_quality_collection(
            c,
            config=base_config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports={SEMANTIC_SCHOLAR_SOURCE: flaky_transport},
            clock_ms=lambda: clock[0],
        )
        assert second["resumed_target_set"] is True
        jobs2 = {job["source"]: job for job in second["targets"][0]["jobs"]}
        assert jobs2["citation"]["last_outcome"] == "accepted"
        assert [o.citation_count for o in list_citation_observations(c, retry_aid)] == [9]

        # Completed runs are removed only after TTL, bounded and excluding the current run.
        create_target_set(c, _context(), targets=["2612.99998"])
        from quality.worker import initialize_worker_run
        initialize_worker_run(
            c, run_id="old_completed", now_ms=NOW, lease_ms=1000
        )
        assert c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE key='quality_worker_v1:run:old_completed:meta'"
        ).fetchone()[0] == 1
        cleanup = cleanup_collector_state(
            c,
            NOW + 2 * 3600 * 1000,
            current_run_id="retry_resume",
            run_ttl_ms=1000,
            max_runs=10,
            max_cache_rows=10,
        )
        assert "retry_resume" not in cleanup["runs_deleted"]
        assert "old_completed" in cleanup["runs_deleted"]
        assert c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE key LIKE 'quality_worker_v1:run:old_completed:%'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM schema_meta WHERE key='quality_worker_v1:run:retry_resume:meta'"
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_collector_completed_runs_rotate_and_resume_latest_and_explicit_changes(
    isolated_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLISH_PROFILE", "prof_curr")
    c = _init_store(isolated_env)
    try:
        aid1 = "2612.85001"
        aid2 = "2612.85002"
        aid3 = "2612.85003"
        _seed_versioned_paper(c, aid1, version=1, now_ms=NOW)
        _add_analysis(c, aid1, 1, relevance=9, now_ms=NOW + 1)
        clock = [NOW + 10]
        semantic_bases: list[str] = []
        semantic_attempts: dict[str, int] = {}

        def semantic_transport(request: Any, timeout_ms: int) -> HttpResponse:
            base = request.path.split("paper/arXiv:", 1)[1].split("?", 1)[0]
            semantic_bases.append(base)
            semantic_attempts[base] = semantic_attempts.get(base, 0) + 1
            if base == "2612.85002" and semantic_attempts[base] == 1:
                return HttpResponse(status=503, body=b"{}")
            return _semantic_ok(base, 5)

        def github_transport(request: Any, timeout_ms: int) -> HttpResponse:
            return _github_ok(stars=5)

        monkeypatch.setattr(
            collector_module.arxiv_backfill,
            "fetch_exact_arxiv_version",
            _fake_arxiv_matched,
        )
        transports = {
            SEMANTIC_SCHOLAR_SOURCE: semantic_transport,
            GITHUB_SOURCE: github_transport,
        }
        base_config = CollectorConfig(
            enabled=True,
            run_id="rotate_runs",
            lease_ms=5000,
            retry_delay_ms=1000,
            citation_budget=10,
            arxiv_budget=10,
            repository_budget=10,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
        )
        first = run_quality_collection(
            c,
            config=base_config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports=transports,
            clock_ms=lambda: clock[0],
        )
        assert first["run_id"] == "rotate_runs"
        assert first["resumed_target_set"] is False
        assert first["backlog"]["remaining_items"] == 0

        # A completed scheduled run rotates to a fresh displayed selection and
        # allocates a new worker run id rather than reusing terminal state.
        _seed_versioned_paper(c, aid2, version=1, now_ms=NOW)
        _add_analysis(c, aid2, 1, relevance=8, now_ms=NOW + 2)
        clock[0] = NOW + 1000
        incomplete_config = CollectorConfig(
            enabled=True,
            run_id="rotate_runs",
            lease_ms=5000,
            retry_delay_ms=1000,
            citation_budget=2,
            arxiv_budget=2,
            repository_budget=2,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
        )
        second = run_quality_collection(
            c,
            config=incomplete_config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports=transports,
            clock_ms=lambda: clock[0],
        )
        assert second["run_id"] != "rotate_runs"
        rotated_run_id = second["run_id"]
        assert second["resumed_target_set"] is False
        assert second["new_run_after_completion"] is True
        assert {t["arxiv_id"] for t in second["targets"]} == {aid1, aid2}
        assert second["job_completion"]["incomplete_items"] > 0
        second_jobs = {job["source"]: job for job in second["targets"][1]["jobs"]}
        assert second_jobs["citation"]["last_outcome"] == "retryable"

        # Another scheduled pass resumes the latest incomplete rotated run
        # while also allocating the bounded fresh share for newly displayed aid3.
        _seed_versioned_paper(c, aid3, version=1, now_ms=NOW)
        _add_analysis(c, aid3, 1, relevance=7, now_ms=NOW + 3)
        clock[0] = NOW + 2 * 3600 * 1000
        third = run_quality_collection(
            c,
            config=incomplete_config,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            transports=transports,
            clock_ms=lambda: clock[0],
        )
        assert third["run_id"] != rotated_run_id
        assert third["run_id"].startswith("rotate_runs-")
        assert third["resumed_target_set"] is True
        assert third["new_run_after_completion"] is True
        assert {t["arxiv_id"] for t in third["targets"]} == {aid1, aid2, aid3}
        third_jobs = {
            (t["arxiv_id"], j["source"]): j
            for t in third["targets"]
            for j in t["jobs"]
        }
        assert third_jobs[(aid3, "citation")]["last_outcome"] == "accepted"
        assert third_jobs[(aid2, "citation")]["last_outcome"] == "accepted"

        # Explicit selector changes allocate a fresh run for the new persisted
        # target set instead of reusing the previous terminal run.
        explicit = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="explicit_rotate",
                lease_ms=5000,
                citation_budget=0,
                arxiv_budget=0,
                repository_budget=0,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            targets=["2612.99991"],
            clock_ms=lambda: clock[0],
        )
        assert explicit["run_id"] == "explicit_rotate"
        assert explicit["target_mode"] == "explicit"
        explicit_changed = run_quality_collection(
            c,
            config=CollectorConfig(
                enabled=True,
                run_id="explicit_rotate",
                lease_ms=5000,
                citation_budget=0,
                arxiv_budget=0,
                repository_budget=0,
                cleanup_max_runs=0,
                cleanup_max_cache=0,
            ),
            store_dir=isolated_env["store_dir"],
            context=_context(),
            targets=["2612.99992"],
            clock_ms=lambda: clock[0],
        )
        assert explicit_changed["run_id"] != "explicit_rotate"
        assert [t["arxiv_id"] for t in explicit_changed["targets"]] == ["2612.99992"]
        assert explicit_changed["targets"][0]["outcome"] == "missing_paper"
        # Retrying the same explicit selector while incomplete reuses the
        # persisted target set (rotating a fresh worker run when its budget is
        # exhausted) without re-selecting other displayed papers.
        aid4 = "2612.85004"
        _seed_versioned_paper(c, aid4, version=1, now_ms=NOW)
        _add_analysis(c, aid4, 1, relevance=6, now_ms=NOW + 4)
        explicit_resume_cfg = CollectorConfig(
            enabled=True,
            run_id="explicit_resume",
            lease_ms=5000,
            citation_budget=0,
            arxiv_budget=0,
            repository_budget=0,
            cleanup_max_runs=0,
            cleanup_max_cache=0,
        )
        exp1 = run_quality_collection(
            c,
            config=explicit_resume_cfg,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            targets=[f"{aid4}@1"],
            clock_ms=lambda: clock[0],
        )
        exp2 = run_quality_collection(
            c,
            config=explicit_resume_cfg,
            store_dir=isolated_env["store_dir"],
            context=_context(),
            targets=[f"{aid4}@1"],
            clock_ms=lambda: clock[0],
        )
        assert exp1["run_id"] == "explicit_resume"
        assert exp2["run_id"].startswith("explicit_resume")
        assert exp2["resumed_target_set"] is True
        assert [t["arxiv_id"] for t in exp2["targets"]] == [aid4]
        assert exp2["job_completion"]["incomplete_items"] > 0
        assert semantic_bases == [aid1, aid2, aid3, aid2]
    finally:
        c.close()
