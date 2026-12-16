"""Offline tests for provider acquisition adapters, budgets, and redaction."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from acquisition.budget import ProviderBudget
from acquisition.semantic_scholar import (
    HttpResponse,
    SemanticScholarAdapter,
    SemanticScholarConfig,
    fetch_semantic_scholar_citation,
)
from quality.eligibility import FreshnessPolicy
from quality.models import SEMANTIC_SCHOLAR_SOURCE
from quality.outcomes import semantic_scholar_lookup_path
from quality.storage import (
    get_citation_attempt,
    get_provider_state,
    list_citation_observations,
)
from storage.db import conn, write_tx
from storage.migrate import initialize_database
from storage.schema import dumps_json_strict

NOW = 1_765_000_000_000
SECRET = "semantic-secret-key-9f2c"


def _seed_paper(c: sqlite3.Connection, arxiv_id: str) -> None:
    with write_tx(c):
        c.execute(
            """INSERT INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?, '2026-12-10', ?, ?, ?, ?, 1, ?, 'cs.LG', ?, ?, ?, ?)""",
            (
                arxiv_id,
                NOW,
                NOW,
                NOW,
                NOW,
                dumps_json_strict(["cs.LG"]),
                f"https://arxiv.org/abs/{arxiv_id}",
                f"https://arxiv.org/pdf/{arxiv_id}",
                NOW,
                NOW,
            ),
        )
        c.execute(
            """INSERT INTO paper_versions (
                   arxiv_id, version, title, summary, authors_json, content_hash,
                   content_source, arxiv_published_at, arxiv_updated_at, first_seen_at
               ) VALUES (?, 1, 'Title', 'Summary', '["Author"]', ?, 'arxiv_api', ?, ?, ?)""",
            (arxiv_id, f"hash_{arxiv_id}", NOW, NOW, NOW),
        )


def _new_store(tmp_path: Path, name: str, arxiv_id: str | None) -> tuple[sqlite3.Connection, dict[str, Path]]:
    store_dir = tmp_path / name / "var"
    data_dir = tmp_path / name / "data"
    assets_dir = tmp_path / name / "assets"
    store_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)
    assets_dir.mkdir(parents=True, exist_ok=True)
    db_path = store_dir / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store_dir)
    c = conn(db_path=db_path, store_dir=store_dir)
    if arxiv_id is not None:
        _seed_paper(c, arxiv_id)
    return c, {
        "db_path": db_path,
        "store_dir": store_dir,
        "data_dir": data_dir,
        "assets_dir": assets_dir,
    }


def _ss_ok(arxiv_id: str, count: Any) -> HttpResponse:
    return HttpResponse(
        status=200,
        headers={"content-type": "application/json"},
        body=json.dumps(
            {"externalIds": {"ArXiv": arxiv_id}, "citationCount": count}
        ).encode("utf-8"),
    )


def test_semantic_scholar_fixed_request_credentials_redaction_and_transaction_boundary(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    c, env = _new_store(tmp_path, "fixed_request", "2612.70001")
    captured: list[tuple[Any, int, bool]] = []
    caplog.set_level("DEBUG")

    def transport(request, timeout_ms):
        captured.append((request, timeout_ms, c.in_transaction))
        # A separate connection can write while the request is in flight: no lock held.
        other = conn(db_path=env["db_path"], store_dir=env["store_dir"])
        try:
            with write_tx(other):
                other.execute(
                    "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('test_probe', '1')"
                )
        finally:
            other.close()
        return _ss_ok("2612.70001", 0)

    config = SemanticScholarConfig(
        api_key=SECRET,
        timeout_ms=1234,
        max_response_bytes=4096,
        run_budget=5,
    )
    adapter = SemanticScholarAdapter(transport=transport, config=config)
    result = adapter.fetch(c, "2612.70001v3", now_ms=NOW)
    assert result.sent is True
    assert result.status == "committed"
    assert result.outcome == "accepted_count"
    assert result.accepted is True
    assert result.fetch_token is not None and result.fetch_token > 0
    assert len(captured) == 1
    request, timeout_ms, in_transaction = captured[0]
    assert timeout_ms == 1234
    assert in_transaction is False
    assert request.method == "GET"
    assert request.scheme == "https"
    assert request.host == "api.semanticscholar.org"
    assert request.port == 443
    expected_path = semantic_scholar_lookup_path("2612.70001")
    assert request.path == expected_path
    assert "fields=externalIds,citationCount" in request.path
    assert request.headers.get("x-api-key") == SECRET
    assert set(request.headers) == {"x-api-key"}
    assert request.url == f"https://api.semanticscholar.org{expected_path}"
    obs = list_citation_observations(c, "2612.70001")
    assert [o.citation_count for o in obs] == [0]
    assert get_citation_attempt(c, "2612.70001").last_outcome == "matched_count"
    assert SECRET not in repr(result)
    assert SECRET not in repr(adapter.config)
    assert SECRET not in caplog.text
    dump = "\n".join(tuple(c.iterdump()))
    assert SECRET not in dump
    c.close()

    # No configured key means no credential header.
    c2, _ = _new_store(tmp_path, "no_key", "2612.70002")
    captured2 = []

    def transport2(request, timeout_ms):
        captured2.append(request)
        return _ss_ok("2612.70002", 2)

    adapter2 = SemanticScholarAdapter(
        transport=transport2,
        config=SemanticScholarConfig(api_key=None),
    )
    result2 = adapter2.fetch(c2, "2612.70002", now_ms=NOW)
    assert result2.accepted is True
    assert "x-api-key" not in captured2[0].headers
    assert semantic_scholar_lookup_path("2612.70002") == captured2[0].path
    c2.close()


def test_semantic_scholar_config_from_env_and_validation() -> None:
    config = SemanticScholarConfig.from_env(
        {
            "SEMANTIC_SCHOLAR_API_KEY": f"  {SECRET}  ",
            "SEMANTIC_SCHOLAR_TIMEOUT_MS": "500",
            "SEMANTIC_SCHOLAR_MAX_RESPONSE_BYTES": "2048",
            "SEMANTIC_SCHOLAR_RUN_BUDGET": "3",
        }
    )
    assert config.api_key == SECRET
    assert config.timeout_ms == 500
    assert config.max_response_bytes == 2048
    assert config.run_budget == 3
    assert SECRET not in repr(config)
    with pytest.raises(ValueError):
        SemanticScholarConfig.from_env({"SEMANTIC_SCHOLAR_TIMEOUT_MS": "nope"})
    with pytest.raises(ValueError):
        SemanticScholarConfig(timeout_ms=0)
    with pytest.raises(ValueError):
        SemanticScholarConfig(max_response_bytes=-1)
    with pytest.raises(ValueError):
        SemanticScholarConfig(run_budget=-1)
    empty = SemanticScholarConfig.from_env({"SEMANTIC_SCHOLAR_API_KEY": "   "})
    assert empty.api_key is None


def test_semantic_scholar_response_fixture_matrix(tmp_path: Path) -> None:
    cases = [
        (
            "zero",
            "2612.70101",
            _ss_ok("2612.70101", 0),
            "accepted_count",
            [0],
        ),
        (
            "missing_count",
            "2612.70102",
            HttpResponse(
                status=200,
                body=json.dumps(
                    {"externalIds": {"ArXiv": "2612.70102"}}
                ).encode(),
            ),
            "matched_without_count",
            [],
        ),
        (
            "missing_id",
            "2612.70103",
            HttpResponse(
                status=200,
                body=json.dumps({"externalIds": {}, "citationCount": 4}).encode(),
            ),
            "missing_returned_id",
            [],
        ),
        (
            "conflicting_id",
            "2612.70104",
            _ss_ok("2612.70199", 4),
            "conflicting_id",
            [],
        ),
        (
            "not_indexed",
            "2612.70105",
            HttpResponse(status=404, body=b'{"error":"missing"}'),
            "not_indexed",
            [],
        ),
        (
            "malformed",
            "2612.70106",
            HttpResponse(status=200, body=b"{not-json"),
            "malformed",
            [],
        ),
        (
            "auth",
            "2612.70107",
            HttpResponse(status=401, body=b'{"error":"unauthorized"}'),
            "authorization_failure",
            [],
        ),
        (
            "rate_limit",
            "2612.70108",
            HttpResponse(status=429, headers={"Retry-After": "5"}, body=b"{}"),
            "rate_limited",
            [],
        ),
        (
            "server_error",
            "2612.70109",
            HttpResponse(status=503, body=b"{}"),
            "server_error",
            [],
        ),
    ]
    for label, aid, response, expected_outcome, expected_counts in cases:
        c, _ = _new_store(tmp_path, label, aid)
        seen = []

        def transport(request, timeout_ms, *, _response=response):
            seen.append(request.path)
            return _response

        adapter = SemanticScholarAdapter(
            transport=transport,
            config=SemanticScholarConfig(timeout_ms=2500),
            policy=FreshnessPolicy(transient_retry_ms=2000, rate_limit_pause_ms=3000),
        )
        result = adapter.fetch(c, aid, now_ms=NOW)
        assert result.sent is True, label
        assert result.status == "committed", label
        assert result.outcome == expected_outcome, label
        assert seen == [semantic_scholar_lookup_path(aid)], label
        assert [
            o.citation_count for o in list_citation_observations(c, aid)
        ] == expected_counts, label
        if expected_outcome in ("timeout", "network_error"):
            assert result.accepted is False
        c.close()


def test_semantic_scholar_timeout_byte_limit_budget_and_shared_wait(tmp_path: Path) -> None:
    policy = FreshnessPolicy(transient_retry_ms=2000, rate_limit_pause_ms=5000)

    # Timeout maps to a fixed code and stores no observation or exception text.
    c, _ = _new_store(tmp_path, "timeout", "2612.70201")
    marker = "timeout-secret-exception-text"

    def timeout_transport(request, timeout_ms):
        raise TimeoutError(marker)

    timeout_result = SemanticScholarAdapter(
        transport=timeout_transport,
        config=SemanticScholarConfig(timeout_ms=999),
        policy=policy,
    ).fetch(c, "2612.70201", now_ms=NOW)
    assert timeout_result.sent is True
    assert timeout_result.outcome == "timeout"
    assert list_citation_observations(c, "2612.70201") == []
    state = get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE)
    assert state is not None and state.health == "degraded"
    assert marker not in repr(timeout_result)
    c.close()

    # Byte limit rejects an otherwise valid payload before classification.
    c, _ = _new_store(tmp_path, "byte_limit", "2612.70202")

    def oversized_transport(request, timeout_ms):
        return _ss_ok("2612.70202", 0)

    size_result = SemanticScholarAdapter(
        transport=oversized_transport,
        config=SemanticScholarConfig(max_response_bytes=10),
        policy=policy,
    ).fetch(c, "2612.70202", now_ms=NOW)
    assert size_result.sent is True
    assert size_result.outcome == "malformed"
    assert size_result.source_outcome is not None
    assert size_result.source_outcome.reason == "response_too_large"
    assert list_citation_observations(c, "2612.70202") == []
    c.close()

    # Independent per-run budget stops sending after its allowance is consumed.
    c, _ = _new_store(tmp_path, "budget", "2612.70203")
    calls = []

    def budget_transport(request, timeout_ms):
        calls.append(1)
        return _ss_ok("2612.70203", 1)

    budget = ProviderBudget(limit=1)
    adapter = SemanticScholarAdapter(
        transport=budget_transport,
        config=SemanticScholarConfig(),
        budget=budget,
        policy=policy,
    )
    first = adapter.fetch(c, "2612.70203", now_ms=NOW)
    second = adapter.fetch(c, "2612.70203", now_ms=NOW + 1)
    assert first.accepted is True
    assert second.sent is False
    assert second.status == "skipped_budget"
    assert len(calls) == 1
    assert budget.used == 1 and budget.remaining == 0
    c.close()

    # Shared provider waits suppress sends across adapter instances/processes.
    c, _ = _new_store(tmp_path, "shared_wait", "2612.70204")
    calls = []
    now = NOW

    def rate_transport(request, timeout_ms):
        calls.append("rate")
        return HttpResponse(
            status=429,
            headers={"Retry-After": "5"},
            body=b"{}",
        )

    rate_adapter = SemanticScholarAdapter(
        transport=rate_transport,
        config=SemanticScholarConfig(),
        policy=policy,
    )
    rate_result = rate_adapter.fetch(c, "2612.70204", now_ms=now)
    assert rate_result.outcome == "rate_limited"
    assert get_provider_state(c, SEMANTIC_SCHOLAR_SOURCE).paused_until == now + 5000

    second_calls = []

    def second_transport(request, timeout_ms):
        second_calls.append("zero")
        return _ss_ok("2612.70204", 0)

    second_adapter = SemanticScholarAdapter(
        transport=second_transport,
        config=SemanticScholarConfig(),
        policy=policy,
    )
    skipped = second_adapter.fetch(c, "2612.70204", now_ms=now + 1000)
    assert skipped.sent is False
    assert skipped.status == "skipped_provider_wait"
    assert skipped.wait_until == now + 5000
    assert second_calls == []
    assert len(calls) == 1
    resumed = second_adapter.fetch(c, "2612.70204", now_ms=now + 6000)
    assert resumed.sent is True
    assert resumed.outcome == "accepted_count"
    assert second_calls == ["zero"]
    c.close()

    # Missing subjects and active caller transactions never send or consume budget.
    c, _ = _new_store(tmp_path, "guards", None)
    calls = []
    budget = ProviderBudget(limit=1)
    adapter = SemanticScholarAdapter(
        transport=lambda request, timeout_ms: calls.append("send") or _ss_ok("2612.70205", 0),
        config=SemanticScholarConfig(),
        budget=budget,
        policy=policy,
    )
    missing = adapter.fetch(c, "2612.70205", now_ms=NOW)
    assert missing.sent is False and missing.status == "skipped_missing_subject"
    assert calls == [] and budget.used == 0
    _seed_paper(c, "2612.70205")
    with write_tx(c):
        active = adapter.fetch(c, "2612.70205", now_ms=NOW + 1)
        assert active.sent is False
        assert active.status == "skipped_active_transaction"
        assert calls == [] and budget.used == 0
    ok = adapter.fetch(c, "2612.70205", now_ms=NOW + 2)
    assert ok.sent is True and ok.accepted is True
    assert budget.used == 1


def test_fetch_semantic_scholar_citation_wrapper_and_redaction(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    c, _ = _new_store(tmp_path, "wrapper", "2612.70301")
    caplog.set_level("DEBUG")
    seen = []

    def transport(request, timeout_ms):
        seen.append((request, timeout_ms))
        return _ss_ok("2612.70301", 3)

    result = fetch_semantic_scholar_citation(
        c,
        "2612.70301",
        now_ms=NOW,
        transport=transport,
        config=SemanticScholarConfig(api_key=SECRET, timeout_ms=777),
    )
    assert result.accepted is True
    assert result.outcome == "accepted_count"
    assert seen[0][1] == 777
    assert seen[0][0].headers["x-api-key"] == SECRET
    assert SECRET not in repr(result)
    assert SECRET not in caplog.text
    assert SECRET not in "\n".join(tuple(c.iterdump()))
    c.close()
