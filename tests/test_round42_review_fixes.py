"""Focused regressions for Round 42 code-review findings."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import test_identity_worker as wb
import test_publisher_curated as pc
import test_semantic_scholar_enricher as s2
from acquisition.transport import HttpResponse
from publisher.publisher import drain_dirty_from_db, rebuild_all_from_db
import quality.identity_worker as iw
from quality.scoring import load_venue_table
from quality.scoring_evidence import venue_evidence_from_metadata
from quality.storage import record_repository_attempt
from quality.semantic_scholar import semantic_scholar_identity_lookup_path


def _run_oa(c: Any, transport: Any, *, clock: Any, **overrides: Any):
    return wb.run_identity_worker(
        c,
        wb.REGISTRY_PATH,
        transport=transport,
        config=wb._config(**overrides),
        clock=clock,
        monotonic=lambda: 0.0,
        disk_free_bytes=lambda: 10**12,
    )


def _run_s2(c: Any, transport: Any, *, clock: Any, **overrides: Any):
    return s2.run_semantic_scholar_worker(
        c,
        s2.REGISTRY_PATH,
        candidates=[(wb.ARXIV_ID, 1)],
        config=s2._s2_config(**overrides),
        transport=transport,
        clock=clock,
        monotonic=lambda: 0.0,
        free_bytes_fn=lambda: 10**12,
    )


def _curated_kwargs(env: dict[str, Path], now_ms: int) -> dict[str, Any]:
    return pc._run_kwargs(
        env, now_ms=now_ms, curated_start_date="2026-12-01"
    )


def test_repository_attempt_advances_curated_cutoff_for_drain_and_rebuild(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PUBLISH_DECISIONS", raising=False)
    env = pc._new_env(tmp_path, "repo_attempt_cutoff")
    c = pc._open(env)
    try:
        seeded = pc._seed_paper(c, "2605.76001")
        pc._add_repo_evidence(
            c,
            seeded,
            repo_key="dao-ailab/flash-attention",
            observed_at=1000,
            linked_at=1000,
            started_at=1000,
            fetch_token=101,
        )
    finally:
        c.close()
    rebuild_all_from_db(**_curated_kwargs(env, pc.NOW))
    baseline = pc._curated_records(env)[0]
    baseline_code = baseline["quality_components"]["code_reproducibility"]
    assert (
        baseline_code["state"],
        baseline_code["value"],
        baseline_code["contribution"],
    ) == ("known", 1.0, 10.0)

    c = pc._open(env)
    try:
        declaration = c.execute(
            "SELECT declaration_id FROM quality_repository_declarations "
            "WHERE arxiv_id=? AND version=1",
            (seeded.arxiv_id,),
        ).fetchone()
        assert declaration is not None
        attempt = record_repository_attempt(
            c,
            repo_key="dao-ailab/flash-attention",
            outcome="inaccessible",
            now_ms=pc.NOW + 1000,
            fetch_token=102,
            declaration_id=int(declaration["declaration_id"]),
            error_class="not_found",
        )
        assert attempt.accepted is True
    finally:
        c.close()

    drain_env = pc._copy_env(env, tmp_path / "repo_attempt_cutoff" / "drain")
    full_env = pc._copy_env(env, tmp_path / "repo_attempt_cutoff" / "full")
    drain_dirty_from_db(**_curated_kwargs(drain_env, pc.NOW + 2000))
    rebuild_all_from_db(**_curated_kwargs(full_env, pc.NOW + 2000))
    assert pc._outputs(drain_env) == pc._outputs(full_env)
    expected_cutoff = pc.NOW + 1000
    for target in (drain_env, full_env):
        record = pc._curated_records(target)[0]
        assert record["evidence_cutoff_ms"] == expected_cutoff
        code = record["quality_components"]["code_reproducibility"]
        assert (code["state"], code["value"], code["contribution"]) == (
            "known",
            0.0,
            0.0,
        )


def test_request_ceiling_preserves_redirect_destination_openalex_and_s2(
    tmp_path: Path,
) -> None:
    equivalent = (
        "/works?per-page=10&filter=doi%3A10.48550%2Farxiv."
        f"{wb.ARXIV_ID}"
    )
    redirect = HttpResponse(
        status=302,
        headers={"Location": f"https://api.openalex.org{equivalent}"},
        body=b"",
    )
    c, _, _ = wb._new_store(tmp_path, "oa_request_ceiling_redirect")
    try:
        first_transport = wb._QueueTransport(redirect)
        first = _run_oa(
            c,
            first_transport,
            clock=lambda: 1500,
            max_requests=1,
        )
        assert len(first_transport.calls) == 1
        assert first.requests_sent == 1
        second_transport = wb._QueueTransport(wb._ok_response(wb.ARXIV_ID))
        second = _run_oa(
            c,
            second_transport,
            clock=lambda: 1600,
            max_requests=1,
        )
        assert len(second_transport.calls) == 1
        assert second.requests_sent == 1
        assert second_transport.calls[0][0].path == equivalent
        assert any(
            item.arxiv_id == wb.ARXIV_ID and item.outcome == "found"
            for item in second.outcomes
        )
    finally:
        c.close()

    requested = semantic_scholar_identity_lookup_path(wb.ARXIV_ID, 1)
    path, query = requested.split("?", 1)
    s2_equivalent = (
        f"https://{s2.SEMANTIC_SCHOLAR_API_HOST}{path}?"
        f"{query.replace(',', '%2C')}"
    )
    s2_redirect = s2._s2_response(
        status=302,
        headers={"Location": s2_equivalent},
        body=b"",
    )
    c2, _, _ = wb._new_store(tmp_path, "s2_request_ceiling_redirect")
    try:
        first_transport = wb._QueueTransport(s2_redirect)
        first = _run_s2(
            c2,
            first_transport,
            clock=lambda: 1500,
            max_requests=1,
        )
        assert len(first_transport.calls) == 1
        assert first.requests_sent == 1
        second_transport = wb._QueueTransport(
            s2._s2_response(s2._s2_payload(wb.ARXIV_ID))
        )
        second = _run_s2(
            c2,
            second_transport,
            clock=lambda: 1600,
            max_requests=1,
        )
        assert len(second_transport.calls) == 1
        assert second.requests_sent == 1
        assert second_transport.calls[0][0].path.startswith(path)
        assert c2.execute(
            "SELECT COUNT(*) FROM quality_identity_observations "
            "WHERE provider='semantic_scholar' AND arxiv_id=?",
            (wb.ARXIV_ID,),
        ).fetchone()[0] == 1
    finally:
        c2.close()


def test_openalex_admission_and_redirect_spacing_use_live_clock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    c, _, _ = wb._new_store(tmp_path, "oa_live_admission_clock")
    try:
        clock_state = {"now": 1000}
        original_keys = iw._candidate_keys

        def slow_scan(conn: Any):
            clock_state["now"] = 5000
            return original_keys(conn)

        monkeypatch.setattr(iw, "_candidate_keys", slow_scan)
        equivalent = (
            "/works?per-page=10&filter=doi%3A10.48550%2Farxiv."
            f"{wb.ARXIV_ID}"
        )
        transport = wb._QueueTransport(
            HttpResponse(
                status=302,
                headers={"Location": f"https://api.openalex.org{equivalent}"},
                body=b"",
            ),
            wb._ok_response(wb.ARXIV_ID),
        )
        result = _run_oa(
            c,
            transport,
            clock=lambda: clock_state["now"],
            min_interval_ms=3000,
        )
        assert len(transport.calls) == 1
        assert result.requests_sent == 1
        state = c.execute(
            "SELECT last_attempt_at FROM quality_identity_provider_state "
            "WHERE provider='openalex'"
        ).fetchone()
        assert state is not None and int(state["last_attempt_at"]) == 5000
    finally:
        c.close()


def test_fixed_cutoff_does_not_starve_next_identity_candidate(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "fixed_cutoff_progress")
    second_id = "2605.12346"
    try:
        wb._seed_metadata(c, second_id, fetch_token=2, revision=2)
        first_transport = wb._QueueTransport(wb._ok_response(wb.ARXIV_ID))
        first = _run_oa(
            c,
            first_transport,
            clock=lambda: 2000,
            batch_size=1,
            evidence_cutoff_ms=1000,
        )
        assert len(first_transport.calls) == 1
        assert first.requests_sent == 1
        assert first.status == "completed"

        second_transport = wb._QueueTransport(wb._ok_response(second_id))
        second = _run_oa(
            c,
            second_transport,
            clock=lambda: 2000,
            batch_size=1,
            evidence_cutoff_ms=1000,
        )
        assert len(second_transport.calls) == 1
        assert second.requests_sent == 1
        assert any(
            item.arxiv_id == second_id and item.outcome == "found"
            for item in second.outcomes
        )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations "
            "WHERE provider='openalex' AND arxiv_id=?",
            (second_id,),
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_negated_venue_appearance_and_presentation_are_rejected() -> None:
    table = load_venue_table()

    def metadata(comments: str | None) -> Any:
        return SimpleNamespace(
            identity_provenance="verified_exact",
            source="arxiv",
            observed_at=1000,
            comments=comments,
            journal_ref=None,
            doi="10.1000/example",
        )

    for text in (
        "Will not appear in ICML 2025",
        "This paper was not presented at ICML 2025",
        "Will not be published in NeurIPS 2025",
    ):
        assert venue_evidence_from_metadata(metadata(text), table) == (), text
    accepted = venue_evidence_from_metadata(
        metadata("Accepted at ICML 2025"), table
    )
    assert [(item.venue_id, item.year) for item in accepted] == [("ICML", 2025)]
