"""Round 18 candidate retry-budget and cache TTL worker tests."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

import test_identity_worker as wb
from acquisition.transport import HttpResponse
from quality.identity_storage import (
    get_identity_candidate_attempt,
    get_identity_provider_state,
    record_identity_candidate_failure,
)
from quality.identity_worker import IdentityWorkerConfig, IdentityWorkerError

ARXIV_ID = wb.ARXIV_ID
NOW = wb.NOW
FP_A = "sha256:" + "a" * 64


def _clock_state(initial: int = NOW) -> dict[str, int]:
    return {"now": initial}


def _run(c, transport, state, **overrides):
    return wb._run_worker(
        c,
        transport,
        clock=lambda: state["now"],
        **overrides,
    )


def test_malformed_head_of_line_does_not_block_and_becomes_terminal(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "malformed_hol", seed=False)
    try:
        first_id = "2605.00001"
        wb._seed_metadata(c, first_id, 1, fetch_token=1, revision=1, observed_at=1000)
        wb._seed_metadata(c, ARXIV_ID, 1, fetch_token=2, revision=2, observed_at=1000)
        state = _clock_state()
        transport = wb._QueueTransport(
            HttpResponse(status=200, body=b"{not-json"),
            wb._ok_response(ARXIV_ID),
        )
        first = _run(
            c,
            transport,
            state,
            max_candidate_attempts=2,
            batch_size=2,
        )
        assert first.status == "completed"
        assert first.requests_sent == 2
        assert len(transport.calls) == 2
        assert first.candidates_failed_terminal == 0
        malformed, found = first.outcomes
        assert malformed.outcome == "candidate_failed"
        assert malformed.reason == "malformed"
        assert found.outcome == "found"
        assert found.pre_analysis_eligible is True
        provider = get_identity_provider_state(c, "openalex")
        assert provider is not None and provider.health == "ok"
        malformed_attempt = get_identity_candidate_attempt(
            c, "openalex", first_id, 1, malformed.metadata_observation_fingerprint
        )
        assert malformed_attempt is not None
        assert malformed_attempt.attempts == 1
        assert malformed_attempt.terminal is False

        state["now"] = NOW + 1
        second_transport = wb._QueueTransport(
            HttpResponse(status=200, body=b"{not-json")
        )
        second = _run(
            c,
            second_transport,
            state,
            max_candidate_attempts=2,
            batch_size=2,
        )
        assert len(second_transport.calls) == 1
        assert second.candidates_failed_terminal == 1
        terminal_outcomes = [
            item for item in second.outcomes if item.arxiv_id == first_id
        ]
        assert terminal_outcomes[0].outcome == "candidate_terminal"
        assert terminal_outcomes[0].reason == "malformed"
        provider = get_identity_provider_state(c, "openalex")
        assert provider is not None and provider.health == "ok"
        terminal_attempt = get_identity_candidate_attempt(
            c, "openalex", first_id, 1, malformed.metadata_observation_fingerprint
        )
        assert terminal_attempt is not None
        assert terminal_attempt.attempts == 2
        assert terminal_attempt.terminal is True

        state["now"] = NOW + 2
        third_transport = wb._QueueTransport()
        third = _run(
            c,
            third_transport,
            state,
            max_candidate_attempts=2,
            batch_size=2,
        )
        assert third_transport.calls == []
        assert third.requests_sent == 0
        assert third.candidates_failed_terminal == 0
        assert all(
            item.arxiv_id != first_id or item.outcome == "candidate_terminal"
            for item in third.outcomes
        )
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
            (first_id,),
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_invalid_doi_candidates_become_terminal_and_do_not_starve_batch(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "invalid_doi_batch", seed=False)
    try:
        invalid_ids = ("2605.00001", "2605.00002", "2605.00003")
        for offset, arxiv_id in enumerate(invalid_ids, start=1):
            wb._seed_metadata(
                c,
                arxiv_id,
                1,
                doi="not a doi",
                fetch_token=offset,
                revision=offset,
                observed_at=1000,
            )
        wb._seed_metadata(c, ARXIV_ID, 1, fetch_token=9, revision=9, observed_at=1000)
        state = _clock_state()
        first_transport = wb._QueueTransport()
        first = _run(c, first_transport, state, batch_size=3)
        assert first_transport.calls == []
        assert first.claims == 3
        assert first.requests_sent == 0
        assert first.candidates_failed_terminal == 3
        assert [item.outcome for item in first.outcomes] == [
            "candidate_terminal",
            "candidate_terminal",
            "candidate_terminal",
        ]
        assert all(item.reason == "invalid_identifier" for item in first.outcomes)
        for item in first.outcomes:
            attempt = get_identity_candidate_attempt(
                c,
                "openalex",
                item.arxiv_id,
                1,
                item.metadata_observation_fingerprint,
            )
            assert attempt is not None
            assert attempt.attempts == 1
            assert attempt.terminal is True
            assert attempt.last_fetch_token is None

        state["now"] = NOW + 1
        second_transport = wb._QueueTransport(wb._ok_response(ARXIV_ID))
        second = _run(c, second_transport, state, batch_size=3)
        assert len(second_transport.calls) == 1
        assert wb._canonical_doi(ARXIV_ID) in second_transport.calls[0][0].path
        assert second.claims == 1
        found = [item for item in second.outcomes if item.outcome == "found"]
        assert len(found) == 1
        assert found[0].arxiv_id == ARXIV_ID
        assert found[0].pre_analysis_eligible is True
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_timeouts_count_candidate_budget_and_429_does_not(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "timeout_budget")
    try:
        state = _clock_state()
        first = _run(
            c,
            wb._QueueTransport(TimeoutError("slow")),
            state,
            max_candidate_attempts=2,
            base_backoff_ms=1000,
            max_backoff_ms=4000,
        )
        assert first.status == "waiting"
        assert first.outcomes[0].outcome == "timeout"
        fp = first.outcomes[0].metadata_observation_fingerprint
        attempt = get_identity_candidate_attempt(c, "openalex", ARXIV_ID, 1, fp)
        assert attempt is not None
        assert attempt.attempts == 1
        assert attempt.terminal is False
        assert attempt.retry_at == NOW + 1000
        assert attempt.last_outcome == "timeout"

        state["now"] = NOW + 500
        backoff_transport = wb._QueueTransport()
        skipped = _run(
            c,
            backoff_transport,
            state,
            max_candidate_attempts=2,
            base_backoff_ms=1000,
            max_backoff_ms=4000,
        )
        assert backoff_transport.calls == []
        assert skipped.requests_sent == 0
        assert any(
            item.arxiv_id == ARXIV_ID and item.outcome == "candidate_backoff"
            for item in skipped.outcomes
        )

        state["now"] = NOW + 1000
        second = _run(
            c,
            wb._QueueTransport(TimeoutError("slow")),
            state,
            max_candidate_attempts=2,
            base_backoff_ms=1000,
            max_backoff_ms=4000,
        )
        assert second.outcomes[0].outcome == "timeout"
        assert second.candidates_failed_terminal == 1
        attempt = get_identity_candidate_attempt(c, "openalex", ARXIV_ID, 1, fp)
        assert attempt is not None
        assert attempt.attempts == 2
        assert attempt.terminal is True

        state["now"] = NOW + 10_000
        terminal_transport = wb._QueueTransport()
        terminal = _run(
            c,
            terminal_transport,
            state,
            max_candidate_attempts=2,
            base_backoff_ms=1000,
            max_backoff_ms=4000,
        )
        assert terminal_transport.calls == []
        assert any(item.outcome == "candidate_terminal" for item in terminal.outcomes)
    finally:
        c.close()

    c, _, _ = wb._new_store(tmp_path, "rate_limit_no_candidate_attempt")
    try:
        state = _clock_state()
        result = _run(
            c,
            wb._QueueTransport(HttpResponse(status=429, body=b"")),
            state,
            max_candidate_attempts=1,
        )
        assert result.status == "waiting"
        assert result.outcomes[0].outcome == "rate_limited"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 0
    finally:
        c.close()


def test_metadata_fingerprint_change_grants_fresh_candidate_budget(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "metadata_budget")
    try:
        state = _clock_state()
        first = _run(
            c,
            wb._QueueTransport(HttpResponse(status=200, body=b"{not-json")),
            state,
            max_candidate_attempts=2,
        )
        fp_old = first.outcomes[0].metadata_observation_fingerprint
        second = _run(
            c,
            wb._QueueTransport(HttpResponse(status=200, body=b"{not-json")),
            state,
            max_candidate_attempts=2,
        )
        assert second.candidates_failed_terminal == 1
        old_attempt = get_identity_candidate_attempt(
            c, "openalex", ARXIV_ID, 1, fp_old
        )
        assert old_attempt is not None and old_attempt.terminal is True

        wb._seed_metadata(
            c,
            ARXIV_ID,
            1,
            comments="Updated metadata observation",
            fetch_token=2,
            revision=2,
            observed_at=1200,
        )
        state["now"] = NOW + 1
        third = _run(
            c,
            wb._QueueTransport(HttpResponse(status=200, body=b"{not-json")),
            state,
            max_candidate_attempts=2,
        )
        fp_new = third.outcomes[0].metadata_observation_fingerprint
        assert fp_new != fp_old
        assert third.candidates_failed_terminal == 0
        assert third.outcomes[0].outcome == "candidate_failed"
        new_attempt = get_identity_candidate_attempt(
            c, "openalex", ARXIV_ID, 1, fp_new
        )
        assert new_attempt is not None
        assert new_attempt.attempts == 1
        assert new_attempt.terminal is False

        state["now"] = NOW + 2
        fourth = _run(
            c,
            wb._QueueTransport(wb._ok_response(ARXIV_ID)),
            state,
            max_candidate_attempts=2,
        )
        assert fourth.outcomes[0].outcome == "found"
        assert fourth.outcomes[0].pre_analysis_eligible is True
    finally:
        c.close()


def test_ttl_refreshes_not_found_resolution_without_conflict(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "ttl_not_found")
    try:
        state = _clock_state()
        ttl_ms = 1000
        first = _run(
            c,
            wb._QueueTransport(HttpResponse(status=404, body=b"")),
            state,
            ttl_ms=ttl_ms,
        )
        assert first.outcomes[0].outcome == "not_found"
        assert first.outcomes[0].pre_analysis_eligible is False
        assert first.requests_sent == 1
        old_res = c.execute(
            "SELECT resolution_id, observed_at FROM quality_identity_resolutions"
        ).fetchone()
        assert old_res["observed_at"] == NOW

        state["now"] = NOW + ttl_ms - 1
        cached_transport = wb._QueueTransport()
        cached = _run(c, cached_transport, state, ttl_ms=ttl_ms)
        assert cached_transport.calls == []
        assert cached.requests_sent == 0
        assert cached.outcomes[0].outcome == "cached_resolution"

        state["now"] = NOW + ttl_ms + 1
        fresh_transport = wb._QueueTransport(HttpResponse(status=404, body=b""))
        fresh = _run(c, fresh_transport, state, ttl_ms=ttl_ms)
        assert len(fresh_transport.calls) == 1
        assert fresh.outcomes[0].outcome == "not_found"
        assert fresh.outcomes[0].outcome != "commit_conflict"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 2
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 2
        latest_res = c.execute(
            """SELECT resolution_id, observed_at FROM quality_identity_resolutions
               ORDER BY resolution_id DESC LIMIT 1"""
        ).fetchone()
        assert latest_res["resolution_id"] != old_res["resolution_id"]
        assert latest_res["observed_at"] == state["now"]
    finally:
        c.close()


def test_stale_cached_observation_is_not_reused(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "ttl_observation")
    try:
        state = _clock_state()
        ttl_ms = 1000
        first = _run(
            c,
            wb._QueueTransport(wb._ok_response(ARXIV_ID)),
            state,
            ttl_ms=ttl_ms,
        )
        assert first.outcomes[0].outcome == "found"
        old_observation = c.execute(
            "SELECT observation_id, fetch_token FROM quality_identity_observations"
        ).fetchone()
        c.execute("DELETE FROM quality_identity_resolutions")

        state["now"] = NOW + ttl_ms + 1
        fresh_transport = wb._QueueTransport(wb._ok_response(ARXIV_ID))
        fresh = _run(c, fresh_transport, state, ttl_ms=ttl_ms)
        assert len(fresh_transport.calls) == 1
        assert fresh.requests_sent == 1
        assert fresh.outcomes[0].outcome == "found"
        assert fresh.outcomes[0].pre_analysis_eligible is True
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 2
        latest = c.execute(
            """SELECT observation_id, fetch_token FROM quality_identity_observations
               ORDER BY observation_id DESC LIMIT 1"""
        ).fetchone()
        assert latest["observation_id"] != old_observation["observation_id"]
        assert latest["fetch_token"] > old_observation["fetch_token"]
    finally:
        c.close()


def test_failed_refresh_keeps_existing_resolution_intact(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "ttl_failed_refresh")
    try:
        state = _clock_state()
        ttl_ms = 1000
        first = _run(
            c,
            wb._QueueTransport(wb._ok_response(ARXIV_ID)),
            state,
            ttl_ms=ttl_ms,
        )
        assert first.outcomes[0].outcome == "found"
        old_resolution = c.execute(
            """SELECT * FROM quality_identity_resolutions
               WHERE arxiv_id=? ORDER BY resolution_id ASC LIMIT 1""",
            (ARXIV_ID,),
        ).fetchone()
        assert old_resolution["pre_analysis_eligible"] == 1

        state["now"] = NOW + ttl_ms + 1
        failed = _run(
            c,
            wb._QueueTransport(TimeoutError("slow")),
            state,
            ttl_ms=ttl_ms,
        )
        assert failed.outcomes[0].outcome == "timeout"
        rows = c.execute(
            "SELECT * FROM quality_identity_resolutions WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchall()
        assert len(rows) == 1
        stored = rows[0]
        assert stored["resolution_id"] == old_resolution["resolution_id"]
        assert stored["pre_analysis_eligible"] == 1
        assert stored["identity_status"] == "identity_verified"
        assert stored["resolution_json"] == old_resolution["resolution_json"]
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_candidate_attempt_duplicate_fetch_token_does_not_double_count(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "duplicate_candidate_token")
    try:
        first = record_identity_candidate_failure(
            c,
            "openalex",
            ARXIV_ID,
            1,
            FP_A,
            fetch_token=42,
            outcome="malformed",
            error_class="malformed",
            now_ms=NOW,
            terminal=False,
            retry_at=None,
        )
        duplicate = record_identity_candidate_failure(
            c,
            "openalex",
            ARXIV_ID,
            1,
            FP_A,
            fetch_token=42,
            outcome="malformed",
            error_class="malformed",
            now_ms=NOW + 1,
            terminal=False,
            retry_at=None,
        )
        assert duplicate.attempts == 1
        assert first.attempts == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_candidate_attempts"
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_candidate_worker_config_defaults_env_and_ranges() -> None:
    default = IdentityWorkerConfig()
    assert default.max_candidate_attempts == 3
    assert default.ttl_ms == 2_592_000_000
    configured = IdentityWorkerConfig.from_env(
        {
            "IDENTITY_ENRICHER_MAX_CANDIDATE_ATTEMPTS": "7",
            "IDENTITY_ENRICHER_TTL_MS": "12345",
        }
    )
    assert configured.max_candidate_attempts == 7
    assert configured.ttl_ms == 12345
    for overrides in (
        {"max_candidate_attempts": 0},
        {"max_candidate_attempts": 1001},
        {"ttl_ms": 0},
        {"ttl_ms": 10**12 + 1},
    ):
        with pytest.raises(IdentityWorkerError):
            IdentityWorkerConfig(**overrides)
