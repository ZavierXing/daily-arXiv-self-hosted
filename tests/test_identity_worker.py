from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from acquisition.transport import HttpResponse
from quality.identity_storage import (
    IdentityStorageError,
    commit_identity_provider_result,
    get_identity_provider_state,
    identity_provider_wait_until,
    record_identity_observation,
)
from quality.identity_worker import (
    IdentityWorkerConfig,
    IdentityWorkerError,
    disabled_report,
    main,
    run_identity_worker,
)
from quality.models import MAX_PROVIDER_RESPONSE_BYTES
from storage.db import conn, write_tx
from storage.migrate import initialize_database
from storage.schema import compute_content_hash

REPO_ROOT = Path(__file__).resolve().parent.parent
REGISTRY_PATH = REPO_ROOT / "tests" / "fixtures" / "registry_v1"
ARXIV_ID = "2605.12345"
VERSION = 1
TITLE = "Efficient Kernels"
SUMMARY = "A systems paper."
AUTHORS = ("Tri Dao",)
CONTENT_HASH = compute_content_hash(TITLE, SUMMARY, AUTHORS)
NOW = 1500


def _canonical_doi(arxiv_id: str) -> str:
    return f"10.48550/arxiv.{arxiv_id.lower()}"


def _work_payload(
    arxiv_id: str = ARXIV_ID,
    *,
    doi: str | None = None,
    ids_doi: str | None = None,
    title: str = TITLE,
    author_name: str = "Tri Dao",
    author_id: str | None = "A1001",
    authors_count: int = 1,
    work_id: str = "W10001",
    raw_author_name: str | None = None,
) -> dict[str, Any]:
    work_doi = doi if doi is not None else f"https://doi.org/{_canonical_doi(arxiv_id)}"
    ids_value = ids_doi if ids_doi is not None else work_doi
    authorship: dict[str, Any] = {
        "author_position": "first",
        "author": {
            "id": f"https://openalex.org/{author_id}" if author_id else None,
            "display_name": author_name,
        },
        "institutions": [
            {
                "id": "https://openalex.org/I1003",
                "display_name": "Princeton University",
            }
        ],
        "raw_affiliation_strings": ["Princeton University"],
    }
    if raw_author_name is not None:
        authorship["raw_author_name"] = raw_author_name
    return {
        "id": f"https://openalex.org/{work_id}",
        "doi": work_doi,
        "ids": {"openalex": f"https://openalex.org/{work_id}", "doi": ids_value},
        "display_name": title,
        "title": title,
        "authorships": [authorship],
        "authors_count": authors_count,
        "created_date": "2026-01-02",
        "updated_date": "2026-05-01T03:04:05.123456",
        "publication_date": "2026-05-01",
    }


def _envelope(*works: dict[str, Any], count: int | None = None) -> dict[str, Any]:
    meta = {"count": len(works) if count is None else count}
    return {"meta": meta, "results": list(works)}


def _ok_response(
    arxiv_id: str = ARXIV_ID, *, works: list[dict[str, Any]] | None = None
) -> HttpResponse:
    payload = _envelope(*(works if works is not None else [_work_payload(arxiv_id)]))
    return HttpResponse(status=200, body=json.dumps(payload).encode("utf-8"))


class _QueueTransport:
    def __init__(self, *responses: Any):
        self.responses = list(responses)
        self.calls: list[tuple[Any, int]] = []
        self.before_call = None
        self.in_transaction_states: list[bool] = []

    def __call__(self, request, timeout_ms):
        if self.before_call is not None:
            self.before_call(request)
        self.calls.append((request, int(timeout_ms)))
        if not self.responses:
            raise AssertionError("unexpected provider request")
        item = self.responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        if callable(item):
            return item(request, timeout_ms)
        return item


def _seed_metadata(
    c: sqlite3.Connection,
    arxiv_id: str = ARXIV_ID,
    version: int = VERSION,
    *,
    title: str = TITLE,
    summary: str = SUMMARY,
    authors: tuple[str, ...] = AUTHORS,
    doi: str | None = None,
    comments: str | None = None,
    journal_ref: str | None = None,
    fetch_token: int = 1,
    revision: int = 1,
    observed_at: int = 1000,
    provenance: str = "verified_exact",
    source_version: str = "arxiv_metadata_v1",
) -> int:
    content_hash = compute_content_hash(title, summary, authors)
    with write_tx(c):
        c.execute(
            """INSERT OR IGNORE INTO papers (
                   arxiv_id, paper_date, arxiv_published_at, arxiv_updated_at,
                   first_seen_at, latest_version_first_seen_at, latest_version,
                   categories_json, primary_category, abs_url, pdf_url,
                   created_at, updated_at
               ) VALUES (?, '2026-12-10', 1000, 1000, 1000, 1000, ?,
                         '["cs.LG"]', 'cs.LG', ?, NULL, 1000, 1000)""",
            (arxiv_id, version, f"https://arxiv.org/abs/{arxiv_id}"),
        )
        c.execute(
            """INSERT OR IGNORE INTO paper_versions (
                   arxiv_id, version, title, summary, authors_json,
                   content_hash, content_source, arxiv_published_at,
                   arxiv_updated_at, first_seen_at
               ) VALUES (?, ?, ?, ?, ?, ?, 'arxiv_api', 1000, 1000, 1000)""",
            (
                arxiv_id,
                version,
                title,
                summary,
                json.dumps(list(authors)),
                content_hash,
            ),
        )
        cur = c.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision,
                   identity_provenance
               ) VALUES (?, ?, ?, ?, ?, ?, 'arxiv', ?, ?, ?, ?)""",
            (
                arxiv_id,
                version,
                comments,
                journal_ref,
                doi,
                observed_at,
                source_version,
                fetch_token,
                revision,
                provenance,
            ),
        )
        return int(cur.lastrowid)


def _new_store(tmp_path: Path, name: str, *, seed: bool = True):
    store = tmp_path / name
    store.mkdir(parents=True, exist_ok=True)
    db_path = store / "store.sqlite3"
    initialize_database(db_path=db_path, store_dir=store)
    c = conn(db_path=db_path, store_dir=store)
    if seed:
        _seed_metadata(c)
    return c, db_path, store


def _config(**overrides: Any) -> IdentityWorkerConfig:
    values = {
        "enabled": True,
        "batch_size": 20,
        "max_requests": 20,
        "max_attempts": 20,
        "max_elapsed_ms": 60_000,
        "timeout_ms": 500,
        "total_timeout_ms": 1000,
        "max_response_bytes": MAX_PROVIDER_RESPONSE_BYTES,
        "max_redirects": 2,
        "min_free_bytes": 0,
        "min_interval_ms": 0,
        "base_backoff_ms": 1000,
        "max_backoff_ms": 4000,
        "rate_limit_backoff_ms": 2000,
        "evidence_cutoff_ms": None,
    }
    values.update(overrides)
    return IdentityWorkerConfig(**values)


def _run_worker(c: sqlite3.Connection, transport: Any, **overrides: Any):
    clock = overrides.pop("clock", lambda: NOW)
    monotonic = overrides.pop("monotonic", lambda: 0.0)
    disk_free = overrides.pop("disk_free_bytes", lambda: 10**12)
    return run_identity_worker(
        c,
        REGISTRY_PATH,
        transport=transport,
        config=_config(**overrides),
        clock=clock,
        monotonic=monotonic,
        disk_free_bytes=disk_free,
    )


def test_identity_worker_disabled_default_and_cli_returns_disabled(tmp_path: Path) -> None:
    env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(REPO_ROOT)}
    store = tmp_path / "cli_disabled"
    env["ARXIV_STORE_DIR"] = str(store)
    completed = subprocess.run(
        [sys.executable, "-m", "quality.identity_worker", "--once"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    payload = json.loads(completed.stdout)
    assert payload["enabled"] is False
    assert payload["status"] == "disabled"
    assert not store.exists()

    default_config = IdentityWorkerConfig()
    assert default_config.enabled is False
    assert IdentityWorkerConfig.from_env({}).enabled is False
    assert IdentityWorkerConfig.from_env(
        {"IDENTITY_ENRICHER_ENABLED": "1"}
    ).enabled is True
    with pytest.raises(IdentityWorkerError):
        IdentityWorkerConfig.from_env({"IDENTITY_ENRICHER_ENABLED": "maybe"})
    result = run_identity_worker(None, REGISTRY_PATH, config=default_config)
    assert result.enabled is False
    assert result.status == "disabled"
    assert disabled_report(default_config)["status"] == "disabled"
    assert result.to_dict()["status"] == "disabled"


def test_identity_worker_openalex_api_key_config_and_header_redaction(
    tmp_path: Path,
) -> None:
    secret = "openalex-worker-test-secret"
    configured = IdentityWorkerConfig.from_env(
        {"OPENALEX_API_KEY": f"  {secret}  "}
    )
    assert configured.api_key == secret
    assert secret not in repr(configured)
    assert IdentityWorkerConfig.from_env({"OPENALEX_API_KEY": "  "}).api_key is None
    for bad_key in (123, "bad\nkey", "bad\rkey", "x" * 4097):
        with pytest.raises(IdentityWorkerError):
            IdentityWorkerConfig.from_env({"OPENALEX_API_KEY": bad_key})

    c, _, _ = _new_store(tmp_path, "api_key_header")
    try:
        transport = _QueueTransport(_ok_response())
        result = _run_worker(c, transport, api_key=secret)
        assert result.ok is True
        assert result.status == "completed"
        request, _timeout_ms = transport.calls[0]
        assert request.headers["Authorization"] == f"Bearer {secret}"
        assert "api_key" not in request.path
        assert "api_key" not in request.url
        assert secret not in request.url
        assert secret not in repr(request)
        assert secret not in json.dumps(result.to_dict(), sort_keys=True)
        assert secret not in repr(_config(api_key=secret))
        for table, column in (
            ("quality_identity_observations", "normalized_payload_json"),
            ("quality_identity_resolutions", "resolution_json"),
        ):
            payloads = [
                str(row[0])
                for row in c.execute(f"SELECT {column} FROM {table}").fetchall()
            ]
            assert payloads
            assert all(secret not in payload for payload in payloads)
    finally:
        c.close()


def test_identity_worker_success_persists_verified_evidence_and_replays_idempotently(
    tmp_path: Path,
) -> None:
    c, _, _ = _new_store(tmp_path, "success")
    try:
        transport = _QueueTransport(_ok_response())
        result = _run_worker(c, transport)
        assert result.ok is True
        assert result.enabled is True
        assert result.status == "completed"
        assert result.claims == 1
        assert result.requests_sent == 1
        assert result.attempts_used == 1
        assert result.observations_written == 1
        assert result.resolutions_written == 1
        assert len(transport.calls) == 1
        request, timeout_ms = transport.calls[0]
        assert request.host == "api.openalex.org"
        assert request.path == f"/works?filter=doi:{_canonical_doi(ARXIV_ID)}&per-page=10"
        assert timeout_ms == 500
        outcome = result.outcomes[0]
        assert outcome.outcome == "found"
        assert outcome.identity_status == "identity_verified"
        assert outcome.pre_analysis_eligible is True
        assert outcome.observation_id is not None
        assert outcome.resolution_id is not None

        obs = c.execute(
            "SELECT * FROM quality_identity_observations WHERE observation_id=?",
            (outcome.observation_id,),
        ).fetchone()
        assert obs["provider"] == "openalex"
        assert obs["identity_provenance"] == "verified_exact"
        payload = json.loads(obs["normalized_payload_json"])
        assert payload["payload_version"] == 1
        assert payload["metadata_observation_fingerprint"] == outcome.metadata_observation_fingerprint
        assert payload["metadata_doi"] is None
        assert payload["outcome_status"] == "found"
        assert len(payload["observations"]) == 1

        resolution = c.execute(
            "SELECT * FROM quality_identity_resolutions WHERE resolution_id=?",
            (outcome.resolution_id,),
        ).fetchone()
        assert resolution["pre_analysis_eligible"] == 1
        assert resolution["identity_status"] == "identity_verified"
        assert resolution["registry_snapshot_id"].startswith("sha256:")
        assert resolution["metadata_observation_fingerprint"] == outcome.metadata_observation_fingerprint
        state_row = c.execute(
            "SELECT * FROM quality_identity_provider_state WHERE provider='openalex'"
        ).fetchone()
        assert state_row["health"] == "ok"
        assert state_row["consecutive_failures"] == 0
        assert state_row["last_outcome"] == "found"
        attempt = c.execute(
            "SELECT * FROM quality_identity_provider_attempts WHERE provider='openalex'"
        ).fetchone()
        assert attempt["outcome"] == "found"

        unrelated_before = {
            table: c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in ("papers", "paper_versions", "quality_arxiv_metadata_observations", "analysis_jobs")
        }
        second_transport = _QueueTransport()
        replay = _run_worker(c, second_transport)
        assert replay.status == "completed"
        assert second_transport.calls == []
        assert replay.observations_written == 0
        assert replay.resolutions_written == 0
        assert replay.outcomes[0].outcome == "cached_resolution"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 1
        for table, count in unrelated_before.items():
            assert c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == count

        # Same-token result replay is idempotent at the provider ledger boundary.
        token = int(attempt["fetch_token"])
        duplicate = commit_identity_provider_result(
            c,
            provider="openalex",
            fetch_token=token,
            outcome="found",
            received_at_ms=NOW,
            success=True,
        )
        assert duplicate.duplicate is True
        assert duplicate.accepted is False
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_provider_attempts WHERE provider='openalex'"
        ).fetchone()[0] == 1
    finally:
        c.close()


def test_identity_worker_parsed_outcomes_not_found_partial_mismatch_multiple(
    tmp_path: Path,
) -> None:
    cases = [
        (
            "not_found",
            HttpResponse(status=404, body=b""),
            "not_found",
            "identity_unverified",
            False,
        ),
        (
            "partial",
            HttpResponse(
                status=200,
                body=json.dumps(_envelope(_work_payload(title=""))).encode(),
            ),
            "partial",
            "identity_unverified",
            False,
        ),
        (
            "mismatched",
            _ok_response(works=[_work_payload(doi="https://doi.org/10.1000/other", ids_doi="https://doi.org/10.1000/other")]),
            "mismatched",
            "identity_unverified",
            False,
        ),
        (
            "multiple",
            _ok_response(
                works=[
                    _work_payload(),
                    _work_payload(work_id="W20002", title="Different Work", author_name="Other Author", author_id="A9999"),
                ]
            ),
            "multiple",
            "identity_conflict",
            False,
        ),
    ]
    for name, response, expected_outcome, expected_status, expected_eligible in cases:
        c, _, _ = _new_store(tmp_path, f"parsed_{name}")
        try:
            transport = _QueueTransport(response)
            result = _run_worker(c, transport)
            assert result.status == "completed", name
            outcome = result.outcomes[0]
            assert outcome.outcome == expected_outcome, (name, outcome)
            assert outcome.identity_status == expected_status, (name, outcome)
            assert outcome.pre_analysis_eligible is expected_eligible, (name, outcome)
            assert len(transport.calls) == 1
            state = get_identity_provider_state(c, "openalex")
            assert state is not None and state.health == "ok"
            assert state.last_outcome == expected_outcome
            obs = c.execute(
                "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=?",
                (ARXIV_ID,),
            ).fetchone()[0]
            assert obs == 1, name
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
                (ARXIV_ID,),
            ).fetchone()[0] == 1, name
        finally:
            c.close()


def test_identity_worker_failure_matrix_and_persistent_restart_pause(
    tmp_path: Path,
) -> None:
    cases = [
        (
            "429_with_retry_after",
            HttpResponse(status=429, headers={"Retry-After": "120"}, body=b""),
            "rate_limited",
            True,
            120_000,
            "paused",
        ),
        (
            "429_without_retry_after",
            HttpResponse(status=429, body=b""),
            "rate_limited",
            True,
            2000,
            "paused",
        ),
        (
            "429_zero_retry_after",
            HttpResponse(status=429, headers={"Retry-After": "0"}, body=b""),
            "rate_limited",
            True,
            2000,
            "paused",
        ),
        (
            "503_retry_after",
            HttpResponse(status=503, headers={"Retry-After": "5"}, body=b""),
            "server_error",
            True,
            5000,
            "degraded",
        ),
        (
            "timeout",
            TimeoutError("slow"),
            "timeout",
            True,
            1000,
            "degraded",
        ),
        (
            "malformed",
            HttpResponse(status=200, body=b"{not-json"),
            "malformed",
            False,
            1000,
            "degraded",
        ),
        (
            "oversized",
            HttpResponse(status=200, body=b"x" * 500),
            "oversized",
            False,
            1000,
            "degraded",
        ),
        (
            "auth_403",
            HttpResponse(status=403, body=b""),
            "authorization_failure",
            False,
            1000,
            "paused",
        ),
    ]
    for name, response, expected_outcome, retryable, expected_wait, expected_health in cases:
        c, _, _ = _new_store(tmp_path, f"failure_{name}")
        try:
            transport = _QueueTransport(response)
            overrides = {"max_response_bytes": 128} if name == "oversized" else {}
            result = _run_worker(c, transport, **overrides)
            outcome = result.outcomes[0]
            state = get_identity_provider_state(c, "openalex")
            assert state is not None
            if name in ("malformed", "oversized"):
                assert result.status == "completed", name
                assert result.stopped_reason is None, name
                expected_name = (
                    "candidate_terminal" if name == "oversized" else "candidate_failed"
                )
                assert outcome.outcome == expected_name, (name, outcome)
                assert outcome.reason == expected_outcome, (name, outcome)
                assert outcome.retryable is False, (name, outcome)
                assert outcome.wait_until_ms is None, (name, outcome)
                assert state.health == "ok", (name, state)
                assert identity_provider_wait_until(c, "openalex", NOW) is None
            else:
                assert result.status in ("waiting", "partial"), name
                assert result.stopped_reason == "provider_wait", name
                assert outcome.outcome == expected_outcome, (name, outcome)
                assert outcome.retryable is retryable, (name, outcome)
                assert outcome.wait_until_ms == NOW + expected_wait, (name, outcome)
                assert state.health == expected_health, (name, state)
                assert identity_provider_wait_until(c, "openalex", NOW) == NOW + expected_wait
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=?",
                (ARXIV_ID,),
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
                (ARXIV_ID,),
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT outcome FROM quality_identity_provider_attempts ORDER BY fetch_token DESC LIMIT 1"
            ).fetchone()[0] == expected_outcome
        finally:
            c.close()

    # Restart before pause deadline performs no request and preserves the deadline.
    c, _, _ = _new_store(tmp_path, "restart_pause")
    try:
        clock_state = {"now": NOW}
        first_transport = _QueueTransport(
            HttpResponse(status=429, headers={"Retry-After": "10"}, body=b"")
        )
        first = run_identity_worker(
            c,
            REGISTRY_PATH,
            transport=first_transport,
            config=_config(base_backoff_ms=1000, max_backoff_ms=4000),
            clock=lambda: clock_state["now"],
            monotonic=lambda: 0.0,
            disk_free_bytes=lambda: 10**12,
        )
        assert first.wait_until_ms == NOW + 10_000
        state_before = get_identity_provider_state(c, "openalex")
        paused_transport = _QueueTransport(_ok_response())
        paused = run_identity_worker(
            c,
            REGISTRY_PATH,
            transport=paused_transport,
            config=_config(base_backoff_ms=1000, max_backoff_ms=11000),
            clock=lambda: clock_state["now"],
            monotonic=lambda: 0.0,
            disk_free_bytes=lambda: 10**12,
        )
        assert paused.status == "waiting"
        assert paused.stopped_reason == "provider_wait"
        assert paused.wait_until_ms == NOW + 10_000
        assert paused_transport.calls == []
        assert get_identity_provider_state(c, "openalex") == state_before

        clock_state["now"] = NOW + 10_000
        recovered_transport = _QueueTransport(_ok_response())
        recovered = run_identity_worker(
            c,
            REGISTRY_PATH,
            transport=recovered_transport,
            config=_config(base_backoff_ms=1000, max_backoff_ms=11000),
            clock=lambda: clock_state["now"],
            monotonic=lambda: 0.0,
            disk_free_bytes=lambda: 10**12,
        )
        assert recovered.status == "completed"
        assert len(recovered_transport.calls) == 1
        assert recovered.outcomes[0].outcome == "found"
        state_after = get_identity_provider_state(c, "openalex")
        assert state_after is not None and state_after.health == "ok"
        assert state_after.consecutive_failures == 0
    finally:
        c.close()


def test_identity_worker_mismatch_is_bound_to_metadata_fingerprint_and_reclassified(
    tmp_path: Path,
) -> None:
    c, _, _ = _new_store(tmp_path, "mismatch_binding", seed=False)
    try:
        _seed_metadata(c, doi="10.1000/old", fetch_token=1, revision=1, observed_at=1000)
        journal_work = _work_payload(
            doi="https://doi.org/10.1000/new",
            ids_doi="https://doi.org/10.1000/new",
        )
        first_transport = _QueueTransport(_ok_response(works=[journal_work]))
        first = _run_worker(c, first_transport)
        assert first.outcomes[0].outcome == "mismatched"
        assert first.outcomes[0].pre_analysis_eligible is False
        old_obs = c.execute(
            "SELECT * FROM quality_identity_observations WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()
        old_payload = json.loads(old_obs["normalized_payload_json"])
        old_fp = old_payload["metadata_observation_fingerprint"]
        assert old_payload["metadata_doi"] == "10.1000/old"
        old_resolution = c.execute(
            "SELECT * FROM quality_identity_resolutions WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()
        assert old_resolution["metadata_observation_fingerprint"] == old_fp
        assert old_resolution["pre_analysis_eligible"] == 0

        # Change metadata DOI; old mismatch observation/resolution must not be reused.
        _seed_metadata(c, doi="10.1000/new", fetch_token=2, revision=2, observed_at=1200)
        second_transport = _QueueTransport(_ok_response(works=[journal_work]))
        second = _run_worker(c, second_transport)
        assert len(second_transport.calls) == 1
        outcome = second.outcomes[0]
        assert outcome.outcome == "found"
        assert outcome.pre_analysis_eligible is True
        assert outcome.metadata_observation_fingerprint != old_fp
        new_obs = c.execute(
            "SELECT * FROM quality_identity_observations WHERE arxiv_id=? ORDER BY fetch_token DESC LIMIT 1",
            (ARXIV_ID,),
        ).fetchone()
        new_payload = json.loads(new_obs["normalized_payload_json"])
        assert new_payload["metadata_observation_fingerprint"] == outcome.metadata_observation_fingerprint
        assert new_payload["metadata_doi"] == "10.1000/new"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 2
        latest_resolution = c.execute(
            "SELECT * FROM quality_identity_resolutions WHERE arxiv_id=? ORDER BY resolution_id DESC LIMIT 1",
            (ARXIV_ID,),
        ).fetchone()
        assert latest_resolution["identity_status"] == "identity_verified"
        assert latest_resolution["pre_analysis_eligible"] == 1
        assert latest_resolution["metadata_observation_fingerprint"] == outcome.metadata_observation_fingerprint
    finally:
        c.close()


def test_identity_worker_ceilings_are_bounded_and_resumable(tmp_path: Path) -> None:
    # Request ceiling processes one candidate, then resumes on a later invocation.
    c, _, _ = _new_store(tmp_path, "request_ceiling", seed=False)
    try:
        _seed_metadata(c, ARXIV_ID, 1, fetch_token=1, revision=1, observed_at=1000)
        pid = "2605.99999"
        _seed_metadata(c, pid, 1, fetch_token=2, revision=2, observed_at=1000)
        transport = _QueueTransport(
            _ok_response(ARXIV_ID),
            _ok_response(pid),
        )
        first = _run_worker(c, transport, max_requests=1)
        assert first.status == "partial"
        assert first.stopped_reason == "request_ceiling"
        assert first.requests_sent == 1
        assert len(transport.calls) == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
            (pid,),
        ).fetchone()[0] == 0
        second_transport = _QueueTransport(_ok_response(pid))
        second = _run_worker(c, second_transport, max_requests=1)
        assert second.status == "completed"
        assert len(second_transport.calls) == 1
        assert _canonical_doi(pid) in second_transport.calls[0][0].path
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
            (pid,),
        ).fetchone()[0] == 1
    finally:
        c.close()

    c, _, _ = _new_store(tmp_path, "attempt_ceiling", seed=False)
    try:
        _seed_metadata(c, ARXIV_ID, 1, fetch_token=1, revision=1, observed_at=1000)
        pid = "2605.99998"
        _seed_metadata(c, pid, 1, fetch_token=2, revision=2, observed_at=1000)
        transport = _QueueTransport(_ok_response(ARXIV_ID), _ok_response(pid))
        result = _run_worker(c, transport, max_attempts=1)
        assert result.status == "partial"
        assert result.stopped_reason == "attempt_ceiling"
        assert result.attempts_used == 1
        assert len(transport.calls) == 1
    finally:
        c.close()

    # Elapsed and disk ceilings stop before admission/transport.
    for name, overrides in (
        ("elapsed_ceiling", {"max_elapsed_ms": 0}),
        ("disk_ceiling", {"min_free_bytes": 100}),
    ):
        c, _, _ = _new_store(tmp_path, name)
        try:
            transport = _QueueTransport(_ok_response())
            kwargs = {"disk_free_bytes": lambda: 10} if name == "disk_ceiling" else {}
            result = _run_worker(c, transport, **overrides, **kwargs)
            assert result.status == "partial"
            assert result.stopped_reason == name
            assert transport.calls == []
            assert result.requests_sent == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_observations"
            ).fetchone()[0] == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_resolutions"
            ).fetchone()[0] == 0
            assert get_identity_provider_state(c, "openalex") is None
        finally:
            c.close()


def test_identity_worker_rejects_active_transaction_and_fences_concurrent_writer(
    tmp_path: Path,
) -> None:
    c, db_path, store = _new_store(tmp_path, "tx_and_fence")
    try:
        c.execute("BEGIN IMMEDIATE")
        transport = _QueueTransport(_ok_response())
        with pytest.raises(IdentityWorkerError) as exc_info:
            _run_worker(c, transport)
        assert "active_transaction" in str(exc_info.value)
        assert transport.calls == []
        c.execute("ROLLBACK")

        # A concurrent writer updates provider state and inserts a newer observation
        # while the request is in flight; the stale worker result must be fenced.
        other = sqlite3.connect(str(db_path), isolation_level=None)
        other.row_factory = sqlite3.Row

        def concurrent_write(request):
            with write_tx(other):
                other.execute(
                    "UPDATE quality_identity_provider_state SET revision=999999 WHERE provider='openalex'"
                )
                other.execute(
                    """INSERT INTO quality_identity_observations (
                           arxiv_id, version, provider, fetch_token, observed_at,
                           source, source_version, identity_provenance,
                           normalized_payload_json
                       ) VALUES (?, 1, 'openalex', 999999, ?, 'openalex',
                                 'openalex_work_v1', 'verified_exact', '{}')""",
                    (ARXIV_ID, NOW),
                )

        transport2 = _QueueTransport(_ok_response())
        transport2.before_call = concurrent_write
        fenced = _run_worker(c, transport2)
        assert fenced.outcomes[0].outcome == "stale_fenced"
        assert fenced.status == "partial"
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=? AND fetch_token=999999",
            (ARXIV_ID,),
        ).fetchone()[0] == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 1
        other.close()
    finally:
        c.close()


def test_identity_worker_no_request_path_imports_and_storage_helper_guards() -> None:
    for path in (
        REPO_ROOT / "consumer" / "queue.py",
        REPO_ROOT / "publisher" / "publisher.py",
        REPO_ROOT / "deploy" / "api" / "server.py",
        REPO_ROOT / "producer" / "producer.py",
    ):
        text = path.read_text(encoding="utf-8")
        assert "identity_worker" not in text
        assert "OpenAlexWorkAdapter" not in text
        assert "acquisition.openalex" not in text

    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, quality.identity_worker\n"
                "assert 'consumer' not in sys.modules\n"
                "assert 'publisher' not in sys.modules\n"
                "assert 'deploy.api' not in sys.modules\n"
                "print('isolated')\n"
            ),
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        env={"PATH": "", "PYTHONPATH": str(REPO_ROOT)},
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "isolated"


def test_identity_worker_backoff_and_provider_state_helpers(tmp_path: Path) -> None:
    c, _, _ = _new_store(tmp_path, "backoff_helpers")
    try:
        from quality.identity_storage import admit_identity_provider_request

        admission = admit_identity_provider_request(
            c, provider="openalex", now_ms=NOW, min_interval_ms=5000
        )
        assert admission.fetch_token is not None
        assert admission.wait_until_ms is None
        wait = identity_provider_wait_until(
            c, "openalex", NOW + 1000, min_interval_ms=5000
        )
        assert wait == NOW + 5000
        blocked = admit_identity_provider_request(
            c, provider="openalex", now_ms=NOW + 1000, min_interval_ms=5000
        )
        assert blocked.fetch_token is None
        assert blocked.wait_until_ms == NOW + 5000
        token = admission.fetch_token
        first = commit_identity_provider_result(
            c,
            provider="openalex",
            fetch_token=token,
            outcome="server_error",
            received_at_ms=NOW,
            success=False,
            error_class="server_error",
            base_backoff_ms=1000,
            max_backoff_ms=4000,
        )
        assert first.accepted is True
        assert first.wait_until_ms == NOW + 1000
        second_admission = admit_identity_provider_request(
            c, provider="openalex", now_ms=NOW + 1000, min_interval_ms=0
        )
        assert second_admission.fetch_token is not None
        second = commit_identity_provider_result(
            c,
            provider="openalex",
            fetch_token=second_admission.fetch_token,
            outcome="server_error",
            received_at_ms=NOW + 1000,
            success=False,
            error_class="server_error",
            base_backoff_ms=1000,
            max_backoff_ms=4000,
        )
        assert second.wait_until_ms == NOW + 1000 + 2000
        stale = commit_identity_provider_result(
            c,
            provider="openalex",
            fetch_token=token,
            outcome="found",
            received_at_ms=NOW + 1000,
            success=True,
        )
        assert stale.stale is True
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_provider_attempts WHERE provider='openalex'"
        ).fetchone()[0] == 2
    finally:
        c.close()


def test_identity_worker_cutoff_change_reclassifies_cached_observation(
    tmp_path: Path,
) -> None:
    c, _, _ = _new_store(tmp_path, "cutoff_reclassify")
    try:
        first_transport = _QueueTransport(_ok_response())
        first = _run_worker(c, first_transport, evidence_cutoff_ms=NOW - 1)
        assert len(first_transport.calls) == 1
        first_outcome = first.outcomes[0]
        assert first_outcome.outcome == "found"
        assert first_outcome.pre_analysis_eligible is False
        assert first_outcome.resolution_id is not None

        # Same metadata and cached observation, broadened cutoff: must reclassify
        # instead of reusing the earlier cutoff's resolution, without a new fetch.
        second_transport = _QueueTransport()
        second = _run_worker(c, second_transport, evidence_cutoff_ms=NOW)
        assert second_transport.calls == []
        assert second.status == "completed"
        second_outcome = second.outcomes[0]
        assert second_outcome.outcome == "cached_observation"
        assert second_outcome.pre_analysis_eligible is True
        assert second_outcome.identity_status == "identity_verified"
        assert second_outcome.observation_id == first_outcome.observation_id
        assert second_outcome.resolution_id != first_outcome.resolution_id
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 1
        cutoffs = [
            row["evidence_cutoff_ms"]
            for row in c.execute(
                """SELECT evidence_cutoff_ms FROM quality_identity_resolutions
                   WHERE arxiv_id=? ORDER BY resolution_id ASC""",
                (ARXIV_ID,),
            ).fetchall()
        ]
        assert cutoffs == [NOW - 1, NOW]

        # Same cutoff on replay reuses the new resolution as cached_resolution.
        third_transport = _QueueTransport()
        third = _run_worker(c, third_transport, evidence_cutoff_ms=NOW)
        assert third_transport.calls == []
        assert third.outcomes[0].outcome == "cached_resolution"
        assert third.outcomes[0].resolution_id == second_outcome.resolution_id
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions WHERE arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 2
    finally:
        c.close()
