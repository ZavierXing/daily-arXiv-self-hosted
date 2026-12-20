"""Offline Semantic Scholar supplemental adapter/enricher tests."""

from __future__ import annotations

import ast
import copy
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

import test_authorization_manifest as auth_base
import test_identity_worker as wb
from acquisition.semantic_scholar import (
    SemanticScholarCeilingCallbacks,
    SemanticScholarCeilingExceeded,
    SemanticScholarConfig,
    SemanticScholarIdentityAdapter,
    default_semantic_scholar_https_transport,
    fetch_semantic_scholar_identity,
    semantic_scholar_identity_request,
)
from acquisition.transport import HttpRequest, HttpResponse
from publisher.curated import (
    CuratedPublicationConfig,
    load_curated_context,
    select_curated_records,
)
from publisher.selection import resolve_selection_context
from quality.authorization import (
    _load_latest_verified_semantic_scholar_observations,
    apply_authorization_manifest,
    load_current_verified_metadata,
    load_current_verified_observations,
    validate_authorization_current,
)
from quality.identity import AnalysisCandidate, curated_publishable, pre_analysis_eligible
from quality.identity_models import (
    AnalysisAuthorization,
    IdentityContractError,
    canonical_arxiv_doi,
    metadata_observation_fingerprint,
)
from quality.identity_storage import (
    IdentityProviderAdmission,
    get_identity_candidate_attempt,
    get_identity_provider_state,
    record_identity_candidate_failure,
    record_identity_observation,
)
from quality.identity_worker_payload import (
    IdentityWorkerError,
    _deserialize_semantic_scholar_observations,
    _serialize_semantic_scholar_observation,
)
from quality.registry import load_registry_bundle
from quality.screening import screen_snapshot
from quality.semantic_scholar import (
    S2_STATUS_AMBIGUOUS,
    S2_STATUS_AUTH_FAILURE,
    S2_STATUS_CEILING_EXCEEDED,
    S2_STATUS_HTTP_ERROR,
    S2_STATUS_INVALID_IDENTIFIER,
    S2_STATUS_MALFORMED,
    S2_STATUS_MISMATCHED,
    S2_STATUS_NETWORK_ERROR,
    S2_STATUS_NOT_FOUND,
    S2_STATUS_OVERSIZED,
    S2_STATUS_RATE_LIMITED,
    S2_STATUS_REDIRECT,
    S2_STATUS_REDIRECT_REJECTED,
    S2_STATUS_SERVER_ERROR,
    S2_STATUS_TIMEOUT,
    S2_STATUS_VERIFIED,
    SEMANTIC_SCHOLAR_API_HOST,
    SEMANTIC_SCHOLAR_API_PORT,
    SEMANTIC_SCHOLAR_IDENTITY_FIELDS,
    SEMANTIC_SCHOLAR_SOURCE_VERSION,
    canonical_semantic_scholar_request_identity,
    classify_semantic_scholar_identity_response,
    parse_semantic_scholar_identity_payload,
    semantic_scholar_identity_lookup_path,
    validate_semantic_scholar_redirect,
)
from quality.semantic_scholar_worker import (
    IdentityWorkerError as WorkerPayloadError,
    SemanticScholarWorkerConfig,
    SemanticScholarWorkerError,
    disabled_report,
    main as semantic_scholar_main,
    run_semantic_scholar_worker,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
REGISTRY_PATH = REPO_ROOT / "tests" / "fixtures" / "registry_v1"
REGISTRY = load_registry_bundle(REGISTRY_PATH)
ARXIV_ID = wb.ARXIV_ID
VERSION = 1
TITLE = wb.TITLE
NOW = wb.NOW
SECRET = "s2-secret-canary-987654"


def _s2_config(**overrides: Any) -> SemanticScholarWorkerConfig:
    values: dict[str, Any] = {
        "enabled": True,
        "min_interval_ms": 0,
        "timeout_ms": 500,
        "total_timeout_ms": 1000,
        "max_response_bytes": 262144,
        "max_redirects": 2,
        "max_candidate_attempts": 3,
        "max_requests": 20,
        "max_attempts": 20,
        "batch_size": 20,
        "ttl_ms": 2_592_000_000,
        "base_backoff_ms": 1000,
        "max_backoff_ms": 4000,
        "rate_limit_backoff_ms": 2000,
        "max_elapsed_ms": 60_000,
        "min_free_bytes": 0,
        "evidence_cutoff_ms": None,
    }
    values.update(overrides)
    return SemanticScholarWorkerConfig(**values)


def _s2_payload(
    arxiv_id: str = ARXIV_ID,
    *,
    paper_id: str = "S2PAPER1",
    title: str | None = TITLE,
    authors: list[dict[str, Any]] | None = None,
    external_ids: dict[str, Any] | None = None,
    venue: str | None = "NeurIPS",
    publication_venue: Any = None,
    doi: str | None = None,
) -> dict[str, Any]:
    if authors is None:
        authors = [
            {
                "authorId": "S2A1001",
                "name": "Tri Dao",
                "affiliations": ["Princeton University"],
            }
        ]
    if external_ids is None:
        external_ids = {"ArXiv": arxiv_id}
        if doi is not None:
            external_ids["DOI"] = doi
    payload: dict[str, Any] = {
        "paperId": paper_id,
        "externalIds": external_ids,
        "authors": authors,
    }
    if title is not None:
        payload["title"] = title
    if venue is not None:
        payload["venue"] = venue
    if publication_venue is None:
        publication_venue = {"name": "Neural Information Processing Systems"}
    if publication_venue is not None:
        payload["publicationVenue"] = publication_venue
    return payload


def _s2_response(
    payload: Any = None,
    *,
    status: int = 200,
    headers: dict[str, str] | None = None,
    body: Any = None,
    text: str | None = None,
    error_class: str | None = None,
) -> HttpResponse:
    if body is None and text is None and payload is not None:
        body = json.dumps(payload).encode("utf-8")
    return HttpResponse(
        status=status,
        headers=headers or {},
        body=body,
        text=text,
        error_class=error_class,
    )


def _run_s2(
    c: sqlite3.Connection,
    transport: Any,
    *,
    candidates: Any = None,
    clock: Any = None,
    monotonic: Any = None,
    free_bytes: Any = None,
    **overrides: Any,
):
    return run_semantic_scholar_worker(
        c,
        REGISTRY_PATH,
        candidates=[(ARXIV_ID, VERSION)] if candidates is None else candidates,
        config=_s2_config(**overrides),
        transport=transport,
        clock=clock if clock is not None else (lambda: NOW + 10),
        monotonic=monotonic if monotonic is not None else (lambda: 0.0),
        free_bytes_fn=free_bytes if free_bytes is not None else (lambda: 10**12),
    )


def _seed_openalex(c: sqlite3.Connection, *, authors: tuple[str, ...] | None = None):
    if authors is not None:
        # Replace metadata authors and make the OpenAlex work match them.
        metadata = load_current_verified_metadata(c, ARXIV_ID, VERSION)
        assert metadata is not None
        return metadata
    result = wb._run_worker(c, wb._QueueTransport(wb._ok_response()))
    assert result.status == "completed"
    return result


def _latest_resolution(c: sqlite3.Connection) -> sqlite3.Row:
    row = c.execute(
        "SELECT * FROM quality_identity_resolutions ORDER BY resolution_id DESC LIMIT 1"
    ).fetchone()
    assert row is not None
    return row


def _auth_from_latest(c: sqlite3.Connection) -> AnalysisAuthorization:
    row = _latest_resolution(c)
    return AnalysisAuthorization(
        batch_id="batch-s2",
        report_id="report-s2",
        arxiv_id=ARXIV_ID,
        version=VERSION,
        analysis_profile="current",
        resolution_fingerprint=str(row["resolution_fingerprint"]),
        metadata_observation_fingerprint=str(row["metadata_observation_fingerprint"]),
        registry_snapshot_id=str(row["registry_snapshot_id"]),
        identity_rule_version=str(row["identity_rule_version"]),
        eligibility_rule_version=str(row["eligibility_rule_version"]),
        state="active",
        expires_at_ms=None,
    )


def _curated_allowed(c: sqlite3.Connection) -> bool:
    metadata = load_current_verified_metadata(c, ARXIV_ID, VERSION)
    assert metadata is not None
    fp = metadata_observation_fingerprint(metadata)
    observations = load_current_verified_observations(c, metadata, fp)
    assert observations is not None
    candidate = AnalysisCandidate(
        arxiv_id=ARXIV_ID,
        version=VERSION,
        analysis_profile="current",
        decision="INCLUDE",
        relevance=8,
        updated_at=100,
    )
    return curated_publishable(
        candidate,
        metadata,
        REGISTRY,
        observations,
        decisions=("INCLUDE",),
        current_profile="current",
        legacy_profiles=(),
        evidence_cutoff_ms=None,
    )


def _make_snapshot_copy(
    tmp_path: Path, c: sqlite3.Connection, name: str
) -> Path:
    with auth_base.write_tx(c):
        c.execute(
            """INSERT OR IGNORE INTO analysis_jobs (
                   arxiv_id, version, analysis_profile, status, created_at
               ) VALUES (?, 1, 'current', 'PENDING', 1000)""",
            (ARXIV_ID,),
        )
        c.execute(
            """INSERT OR IGNORE INTO analysis_results (
                   arxiv_id, version, analysis_profile, input_hash, prompt_version,
                   decision, relevance, payload_json, created_at, updated_at
               ) VALUES (?, 1, 'current', 'ih', 'pv', 'INCLUDE', 8, '{}', 100, 100)""",
            (ARXIV_ID,),
        )
    source_path = Path(c.execute("PRAGMA database_list").fetchone()[2])
    out_dir = tmp_path / name
    out_dir.mkdir()
    target_path = out_dir / "snapshot.sqlite3"
    source = sqlite3.connect(str(source_path))
    target = sqlite3.connect(str(target_path))
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()
    return target_path


def test_request_identity_path_and_payload_parser_contract() -> None:
    assert SEMANTIC_SCHOLAR_API_HOST == "api.semanticscholar.org"
    assert SEMANTIC_SCHOLAR_API_PORT == 443
    assert SEMANTIC_SCHOLAR_SOURCE_VERSION == "semantic_scholar_graph_v1"
    assert (
        SEMANTIC_SCHOLAR_IDENTITY_FIELDS
        == "paperId,title,externalIds,authors.authorId,authors.name,"
        "authors.affiliations,venue,publicationVenue"
    )
    assert canonical_semantic_scholar_request_identity(
        f"{ARXIV_ID}v{VERSION}"
    ) == (ARXIV_ID, VERSION)
    assert canonical_semantic_scholar_request_identity(ARXIV_ID, VERSION) == (
        ARXIV_ID,
        VERSION,
    )
    assert semantic_scholar_identity_lookup_path(ARXIV_ID, VERSION) == (
        f"/graph/v1/paper/arXiv:{ARXIV_ID}?fields={SEMANTIC_SCHOLAR_IDENTITY_FIELDS}"
    )
    for bad_id, bad_version in (
        ("", 1),
        ("bad", 1),
        (ARXIV_ID, True),
        (ARXIV_ID, 0),
        (f"{ARXIV_ID}v2", 1),
    ):
        with pytest.raises(IdentityContractError):
            canonical_semantic_scholar_request_identity(bad_id, bad_version)
    with pytest.raises(IdentityContractError):
        semantic_scholar_identity_lookup_path(ARXIV_ID)

    payload = _s2_payload(doi="https://doi.org/10.1234/journal.1")
    parsed = parse_semantic_scholar_identity_payload(
        payload,
        ARXIV_ID,
        VERSION,
        observed_at=NOW,
        observation_id=77,
        fetch_token=12,
        revision=3,
    )
    assert parsed.status == S2_STATUS_VERIFIED
    assert parsed.supplemental_status == "verified"
    assert parsed.paper_id == "S2PAPER1"
    assert parsed.author_ids == ("S2A1001",)
    assert parsed.affiliations == ("Princeton University",)
    assert len(parsed.observations) == 1
    observation = parsed.observations[0]
    assert observation.provider == "semantic_scholar"
    assert observation.work_id == "S2PAPER1"
    assert observation.arxiv_id == ARXIV_ID
    assert observation.version == VERSION
    assert observation.title == TITLE
    assert observation.authors[0].name == "Tri Dao"
    assert observation.authors[0].author_id == "S2A1001"
    assert observation.authors[0].raw_affiliations == ("Princeton University",)
    assert observation.authors[0].institutions == ()
    assert observation.observed_at == NOW
    assert observation.observation_id == 77
    assert observation.fetch_token == 12
    assert observation.revision == 3
    assert observation.source_version == SEMANTIC_SCHOLAR_SOURCE_VERSION
    assert observation.linked_dois == (
        "10.1234/journal.1",
        canonical_arxiv_doi(ARXIV_ID),
    )
    assert observation.doi == "10.1234/journal.1"

    ambiguous_cases = [
        [{"authorId": None, "name": "Tri Dao", "affiliations": []}],
        [{"authorId": "S2A1", "name": "", "affiliations": []}],
        [
            {"authorId": "S2A1", "name": "Tri Dao", "affiliations": []},
            {"authorId": "S2A1", "name": "Tri Dao", "affiliations": []},
        ],
    ]
    for authors in ambiguous_cases:
        outcome = classify_semantic_scholar_identity_response(
            _s2_response(_s2_payload(authors=authors)),
            ARXIV_ID,
            VERSION,
            now_ms=NOW,
        )
        assert outcome.status == S2_STATUS_AMBIGUOUS
        assert outcome.supplemental_status == "ambiguous"
        assert len(outcome.observations) == 1

    missing_ext = classify_semantic_scholar_identity_response(
        _s2_response(_s2_payload(external_ids={})), ARXIV_ID, VERSION, now_ms=NOW
    )
    assert missing_ext.status == S2_STATUS_MISMATCHED
    assert missing_ext.supplemental_status == "error"
    assert missing_ext.observations == ()
    wrong_ext = classify_semantic_scholar_identity_response(
        _s2_response(_s2_payload(external_ids={"ArXiv": "2605.99999"})),
        ARXIV_ID,
        VERSION,
        now_ms=NOW,
    )
    assert wrong_ext.status == S2_STATUS_MISMATCHED
    assert wrong_ext.observations == ()

    malformed_payloads = [
        _s2_payload(paper_id=""),
        _s2_payload(external_ids="bad"),
        _s2_payload(title=123),
        _s2_payload(authors={"not": "list"}),
        _s2_payload(authors=[{"authorId": 1, "name": "Tri Dao"}]),
        _s2_payload(authors=[{"authorId": "A1", "name": 3}]),
        _s2_payload(authors=[{"authorId": "A1", "name": "Tri Dao", "affiliations": "x"}]),
        _s2_payload(venue=5),
        _s2_payload(publication_venue="bad"),
        _s2_payload(doi="not a doi"),
    ]
    for bad in malformed_payloads:
        outcome = classify_semantic_scholar_identity_response(
            _s2_response(bad), ARXIV_ID, VERSION, now_ms=NOW
        )
        assert outcome.status == S2_STATUS_MALFORMED
        assert outcome.observations == ()

    # Missing title is allowed and becomes an empty title.
    missing_title = classify_semantic_scholar_identity_response(
        _s2_response(_s2_payload(title=None)), ARXIV_ID, VERSION, now_ms=NOW
    )
    assert missing_title.status == S2_STATUS_VERIFIED
    assert missing_title.observations[0].title == ""


def test_classifier_status_retry_redirect_and_strict_json_matrix() -> None:
    def classify(response: Any, **kwargs: Any):
        return classify_semantic_scholar_identity_response(
            response, ARXIV_ID, VERSION, now_ms=NOW, **kwargs
        )

    not_found = classify(_s2_response(status=404, body=b""))
    assert not_found.status == S2_STATUS_NOT_FOUND
    assert not_found.supplemental_status == "not_found"
    assert not_found.retryable is False
    assert not_found.observations == ()

    limited = classify(_s2_response(status=429, headers={"Retry-After": "5"}))
    assert limited.status == S2_STATUS_RATE_LIMITED
    assert limited.supplemental_status == "rate_limited"
    assert limited.retryable is True
    assert limited.retry_after_ms == 5000
    assert limited.wait_until_ms == NOW + 5000
    limited_default = classify(_s2_response(status=429))
    assert limited_default.status == S2_STATUS_RATE_LIMITED
    assert limited_default.retry_after_ms is None

    assert classify(_s2_response(status=401)).status == S2_STATUS_AUTH_FAILURE
    assert classify(_s2_response(status=403)).status == S2_STATUS_AUTH_FAILURE
    rate_403 = classify(
        _s2_response(status=403, headers={"X-RateLimit-Remaining": "0"})
    )
    assert rate_403.status == S2_STATUS_RATE_LIMITED
    auth_403 = classify(
        _s2_response(
            status=403,
            headers={
                "X-RateLimit-Remaining": "0",
                "WWW-Authenticate": "Bearer",
            },
        )
    )
    assert auth_403.status == S2_STATUS_AUTH_FAILURE

    server = classify(_s2_response(status=503, headers={"Retry-After": "2"}))
    assert server.status == S2_STATUS_SERVER_ERROR
    assert server.retryable is True
    assert server.reason == "http_503"
    assert server.wait_until_ms == NOW + 2000
    assert classify(_s2_response(status=418)).status == S2_STATUS_HTTP_ERROR

    timeout = classify(_s2_response(status=None, error_class="timeout"))
    assert timeout.status == S2_STATUS_TIMEOUT
    assert timeout.retryable is True
    network = classify(_s2_response(status=None, error_class="network_error"))
    assert network.status == S2_STATUS_NETWORK_ERROR
    assert network.retryable is True
    oversized_error = classify(
        _s2_response(status=None, error_class="response_too_large")
    )
    assert oversized_error.status == S2_STATUS_OVERSIZED
    assert oversized_error.observations == ()

    oversized_body = classify(
        _s2_response(_s2_payload()), max_response_bytes=32
    )
    assert oversized_body.status == S2_STATUS_OVERSIZED
    assert oversized_body.observations == ()
    for raw in (
        b"{not-json",
        b'{"paperId":"dup","paperId":"dup"}',
        b'{"paperId": NaN}',
        b"[]",
    ):
        malformed = classify(_s2_response(status=200, body=raw))
        assert malformed.status == S2_STATUS_MALFORMED
        assert malformed.observations == ()

    requested_path = semantic_scholar_identity_lookup_path(ARXIV_ID, VERSION)
    safe = validate_semantic_scholar_redirect(
        f"https://{SEMANTIC_SCHOLAR_API_HOST}{requested_path}", requested_path
    )
    assert safe == requested_path
    for bad_location in (
        "https://evil.example" + requested_path,
        "https://api.semanticscholar.org/other",
        requested_path.replace("title,", ""),
        "//api.semanticscholar.org" + requested_path,
    ):
        assert validate_semantic_scholar_redirect(bad_location, requested_path) is None
    redirect = classify(
        _s2_response(
            status=302,
            headers={"Location": f"https://{SEMANTIC_SCHOLAR_API_HOST}{requested_path}"},
        )
    )
    assert redirect.status == S2_STATUS_REDIRECT
    assert redirect.redirect_path == requested_path
    rejected = classify(
        _s2_response(
            status=302,
            headers={"Location": "https://evil.example" + requested_path},
        )
    )
    assert rejected.status == S2_STATUS_REDIRECT_REJECTED
    assert rejected.reason == "unsafe_redirect"


def test_adapter_request_auth_bounds_redirects_ceiling_and_config() -> None:
    request = semantic_scholar_identity_request(
        ARXIV_ID, VERSION, api_key=SECRET
    )
    assert request.method == "GET"
    assert request.scheme == "https"
    assert request.host == SEMANTIC_SCHOLAR_API_HOST
    assert request.port == 443
    assert request.path == semantic_scholar_identity_lookup_path(ARXIV_ID, VERSION)
    assert request.headers["Accept"] == "application/json"
    assert request.headers["User-Agent"] == "daily-arxiv-quality"
    assert request.headers["x-api-key"] == SECRET
    assert SECRET not in repr(request)
    no_key = semantic_scholar_identity_request(ARXIV_ID, VERSION, api_key=" ")
    assert "x-api-key" not in no_key.headers

    cfg = SemanticScholarConfig(api_key=SECRET)
    assert SECRET not in repr(cfg)
    env_cfg = SemanticScholarConfig.from_env(
        {
            "SEMANTIC_SCHOLAR_API_KEY": SECRET,
            "SEMANTIC_SCHOLAR_TIMEOUT_MS": "250",
            "SEMANTIC_SCHOLAR_TOTAL_TIMEOUT_MS": "900",
            "SEMANTIC_SCHOLAR_MAX_RESPONSE_BYTES": "2048",
            "SEMANTIC_SCHOLAR_MAX_REDIRECTS": "1",
        }
    )
    assert env_cfg.timeout_ms == 250
    assert env_cfg.total_timeout_ms == 900
    assert env_cfg.max_response_bytes == 2048
    assert env_cfg.max_redirects == 1
    assert env_cfg.api_key == SECRET
    assert SECRET not in repr(env_cfg)
    with pytest.raises(ValueError) as exc_info:
        SemanticScholarConfig.from_env({"SEMANTIC_SCHOLAR_TIMEOUT_MS": "bad"})
    assert SECRET not in str(exc_info.value)
    with pytest.raises(ValueError):
        SemanticScholarConfig(timeout_ms=0)
    with pytest.raises(ValueError):
        SemanticScholarConfig(api_key=123)  # type: ignore[arg-type]

    calls: list[tuple[HttpRequest, int]] = []

    def transport(req: HttpRequest, timeout_ms: int) -> HttpResponse:
        calls.append((req, timeout_ms))
        return _s2_response(_s2_payload())

    adapter = SemanticScholarIdentityAdapter(
        transport=transport,
        config=SemanticScholarConfig(
            timeout_ms=500,
            total_timeout_ms=1200,
            max_response_bytes=4096,
            max_redirects=2,
            api_key=SECRET,
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    outcome = adapter.fetch(
        ARXIV_ID,
        VERSION,
        observation_id=301,
        fetch_token=44,
        revision=7,
    )
    assert outcome.status == S2_STATUS_VERIFIED
    assert outcome.sent is True
    assert outcome.sent_count == 1
    assert outcome.fetch_token == 44
    assert outcome.received_at_ms == NOW
    assert outcome.observations[0].observed_at == NOW
    assert outcome.observations[0].fetch_token == 44
    assert outcome.observations[0].observation_id == 301
    assert len(calls) == 1
    sent_request, timeout_ms = calls[0]
    assert sent_request.headers["x-api-key"] == SECRET
    assert sent_request.max_response_bytes == 4096
    assert timeout_ms == 500
    if hasattr(outcome, "request"):
        assert SECRET not in repr(outcome)

    for bad_id, bad_version in (("bad", 1), (ARXIV_ID, True), (ARXIV_ID, 0)):
        invalid = adapter.fetch(bad_id, bad_version)
        assert invalid.status == S2_STATUS_INVALID_IDENTIFIER
        assert invalid.sent is False
    assert len(calls) == 1

    def forbidden_transport(req: HttpRequest, timeout_ms: int) -> HttpResponse:
        raise AssertionError("transport must not be called")

    denied = fetch_semantic_scholar_identity(
        ARXIV_ID,
        VERSION,
        transport=forbidden_transport,
        ceiling_callbacks=SemanticScholarCeilingCallbacks(
            before_request=lambda hop: False
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert denied.status == S2_STATUS_CEILING_EXCEEDED
    assert denied.reason == "request_ceiling"
    assert denied.sent is False
    elapsed = fetch_semantic_scholar_identity(
        ARXIV_ID,
        VERSION,
        transport=forbidden_transport,
        ceiling_callbacks=SemanticScholarCeilingCallbacks(
            remaining_elapsed_ms=lambda: 0
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert elapsed.status == S2_STATUS_CEILING_EXCEEDED
    assert elapsed.reason == "elapsed_ceiling"
    raised = fetch_semantic_scholar_identity(
        ARXIV_ID,
        VERSION,
        transport=forbidden_transport,
        ceiling_callbacks=SemanticScholarCeilingCallbacks(
            before_request=lambda hop: (_ for _ in ()).throw(
                SemanticScholarCeilingExceeded("disk_reserve", retryable=False)
            )
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert raised.status == S2_STATUS_CEILING_EXCEEDED
    assert raised.reason == "disk_reserve"
    assert raised.retryable is False

    byte_calls: list[HttpRequest] = []

    def bounded_transport(req: HttpRequest, timeout_ms: int) -> HttpResponse:
        byte_calls.append(req)
        return _s2_response(_s2_payload())

    limited = fetch_semantic_scholar_identity(
        ARXIV_ID,
        VERSION,
        transport=bounded_transport,
        config=SemanticScholarConfig(max_response_bytes=4096),
        ceiling_callbacks=SemanticScholarCeilingCallbacks(
            response_byte_ceiling=lambda: 64
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert limited.status == S2_STATUS_OVERSIZED
    assert byte_calls[0].max_response_bytes == 64

    timeout_outcome = fetch_semantic_scholar_identity(
        ARXIV_ID,
        VERSION,
        transport=lambda req, timeout: (_ for _ in ()).throw(TimeoutError("slow")),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert timeout_outcome.status == S2_STATUS_TIMEOUT
    assert timeout_outcome.sent_count == 1
    network_outcome = fetch_semantic_scholar_identity(
        ARXIV_ID,
        VERSION,
        transport=lambda req, timeout: (_ for _ in ()).throw(OSError("offline")),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert network_outcome.status == S2_STATUS_NETWORK_ERROR
    assert network_outcome.sent_count == 1

    requested_path = semantic_scholar_identity_lookup_path(ARXIV_ID, VERSION)
    redirect_responses = [
        _s2_response(
            status=302,
            headers={"Location": f"https://{SEMANTIC_SCHOLAR_API_HOST}{requested_path}"},
            body=b"",
        ),
        _s2_response(_s2_payload()),
    ]

    def redirect_transport(req: HttpRequest, timeout_ms: int) -> HttpResponse:
        return redirect_responses.pop(0)

    redirected = fetch_semantic_scholar_identity(
        ARXIV_ID,
        VERSION,
        transport=redirect_transport,
        config=SemanticScholarConfig(max_redirects=2),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert redirected.status == S2_STATUS_VERIFIED
    assert redirected.sent_count == 2
    assert redirected.redirects_followed == 1

    unsafe = fetch_semantic_scholar_identity(
        ARXIV_ID,
        VERSION,
        transport=lambda req, timeout: _s2_response(
            status=302,
            headers={"Location": "https://evil.example" + requested_path},
            body=b"",
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert unsafe.status == S2_STATUS_REDIRECT_REJECTED
    assert unsafe.sent_count == 1

    # Default transport refuses unsafe paths without making a network call.
    bad_request = HttpRequest(
        method="POST",
        scheme="https",
        host=SEMANTIC_SCHOLAR_API_HOST,
        port=443,
        path="/graph/v1/paper/arXiv:x?fields=x",
    )
    denied_transport = default_semantic_scholar_https_transport(bad_request, 100)
    assert denied_transport.status is None
    assert denied_transport.error_class == "network_error"


def test_worker_disabled_default_cli_and_env_flags(tmp_path: Path) -> None:
    assert SemanticScholarWorkerConfig().enabled is False
    assert SemanticScholarWorkerConfig.from_env({}).enabled is False
    assert (
        SemanticScholarWorkerConfig.from_env(
            {"IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED": "1"}
        ).enabled
        is True
    )
    assert (
        SemanticScholarWorkerConfig.from_env(
            {
                "IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED": "1",
                "IDENTITY_ENRICHER_ENABLED": "0",
            }
        ).enabled
        is False
    )
    assert (
        SemanticScholarWorkerConfig.from_env(
            {
                "IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED": "1",
                "IDENTITY_ENRICHER_ENABLED": "1",
            }
        ).enabled
        is True
    )
    assert SemanticScholarWorkerConfig.from_env({}, enabled=True).enabled is True
    with pytest.raises(SemanticScholarWorkerError):
        SemanticScholarWorkerConfig.from_env(
            {"IDENTITY_ENRICHER_SEMANTIC_SCHOLAR_ENABLED": "maybe"}
        )
    with pytest.raises(SemanticScholarWorkerError):
        SemanticScholarWorkerConfig.from_env(
            {"SEMANTIC_SCHOLAR_MIN_INTERVAL_MS": "bad"}
        )

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("transport must not be used while disabled")

    disabled = run_semantic_scholar_worker(
        None,
        REGISTRY_PATH,
        candidates=[(ARXIV_ID, VERSION)],
        config=SemanticScholarWorkerConfig(),
        transport=forbidden,
    )
    assert disabled.ok is True
    assert disabled.enabled is False
    assert disabled.status == "disabled"
    assert disabled.provider == "semantic_scholar"
    assert disabled.requests_sent == 0
    assert disabled_report()["status"] == "disabled"

    env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(REPO_ROOT)}
    store = tmp_path / "cli_disabled"
    env["ARXIV_STORE_DIR"] = str(store)
    completed = subprocess.run(
        [sys.executable, "-m", "quality.semantic_scholar_worker", "--once"],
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
    assert payload["provider"] == "semantic_scholar"
    assert not store.exists()

    # Enabled CLI with no candidates returns completed without touching the network.
    c, db_path, store_dir = wb._new_store(tmp_path, "cli_enabled")
    try:
        enabled_env = dict(env)
        enabled_env["ARXIV_STORE_DIR"] = str(store_dir)
        enabled_env["PYTHONPATH"] = str(REPO_ROOT)
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "quality.semantic_scholar_worker",
                "--once",
                "--enabled",
                "--registry",
                str(REGISTRY_PATH),
                "--db-path",
                str(db_path),
                "--store-dir",
                str(store_dir),
            ],
            cwd=tmp_path,
            env=enabled_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stderr
        output = json.loads(result.stdout)
        assert output["enabled"] is True
        assert output["status"] == "completed"
        assert output["claims"] == 0
        assert output["requests_sent"] == 0
    finally:
        c.close()


def test_worker_explicit_candidates_only_and_s2_alone_never_resolves(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "explicit", seed=False)
    try:
        wb._seed_metadata(c, ARXIV_ID, 1, fetch_token=1, revision=1, observed_at=1000)
        wb._seed_metadata(
            c,
            "2605.12346",
            1,
            fetch_token=2,
            revision=2,
            observed_at=1000,
        )
        empty_transport = wb._QueueTransport()
        empty = _run_s2(c, empty_transport, candidates=[])
        assert empty.status == "completed"
        assert empty.claims == 0
        assert empty.requests_sent == 0
        assert empty_transport.calls == []
        assert c.execute("SELECT COUNT(*) FROM quality_identity_observations").fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM quality_identity_provider_state").fetchone()[0] == 0

        transport = wb._QueueTransport(_s2_response(_s2_payload()))
        result = _run_s2(
            c,
            transport,
            candidates=[(ARXIV_ID, VERSION), (ARXIV_ID, VERSION)],
        )
        assert result.status == "completed"
        assert result.claims == 1
        assert result.requests_sent == 1
        assert len(transport.calls) == 1
        assert result.observations_written == 1
        assert result.resolutions_written == 0
        outcome = result.outcomes[0]
        assert outcome.outcome == "verified"
        assert outcome.supplemental_status == "verified"
        assert outcome.observation_id is not None
        assert outcome.resolution_id is None
        assert outcome.identity_status is None
        assert outcome.pre_analysis_eligible is None
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE provider='semantic_scholar' AND arxiv_id=?",
            (ARXIV_ID,),
        ).fetchone()[0] == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE arxiv_id='2605.12346'"
        ).fetchone()[0] == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_provider_state WHERE provider='openalex'"
        ).fetchone()[0] == 0
        s2_state = get_identity_provider_state(c, "semantic_scholar")
        assert s2_state is not None and s2_state.health == "ok"
    finally:
        c.close()


def test_worker_verified_and_ambiguous_keep_primary_usable_across_consumers(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "verified")
    try:
        _seed_openalex(c)
        verified = _run_s2(
            c,
            wb._QueueTransport(_s2_response(_s2_payload())),
        )
        assert verified.status == "completed"
        assert verified.observations_written == 1
        assert verified.resolutions_written == 1
        outcome = verified.outcomes[0]
        assert outcome.outcome == "verified"
        assert outcome.supplemental_status == "verified"
        assert outcome.identity_status == "identity_verified"
        assert outcome.pre_analysis_eligible is True
        resolution = _latest_resolution(c)
        assert resolution["identity_status"] == "identity_verified"
        assert int(resolution["pre_analysis_eligible"]) == 1
        resolution_payload = json.loads(resolution["resolution_json"])
        assert resolution_payload["supplemental_status"] == "consistent"
        metadata = load_current_verified_metadata(c, ARXIV_ID, VERSION)
        assert metadata is not None
        observations = load_current_verified_observations(
            c, metadata, metadata_observation_fingerprint(metadata)
        )
        assert observations is not None
        assert [item.provider for item in observations] == [
            "openalex",
            "semantic_scholar",
        ]
        auth = _auth_from_latest(c)
        assert validate_authorization_current(
            c, auth, now_ms=NOW + 20, registry=REGISTRY
        ) == (True, None)
        assert apply_authorization_manifest(
            c,
            auth_base.manifest_for(
                [auth], batch_id="batch-s2", report_id="report-s2"
            ),
            now_ms=NOW + 20,
            registry=REGISTRY,
        ) == {"members_inserted": 1, "members_total": 1}
        assert _curated_allowed(c) is True

        snapshot_path = _make_snapshot_copy(tmp_path, c, "snapshot_verified")
        run = screen_snapshot(
            snapshot_path,
            REGISTRY_PATH,
            start_date="2026-12-10",
            end_date="2026-12-11",
            profile="current",
            cutoff_ms=NOW + 100,
            output_dir=tmp_path / "snap_out",
        )
        assert run.report["counts"]["manifest_entries"] == 1
        assert run.report["counts"]["curated_records"] == 1
        assert [record["id"] for record in run.curated_records] == [ARXIV_ID]

        # Ambiguous/incomplete supplemental response remains non-conflicting.
        c2, _, _ = wb._new_store(tmp_path, "ambiguous")
        try:
            _seed_openalex(c2)
            ambiguous = _run_s2(
                c2,
                wb._QueueTransport(
                    _s2_response(
                        _s2_payload(
                            authors=[
                                {
                                    "authorId": None,
                                    "name": "Tri Dao",
                                    "affiliations": ["Princeton University"],
                                }
                            ]
                        )
                    )
                ),
            )
            assert ambiguous.status == "completed"
            a_outcome = ambiguous.outcomes[0]
            assert a_outcome.outcome == "ambiguous"
            assert a_outcome.supplemental_status == "ambiguous"
            assert a_outcome.identity_status == "identity_verified"
            assert a_outcome.pre_analysis_eligible is True
            assert validate_authorization_current(
                c2, _auth_from_latest(c2), now_ms=NOW + 20, registry=REGISTRY
            ) == (True, None)
            assert _curated_allowed(c2) is True
        finally:
            c2.close()
    finally:
        c.close()


@pytest.mark.parametrize(
    "failure_kind",
    ["not_found", "rate_limited", "server_error", "timeout", "network", "malformed", "oversized"],
)
def test_worker_failures_leave_openalex_usable_and_untouched(
    tmp_path: Path, failure_kind: str
) -> None:
    c, _, _ = wb._new_store(tmp_path, f"failure_{failure_kind}")
    try:
        openalex_result = _seed_openalex(c)
        assert openalex_result.outcomes[0].resolution_id is not None
        before_oa_obs = c.execute(
            "SELECT * FROM quality_identity_observations WHERE provider='openalex'"
        ).fetchone()
        before_resolution = _latest_resolution(c)
        before_resolution_json = before_resolution["resolution_json"]
        before_oa_state = get_identity_provider_state(c, "openalex")
        before_oa_attempts = c.execute(
            "SELECT COUNT(*) FROM quality_identity_provider_attempts WHERE provider='openalex'"
        ).fetchone()[0]
        auth = _auth_from_latest(c)

        if failure_kind == "not_found":
            response = _s2_response(status=404, body=b"")
        elif failure_kind == "rate_limited":
            response = _s2_response(status=429, headers={"Retry-After": "5"})
        elif failure_kind == "server_error":
            response = _s2_response(status=500, body=b"")
        elif failure_kind == "timeout":
            response = TimeoutError("slow")
        elif failure_kind == "network":
            response = OSError("offline")
        elif failure_kind == "malformed":
            response = _s2_response(status=200, body=b"{not-json")
        else:
            response = _s2_response(_s2_payload())
        transport = wb._QueueTransport(response)
        config_extra: dict[str, Any] = {}
        if failure_kind == "oversized":
            config_extra["max_response_bytes"] = 32
        result = _run_s2(c, transport, **config_extra)
        assert result.ok is True
        assert result.requests_sent == 1
        assert len(transport.calls) == 1
        after_oa_obs = c.execute(
            "SELECT * FROM quality_identity_observations WHERE provider='openalex'"
        ).fetchone()
        assert after_oa_obs["observation_id"] == before_oa_obs["observation_id"]
        assert after_oa_obs["normalized_payload_json"] == before_oa_obs["normalized_payload_json"]
        assert _latest_resolution(c)["resolution_json"] == before_resolution_json
        assert get_identity_provider_state(c, "openalex") == before_oa_state
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_provider_attempts WHERE provider='openalex'"
        ).fetchone()[0] == before_oa_attempts

        metadata = load_current_verified_metadata(c, ARXIV_ID, VERSION)
        assert metadata is not None
        observations = load_current_verified_observations(
            c, metadata, metadata_observation_fingerprint(metadata)
        )
        assert observations is not None
        assert [item.provider for item in observations] == ["openalex"]
        assert validate_authorization_current(
            c, auth, now_ms=NOW + 20, registry=REGISTRY
        ) == (True, None)
        assert _curated_allowed(c) is True
        if failure_kind == "not_found":
            assert result.outcomes[0].outcome == "not_found"
            assert result.outcomes[0].supplemental_status == "not_found"
            assert result.observations_written == 1
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_observations WHERE provider='semantic_scholar'"
            ).fetchone()[0] == 1
        elif failure_kind == "rate_limited":
            assert result.status == "waiting"
            assert result.outcomes[0].outcome == "rate_limited"
            assert result.wait_until_ms == NOW + 10 + 5000
            s2_state = get_identity_provider_state(c, "semantic_scholar")
            assert s2_state is not None and s2_state.health == "paused"
        elif failure_kind in ("malformed", "oversized"):
            assert result.status == "partial"
            assert result.observations_written == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_observations WHERE provider='semantic_scholar'"
            ).fetchone()[0] == 0
        else:
            assert result.status in ("waiting", "partial")
            assert result.observations_written == 0
            assert c.execute(
                "SELECT COUNT(*) FROM quality_identity_observations WHERE provider='semantic_scholar'"
            ).fetchone()[0] == 0
    finally:
        c.close()


def test_worker_pause_state_resumes_after_deadline(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "resume")
    try:
        _seed_openalex(c)
        clock = {"now": NOW + 10}
        first_transport = wb._QueueTransport(
            _s2_response(status=429, headers={"Retry-After": "5"})
        )
        first = _run_s2(
            c,
            first_transport,
            clock=lambda: clock["now"],
            min_interval_ms=3000,
        )
        assert first.status == "waiting"
        assert first.requests_sent == 1
        wait_until = first.wait_until_ms
        assert wait_until == clock["now"] + 5000

        clock["now"] = wait_until - 1
        waiting_transport = wb._QueueTransport()
        waiting = _run_s2(
            c,
            waiting_transport,
            clock=lambda: clock["now"],
            min_interval_ms=3000,
        )
        assert waiting.status == "waiting"
        assert waiting.requests_sent == 0
        assert waiting_transport.calls == []
        assert waiting.wait_until_ms == wait_until
        assert waiting.outcomes[0].outcome == "provider_wait"
        assert waiting.outcomes[0].supplemental_status == "rate_limited"

        clock["now"] = wait_until
        resumed_transport = wb._QueueTransport(_s2_response(_s2_payload()))
        resumed = _run_s2(
            c,
            resumed_transport,
            clock=lambda: clock["now"],
            min_interval_ms=3000,
        )
        assert resumed.status == "completed"
        assert resumed.requests_sent == 1
        assert len(resumed_transport.calls) == 1
        assert resumed.outcomes[0].outcome == "verified"
        assert resumed.outcomes[0].pre_analysis_eligible is True

        # Distinct S2 minimum interval persists across restarts too.
        clock["now"] = wait_until + 1000
        spaced_transport = wb._QueueTransport()
        spaced = _run_s2(
            c,
            spaced_transport,
            clock=lambda: clock["now"],
            ttl_ms=1,
            min_interval_ms=3000,
        )
        assert spaced.status == "waiting"
        assert spaced.requests_sent == 0
        assert spaced_transport.calls == []
        assert spaced.wait_until_ms == wait_until + 3000
        assert spaced.outcomes[0].outcome == "provider_wait"
        assert spaced.outcomes[0].supplemental_status is None
    finally:
        c.close()


def test_worker_relied_conflict_and_unrelated_coauthor_behavior(
    tmp_path: Path,
) -> None:
    conflict_cases = [
        (
            "author",
            lambda: _s2_payload(
                authors=[
                    {
                        "authorId": "S2X",
                        "name": "Jane Smith",
                        "affiliations": ["Princeton University"],
                    }
                ]
            ),
            "supplemental_author_conflict",
        ),
        (
            "title",
            lambda: _s2_payload(title="Completely Different Title"),
            "supplemental_title_conflict",
        ),
        (
            "affiliation",
            lambda: _s2_payload(
                authors=[
                    {
                        "authorId": "S2A1",
                        "name": "Tri Dao",
                        "affiliations": ["NVIDIA"],
                    }
                ]
            ),
            "supplemental_affiliation_conflict",
        ),
    ]
    for label, make_payload, expected_conflict in conflict_cases:
        c, _, _ = wb._new_store(tmp_path, f"conflict_{label}")
        try:
            _seed_openalex(c)
            result = _run_s2(
                c,
                wb._QueueTransport(_s2_response(make_payload())),
            )
            assert result.status == "completed"
            assert result.observations_written == 1
            assert result.resolutions_written == 1
            outcome = result.outcomes[0]
            assert outcome.identity_status == "identity_conflict"
            assert outcome.pre_analysis_eligible is False
            resolution = _latest_resolution(c)
            assert resolution["identity_status"] == "identity_conflict"
            assert int(resolution["pre_analysis_eligible"]) == 0
            conflicts = json.loads(resolution["conflicts_json"])
            assert expected_conflict in conflicts
            auth = _auth_from_latest(c)
            ok, reason = validate_authorization_current(
                c, auth, now_ms=NOW + 20, registry=REGISTRY
            )
            assert ok is False
            assert reason in (
                "resolution_not_eligible",
                "resolution_evidence_mismatch",
            )
            assert _curated_allowed(c) is False
        finally:
            c.close()

    # Unrelated coauthor mismatch is incomplete supplemental evidence, not conflict.
    c, _, _ = wb._new_store(tmp_path, "unrelated_coauthor", seed=False)
    try:
        wb._seed_metadata(
            c, ARXIV_ID, 1, authors=("Tri Dao", "Bob Smith"), fetch_token=1, revision=1
        )
        work = wb._work_payload()
        work["authorships"].append(
            {
                "author": {"id": None, "display_name": "Bob Smith"},
                "institutions": [],
                "raw_affiliation_strings": [],
            }
        )
        work["authors_count"] = 2
        openalex = wb._run_worker(
            c,
            wb._QueueTransport(
                wb._ok_response(works=[work])
            ),
        )
        assert openalex.outcomes[0].pre_analysis_eligible is True
        s2 = _run_s2(
            c,
            wb._QueueTransport(
                _s2_response(
                    _s2_payload(
                        authors=[
                            {
                                "authorId": "S2A1",
                                "name": "Tri Dao",
                                "affiliations": ["Princeton University"],
                            },
                            {
                                "authorId": "S2B2",
                                "name": "Alice Jones",
                                "affiliations": ["Princeton University"],
                            },
                        ]
                    )
                )
            ),
        )
        outcome = s2.outcomes[0]
        assert outcome.identity_status == "identity_verified"
        assert outcome.pre_analysis_eligible is True
        resolution = _latest_resolution(c)
        assert resolution["identity_status"] == "identity_verified"
        assert int(resolution["pre_analysis_eligible"]) == 1
        payload = json.loads(resolution["resolution_json"])
        assert payload["supplemental_status"] == "incomplete"
        assert "supplemental_coauthor_mismatch" in payload["reasons"]
    finally:
        c.close()


def test_worker_order_invariance_ttl_and_duplicate_token_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def semantic_resolution(c: sqlite3.Connection) -> dict[str, Any]:
        payload = json.loads(_latest_resolution(c)["resolution_json"])
        for key in ("resolution_fingerprint",):
            payload.pop(key, None)
        return payload

    c1, _, _ = wb._new_store(tmp_path, "order_oa_s2")
    c2, _, _ = wb._new_store(tmp_path, "order_s2_oa")
    try:
        _seed_openalex(c1)
        s2_first = _run_s2(
            c2, wb._QueueTransport(_s2_response(_s2_payload()))
        )
        assert s2_first.observations_written == 1
        assert s2_first.resolutions_written == 0
        _seed_openalex(c2)
        first = _run_s2(c1, wb._QueueTransport(_s2_response(_s2_payload())))
        assert first.status == "completed"
        assert semantic_resolution(c1) == semantic_resolution(c2)
        assert _latest_resolution(c1)["pre_analysis_eligible"] == 1
    finally:
        c1.close()
        c2.close()

    c, _, _ = wb._new_store(tmp_path, "ttl_replay")
    try:
        _seed_openalex(c)
        ttl = 1000
        first_transport = wb._QueueTransport(_s2_response(_s2_payload()))
        first = _run_s2(
            c,
            first_transport,
            clock=lambda: NOW + 10,
            ttl_ms=ttl,
        )
        assert first.requests_sent == 1
        assert first.observations_written == 1
        first_obs = c.execute(
            "SELECT observation_id, fetch_token FROM quality_identity_observations WHERE provider='semantic_scholar' ORDER BY observation_id LIMIT 1"
        ).fetchone()
        assert first_obs is not None
        cached_transport = wb._QueueTransport()
        cached = _run_s2(
            c,
            cached_transport,
            clock=lambda: NOW + 10 + ttl,
            ttl_ms=ttl,
        )
        assert cached.requests_sent == 0
        assert cached_transport.calls == []
        assert cached.outcomes[0].outcome == "cached_observation"
        assert cached.observations_written == 0
        assert cached.resolutions_written == 0

        refreshed_transport = wb._QueueTransport(_s2_response(_s2_payload()))
        refreshed = _run_s2(
            c,
            refreshed_transport,
            clock=lambda: NOW + 10 + ttl + 1,
            ttl_ms=ttl,
        )
        assert refreshed.requests_sent == 1
        assert len(refreshed_transport.calls) == 1
        assert refreshed.observations_written == 1
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE provider='semantic_scholar'"
        ).fetchone()[0] == 2
        latest_obs = c.execute(
            "SELECT observation_id, fetch_token FROM quality_identity_observations "
            "WHERE provider='semantic_scholar' ORDER BY observation_id DESC LIMIT 1"
        ).fetchone()
        assert latest_obs is not None
        assert latest_obs["observation_id"] != first_obs["observation_id"]

        # Replaying the latest provider fetch token with identical payload is idempotent.
        token = int(latest_obs["fetch_token"])
        original_loader = __import__(
            "quality.semantic_scholar_worker", fromlist=["_load_cached_observation"]
        )._load_cached_observation
        monkeypatch.setattr(
            "quality.semantic_scholar_worker._load_cached_observation",
            lambda *args, **kwargs: None,
        )
        monkeypatch.setattr(
            "quality.semantic_scholar_worker.admit_identity_provider_request",
            lambda *args, **kwargs: IdentityProviderAdmission(
                fetch_token=token, wait_until_ms=None
            ),
        )
        replay_transport = wb._QueueTransport(_s2_response(_s2_payload()))
        replay = _run_s2(
            c,
            replay_transport,
            clock=lambda: NOW + 10 + ttl + 1,
            ttl_ms=ttl,
        )
        assert replay.requests_sent == 1
        assert replay.outcomes[0].outcome == "duplicate_replay"
        assert replay.observations_written == 0
        assert replay.resolutions_written == 0
        assert c.execute(
            "SELECT COUNT(*) FROM quality_identity_observations WHERE provider='semantic_scholar'"
        ).fetchone()[0] == 2
        # Restore loader for any later assertions in this test.
        monkeypatch.setattr(
            "quality.semantic_scholar_worker._load_cached_observation",
            original_loader,
        )
    finally:
        c.close()


@pytest.mark.parametrize(
    "case",
    ["success", "auth_401", "auth_403", "rate_429", "server_500", "cli_error"],
)
def test_secret_canary_never_leaks_to_outputs_database_or_cli(
    tmp_path: Path, case: str
) -> None:
    cfg = _s2_config(api_key=SECRET)
    assert SECRET not in repr(cfg)
    adapter = SemanticScholarIdentityAdapter(
        transport=lambda req, timeout: _s2_response(_s2_payload()),
        config=SemanticScholarConfig(api_key=SECRET),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert SECRET not in repr(adapter)

    if case == "success":
        response: Any = _s2_response(_s2_payload())
    elif case == "auth_401":
        response = _s2_response(status=401, body=b"")
    elif case == "auth_403":
        response = _s2_response(status=403, body=b"")
    elif case == "rate_429":
        response = _s2_response(status=429, headers={"Retry-After": "1"})
    elif case == "server_500":
        response = _s2_response(status=500, body=b"")
    else:
        response = None
    c, db_path, store_dir = wb._new_store(tmp_path, f"secret_{case}")
    try:
        if response is not None:
            _seed_openalex(c)
            result = _run_s2(
                c,
                wb._QueueTransport(response),
                api_key=SECRET,
            )
            serialized = json.dumps(result.to_dict(), sort_keys=True)
            assert SECRET not in serialized
            for table in (
                "quality_identity_observations",
                "quality_identity_resolutions",
                "quality_identity_provider_state",
                "quality_identity_provider_attempts",
                "quality_identity_candidate_attempts",
            ):
                for row in c.execute(f"SELECT * FROM {table}").fetchall():
                    for value in tuple(row):
                        assert SECRET not in str(value)
        env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(REPO_ROOT),
            "SEMANTIC_SCHOLAR_API_KEY": SECRET,
            "ARXIV_STORE_DIR": str(store_dir),
        }
        if case == "cli_error":
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "quality.semantic_scholar_worker",
                    "--once",
                    "--enabled",
                    "--registry",
                    str(tmp_path / "missing_registry"),
                    "--db-path",
                    str(db_path),
                    "--store-dir",
                    str(store_dir),
                ],
                cwd=tmp_path,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 2
            assert SECRET not in proc.stdout
            assert SECRET not in proc.stderr
            assert json.loads(proc.stdout)["ok"] is False
    finally:
        c.close()


def test_active_transaction_rejected_and_static_request_path_isolation(
    tmp_path: Path,
) -> None:
    c, _, _ = wb._new_store(tmp_path, "tx")
    try:
        _seed_openalex(c)
        calls: list[Any] = []

        def transport(req: Any, timeout_ms: int) -> HttpResponse:
            calls.append(req)
            return _s2_response(_s2_payload())

        c.execute("BEGIN")
        try:
            with pytest.raises(SemanticScholarWorkerError, match="active_transaction"):
                _run_s2(c, transport)
            assert calls == []
        finally:
            c.execute("ROLLBACK")

        def transaction_starting_transport(req: Any, timeout_ms: int) -> HttpResponse:
            calls.append(req)
            c.execute("BEGIN")
            return _s2_response(_s2_payload())

        with pytest.raises(SemanticScholarWorkerError, match="active_transaction"):
            _run_s2(c, transaction_starting_transport)
        try:
            c.execute("ROLLBACK")
        except sqlite3.Error:
            pass
    finally:
        c.close()

    forbidden_roots = [
        REPO_ROOT / "quality" / "semantic_scholar.py",
        *sorted((REPO_ROOT / "api").rglob("*.py")),
        *sorted((REPO_ROOT / "consumer").rglob("*.py")),
        *sorted((REPO_ROOT / "publisher").rglob("*.py")),
    ]

    def imports_for(path: Path) -> set[str]:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        found: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    found.add(alias.name)
            elif isinstance(node, ast.ImportFrom) and node.module:
                found.add(node.module)
                for alias in node.names:
                    found.add(node.module + "." + alias.name)
        return found

    for path in forbidden_roots:
        if not path.is_file():
            continue
        imports = imports_for(path)
        assert not any(
            name == "acquisition.semantic_scholar"
            or name.startswith("acquisition.semantic_scholar.")
            or name == "quality.semantic_scholar_worker"
            or name.startswith("quality.semantic_scholar_worker.")
            for name in imports
        ), (path, imports)


def test_s2_after_openalex_not_found_records_observation_only(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "oa_not_found")
    try:
        oa = wb._run_worker(c, wb._QueueTransport(HttpResponse(status=404, body=b"")))
        assert oa.outcomes[0].outcome == "not_found"
        before = _latest_resolution(c)
        before_id = int(before["resolution_id"])
        before_json = before["resolution_json"]
        s2 = _run_s2(
            c,
            wb._QueueTransport(_s2_response(_s2_payload())),
        )
        assert s2.status == "completed"
        assert s2.observations_written == 1
        assert s2.resolutions_written == 0
        assert s2.outcomes[0].resolution_id is None
        assert int(c.execute(
            "SELECT COUNT(*) FROM quality_identity_resolutions"
        ).fetchone()[0]) == before_id
        assert _latest_resolution(c)["resolution_json"] == before_json
        metadata = load_current_verified_metadata(c, ARXIV_ID, VERSION)
        assert metadata is not None
        observations = load_current_verified_observations(
            c, metadata, metadata_observation_fingerprint(metadata)
        )
        assert observations is not None
        assert [item.provider for item in observations] == ["semantic_scholar"]
        assert pre_analysis_eligible(
            metadata, REGISTRY, observations, evidence_cutoff_ms=None
        ).eligible is False
    finally:
        c.close()


def test_persisted_s2_payload_deserializer_rejects_tampering() -> None:
    outcome = classify_semantic_scholar_identity_response(
        _s2_response(_s2_payload(doi="https://doi.org/10.1234/journal.1")),
        ARXIV_ID,
        VERSION,
        now_ms=NOW,
        observation_id=1,
        fetch_token=7,
        revision=7,
    )
    observation = outcome.observations[0]
    serialized = _serialize_semantic_scholar_observation(
        observation, expected_arxiv_id=ARXIV_ID, expected_version=VERSION
    )
    payload: dict[str, Any] = {
        "payload_version": 1,
        "provider": "semantic_scholar",
        "metadata_observation_fingerprint": "sha256:" + "a" * 64,
        "metadata_observation_id": 3,
        "requested_arxiv_id": ARXIV_ID,
        "requested_version": VERSION,
        "outcome_status": S2_STATUS_VERIFIED,
        "outcome_reason": None,
        "semantic_scholar": {
            "status": S2_STATUS_VERIFIED,
            "paper_id": outcome.paper_id,
            "author_ids": list(outcome.author_ids),
            "affiliations": list(outcome.affiliations),
            "venue": outcome.venue,
            "publication_venue": outcome.publication_venue,
            "attempts": 1,
            "observed_at_ms": NOW,
        },
        "observations": [serialized],
    }
    kwargs = dict(
        row_id=1,
        row_observed_at=NOW,
        row_fetch_token=7,
        row_source_version=SEMANTIC_SCHOLAR_SOURCE_VERSION,
        row_provenance="verified_exact",
        expected_arxiv_id=ARXIV_ID,
        expected_version=VERSION,
    )
    restored = _deserialize_semantic_scholar_observations(payload, **kwargs)
    assert len(restored) == 1
    assert restored[0].provider == "semantic_scholar"

    with pytest.raises(IdentityWorkerError):
        _deserialize_semantic_scholar_observations(
            payload, **{**kwargs, "row_provenance": "legacy_unverified"}
        )

    empty_status = copy.deepcopy(payload)
    empty_status["outcome_status"] = S2_STATUS_NOT_FOUND
    empty_status["semantic_scholar"]["status"] = S2_STATUS_NOT_FOUND
    empty_status["semantic_scholar"]["paper_id"] = None
    empty_status["semantic_scholar"]["author_ids"] = []
    empty_status["semantic_scholar"]["affiliations"] = []
    empty_status["observations"] = []
    assert _deserialize_semantic_scholar_observations(empty_status, **kwargs) == ()

    contradicted_not_found = copy.deepcopy(payload)
    contradicted_not_found["outcome_status"] = S2_STATUS_NOT_FOUND
    with pytest.raises(IdentityWorkerError):
        _deserialize_semantic_scholar_observations(contradicted_not_found, **kwargs)
    contradicted_verified = copy.deepcopy(payload)
    contradicted_verified["observations"] = []
    with pytest.raises(IdentityWorkerError):
        _deserialize_semantic_scholar_observations(contradicted_verified, **kwargs)
    audit_mismatch = copy.deepcopy(payload)
    audit_mismatch["semantic_scholar"]["status"] = S2_STATUS_AMBIGUOUS
    with pytest.raises(IdentityWorkerError):
        _deserialize_semantic_scholar_observations(audit_mismatch, **kwargs)
    wrong_provider = copy.deepcopy(payload)
    wrong_provider["observations"][0]["provider"] = "openalex"
    with pytest.raises(IdentityWorkerError):
        _deserialize_semantic_scholar_observations(wrong_provider, **kwargs)
    wrong_envelope = copy.deepcopy(payload)
    wrong_envelope["observations"][0]["arxiv_id"] = "2605.99999"
    with pytest.raises(IdentityWorkerError):
        _deserialize_semantic_scholar_observations(wrong_envelope, **kwargs)
    bad_doi = copy.deepcopy(payload)
    bad_doi["observations"][0]["linked_dois"] = ["not-a-doi"]
    with pytest.raises(IdentityWorkerError):
        _deserialize_semantic_scholar_observations(bad_doi, **kwargs)
    bad_version = copy.deepcopy(payload)
    bad_version["payload_version"] = True
    with pytest.raises(IdentityWorkerError):
        _deserialize_semantic_scholar_observations(bad_version, **kwargs)
    mismatched_error = copy.deepcopy(payload)
    mismatched_error["outcome_status"] = S2_STATUS_MISMATCHED
    mismatched_error["semantic_scholar"]["status"] = "error"
    mismatched_error["semantic_scholar"]["author_ids"] = []
    mismatched_error["semantic_scholar"]["affiliations"] = []
    mismatched_error["observations"] = []
    assert _deserialize_semantic_scholar_observations(mismatched_error, **kwargs) == ()

    tampered: list[dict[str, Any]] = []
    two_obs = copy.deepcopy(payload)
    two_obs["observations"].append(copy.deepcopy(serialized))
    tampered.append(two_obs)
    wrong_work = copy.deepcopy(payload)
    wrong_work["observations"][0]["work_id"] = "S2OTHER"
    tampered.append(wrong_work)
    missing_arxiv_doi = copy.deepcopy(payload)
    item = missing_arxiv_doi["observations"][0]
    item["linked_dois"] = [d for d in item["linked_dois"] if not d.startswith("10.48550/arxiv.")]
    item["doi"] = item["linked_dois"][0]
    tampered.append(missing_arxiv_doi)
    extra_institutions = copy.deepcopy(payload)
    extra_institutions["observations"][0]["authors"][0]["institutions"] = [
        {"openalex_id": "I1", "name": "Princeton University"}
    ]
    tampered.append(extra_institutions)
    bad_observed_at = copy.deepcopy(payload)
    bad_observed_at["semantic_scholar"]["observed_at_ms"] = NOW + 1
    tampered.append(bad_observed_at)
    verified_empty_authors = copy.deepcopy(payload)
    verified_empty_authors["observations"][0]["authors"] = []
    verified_empty_authors["semantic_scholar"]["author_ids"] = []
    verified_empty_authors["semantic_scholar"]["affiliations"] = []
    tampered.append(verified_empty_authors)
    verified_ambiguous_authors = copy.deepcopy(payload)
    verified_ambiguous_authors["observations"][0]["authors"][0]["author_id"] = None
    verified_ambiguous_authors["semantic_scholar"]["author_ids"] = []
    tampered.append(verified_ambiguous_authors)
    collective_true = copy.deepcopy(payload)
    collective_true["observations"][0]["authors"][0]["collective"] = True
    tampered.append(collective_true)
    truncated_true = copy.deepcopy(payload)
    truncated_true["observations"][0]["authors_truncated"] = True
    tampered.append(truncated_true)
    for bad_payload in tampered:
        with pytest.raises(IdentityWorkerError):
            _deserialize_semantic_scholar_observations(bad_payload, **kwargs)


def test_post_ttl_not_found_and_mismatch_re_resolve_prior_s2(tmp_path: Path) -> None:
    conflict = [{"authorId": "S2A1", "name": "Jane Smith", "affiliations": ["Princeton University"]}]
    for prior in ("consistent", "conflict"):
        for expiry in ("not_found", "mismatched"):
            c, _, _ = wb._new_store(tmp_path, f"expiry_{prior}_{expiry}")
            try:
                _seed_openalex(c)
                first_payload = _s2_payload(authors=conflict) if prior == "conflict" else _s2_payload()
                first = _run_s2(c, wb._QueueTransport(_s2_response(first_payload)), clock=lambda: NOW - 100, ttl_ms=10)
                assert first.outcomes[0].identity_status == ("identity_conflict" if prior == "conflict" else "identity_verified")
                response = _s2_response(status=404, body=b"") if expiry == "not_found" else _s2_response(_s2_payload(external_ids={"ArXiv": "2605.99999"}))
                second = _run_s2(c, wb._QueueTransport(response), clock=lambda: NOW, ttl_ms=10)
                o = second.outcomes[0]
                assert (second.status, o.outcome, o.identity_status, o.pre_analysis_eligible, second.resolutions_written) == ("completed", expiry, "identity_verified", True, 1)
                assert validate_authorization_current(c, _auth_from_latest(c), now_ms=NOW + 20, registry=REGISTRY) == (True, None)
                assert _curated_allowed(c) is True
                if prior == "consistent" and expiry == "not_found":
                    snap = _make_snapshot_copy(tmp_path, c, "snap_expiry")
                    run = screen_snapshot(snap, REGISTRY_PATH, start_date="2026-12-10", end_date="2026-12-11", profile="current", cutoff_ms=NOW + 100, output_dir=tmp_path / "snap_expiry_out")
                    assert run.report["counts"]["manifest_entries"] == 1
                    assert run.report["counts"]["curated_records"] == 1
            finally:
                c.close()
    c, _, _ = wb._new_store(tmp_path, "oa_only_404")
    try:
        _seed_openalex(c)
        before = _latest_resolution(c)
        res = _run_s2(c, wb._QueueTransport(_s2_response(status=404, body=b"")))
        after = _latest_resolution(c)
        o = res.outcomes[0]
        assert res.resolutions_written == 0
        assert (after["resolution_id"], after["resolution_json"]) == (before["resolution_id"], before["resolution_json"])
        assert (o.resolution_id, o.identity_status, o.pre_analysis_eligible) == (None, None, None)
    finally:
        c.close()


def test_evidence_cutoff_parity_workers_authorization_and_snapshot(tmp_path: Path) -> None:
    conflict = [{"authorId": "S2A1", "name": "Jane Smith", "affiliations": ["Princeton University"]}]
    c, _, _ = wb._new_store(tmp_path, "cutoff_s2")
    try:
        _seed_openalex(c)
        auth = _auth_from_latest(c)
        _run_s2(c, wb._QueueTransport(_s2_response(_s2_payload(authors=conflict))), clock=lambda: 1600, ttl_ms=1)
        later = _run_s2(c, wb._QueueTransport(_s2_response(_s2_payload())), clock=lambda: 3000, evidence_cutoff_ms=2000, ttl_ms=1)
        assert later.outcomes[0].identity_status == "identity_conflict"
        assert later.outcomes[0].pre_analysis_eligible is False
        metadata = load_current_verified_metadata(c, ARXIV_ID, VERSION)
        assert metadata is not None
        fp = metadata_observation_fingerprint(metadata)
        obs = load_current_verified_observations(c, metadata, fp, as_of_ms=2000)
        assert obs is not None
        assert pre_analysis_eligible(metadata, REGISTRY, obs, evidence_cutoff_ms=2000).identity.identity_status == "identity_conflict"
        assert validate_authorization_current(c, auth, now_ms=NOW + 100, registry=REGISTRY, as_of_ms=2000)[0] is False
        snap = _make_snapshot_copy(tmp_path, c, "snap_cutoff_conflict")
        run = screen_snapshot(snap, REGISTRY_PATH, start_date="2026-12-10", end_date="2026-12-11", profile="current", cutoff_ms=2000, output_dir=tmp_path / "snap_cutoff_conflict_out")
        assert run.report["counts"]["manifest_entries"] == 0
    finally:
        c.close()
    c2, _, _ = wb._new_store(tmp_path, "cutoff_post")
    try:
        wb._run_worker(c2, wb._QueueTransport(wb._ok_response()), evidence_cutoff_ms=2000)
        auth2 = _auth_from_latest(c2)
        res = _run_s2(c2, wb._QueueTransport(_s2_response(_s2_payload())), clock=lambda: 3000, evidence_cutoff_ms=2000, ttl_ms=1)
        assert res.resolutions_written == 0
        assert res.outcomes[0].identity_status == "identity_verified"
        assert validate_authorization_current(c2, auth2, now_ms=NOW + 100, registry=REGISTRY, as_of_ms=2000) == (True, None)
        metadata = load_current_verified_metadata(c2, ARXIV_ID, VERSION)
        assert metadata is not None
        obs = load_current_verified_observations(c2, metadata, metadata_observation_fingerprint(metadata), as_of_ms=2000)
        assert [item.provider for item in obs or ()] == ["openalex"]
        snap2 = _make_snapshot_copy(tmp_path, c2, "snap_cutoff_post")
        run2 = screen_snapshot(snap2, REGISTRY_PATH, start_date="2026-12-10", end_date="2026-12-11", profile="current", cutoff_ms=2000, output_dir=tmp_path / "snap_cutoff_post_out")
        assert run2.report["counts"]["manifest_entries"] == 1
    finally:
        c2.close()
    c3, _, _ = wb._new_store(tmp_path, "cutoff_oa_worker")
    try:
        _seed_openalex(c3)
        _run_s2(c3, wb._QueueTransport(_s2_response(_s2_payload(authors=conflict))), clock=lambda: 1600, ttl_ms=1)
        _run_s2(c3, wb._QueueTransport(_s2_response(_s2_payload())), clock=lambda: 3000, ttl_ms=1)
        repaired = wb._run_worker(c3, wb._QueueTransport(), clock=lambda: 1600, evidence_cutoff_ms=2000)
        assert repaired.status == "completed"
        latest = _latest_resolution(c3)
        assert latest["identity_status"] == "identity_conflict"
        assert latest["evidence_cutoff_ms"] == 2000
    finally:
        c3.close()


def test_worker_outcomes_http400_rejected_commit_and_advancing_clock(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "stale_s2")
    try:
        def mutate(req: Any) -> None:
            del req
            with auth_base.write_tx(c):
                c.execute("UPDATE paper_versions SET title='Changed' WHERE arxiv_id=? AND version=1", (ARXIV_ID,))
        transport = wb._QueueTransport(_s2_response(_s2_payload()))
        transport.before_call = mutate
        stale = _run_s2(c, transport)
        o = stale.outcomes[0]
        assert (o.outcome, o.supplemental_status, stale.observations_written, stale.resolutions_written) == ("stale_metadata", "error", 0, 0)
    finally:
        c.close()
    c, _, _ = wb._new_store(tmp_path, "http400")
    try:
        wb._seed_metadata(c, "2605.12346", 1, fetch_token=2, revision=2, observed_at=1000)
        r1 = _run_s2(c, wb._QueueTransport(_s2_response(status=400, body=b""), _s2_response(_s2_payload("2605.12346"))), candidates=[(ARXIV_ID, 1), ("2605.12346", 1)])
        assert [o.outcome for o in r1.outcomes] == ["candidate_failed", "verified"]
        state = get_identity_provider_state(c, "semantic_scholar")
        assert state is not None and state.health == "ok"
        for expected in ("candidate_failed", "candidate_terminal"):
            r = _run_s2(c, wb._QueueTransport(_s2_response(status=400, body=b"")), candidates=[(ARXIV_ID, 1), ("2605.12346", 1)])
            assert r.outcomes[0].outcome == expected
            assert r.outcomes[0].error_class == "http_error"
        metadata = load_current_verified_metadata(c, ARXIV_ID, VERSION)
        assert metadata is not None
        attempt = get_identity_candidate_attempt(c, "semantic_scholar", ARXIV_ID, 1, metadata_observation_fingerprint(metadata))
        assert attempt is not None and attempt.terminal and attempt.attempts == 3
    finally:
        c.close()
    c, _, _ = wb._new_store(tmp_path, "advancing")
    try:
        wb._seed_metadata(c, "2605.12346", 1, fetch_token=2, revision=2, observed_at=1000)
        values = iter([10000, 10000, 10000, 14000, 14000, 14000, 14000])
        r = _run_s2(c, wb._QueueTransport(_s2_response(_s2_payload(ARXIV_ID)), _s2_response(_s2_payload("2605.12346"))), candidates=[(ARXIV_ID, 1), ("2605.12346", 1)], clock=lambda: next(values), min_interval_ms=3000)
        assert (r.status, r.claims, r.requests_sent) == ("completed", 2, 2)
        assert [o.outcome for o in r.outcomes] == ["verified", "verified"]
    finally:
        c.close()


def test_worker_429_escalation_and_earliest_candidate_backoff(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "escalate")
    try:
        _seed_openalex(c)
        transport = wb._QueueTransport(*[_s2_response(status=429, body=b"") for _ in range(3)])
        waits = []
        for now in (10000, 70000, 370000):
            r = _run_s2(c, transport, clock=lambda now=now: now, min_interval_ms=0, rate_limit_backoff_ms=60000, max_backoff_ms=900000)
            assert r.status == "waiting"
            waits.append(r.wait_until_ms)
        assert waits == [70000, 370000, 1270000]
    finally:
        c.close()
    c, _, _ = wb._new_store(tmp_path, "backoff_min", seed=False)
    try:
        for i, aid in enumerate((ARXIV_ID, "2605.12346")):
            wb._seed_metadata(c, aid, 1, title=TITLE, authors=("Tri Dao",), fetch_token=i + 1, revision=i + 1, observed_at=1000)
            metadata = load_current_verified_metadata(c, aid, 1)
            assert metadata is not None
            record_identity_candidate_failure(c, "semantic_scholar", aid, 1, metadata_observation_fingerprint(metadata), fetch_token=None, outcome="timeout", error_class="timeout", now_ms=NOW, terminal=False, retry_at=NOW + (5000 if i == 0 else 9000))
        r = _run_s2(c, wb._QueueTransport(), candidates=[(ARXIV_ID, 1), ("2605.12346", 1)], clock=lambda: NOW + 1000)
        assert (r.status, r.claims, r.wait_until_ms) == ("waiting", 0, NOW + 5000)
        assert [o.outcome for o in r.outcomes] == ["candidate_backoff", "candidate_backoff"]
    finally:
        c.close()


def test_parser_rejects_conflicting_arxiv_dois_urls_and_oversized_empty_text() -> None:
    cases = [
        ({"ArXiv": ARXIV_ID, "DOI": "10.48550/arXiv.2605.99999"}, "external_doi_arxiv_mismatch"),
        ({"ArXiv": ARXIV_ID, "DOI": f"10.48550/arXiv.{ARXIV_ID}v2"}, "external_doi_arxiv_mismatch"),
        ({"ArXiv": f"https://evil.example/{ARXIV_ID}"}, "external_arxiv_mismatch"),
    ]
    for ext, reason in cases:
        out = classify_semantic_scholar_identity_response(_s2_response(_s2_payload(external_ids=ext)), ARXIV_ID, VERSION, now_ms=NOW)
        assert (out.status, out.reason, out.observations) == (S2_STATUS_MISMATCHED, reason, ())
    matched = classify_semantic_scholar_identity_response(_s2_response(_s2_payload(external_ids={"ArXiv": ARXIV_ID, "DOI": f"10.48550/arXiv.{ARXIV_ID}v1"})), ARXIV_ID, VERSION, now_ms=NOW)
    assert matched.status == S2_STATUS_VERIFIED
    assert matched.observations[0].linked_dois == (canonical_arxiv_doi(ARXIV_ID),)
    oversized = classify_semantic_scholar_identity_response(HttpResponse(status=200, body=b'{"paperId":"x"}' + b" " * 1000, text=""), ARXIV_ID, VERSION, now_ms=NOW, max_response_bytes=64)
    assert oversized.status == S2_STATUS_OVERSIZED and oversized.observations == ()


def test_authorization_loader_ignores_mismatched_metadata_observation_id(tmp_path: Path) -> None:
    c, _, _ = wb._new_store(tmp_path, "metadata_id_tamper")
    try:
        _seed_openalex(c)
        _run_s2(c, wb._QueueTransport(_s2_response(_s2_payload())))
        metadata = load_current_verified_metadata(c, ARXIV_ID, VERSION)
        assert metadata is not None
        fp = metadata_observation_fingerprint(metadata)
        assert len(_load_latest_verified_semantic_scholar_observations(c, metadata, fp)) == 1
        row = c.execute("SELECT fetch_token, normalized_payload_json FROM quality_identity_observations WHERE provider='semantic_scholar'").fetchone()
        payload = json.loads(row["normalized_payload_json"])
        payload["metadata_observation_id"] = int(payload["metadata_observation_id"]) + 1
        record_identity_observation(c, arxiv_id=ARXIV_ID, version=VERSION, provider="semantic_scholar", fetch_token=int(row["fetch_token"]) + 1, observed_at=NOW + 10, source="semantic_scholar", source_version=SEMANTIC_SCHOLAR_SOURCE_VERSION, identity_provenance="verified_exact", normalized_payload=payload)
        assert _load_latest_verified_semantic_scholar_observations(c, metadata, fp) == ()
    finally:
        c.close()


def test_plain_candidates_file_cli_and_curated_selection(tmp_path: Path) -> None:
    c, db_path, store_dir = wb._new_store(tmp_path, "cli_plain", seed=False)
    c.close()
    cand_file = tmp_path / "candidates.txt"
    cand_file.write_text(f"{ARXIV_ID}\n2605.12346:v1\n", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(REPO_ROOT), "ARXIV_STORE_DIR": str(store_dir)}
    proc = subprocess.run([sys.executable, "-m", "quality.semantic_scholar_worker", "--once", "--enabled", "--registry", str(REGISTRY_PATH), "--db-path", str(db_path), "--store-dir", str(store_dir), "--candidates-file", str(cand_file), "--min-interval-ms", "0"], cwd=tmp_path, env=env, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr
    out = json.loads(proc.stdout)
    assert out["enabled"] is True and out["requests_sent"] == 0
    assert [o["outcome"] for o in out["outcomes"]] == ["metadata_unavailable", "metadata_unavailable"]
    context = load_curated_context(CuratedPublicationConfig(curated_only=True, registry_path=REGISTRY_PATH, curated_start_date="2026-12-01"))
    assert context is not None
    selection = resolve_selection_context(current_profile="current", legacy_profiles=[], decisions=["INCLUDE"], excluded_categories=[])
    for name, authors, expected in (("consistent", None, 1), ("conflict", [{"authorId": "S2A1", "name": "Jane Smith", "affiliations": ["Princeton University"]}], 0)):
        cc, _, _ = wb._new_store(tmp_path, f"curated_{name}")
        try:
            _seed_openalex(cc)
            with auth_base.write_tx(cc):
                cc.execute("INSERT OR IGNORE INTO analysis_results (arxiv_id, version, analysis_profile, input_hash, prompt_version, decision, relevance, payload_json, created_at, updated_at) VALUES (?, 1, 'current', 'ih', 'pv', 'INCLUDE', 8, '{}', 100, 100)", (ARXIV_ID,))
            payload = _s2_payload() if authors is None else _s2_payload(authors=authors)
            _run_s2(cc, wb._QueueTransport(_s2_response(payload)))
            rows = select_curated_records(cc, selection, context=context, as_of_ms=NOW + 100, paper_date="2026-12-10")
            assert len(rows) == expected
        finally:
            cc.close()
