from __future__ import annotations

import copy
import json
import subprocess
import sys
from email.utils import formatdate
from pathlib import Path
from typing import Any

import pytest

from acquisition.admission import SendRefused
from acquisition.openalex import (
    OpenAlexCeilingCallbacks,
    OpenAlexCeilingExceeded,
    OpenAlexConfig,
    OpenAlexWorkAdapter,
    default_openalex_https_transport,
    fetch_openalex_work,
    openalex_work_request,
)
from acquisition.transport import HttpRequest, HttpResponse
from quality.identity import (
    IDENTITY_STATUS_CONFLICT,
    IDENTITY_STATUS_UNVERIFIED,
    IDENTITY_STATUS_VERIFIED,
    AuthorizationError,
    IdentityContractError,
    PaperMetadata,
    build_analysis_authorization,
    canonical_arxiv_doi,
    pre_analysis_eligible,
    resolve_identity,
)
from quality.openalex import (
    OPENALEX_API_HOST,
    OPENALEX_API_PORT,
    OPENALEX_SOURCE_VERSION,
    OPENALEX_STATUS_CEILING_EXCEEDED,
    OPENALEX_STATUS_FOUND,
    OPENALEX_STATUS_HTTP_ERROR,
    OPENALEX_STATUS_INVALID_IDENTIFIER,
    OPENALEX_STATUS_MALFORMED,
    OPENALEX_STATUS_MISMATCHED,
    OPENALEX_STATUS_MULTIPLE,
    OPENALEX_STATUS_NETWORK_ERROR,
    OPENALEX_STATUS_NOT_FOUND,
    OPENALEX_STATUS_OVERSIZED,
    OPENALEX_STATUS_PARTIAL,
    OPENALEX_STATUS_RATE_LIMITED,
    OPENALEX_STATUS_REDIRECT,
    OPENALEX_STATUS_REDIRECT_REJECTED,
    OPENALEX_STATUS_SERVER_ERROR,
    OPENALEX_STATUS_TIMEOUT,
    OPENALEX_WORK_RESULTS_PER_PAGE,
    OpenAlexParseError,
    canonical_openalex_request_identity,
    classify_openalex_response,
    openalex_work_lookup_path,
    parse_openalex_retry_after_ms,
    parse_openalex_work_record,
    parse_openalex_works_payload,
    validate_openalex_redirect,
)
from quality.outcomes import ProviderResponse
from quality.models import MAX_PROVIDER_RESPONSE_BYTES
from quality.registry import load_registry_bundle

REPO_ROOT = Path(__file__).resolve().parent.parent
REGISTRY_PATH = REPO_ROOT / "tests" / "fixtures" / "registry_v1"
ARXIV_ID = "2605.12345"
VERSION = 2
NOW = 1_700_000_000_000
TITLE = "Efficient Kernels"
DOI = canonical_arxiv_doi(ARXIV_ID)
DOI_URL = f"https://doi.org/{DOI}"
WORK_ID = "W2741809807"


def _registry():
    return load_registry_bundle(REGISTRY_PATH)


def _metadata(**overrides) -> PaperMetadata:
    values = {
        "arxiv_id": ARXIV_ID,
        "version": VERSION,
        "title": TITLE,
        "summary": "A systems paper.",
        "authors": ("Tri Dao",),
        "content_hash": "a" * 64,
        "comments": None,
        "journal_ref": None,
        "doi": None,
        "observation_id": 101,
        "source": "arxiv",
        "source_version": "v1",
        "fetch_token": 1,
        "revision": 1,
        "observed_at": NOW,
        "identity_provenance": "verified_exact",
    }
    values.update(overrides)
    return PaperMetadata(**values)


def _work_payload(**overrides) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": f"https://openalex.org/{WORK_ID}",
        "doi": DOI_URL,
        "ids": {
            "openalex": f"https://openalex.org/{WORK_ID}",
            "doi": DOI_URL,
            "mag": "12345",
            "pmid": None,
        },
        "display_name": TITLE,
        "title": TITLE,
        "authorships": [
            {
                "author_position": "first",
                "author": {
                    "id": "https://openalex.org/A1001",
                    "display_name": "Tri Dao",
                },
                "institutions": [
                    {
                        "id": "https://openalex.org/I1003",
                        "display_name": "Princeton University",
                    }
                ],
                "raw_affiliation_strings": ["Princeton University"],
            }
        ],
        "authors_count": 1,
        "created_date": "2026-01-02",
        "updated_date": "2026-05-01T03:04:05.123456",
        "publication_date": "2026-05-01",
    }
    payload.update(overrides)
    return payload


def _envelope(*works: dict[str, Any], meta: Any = None) -> dict[str, Any]:
    payload: dict[str, Any] = {"results": list(works)}
    if meta is not None:
        payload["meta"] = meta
    return payload


def _provider_response(
    payload: Any = None,
    *,
    status: int = 200,
    headers: dict[str, str] | None = None,
    body: Any = None,
    text: str | None = None,
    error_class: str | None = None,
) -> ProviderResponse:
    if body is None and text is None and payload is not None:
        body = json.dumps(payload).encode("utf-8")
    return ProviderResponse(
        status=status,
        body=body,
        text=text,
        headers=headers or {},
        error_class=error_class,
    )


def _classify(payload: Any = None, **kwargs):
    now_ms = kwargs.pop("now_ms", NOW)
    max_bytes = kwargs.pop("max_response_bytes", 262144)
    metadata_doi = kwargs.pop("metadata_doi", None)
    response = kwargs.pop("response", None)
    if response is None:
        response = _provider_response(payload, **kwargs)
    return classify_openalex_response(
        response,
        ARXIV_ID,
        VERSION,
        now_ms=now_ms,
        max_response_bytes=max_bytes,
        observation_id=201,
        fetch_token=2,
        revision=1,
        metadata_doi=metadata_doi,
    )


def _assert_not_authorized(
    registry,
    observations,
    *,
    metadata: PaperMetadata | None = None,
):
    metadata = metadata if metadata is not None else _metadata()
    resolution = resolve_identity(
        metadata, registry, observations, evidence_cutoff_ms=NOW
    )
    assert pre_analysis_eligible(
        metadata, registry, observations, evidence_cutoff_ms=NOW
    ).eligible is False
    with pytest.raises(AuthorizationError):
        build_analysis_authorization(
            metadata,
            registry,
            observations,
            batch_id="batch-1",
            report_id="report-1",
            analysis_profile="current",
            evidence_cutoff_ms=NOW,
        )
    return resolution


def _assert_eligible(metadata: PaperMetadata, registry, observations):
    eligibility = pre_analysis_eligible(
        metadata, registry, observations, evidence_cutoff_ms=NOW
    )
    assert eligibility.eligible is True
    return eligibility


def test_openalex_record_parser_preserves_ordered_fields_and_timestamps() -> None:
    payload = _work_payload()
    payload["authorships"][0]["raw_affiliations"] = [
        {"raw_affiliation_string": "Princeton University"},
        {"raw_affiliation_string": "Second Lab"},
    ]
    record = parse_openalex_work_record(payload)
    assert record.work_id == WORK_ID
    assert record.linked_ids == (
        ("doi", DOI_URL),
        ("mag", "12345"),
        ("openalex", f"https://openalex.org/{WORK_ID}"),
    )
    assert record.doi == DOI
    assert record.linked_dois == (DOI,)
    assert record.title == TITLE
    assert len(record.authors) == 1
    author = record.authors[0]
    assert author.name == "Tri Dao"
    assert author.author_id == "A1001"
    assert author.collective is False
    assert [(item.openalex_id, item.name) for item in author.institutions] == [
        ("I1003", "Princeton University")
    ]
    assert author.raw_affiliations == ("Princeton University", "Second Lab")
    assert record.authors_truncated is False
    assert record.created_date == "2026-01-02"
    assert record.updated_date == "2026-05-01T03:04:05.123456"
    assert record.publication_date == "2026-05-01"
    assert record.partial_reasons == ()

    collective = _work_payload(
        authorships=[
            {
                "author": None,
                "raw_author_name": "The BigScience Workshop",
                "institutions": [],
                "raw_affiliation_strings": [],
            }
        ],
        authors_count=2,
    )
    collective_record = parse_openalex_work_record(collective)
    assert collective_record.authors[0].author_id is None
    assert collective_record.authors[0].collective is True
    assert collective_record.authors_truncated is True
    assert "work_authors_truncated" in collective_record.partial_reasons

    explicit = _work_payload(authors_truncated=True)
    assert parse_openalex_work_record(explicit).authors_truncated is True

    missing_with_truncation = _work_payload(authorships=None, authors_count=2)
    missing_record = parse_openalex_work_record(missing_with_truncation)
    assert missing_record.authors == ()
    assert missing_record.authors_truncated is True
    assert "work_authors_missing" in missing_record.partial_reasons
    assert "work_authors_truncated" in missing_record.partial_reasons

    partial = _work_payload(display_name=None, title=None, doi=None, ids={})
    partial_record = parse_openalex_work_record(partial)
    assert partial_record.title == ""
    assert partial_record.linked_dois == ()
    assert "work_title_missing" in partial_record.partial_reasons
    assert "work_doi_missing" in partial_record.partial_reasons

    equivalent_title = parse_openalex_work_record(
        _work_payload(title="efficient kernels")
    )
    assert equivalent_title.title == TITLE
    absent_display = parse_openalex_work_record(_work_payload(display_name=None))
    assert absent_display.title == TITLE
    absent_title = parse_openalex_work_record(_work_payload(title=None))
    assert absent_title.title == TITLE
    journal_pair = parse_openalex_work_record(
        _work_payload(
            doi="https://doi.org/10.1000/journal.1",
            ids={
                "openalex": f"https://openalex.org/{WORK_ID}",
                "doi": f"https://doi.org/{DOI}",
            },
        )
    )
    assert journal_pair.linked_dois == tuple(sorted((DOI, "10.1000/journal.1")))


@pytest.mark.parametrize(
    ("mutator", "code"),
    [
        (lambda w: [], "invalid_work"),
        (lambda w: {k: v for k, v in w.items() if k != "id" and k != "ids"}, "missing_work_id"),
        (lambda w: {**w, "id": "https://openalex.org/X1"}, "invalid_id"),
        (lambda w: {**w, "ids": "bad"}, "invalid_ids"),
        (lambda w: {**w, "authorships": {}}, "invalid_authorships"),
        (lambda w: {**w, "display_name": 123}, "invalid_title"),
        (lambda w: {**w, "updated_date": "not-a-time"}, "invalid_timestamp"),
        (lambda w: {**w, "doi": 123}, "invalid_doi"),
        (lambda w: {**w, "doi": "bad"}, "invalid_doi"),
        (
            lambda w: {
                **w,
                "ids": {
                    "openalex": f"https://openalex.org/{WORK_ID}",
                    "doi": "bad",
                },
            },
            "invalid_doi",
        ),
        (lambda w: {**w, "authors_count": 0}, "invalid_authorships"),
        (lambda w: {**w, "title": "Different Work"}, "conflicting_title"),
    ],
)
def test_openalex_record_parser_rejects_malformed_shapes(mutator, code) -> None:
    payload = mutator(_work_payload())
    with pytest.raises(OpenAlexParseError) as exc_info:
        parse_openalex_work_record(payload)
    assert exc_info.value.code == code


def test_openalex_author_name_alignment_contradictions_and_controls() -> None:
    registry = _registry()
    contradictory = _work_payload()
    contradictory["authorships"][0]["raw_author_name"] = "Jane Smith"
    with pytest.raises(OpenAlexParseError) as exc_info:
        parse_openalex_work_record(contradictory)
    assert exc_info.value.code == "conflicting_author_name"
    rejected = _classify(_envelope(contradictory))
    assert rejected.status == OPENALEX_STATUS_MALFORMED
    assert rejected.reason == "conflicting_author_name"
    assert rejected.records == ()
    assert rejected.observations == ()
    _assert_not_authorized(registry, rejected.observations)

    equivalent = _work_payload()
    equivalent["authorships"][0]["raw_author_name"] = "TRI DAO"
    equivalent_record = parse_openalex_work_record(equivalent)
    assert equivalent_record.authors[0].name == "Tri Dao"
    equivalent_outcome = _classify(_envelope(equivalent))
    assert equivalent_outcome.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), registry, equivalent_outcome.observations)

    inclusive = _work_payload()
    inclusive["authorships"][0]["raw_author_name"] = "Dao, Tri"
    inclusive_record = parse_openalex_work_record(inclusive)
    assert inclusive_record.authors[0].name == "Tri Dao"
    inclusive_outcome = _classify(_envelope(inclusive))
    assert inclusive_outcome.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), registry, inclusive_outcome.observations)

    reversed_conflict = _work_payload()
    reversed_conflict["authorships"][0]["raw_author_name"] = "Dao, Wei-Ming Chen"
    with pytest.raises(OpenAlexParseError) as exc_info:
        parse_openalex_work_record(reversed_conflict)
    assert exc_info.value.code == "conflicting_author_name"

    absent = _work_payload()
    absent["authorships"][0].pop("raw_author_name", None)
    assert parse_openalex_work_record(absent).authors[0].name == "Tri Dao"
    absent_outcome = _classify(_envelope(absent))
    assert absent_outcome.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), registry, absent_outcome.observations)

    absent_none = _work_payload()
    absent_none["authorships"][0]["raw_author_name"] = None
    assert parse_openalex_work_record(absent_none).authors[0].name == "Tri Dao"

    collective = _work_payload(
        authorships=[
            {
                "author": None,
                "raw_author_name": "The BigScience Workshop",
                "institutions": [],
                "raw_affiliation_strings": [],
            }
        ],
        authors_count=1,
    )
    collective_record = parse_openalex_work_record(collective)
    assert collective_record.authors[0].name == "The BigScience Workshop"
    assert collective_record.authors[0].collective is True

    metadata_two = _metadata(authors=("Tri Dao", "Wei-Ming Chen"))
    swapped = _work_payload(
        authorships=[
            {
                "author": {
                    "id": "https://openalex.org/A1001",
                    "display_name": "Tri Dao",
                },
                "raw_author_name": "Wei-Ming Chen",
                "institutions": [
                    {
                        "id": "https://openalex.org/I1003",
                        "display_name": "Princeton University",
                    }
                ],
                "raw_affiliation_strings": ["Princeton University"],
            },
            {
                "author": {
                    "id": None,
                    "display_name": "Wei-Ming Chen",
                },
                "raw_author_name": "Tri Dao",
                "institutions": [],
                "raw_affiliation_strings": [],
            },
        ],
        authors_count=2,
    )
    swapped_outcome = _classify(_envelope(swapped))
    assert swapped_outcome.status == OPENALEX_STATUS_MALFORMED
    assert swapped_outcome.reason == "conflicting_author_name"
    assert swapped_outcome.observations == ()
    _assert_not_authorized(
        registry, swapped_outcome.observations, metadata=metadata_two
    )

    aligned = _work_payload(
        authorships=[
            {
                "author": {
                    "id": "https://openalex.org/A1001",
                    "display_name": "Tri Dao",
                },
                "raw_author_name": "Tri Dao",
                "institutions": [
                    {
                        "id": "https://openalex.org/I1003",
                        "display_name": "Princeton University",
                    }
                ],
                "raw_affiliation_strings": ["Princeton University"],
            },
            {
                "author": {
                    "id": None,
                    "display_name": "Wei-Ming Chen",
                },
                "raw_author_name": "Wei-Ming Chen",
                "institutions": [],
                "raw_affiliation_strings": [],
            },
        ],
        authors_count=2,
    )
    aligned_outcome = _classify(_envelope(aligned))
    assert aligned_outcome.status == OPENALEX_STATUS_FOUND
    aligned_resolution = resolve_identity(
        metadata_two, registry, aligned_outcome.observations, evidence_cutoff_ms=NOW
    )
    assert aligned_resolution.identity_status == IDENTITY_STATUS_VERIFIED
    assert aligned_resolution.ambiguous_authors == ("wei ming chen",)
    assert aligned_resolution.conflicts == ()
    _assert_eligible(metadata_two, registry, aligned_outcome.observations)


def test_openalex_journal_doi_work_can_link_requested_arxiv_doi() -> None:
    journal_doi = "10.2139/ssrn.6674059"
    journal_url = f"https://doi.org/{journal_doi}"
    locations_payload = _work_payload(
        doi=journal_url,
        ids={
            "openalex": f"https://openalex.org/{WORK_ID}",
            "doi": journal_url,
        },
        locations=[
            {"doi": journal_url},
            {"doi": DOI_URL},
        ],
    )
    record = parse_openalex_work_record(locations_payload)
    assert record.linked_dois == tuple(sorted((DOI, journal_doi)))
    outcome = _classify(_envelope(locations_payload))
    assert outcome.status == OPENALEX_STATUS_FOUND
    assert outcome.reason is None
    _assert_eligible(_metadata(), _registry(), outcome.observations)

    arxiv_id_payload = _work_payload(
        doi=journal_url,
        ids={
            "openalex": f"https://openalex.org/{WORK_ID}",
            "doi": journal_url,
            "arxiv": f"https://arxiv.org/abs/{ARXIV_ID}",
        },
    )
    arxiv_id_record = parse_openalex_work_record(arxiv_id_payload)
    assert arxiv_id_record.linked_dois == tuple(sorted((DOI, journal_doi)))
    arxiv_id_outcome = _classify(_envelope(arxiv_id_payload))
    assert arxiv_id_outcome.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), _registry(), arxiv_id_outcome.observations)

    unrelated = _work_payload(
        doi=journal_url,
        ids={
            "openalex": f"https://openalex.org/{WORK_ID}",
            "doi": journal_url,
            "arxiv": "https://arxiv.org/abs/2605.99999",
        },
        locations=[{"doi": journal_url}],
    )
    unrelated_outcome = _classify(_envelope(unrelated))
    assert unrelated_outcome.status == OPENALEX_STATUS_MISMATCHED
    assert unrelated_outcome.reason == "requested_doi_not_linked"
    assert len(unrelated_outcome.observations) == 1
    _assert_not_authorized(_registry(), unrelated_outcome.observations)

    many_locations = _work_payload(
        doi=journal_url,
        ids={
            "openalex": f"https://openalex.org/{WORK_ID}",
            "doi": journal_url,
        },
        locations=[
            {"doi": journal_url},
            {"doi": "https://doi.org/10.1000/extra.1"},
            {"doi": DOI_URL},
            {"doi": "https://doi.org/10.1000/extra.2"},
        ],
    )
    bounded_record = parse_openalex_work_record(many_locations)
    assert bounded_record.linked_dois == tuple(sorted((DOI, journal_doi)))


def test_openalex_author_profile_variants_are_reconciled_conservatively() -> None:
    cases = (
        (
            {"display_name": "Sergii V. Skakun", "raw_author_name": "Skakun, Sergii"},
            "Sergii Skakun",
        ),
        (
            {"display_name": "Mahdieh Grailoo", "raw_author_name": "Grailoo, M."},
            "M. Grailoo",
        ),
        (
            {
                "display_name": "Dariusz M. Stolicki",
                "raw_author_name": "Stolicki, Dariusz",
            },
            "Dariusz Stolicki",
        ),
        (
            {
                "display_name": "Mohammad Hassan Hajiesmaili",
                "raw_author_name": "Hajiesmaili, Mohammad",
            },
            "Mohammad Hajiesmaili",
        ),
        (
            {
                "display_name": "William Gantt Walden",
                "raw_author_name": "William Walden",
            },
            "William Walden",
        ),
        (
            {"display_name": "Tyrel M. McQueen", "raw_author_name": "Tyrel McQueen"},
            "Tyrel McQueen",
        ),
        (
            {
                "display_name": "Francisco Alejandro DiazDelaO",
                "raw_author_name": "DiazDelaO, Alejandro",
            },
            "Alejandro DiazDelaO",
        ),
        (
            {"display_name": "Ziman Zhuang", "raw_author_name": "Ziman, Zhuang"},
            "Zhuang Ziman",
        ),
        (
            {"display_name": "Jakub Piotr Cłapa", "raw_author_name": "Clapa, Jakub Piotr"},
            "Jakub Piotr Clapa",
        ),
        (
            {"display_name": "김호은", "raw_author_name": "Kim, HoEun"},
            "HoEun Kim",
        ),
        (
            {"display_name": "Kim, Young-Sik", "raw_author_name": "Kim, Young-Sik"},
            "Young-Sik Kim",
        ),
        (
            {"display_name": "Павел Шувалов", "raw_author_name": "Pavel Shuvalov"},
            "Pavel Shuvalov",
        ),
    )
    for authorship_fields, expected_name in cases:
        payload = _work_payload()
        authorship = payload["authorships"][0]
        authorship["author"]["display_name"] = authorship_fields["display_name"]
        authorship["raw_author_name"] = authorship_fields["raw_author_name"]
        record = parse_openalex_work_record(payload)
        assert record.authors[0].name == expected_name

    disjoint = _work_payload()
    disjoint["authorships"][0]["author"]["display_name"] = "Ruoyu Pang"
    disjoint["authorships"][0]["raw_author_name"] = "Xiao Wang"
    with pytest.raises(OpenAlexParseError) as exc_info:
        parse_openalex_work_record(disjoint)
    assert exc_info.value.code == "conflicting_author_name"


def test_openalex_request_uses_canonical_doi_base_and_retains_version() -> None:
    expected_path = f"/works?filter=doi:{DOI}&per-page=10"
    assert openalex_work_lookup_path(ARXIV_ID, VERSION) == expected_path
    assert openalex_work_lookup_path(f"{ARXIV_ID}v2", VERSION) == expected_path
    assert openalex_work_lookup_path(f"{ARXIV_ID}v2") == expected_path
    assert canonical_openalex_request_identity(ARXIV_ID, VERSION) == (
        ARXIV_ID,
        VERSION,
    )
    assert "v2" not in expected_path
    with pytest.raises(IdentityContractError):
        openalex_work_lookup_path(f"{ARXIV_ID}v2", 3)
    with pytest.raises(IdentityContractError):
        openalex_work_lookup_path(ARXIV_ID)
    with pytest.raises(IdentityContractError):
        openalex_work_lookup_path(ARXIV_ID, "2501.01234v2")
    with pytest.raises(IdentityContractError):
        openalex_work_lookup_path(ARXIV_ID, "2")
    with pytest.raises(IdentityContractError):
        openalex_work_lookup_path("not-an-arxiv-id", 1)

    request = openalex_work_request(ARXIV_ID, VERSION, max_response_bytes=4096)
    hard_capped_request = openalex_work_request(
        ARXIV_ID, VERSION, max_response_bytes=MAX_PROVIDER_RESPONSE_BYTES + 1
    )
    assert hard_capped_request.max_response_bytes == MAX_PROVIDER_RESPONSE_BYTES
    assert request.method == "GET"
    assert request.scheme == "https"
    assert request.host == OPENALEX_API_HOST
    assert request.port == OPENALEX_API_PORT
    assert request.path == expected_path
    assert request.headers["Accept"] == "application/json"
    assert request.max_response_bytes == 4096
    assert request.url == f"https://api.openalex.org{expected_path}"


def test_openalex_api_key_is_header_only_and_redacted() -> None:
    secret = "openalex-test-secret"
    expected_path = f"/works?filter=doi:{DOI}&per-page=10"

    request = openalex_work_request(
        ARXIV_ID, VERSION, max_response_bytes=4096, api_key=f"  {secret}  "
    )
    assert request.path == expected_path
    assert request.url == f"https://{OPENALEX_API_HOST}{expected_path}"
    assert "api_key" not in request.url
    assert secret not in request.url
    assert request.headers["Authorization"] == f"Bearer {secret}"
    assert secret not in repr(request)

    config = OpenAlexConfig(api_key=f"  {secret}  ")
    assert config.api_key == secret
    assert secret not in repr(config)
    assert OpenAlexConfig(api_key="  ").api_key is None
    env_config = OpenAlexConfig.from_env({"OPENALEX_API_KEY": f"  {secret}  "})
    assert env_config.api_key == secret
    assert secret not in repr(env_config)

    captured = []

    def transport(req, timeout_ms):
        captured.append(req)
        return HttpResponse(
            status=200, body=json.dumps(_envelope(_work_payload())).encode("utf-8")
        )

    outcome = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=transport,
        config=OpenAlexConfig(api_key=secret),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert outcome.status == OPENALEX_STATUS_FOUND
    assert captured[0].path == expected_path
    assert captured[0].headers["Authorization"] == f"Bearer {secret}"
    assert secret not in repr(captured[0])
    assert secret not in repr(outcome)

    for bad_key in (123, "bad\nkey", "bad\rkey", "x" * 4097):
        with pytest.raises(ValueError):
            OpenAlexConfig(api_key=bad_key)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            openalex_work_request(ARXIV_ID, VERSION, api_key=bad_key)  # type: ignore[arg-type]


def test_openalex_success_normalizes_and_resolves_with_version_binding() -> None:
    outcome = _classify(_envelope(_work_payload()))
    assert outcome.status == OPENALEX_STATUS_FOUND
    assert outcome.http_status == 200
    assert outcome.retryable is False
    assert outcome.requested_arxiv_id == ARXIV_ID
    assert outcome.requested_version == VERSION
    assert outcome.requested_doi == DOI
    assert outcome.work_ids == (WORK_ID,)
    assert len(outcome.records) == 1
    assert len(outcome.observations) == 1
    observation = outcome.observations[0]
    assert observation.provider == "openalex"
    assert observation.work_id == WORK_ID
    assert observation.arxiv_id == ARXIV_ID
    assert observation.version == VERSION
    assert observation.title == TITLE
    assert observation.linked_dois == (DOI,)
    assert observation.observed_at == NOW
    assert observation.observation_id == 201
    assert observation.fetch_token == 2
    assert observation.revision == 1
    assert observation.source_version == OPENALEX_SOURCE_VERSION
    assert observation.identity_provenance == "verified_exact"

    registry = _registry()
    resolution = resolve_identity(
        _metadata(), registry, outcome.observations, evidence_cutoff_ms=NOW
    )
    assert resolution.identity_status == IDENTITY_STATUS_VERIFIED
    assert resolution.method == "openalex_work_doi_authorships"
    assert resolution.matched_authors[0].author_id == "A1001"
    assert resolution.matched_organizations[0].openalex_id == "I1003"
    eligibility = pre_analysis_eligible(
        _metadata(), registry, outcome.observations, evidence_cutoff_ms=NOW
    )
    assert eligibility.eligible is True
    authorization = build_analysis_authorization(
        _metadata(),
        registry,
        outcome.observations,
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
        evidence_cutoff_ms=NOW,
    )
    assert authorization.version == VERSION
    assert authorization.resolution_fingerprint == eligibility.resolution_fingerprint
    wrong_version = pre_analysis_eligible(
        _metadata(version=1),
        registry,
        outcome.observations,
        evidence_cutoff_ms=NOW,
    )
    assert wrong_version.eligible is False
    assert "work_envelope_mismatch" in wrong_version.reasons


def test_openalex_missing_partial_mismatched_and_multiple_outcomes() -> None:
    registry = _registry()
    not_found = _classify(_envelope())
    assert not_found.status == OPENALEX_STATUS_NOT_FOUND
    assert not_found.observations == ()
    assert not_found.retryable is False
    assert pre_analysis_eligible(_metadata(), registry).eligible is False

    missing_404 = _classify(response=_provider_response(status=404, body=b""))
    assert missing_404.status == OPENALEX_STATUS_NOT_FOUND
    assert missing_404.http_status == 404
    assert missing_404.reason == "not_found"

    partial = _classify(
        _envelope(_work_payload(display_name=None, title=None))
    )
    assert partial.status == OPENALEX_STATUS_PARTIAL
    assert partial.reason == "work_title_missing"
    assert len(partial.observations) == 1
    partial_resolution = resolve_identity(
        _metadata(), registry, partial.observations, evidence_cutoff_ms=NOW
    )
    assert partial_resolution.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_title_missing" in partial_resolution.reasons
    assert pre_analysis_eligible(
        _metadata(), registry, partial.observations, evidence_cutoff_ms=NOW
    ).eligible is False
    with pytest.raises(AuthorizationError):
        build_analysis_authorization(
            _metadata(),
            registry,
            partial.observations,
            batch_id="batch-1",
            report_id="report-1",
            analysis_profile="current",
        )

    missing_authors = _classify(_envelope(_work_payload(authorships=None)))
    assert missing_authors.status == OPENALEX_STATUS_PARTIAL
    assert "work_authors_missing" in missing_authors.reason
    assert pre_analysis_eligible(
        _metadata(), registry, missing_authors.observations, evidence_cutoff_ms=NOW
    ).eligible is False

    truncated = _classify(_envelope(_work_payload(authors_count=3)))
    assert truncated.status == OPENALEX_STATUS_PARTIAL
    assert "work_authors_truncated" in truncated.reason
    truncated_resolution = resolve_identity(
        _metadata(), registry, truncated.observations, evidence_cutoff_ms=NOW
    )
    assert truncated_resolution.identity_status == IDENTITY_STATUS_UNVERIFIED
    assert "work_authors_truncated" in truncated_resolution.reasons
    assert pre_analysis_eligible(
        _metadata(), registry, truncated.observations, evidence_cutoff_ms=NOW
    ).eligible is False

    wrong_doi = "10.1000/other"
    mismatched = _classify(
        _envelope(
            _work_payload(
                doi=f"https://doi.org/{wrong_doi}",
                ids={
                    "openalex": f"https://openalex.org/{WORK_ID}",
                    "doi": f"https://doi.org/{wrong_doi}",
                },
            )
        )
    )
    assert mismatched.status == OPENALEX_STATUS_MISMATCHED
    assert mismatched.reason == "requested_doi_not_linked"
    assert len(mismatched.records) == 1
    assert mismatched.observations == ()
    mismatch_resolution = _assert_not_authorized(
        registry, mismatched.observations
    )
    assert mismatch_resolution.identity_status == IDENTITY_STATUS_UNVERIFIED
    _assert_not_authorized(
        registry,
        mismatched.observations,
        metadata=_metadata(doi=wrong_doi),
    )

    conflicting_second = _work_payload(
        id="https://openalex.org/W999",
        ids={
            "openalex": "https://openalex.org/W999",
            "doi": DOI_URL,
        },
        display_name="Different Work",
        title="Different Work",
        authorships=[
            {
                "author": {
                    "id": "https://openalex.org/A9999",
                    "display_name": "Different Author",
                },
                "institutions": [],
                "raw_affiliation_strings": [],
            }
        ],
    )
    multiple = _classify(_envelope(_work_payload(), conflicting_second))
    assert multiple.status == OPENALEX_STATUS_MULTIPLE
    assert multiple.reason == "multiple_works"
    assert multiple.work_ids == (WORK_ID, "W999")
    assert len(multiple.observations) == 2
    multiple_resolution = resolve_identity(
        _metadata(), registry, multiple.observations, evidence_cutoff_ms=NOW
    )
    assert multiple_resolution.identity_status == IDENTITY_STATUS_CONFLICT
    assert pre_analysis_eligible(
        _metadata(), registry, multiple.observations, evidence_cutoff_ms=NOW
    ).eligible is False
    with pytest.raises(AuthorizationError):
        build_analysis_authorization(
            _metadata(),
            registry,
            multiple.observations,
            batch_id="batch-1",
            report_id="report-1",
            analysis_profile="current",
        )

    consistent_second = _work_payload(
        id="https://openalex.org/W275",
        ids={"openalex": "https://openalex.org/W275", "doi": DOI_URL},
    )
    consistent = _classify(_envelope(_work_payload(), consistent_second))
    assert consistent.status == OPENALEX_STATUS_MULTIPLE
    consistent_resolution = resolve_identity(
        _metadata(), registry, consistent.observations, evidence_cutoff_ms=NOW
    )
    assert consistent_resolution.identity_status == IDENTITY_STATUS_VERIFIED
    assert "multiple_consistent_works" in consistent_resolution.reasons


def test_openalex_count_title_doi_reconciliation_and_controls() -> None:
    registry = _registry()
    incomplete = _classify(_envelope(_work_payload(), meta={"count": 2}))
    assert incomplete.status == OPENALEX_STATUS_PARTIAL
    assert incomplete.reason == "incomplete_results"
    assert incomplete.records == ()
    assert incomplete.observations == ()
    _assert_not_authorized(registry, incomplete.observations)

    smaller = _classify(_envelope(_work_payload(), meta={"count": 0}))
    assert smaller.status == OPENALEX_STATUS_MALFORMED
    assert smaller.reason == "inconsistent_result_count"
    assert smaller.observations == ()
    _assert_not_authorized(registry, smaller.observations)

    empty_partial = _classify(_envelope(meta={"count": 1}))
    assert empty_partial.status == OPENALEX_STATUS_PARTIAL
    assert empty_partial.reason == "incomplete_results"
    assert empty_partial.observations == ()
    _assert_not_authorized(registry, empty_partial.observations)

    over_cap = _classify(
        _envelope(
            _work_payload(),
            meta={"count": OPENALEX_WORK_RESULTS_PER_PAGE + 1},
        )
    )
    assert over_cap.status == OPENALEX_STATUS_PARTIAL
    assert over_cap.reason == "incomplete_results"
    assert over_cap.observations == ()
    _assert_not_authorized(registry, over_cap.observations)

    zero_miss = _classify(_envelope(meta={"count": 0}))
    assert zero_miss.status == OPENALEX_STATUS_NOT_FOUND
    assert zero_miss.observations == ()
    _assert_not_authorized(registry, zero_miss.observations)

    absent_count = _classify(_envelope(_work_payload()))
    assert absent_count.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), registry, absent_count.observations)

    exact_count = _classify(_envelope(_work_payload(), meta={"count": 1}))
    assert exact_count.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), registry, exact_count.observations)

    bad_authors = _classify(_envelope(_work_payload(authors_count=0)))
    assert bad_authors.status == OPENALEX_STATUS_MALFORMED
    assert bad_authors.reason == "invalid_authorships"
    assert bad_authors.observations == ()
    _assert_not_authorized(registry, bad_authors.observations)

    exact_authors = _classify(_envelope(_work_payload(authors_count=1)))
    assert exact_authors.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), registry, exact_authors.observations)

    bad_title = _classify(_envelope(_work_payload(title="Different Work")))
    assert bad_title.status == OPENALEX_STATUS_MALFORMED
    assert bad_title.reason == "conflicting_title"
    assert bad_title.observations == ()
    _assert_not_authorized(registry, bad_title.observations)

    equivalent_title = _classify(
        _envelope(_work_payload(title="efficient kernels"))
    )
    assert equivalent_title.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), registry, equivalent_title.observations)

    for payload in (
        _work_payload(display_name=None),
        _work_payload(title=None),
    ):
        absent_field = _classify(_envelope(payload))
        assert absent_field.status == OPENALEX_STATUS_FOUND
        _assert_eligible(_metadata(), registry, absent_field.observations)

    bad_top_doi = _classify(_envelope(_work_payload(doi="bad")))
    assert bad_top_doi.status == OPENALEX_STATUS_MALFORMED
    assert bad_top_doi.reason == "invalid_doi"
    assert bad_top_doi.observations == ()
    _assert_not_authorized(registry, bad_top_doi.observations)

    bad_ids_doi = _classify(
        _envelope(
            _work_payload(
                ids={
                    "openalex": f"https://openalex.org/{WORK_ID}",
                    "doi": "bad",
                }
            )
        )
    )
    assert bad_ids_doi.status == OPENALEX_STATUS_MALFORMED
    assert bad_ids_doi.reason == "invalid_doi"
    assert bad_ids_doi.observations == ()
    _assert_not_authorized(registry, bad_ids_doi.observations)

    journal_doi = "10.1000/journal.1"
    linked_pair = _classify(
        _envelope(
            _work_payload(
                doi=f"https://doi.org/{journal_doi}",
                ids={
                    "openalex": f"https://openalex.org/{WORK_ID}",
                    "doi": DOI_URL,
                },
            )
        )
    )
    assert linked_pair.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), registry, linked_pair.observations)

    conflicting_second = _work_payload(
        id="https://openalex.org/W999",
        ids={"openalex": "https://openalex.org/W999", "doi": DOI_URL},
        display_name="Different Work",
        title="Different Work",
        authorships=[
            {
                "author": {
                    "id": "https://openalex.org/A9999",
                    "display_name": "Different Author",
                },
                "institutions": [],
                "raw_affiliation_strings": [],
            }
        ],
    )
    complete_multiple = _classify(
        _envelope(_work_payload(), conflicting_second, meta={"count": 2})
    )
    assert complete_multiple.status == OPENALEX_STATUS_MULTIPLE
    assert len(complete_multiple.observations) == 2
    complete_resolution = _assert_not_authorized(
        registry, complete_multiple.observations
    )
    assert complete_resolution.identity_status == IDENTITY_STATUS_CONFLICT


def test_openalex_journal_alias_pinned_metadata_and_mismatch_conflicts() -> None:
    registry = _registry()
    journal_doi = "10.1000/journal.123"
    journal_work = _work_payload(
        doi=f"https://doi.org/{journal_doi}",
        ids={
            "openalex": f"https://openalex.org/{WORK_ID}",
            "doi": f"https://doi.org/{journal_doi}",
        },
    )
    unpinned = _classify(_envelope(journal_work))
    assert unpinned.status == OPENALEX_STATUS_MISMATCHED
    assert unpinned.reason == "requested_doi_not_linked"
    assert len(unpinned.records) == 1
    assert unpinned.observations == ()
    alias_metadata = _metadata(doi=journal_doi)
    unpinned_resolution = _assert_not_authorized(
        registry, unpinned.observations, metadata=alias_metadata
    )
    assert unpinned_resolution.identity_status == IDENTITY_STATUS_UNVERIFIED

    pinned = _classify(_envelope(journal_work), metadata_doi=journal_doi)
    assert pinned.status == OPENALEX_STATUS_FOUND
    assert pinned.reason == "linked_journal_doi_alias"
    assert len(pinned.observations) == 1
    assert pinned.observations[0].linked_dois == (journal_doi,)
    alias_resolution = resolve_identity(
        alias_metadata, registry, pinned.observations, evidence_cutoff_ms=NOW
    )
    assert alias_resolution.identity_status == IDENTITY_STATUS_VERIFIED
    assert (
        alias_resolution.method == "openalex_work_journal_doi_alias_authorships"
    )
    _assert_eligible(alias_metadata, registry, pinned.observations)
    authorization = build_analysis_authorization(
        alias_metadata,
        registry,
        pinned.observations,
        batch_id="batch-1",
        report_id="report-1",
        analysis_profile="current",
        evidence_cutoff_ms=NOW,
    )
    assert authorization.version == VERSION

    competing_work = _work_payload(
        doi=f"https://doi.org/{journal_doi}",
        ids={
            "openalex": f"https://openalex.org/{WORK_ID}",
            "doi": "https://doi.org/10.48550/arxiv.2605.99999",
        },
    )
    competing = _classify(
        _envelope(competing_work), metadata_doi=journal_doi
    )
    assert competing.status == OPENALEX_STATUS_MISMATCHED
    assert len(competing.observations) == 1
    competing_resolution = resolve_identity(
        alias_metadata, registry, competing.observations, evidence_cutoff_ms=NOW
    )
    assert competing_resolution.identity_status == IDENTITY_STATUS_CONFLICT
    assert "arxiv_doi_conflict" in competing_resolution.conflicts
    _assert_not_authorized(
        registry, competing.observations, metadata=alias_metadata
    )

    wrong_doi = "10.1000/other"
    wrong_work = _work_payload(
        doi=f"https://doi.org/{wrong_doi}",
        ids={
            "openalex": f"https://openalex.org/{WORK_ID}",
            "doi": f"https://doi.org/{wrong_doi}",
        },
    )
    different_metadata = _metadata(doi="10.1000/different")
    pinned_wrong = _classify(
        _envelope(wrong_work), metadata_doi="10.1000/different"
    )
    assert pinned_wrong.status == OPENALEX_STATUS_MISMATCHED
    assert len(pinned_wrong.observations) == 1
    wrong_resolution = resolve_identity(
        different_metadata,
        registry,
        pinned_wrong.observations,
        evidence_cutoff_ms=NOW,
    )
    assert wrong_resolution.identity_status == IDENTITY_STATUS_CONFLICT
    assert "doi_mismatch" in wrong_resolution.conflicts
    _assert_not_authorized(
        registry, pinned_wrong.observations, metadata=different_metadata
    )

    body = json.dumps(_envelope(journal_work)).encode("utf-8")
    adapter_alias = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=lambda request, timeout_ms: HttpResponse(
            status=200, body=body
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
        metadata_doi=journal_doi,
    )
    assert adapter_alias.status == OPENALEX_STATUS_FOUND
    assert adapter_alias.reason == "linked_journal_doi_alias"
    adapter_unpinned = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=lambda request, timeout_ms: HttpResponse(
            status=200, body=body
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert adapter_unpinned.status == OPENALEX_STATUS_MISMATCHED
    assert adapter_unpinned.observations == ()


def test_openalex_distinct_journal_doi_fields_conflict_and_controls() -> None:
    registry = _registry()
    mine = "10.1000/mine"
    other = "10.1000/other"
    for top, ids_doi in ((other, mine), (mine, other)):
        work = _work_payload(
            doi=f"https://doi.org/{top}",
            ids={
                "openalex": f"https://openalex.org/{WORK_ID}",
                "doi": f"https://doi.org/{ids_doi}",
            },
        )
        with pytest.raises(OpenAlexParseError) as exc_info:
            parse_openalex_work_record(work)
        assert exc_info.value.code == "conflicting_doi"
        for pin in (None, mine, other):
            outcome = _classify(_envelope(work), metadata_doi=pin)
            assert outcome.status == OPENALEX_STATUS_MALFORMED
            assert outcome.reason == "conflicting_doi"
            assert outcome.records == ()
            assert outcome.observations == ()
            metadata = _metadata(doi=pin) if pin is not None else _metadata()
            _assert_not_authorized(
                registry, outcome.observations, metadata=metadata
            )

    equivalent = _work_payload(
        doi="https://doi.org/10.1000/MINE",
        ids={
            "openalex": f"https://openalex.org/{WORK_ID}",
            "doi": mine,
        },
    )
    equivalent_record = parse_openalex_work_record(equivalent)
    assert equivalent_record.linked_dois == (mine,)
    alias = _classify(_envelope(equivalent), metadata_doi=mine)
    assert alias.status == OPENALEX_STATUS_FOUND
    assert alias.reason == "linked_journal_doi_alias"
    alias_metadata = _metadata(doi=mine)
    _assert_eligible(alias_metadata, registry, alias.observations)

    journal_pair = _classify(
        _envelope(
            _work_payload(
                doi="https://doi.org/10.1000/journal.pair",
                ids={
                    "openalex": f"https://openalex.org/{WORK_ID}",
                    "doi": DOI_URL,
                },
            )
        )
    )
    assert journal_pair.status == OPENALEX_STATUS_FOUND
    _assert_eligible(_metadata(), registry, journal_pair.observations)


def test_openalex_classifier_error_matrix_and_retry_bounds() -> None:
    malformed_json = _classify(response=_provider_response(body=b"{not json"))
    assert malformed_json.status == OPENALEX_STATUS_MALFORMED
    assert malformed_json.reason == "invalid_json"
    assert malformed_json.retryable is False
    assert malformed_json.observations == ()

    duplicate_keys = _classify(
        response=_provider_response(body=b'{"results": [], "results": []}')
    )
    assert duplicate_keys.status == OPENALEX_STATUS_MALFORMED
    assert duplicate_keys.reason == "invalid_json"

    bad_envelope = _classify({"results": "not-a-list"})
    assert bad_envelope.status == OPENALEX_STATUS_MALFORMED
    assert bad_envelope.reason == "invalid_results"

    bad_work = _classify(_envelope({"id": "not-an-id"}))
    assert bad_work.status == OPENALEX_STATUS_MALFORMED
    assert bad_work.reason == "invalid_id"
    assert bad_work.observations == ()

    oversized_body = json.dumps(_envelope(_work_payload())).encode("utf-8")
    exact_boundary = _classify(
        response=_provider_response(body=oversized_body),
        max_response_bytes=len(oversized_body),
    )
    assert exact_boundary.status == OPENALEX_STATUS_FOUND
    oversized = _classify(
        response=_provider_response(body=oversized_body),
        max_response_bytes=len(oversized_body) - 1,
    )
    assert oversized.status == OPENALEX_STATUS_OVERSIZED
    assert oversized.reason == "response_too_large"
    assert oversized.http_status == 200
    assert oversized.retryable is False
    assert oversized.observations == ()

    timeout = _classify(
        response=_provider_response(status=None, error_class="timeout")
    )
    assert timeout.status == OPENALEX_STATUS_TIMEOUT
    assert timeout.retryable is True
    assert timeout.observations == ()

    transient = _classify(
        response=_provider_response(status=None, error_class="socket_error")
    )
    assert transient.status == OPENALEX_STATUS_NETWORK_ERROR
    assert transient.reason == "socket_error"
    assert transient.retryable is True

    opaque_error = _classify(
        response=_provider_response(status=None, error_class="secret-detail")
    )
    assert opaque_error.status == OPENALEX_STATUS_NETWORK_ERROR
    assert opaque_error.reason == "network_error"
    assert "secret" not in str(opaque_error)

    for status in (400, 401, 403, 410):
        http_error = _classify(response=_provider_response(status=status, body=b""))
        assert http_error.status == OPENALEX_STATUS_HTTP_ERROR
        assert http_error.http_status == status
        assert http_error.retryable is False
        assert http_error.observations == ()

    no_header = _classify(response=_provider_response(status=429, body=b""))
    assert no_header.status == OPENALEX_STATUS_RATE_LIMITED
    assert no_header.retryable is True
    assert no_header.retry_after_ms is None
    assert no_header.wait_until_ms is None

    with_wait = _classify(
        response=_provider_response(
            status=429, headers={"Retry-After": "120"}, body=b""
        )
    )
    assert with_wait.status == OPENALEX_STATUS_RATE_LIMITED
    assert with_wait.retry_after_ms == 120_000
    assert with_wait.wait_until_ms == NOW + 120_000

    date_header = formatdate((NOW / 1000) + 30, usegmt=True)
    with_date = _classify(
        response=_provider_response(
            status=429, headers={"Retry-After": date_header}, body=b""
        )
    )
    assert with_date.retry_after_ms == 30_000

    invalid_wait = _classify(
        response=_provider_response(
            status=429, headers={"Retry-After": "-5"}, body=b""
        )
    )
    assert invalid_wait.retry_after_ms is None
    huge_wait = _classify(
        response=_provider_response(
            status=429, headers={"Retry-After": "999999999999"}, body=b""
        )
    )
    assert huge_wait.retry_after_ms is None
    assert parse_openalex_retry_after_ms({"Retry-After": "2"}, now_ms=NOW) == 2_000

    oversized_429 = _classify(
        response=_provider_response(
            status=429,
            headers={"Retry-After": "7"},
            body=b"x" * 10_000,
        ),
        max_response_bytes=16,
    )
    assert oversized_429.status == OPENALEX_STATUS_RATE_LIMITED
    assert oversized_429.retry_after_ms == 7_000

    for status in (500, 502, 503):
        server = _classify(
            response=_provider_response(
                status=status, headers={"Retry-After": "5"}, body=b""
            )
        )
        assert server.status == OPENALEX_STATUS_SERVER_ERROR
        assert server.http_status == status
        assert server.retry_after_ms == 5_000
        assert server.retryable is True
        assert server.observations == ()


def test_openalex_redirect_validation_and_classification() -> None:
    expected_path = f"/works?filter=doi:{DOI}&per-page=10"
    equivalent_path = (
        f"/works?per-page=10&filter=doi%3A10.48550%2Farxiv.{ARXIV_ID}"
    )
    assert (
        validate_openalex_redirect(
            f"https://{OPENALEX_API_HOST}{equivalent_path}", expected_path
        )
        == equivalent_path
    )
    assert validate_openalex_redirect(equivalent_path, expected_path) == equivalent_path
    assert validate_openalex_redirect(expected_path, expected_path) == expected_path
    assert validate_openalex_redirect(expected_path, None) is None
    assert validate_openalex_redirect(expected_path, "/works") is None
    bad_locations = [
        "https://evil.example/works?filter=x",
        f"http://{OPENALEX_API_HOST}/works?filter=x",
        f"https://{OPENALEX_API_HOST}:8443/works?filter=x",
        f"https://user:pass@{OPENALEX_API_HOST}/works?filter=x",
        f"https://{OPENALEX_API_HOST}/works?filter=x#frag",
        f"https://{OPENALEX_API_HOST}/other?filter=x",
        f"https://{OPENALEX_API_HOST}//evil.example/works",
        f"https://{OPENALEX_API_HOST}/works?filter=x\r\nInjected: 1",
        "//evil.example/works",
        "/works/../other",
        "",
        None,
        f"https://{OPENALEX_API_HOST}/works?per-page=10",
        f"https://{OPENALEX_API_HOST}/works?filter=doi:10.1000/other&per-page=10",
        (
            f"https://{OPENALEX_API_HOST}/works?filter=doi:{DOI}"
            f"&filter=doi:{DOI}&per-page=10"
        ),
        (
            f"https://{OPENALEX_API_HOST}/works?filter=doi:{DOI}"
            "&per-page=10&per-page=10"
        ),
        f"https://{OPENALEX_API_HOST}/works?filter=doi:{DOI}&per-page=25",
        (
            f"https://{OPENALEX_API_HOST}/works?filter=doi:{DOI}"
            "&per-page=10&page=2"
        ),
        (
            f"https://{OPENALEX_API_HOST}/works/W123?filter=doi:{DOI}"
            "&per-page=10"
        ),
        (
            f"https://{OPENALEX_API_HOST}/works?filter=doi:{DOI}"
            "&per-page=10&sort=cited_by_count:desc"
        ),
    ]
    for location in bad_locations:
        assert validate_openalex_redirect(location, expected_path) is None
        outcome = _classify(
            response=_provider_response(
                status=302,
                headers={"Location": location} if isinstance(location, str) else {},
                body=b"",
            )
        )
        assert outcome.status == OPENALEX_STATUS_REDIRECT_REJECTED
        assert outcome.reason == "unsafe_redirect"
        assert outcome.retryable is False
        assert outcome.observations == ()
    classified = _classify(
        response=_provider_response(
            status=301,
            headers={
                "Location": f"https://{OPENALEX_API_HOST}{equivalent_path}"
            },
            body=b"",
        )
    )
    assert classified.status == OPENALEX_STATUS_REDIRECT
    assert classified.redirect_path == equivalent_path


def test_openalex_adapter_injects_transport_clock_and_bounds() -> None:
    events: list[str] = []
    captured: list[tuple[HttpRequest, int]] = []

    def transport(request, timeout_ms):
        events.append("transport")
        captured.append((request, timeout_ms))
        return HttpResponse(
            status=200,
            headers={"content-type": "application/json"},
            body=json.dumps(_envelope(_work_payload())).encode("utf-8"),
        )

    def clock():
        events.append("clock")
        return NOW

    adapter = OpenAlexWorkAdapter(
        transport=transport,
        config=OpenAlexConfig(
            timeout_ms=500,
            total_timeout_ms=1200,
            max_response_bytes=4096,
            max_redirects=2,
        ),
        clock=clock,
        monotonic=lambda: 0.0,
    )
    outcome = adapter.fetch(
        ARXIV_ID,
        VERSION,
        observation_id=301,
        fetch_token=44,
        revision=7,
    )
    assert outcome.status == OPENALEX_STATUS_FOUND
    assert outcome.sent is True
    assert outcome.sent_count == 1
    assert outcome.fetch_token == 44
    assert outcome.received_at_ms == NOW
    assert outcome.requested_version == VERSION
    assert outcome.observations[0].observed_at == NOW
    assert outcome.observations[0].fetch_token == 44
    assert outcome.observations[0].observation_id == 301
    assert outcome.observations[0].revision == 7
    assert events == ["transport", "clock"]
    assert len(captured) == 1
    request, timeout_ms = captured[0]
    assert request.path == f"/works?filter=doi:{DOI}&per-page=10"
    assert request.host == OPENALEX_API_HOST
    assert request.max_response_bytes == 4096
    assert timeout_ms == 500

    invalid = adapter.fetch("bad", 1)
    assert invalid.status == OPENALEX_STATUS_INVALID_IDENTIFIER
    assert invalid.sent is False
    assert len(captured) == 1

    admission_calls: list[float] = []

    def counting_admission(deadline: float) -> int:
        admission_calls.append(deadline)
        return 1

    for bad_version in ("2501.01234v2", "2", True, 0):
        invalid_version = adapter.fetch(
            ARXIV_ID, bad_version, admission=counting_admission
        )
        assert invalid_version.status == OPENALEX_STATUS_INVALID_IDENTIFIER
        assert invalid_version.sent is False
        assert admission_calls == []
        assert len(captured) == 1

    text_adapter = OpenAlexWorkAdapter(
        transport=lambda request, timeout_ms: HttpResponse(
            status=200,
            text=json.dumps(_envelope(_work_payload())),
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    text_outcome = text_adapter.fetch(ARXIV_ID, VERSION)
    assert text_outcome.status == OPENALEX_STATUS_FOUND
    assert text_outcome.observations[0].version == VERSION

    with pytest.raises(ValueError):
        OpenAlexConfig(timeout_ms=0)
    with pytest.raises(ValueError):
        OpenAlexConfig(total_timeout_ms=True)
    with pytest.raises(ValueError):
        OpenAlexConfig(max_response_bytes=-1)
    with pytest.raises(ValueError):
        OpenAlexConfig(max_redirects=-1)
    with pytest.raises(ValueError):
        OpenAlexConfig(source_version=" ")
    env_config = OpenAlexConfig.from_env(
        {
            "OPENALEX_TIMEOUT_MS": "250",
            "OPENALEX_TOTAL_TIMEOUT_MS": "900",
            "OPENALEX_MAX_RESPONSE_BYTES": "2048",
            "OPENALEX_MAX_REDIRECTS": "1",
        }
    )
    assert env_config == OpenAlexConfig(
        timeout_ms=250,
        total_timeout_ms=900,
        max_response_bytes=2048,
        max_redirects=1,
    )
    with pytest.raises(ValueError):
        OpenAlexConfig.from_env({"OPENALEX_TIMEOUT_MS": "bad"})


def test_openalex_adapter_errors_redirects_and_no_retry_storm() -> None:
    success_body = json.dumps(_envelope(_work_payload())).encode("utf-8")

    def timeout_transport(request, timeout_ms):
        raise TimeoutError("slow")

    timeout_outcome = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=timeout_transport,
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert timeout_outcome.status == OPENALEX_STATUS_TIMEOUT
    assert timeout_outcome.retryable is True
    assert timeout_outcome.sent is True
    assert timeout_outcome.sent_count == 1
    assert timeout_outcome.observations == ()

    calls = []

    def network_transport(request, timeout_ms):
        calls.append("network")
        raise OSError("offline")

    network_outcome = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=network_transport,
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert network_outcome.status == OPENALEX_STATUS_NETWORK_ERROR
    assert network_outcome.retryable is True
    assert calls == ["network"]

    oversized_calls = []

    def oversized_transport(request, timeout_ms):
        oversized_calls.append(request.max_response_bytes)
        return HttpResponse(status=200, body=b"x" * 200)

    oversized_outcome = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=oversized_transport,
        config=OpenAlexConfig(max_response_bytes=64),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert oversized_outcome.status == OPENALEX_STATUS_OVERSIZED
    assert oversized_outcome.sent_count == 1
    assert oversized_outcome.observations == ()
    assert oversized_calls == [64]

    safe_path = (
        f"/works?filter=doi%3A10.48550%2Farxiv.{ARXIV_ID}&per-page=10"
    )
    redirect_requests: list[str] = []
    responses = [
        HttpResponse(
            status=302,
            headers={"Location": f"https://{OPENALEX_API_HOST}{safe_path}"},
            body=b"",
        ),
        HttpResponse(status=200, body=success_body),
    ]

    def redirect_transport(request, timeout_ms):
        redirect_requests.append(request.path)
        return responses.pop(0)

    redirected = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=redirect_transport,
        config=OpenAlexConfig(max_redirects=2),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert redirected.status == OPENALEX_STATUS_FOUND
    assert redirected.sent_count == 2
    assert redirected.redirects_followed == 1
    assert redirect_requests[1] == safe_path
    assert redirected.observations[0].version == VERSION

    unsafe_calls = []

    def unsafe_transport(request, timeout_ms):
        unsafe_calls.append(request.path)
        return HttpResponse(
            status=302,
            headers={"Location": "https://evil.example/works?filter=x"},
            body=b"",
        )

    unsafe = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=unsafe_transport,
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert unsafe.status == OPENALEX_STATUS_REDIRECT_REJECTED
    assert unsafe.reason == "unsafe_redirect"
    assert unsafe.sent_count == 1
    assert len(unsafe_calls) == 1

    pagination_calls = []

    def pagination_transport(request, timeout_ms):
        pagination_calls.append(request.path)
        return HttpResponse(
            status=302,
            headers={
                "Location": (
                    f"https://{OPENALEX_API_HOST}/works?filter=doi:{DOI}"
                    "&per-page=10&page=2"
                )
            },
            body=b"",
        )

    pagination = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=pagination_transport,
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert pagination.status == OPENALEX_STATUS_REDIRECT_REJECTED
    assert pagination.reason == "unsafe_redirect"
    assert pagination.sent_count == 1
    assert pagination.observations == ()
    assert len(pagination_calls) == 1

    original_path = f"/works?filter=doi:{DOI}&per-page=10"
    loop_calls = []

    def loop_transport(request, timeout_ms):
        loop_calls.append(request.path)
        return HttpResponse(
            status=302,
            headers={"Location": f"https://{OPENALEX_API_HOST}{original_path}"},
            body=b"",
        )

    looped = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=loop_transport,
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert looped.status == OPENALEX_STATUS_REDIRECT_REJECTED
    assert looped.reason == "redirect_loop"
    assert len(loop_calls) == 1

    second_equivalent_path = (
        f"/works?per-page=10&filter=doi%3A10.48550%2Farxiv.{ARXIV_ID}"
    )
    hop_responses = [
        HttpResponse(
            status=302,
            headers={"Location": f"https://{OPENALEX_API_HOST}{safe_path}"},
            body=b"",
        ),
        HttpResponse(
            status=302,
            headers={
                "Location": f"https://{OPENALEX_API_HOST}{second_equivalent_path}"
            },
            body=b"",
        ),
    ]
    hops = []

    def hop_transport(request, timeout_ms):
        hops.append(request.path)
        return hop_responses.pop(0)

    bounded = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=hop_transport,
        config=OpenAlexConfig(max_redirects=1),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert bounded.status == OPENALEX_STATUS_REDIRECT_REJECTED
    assert bounded.reason == "too_many_redirects"
    assert len(hops) == 2


def test_openalex_adapter_ceiling_callbacks_and_time_ceiling() -> None:
    success_body = json.dumps(_envelope(_work_payload())).encode("utf-8")
    sent: list[HttpRequest] = []

    def transport(request, timeout_ms):
        sent.append(request)
        return HttpResponse(status=200, body=success_body)

    denied = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=transport,
        ceiling_callbacks=OpenAlexCeilingCallbacks(
            before_request=lambda hop: False
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert denied.status == OPENALEX_STATUS_CEILING_EXCEEDED
    assert denied.reason == "request_ceiling"
    assert denied.sent is False
    assert sent == []

    elapsed = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=transport,
        ceiling_callbacks=OpenAlexCeilingCallbacks(
            remaining_elapsed_ms=lambda: 0
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert elapsed.status == OPENALEX_STATUS_CEILING_EXCEEDED
    assert elapsed.reason == "elapsed_ceiling"
    assert sent == []

    raised = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=transport,
        ceiling_callbacks=OpenAlexCeilingCallbacks(
            before_request=lambda hop: (_ for _ in ()).throw(
                OpenAlexCeilingExceeded("disk_reserve", retryable=False)
            )
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert raised.status == OPENALEX_STATUS_CEILING_EXCEEDED
    assert raised.reason == "disk_reserve"
    assert raised.retryable is False
    assert sent == []

    limited = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=transport,
        config=OpenAlexConfig(max_response_bytes=4096),
        ceiling_callbacks=OpenAlexCeilingCallbacks(
            response_byte_ceiling=lambda: 64
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert limited.status == OPENALEX_STATUS_OVERSIZED
    assert sent[0].max_response_bytes == 64

    monotonic_state = {"now": 0.0}

    def advancing_transport(request, timeout_ms):
        monotonic_state["now"] += 2.0
        return HttpResponse(status=200, body=success_body)

    deadline_hit = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=advancing_transport,
        config=OpenAlexConfig(timeout_ms=100, total_timeout_ms=100),
        clock=lambda: NOW,
        monotonic=lambda: monotonic_state["now"],
    )
    assert deadline_hit.status == OPENALEX_STATUS_TIMEOUT
    assert deadline_hit.reason == "deadline_exceeded"
    assert deadline_hit.retryable is True
    assert deadline_hit.sent_count == 1
    assert deadline_hit.observations == ()

    late_state = {"now": 0.0}
    late_timeouts: list[int] = []

    def late_success_transport(request, timeout_ms):
        late_timeouts.append(timeout_ms)
        late_state["now"] += 0.2
        return HttpResponse(status=200, body=success_body)

    late_success = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=late_success_transport,
        config=OpenAlexConfig(timeout_ms=100, total_timeout_ms=1000),
        clock=lambda: NOW,
        monotonic=lambda: late_state["now"],
        fetch_token=88,
    )
    assert late_success.status == OPENALEX_STATUS_TIMEOUT
    assert late_success.reason == "request_timeout"
    assert late_success.retryable is True
    assert late_success.sent is True
    assert late_success.sent_count == 1
    assert late_success.fetch_token == 88
    assert late_success.observations == ()
    assert late_timeouts == [100]

    timely_state = {"now": 0.0}

    def timely_transport(request, timeout_ms):
        timely_state["now"] += 0.05
        return HttpResponse(status=200, body=success_body)

    timely = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=timely_transport,
        config=OpenAlexConfig(timeout_ms=100, total_timeout_ms=1000),
        clock=lambda: NOW,
        monotonic=lambda: timely_state["now"],
        fetch_token=88,
    )
    assert timely.status == OPENALEX_STATUS_FOUND
    assert timely.retryable is False
    assert timely.sent_count == 1
    assert timely.fetch_token == 88
    assert len(timely.observations) == 1

    late_redirect_state = {"now": 0.0}
    late_redirect_calls: list[str] = []
    redirect_target = (
        f"/works?filter=doi%3A10.48550%2Farxiv.{ARXIV_ID}&per-page=10"
    )

    def late_redirect_transport(request, timeout_ms):
        late_redirect_calls.append(request.path)
        late_redirect_state["now"] += 0.2
        return HttpResponse(
            status=302,
            headers={
                "Location": f"https://{OPENALEX_API_HOST}{redirect_target}"
            },
            body=b"",
        )

    late_redirect = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=late_redirect_transport,
        config=OpenAlexConfig(timeout_ms=100, total_timeout_ms=1000),
        clock=lambda: NOW,
        monotonic=lambda: late_redirect_state["now"],
        fetch_token=89,
    )
    assert late_redirect.status == OPENALEX_STATUS_TIMEOUT
    assert late_redirect.retryable is True
    assert late_redirect.sent is True
    assert late_redirect.sent_count == 1
    assert late_redirect.fetch_token == 89
    assert late_redirect.redirects_followed == 0
    assert late_redirect.observations == ()
    assert len(late_redirect_calls) == 1

    first_calls = {"admission": 0, "transport": 0}

    def first_admission(deadline: float) -> int:
        first_calls["admission"] += 1
        return 11

    def first_transport(request, timeout_ms):
        first_calls["transport"] += 1
        return HttpResponse(status=200, body=success_body)

    def raise_budget_ceiling():
        raise OpenAlexCeilingExceeded("budget")

    byte_refused_first = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=first_transport,
        admission=first_admission,
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
        ceiling_callbacks=OpenAlexCeilingCallbacks(
            response_byte_ceiling=raise_budget_ceiling
        ),
    )
    assert byte_refused_first.status == OPENALEX_STATUS_CEILING_EXCEEDED
    assert byte_refused_first.reason == "budget"
    assert byte_refused_first.retryable is True
    assert byte_refused_first.sent is False
    assert byte_refused_first.sent_count == 0
    assert byte_refused_first.fetch_token is None
    assert byte_refused_first.observations == ()
    assert first_calls == {"admission": 0, "transport": 0}

    redirect_calls = {"admission": 0, "transport": 0, "byte": 0}

    def redirect_admission(deadline: float) -> int:
        redirect_calls["admission"] += 1
        return 55

    def redirect_then_refuse_transport(request, timeout_ms):
        redirect_calls["transport"] += 1
        return HttpResponse(
            status=302,
            headers={
                "Location": f"https://{OPENALEX_API_HOST}{redirect_target}"
            },
            body=b"",
        )

    def byte_refuse_after_redirect():
        redirect_calls["byte"] += 1
        if redirect_calls["byte"] == 1:
            return 4096
        raise OpenAlexCeilingExceeded("budget", retryable=False)

    byte_refused_redirect = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=redirect_then_refuse_transport,
        admission=redirect_admission,
        config=OpenAlexConfig(max_redirects=2),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
        ceiling_callbacks=OpenAlexCeilingCallbacks(
            response_byte_ceiling=byte_refuse_after_redirect
        ),
    )
    assert byte_refused_redirect.status == OPENALEX_STATUS_CEILING_EXCEEDED
    assert byte_refused_redirect.reason == "budget"
    assert byte_refused_redirect.retryable is False
    assert byte_refused_redirect.sent is True
    assert byte_refused_redirect.sent_count == 1
    assert byte_refused_redirect.redirects_followed == 1
    assert byte_refused_redirect.fetch_token == 55
    assert byte_refused_redirect.observations == ()
    assert redirect_calls == {"admission": 1, "transport": 1, "byte": 2}

    admitted_calls = []

    def admitted_transport(request, timeout_ms):
        admitted_calls.append(request)
        return HttpResponse(status=200, body=success_body)

    admitted = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=admitted_transport,
        admission=lambda deadline: 77,
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert admitted.status == OPENALEX_STATUS_FOUND
    assert admitted.fetch_token == 77
    assert admitted.observations[0].fetch_token == 77
    assert len(admitted_calls) == 1

    refused = fetch_openalex_work(
        ARXIV_ID,
        VERSION,
        transport=admitted_transport,
        admission=lambda deadline: (_ for _ in ()).throw(
            SendRefused("provider_wait", wait_until_ms=NOW + 5000)
        ),
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
    )
    assert refused.status == OPENALEX_STATUS_CEILING_EXCEEDED
    assert refused.reason == "provider_wait"
    assert refused.wait_until_ms == NOW + 5000
    assert refused.sent is False
    assert len(admitted_calls) == 1


def test_openalex_adapter_validates_metadata_doi_before_callbacks() -> None:
    called = {
        "admission": 0,
        "transport": 0,
        "before": 0,
        "elapsed": 0,
        "byte": 0,
        "clock": 0,
        "monotonic": 0,
    }

    def forbidden_admission(deadline: float) -> int:
        called["admission"] += 1
        raise AssertionError("admission must not be called")

    def forbidden_transport(request, timeout_ms):
        called["transport"] += 1
        raise AssertionError("transport must not be called")

    def forbidden_before_hop(hop: int):
        called["before"] += 1
        raise AssertionError("before_request must not be called")

    def forbidden_elapsed():
        called["elapsed"] += 1
        raise AssertionError("remaining_elapsed_ms must not be called")

    def forbidden_bytes():
        called["byte"] += 1
        raise AssertionError("response_byte_ceiling must not be called")

    def forbidden_clock():
        called["clock"] += 1
        raise AssertionError("clock must not be called")

    def forbidden_monotonic():
        called["monotonic"] += 1
        raise AssertionError("monotonic must not be called")

    callbacks = OpenAlexCeilingCallbacks(
        before_request=forbidden_before_hop,
        remaining_elapsed_ms=forbidden_elapsed,
        response_byte_ceiling=forbidden_bytes,
    )
    for bad_pin in (123, ["10.1000/mine"], "bad", "10.0000/0000", "n/a"):
        outcome = fetch_openalex_work(
            ARXIV_ID,
            VERSION,
            transport=forbidden_transport,
            admission=forbidden_admission,
            monotonic=forbidden_monotonic,
            clock=forbidden_clock,
            ceiling_callbacks=callbacks,
            metadata_doi=bad_pin,
        )
        assert outcome.status == OPENALEX_STATUS_INVALID_IDENTIFIER
        assert outcome.reason == "invalid_metadata_doi"
        assert outcome.sent is False
        assert outcome.sent_count == 0
        assert outcome.fetch_token is None
        assert outcome.records == ()
        assert outcome.observations == ()
    assert called == {
        "admission": 0,
        "transport": 0,
        "before": 0,
        "elapsed": 0,
        "byte": 0,
        "clock": 0,
        "monotonic": 0,
    }

    for pin in (None, "10.1000/mine", "https://doi.org/10.1000/MINE"):
        admissions: list[float] = []
        transports: list[str] = []

        def admission(deadline: float) -> int:
            admissions.append(deadline)
            return 42

        def transport(request, timeout_ms):
            transports.append(request.path)
            return HttpResponse(
                status=429,
                headers={"Retry-After": "120"},
                body=b"",
            )

        outcome = fetch_openalex_work(
            ARXIV_ID,
            VERSION,
            transport=transport,
            admission=admission,
            clock=lambda: NOW,
            monotonic=lambda: 0.0,
            metadata_doi=pin,
        )
        assert outcome.status == OPENALEX_STATUS_RATE_LIMITED
        assert outcome.retryable is True
        assert outcome.retry_after_ms == 120_000
        assert outcome.wait_until_ms == NOW + 120_000
        assert outcome.sent is True
        assert outcome.sent_count == 1
        assert outcome.fetch_token == 42
        assert outcome.records == ()
        assert outcome.observations == ()
        assert len(admissions) == 1
        assert transports == [f"/works?filter=doi:{DOI}&per-page=10"]

    with pytest.raises(ValueError):
        _classify(_envelope(_work_payload()), metadata_doi="bad")
    with pytest.raises(ValueError):
        _classify(_envelope(_work_payload()), metadata_doi=123)


def test_openalex_default_transport_guards_and_package_exports() -> None:
    bad_host = HttpRequest(
        method="GET",
        scheme="https",
        host="evil.example",
        port=443,
        path="/works?filter=doi:10.48550/arxiv.2605.12345",
    )
    guarded_host = default_openalex_https_transport(bad_host, 100)
    assert guarded_host.status is None
    assert guarded_host.error_class == "network_error"
    bad_path = HttpRequest(
        method="GET",
        scheme="https",
        host=OPENALEX_API_HOST,
        port=443,
        path="/other",
    )
    guarded_path = default_openalex_https_transport(bad_path, 100)
    assert guarded_path.status is None
    assert guarded_path.error_class == "network_error"

    import acquisition
    import quality

    assert quality.OpenAlexWorkOutcome.__module__ == "quality.openalex"
    assert quality.classify_openalex_response is classify_openalex_response
    assert acquisition.OpenAlexWorkAdapter.__module__ == "acquisition.openalex"
    assert acquisition.fetch_openalex_work is fetch_openalex_work

    command = [
        sys.executable,
        "-c",
        (
            "import sys\n"
            "import quality.openalex\n"
            "assert 'acquisition' not in sys.modules\n"
            "assert 'storage.db' not in sys.modules\n"
            "assert 'sqlite3' not in sys.modules\n"
            "print('isolated')\n"
        ),
    ]
    completed = subprocess.run(
        command,
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        env={"PATH": "", "PYTHONPATH": str(REPO_ROOT)},
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "isolated"
