"""Offline fixture-only screening CLI and deterministic report/manifest writer.

This module reads an explicit versioned fixture and validated registry snapshot,
never production configuration/database/queue state, never performs network or
LLM calls, and writes only report.json, manifest.json, and curated.jsonl inside
the caller-supplied output directory.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import secrets
import stat
import sys
from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Mapping, Sequence

from quality.authorization import build_authorization_manifest
from quality.identity import (
    IDENTITY_RESOLUTION_RULE_VERSION,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
    AnalysisCandidate,
    AuthorizationError,
    IdentityContractError,
    IdentityResolution,
    PaperMetadata,
    PreAnalysisEligibility,
    PROVIDER_OPENALEX,
    PROVIDER_SEMANTIC_SCHOLAR,
    RecallDecision,
    WorkAuthor,
    WorkInstitution,
    WorkObservation,
    build_analysis_authorization,
    evaluate_curated_publication,
    metadata_observation_fingerprint,
    pre_analysis_eligible,
    recall_candidate,
    resolve_identity,
    work_observation_payload_hash,
)
from quality.registry import (
    KIND_AUTHORS,
    KIND_ORGANIZATIONS,
    RegistryBundle,
    RegistryError,
    load_registry_bundle,
)
from quality.scoring import (
    QUALITY_RULE_VERSION,
    REPOSITORY_DECLARED,
    REPOSITORY_VERIFIED_STATES,
    RepositoryEvidence,
    ScoringInput,
    ScoringInputError,
    VENUE_TABLE_VERSION,
    VenueEvidence,
    load_venue_table,
    project_quality,
    quality_sort_key,
)
from storage.schema import (
    compute_content_hash,
    is_valid_arxiv_id,
    is_valid_date_str,
    parse_arxiv_id_version,
)

SCREENING_FIXTURE_SCHEMA_VERSION = 1
REPORT_SCHEMA_VERSION = 1
MANIFEST_SCHEMA_VERSION = 1
CURATED_RECORD_SCHEMA_VERSION = 1
MAX_FIXTURE_BYTES = 8 * 1024 * 1024
MAX_JSON_DEPTH = 32

LOOKUP_PROVIDER_OPENALEX = "openalex"
LOOKUP_STATUS_FOUND = "found"
LOOKUP_STATUS_NOT_FOUND = "not_found"

OUTCOME_ELIGIBLE = "pre_analysis_eligible"
OUTCOME_CONFLICT = "identity_conflict"
OUTCOME_UNVERIFIED = "identity_unverified"
OUTCOME_INELIGIBLE = "pre_analysis_ineligible"
FINAL_OUTCOMES = (
    OUTCOME_ELIGIBLE,
    OUTCOME_CONFLICT,
    OUTCOME_UNVERIFIED,
    OUTCOME_INELIGIBLE,
)
ANALYSIS_DECISIONS = frozenset({"INCLUDE", "EXCLUDE", "UNCERTAIN"})

_SNAPSHOT_ID_RE = re.compile(r"\Asha256:[0-9a-f]{64}\Z")
_FINGERPRINT_RE = re.compile(r"\Asha256:[0-9a-f]{64}\Z")
_SHA256_HEX_RE = re.compile(r"\A[0-9a-f]{64}\Z")
_OPENALEX_WORK_ID_RE = re.compile(r"\AW[0-9]+\Z")
_REGISTRY_FILENAMES = (
    "manifest.json",
    "authors.json",
    "organizations.json",
    "labs.json",
    "projects.json",
)


class ScreeningInputError(ValueError):
    """Invalid fixture, registry, interval, or output configuration."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(f"{code}: {message}")


@dataclass(frozen=True)
class FixtureAnalysisResult:
    analysis_profile: str
    updated_at: int
    revision: int | str
    decision: str
    relevance: int | float | None


@dataclass(frozen=True)
class FixtureVersion:
    arxiv_id: str
    version: int
    metadata: PaperMetadata
    lookup_status: str
    lookup_observation_id: int | str
    lookup_observed_at: int
    work_observations: tuple[WorkObservation, ...]
    analysis_results: tuple[FixtureAnalysisResult, ...]
    repositories: tuple[RepositoryEvidence, ...]
    venues: tuple[VenueEvidence, ...]


@dataclass(frozen=True)
class FixturePaper:
    arxiv_id: str
    paper_date: str
    versions: tuple[FixtureVersion, ...]


@dataclass(frozen=True)
class ScreeningFixture:
    schema_version: int
    snapshot_id: str
    digest: str
    papers: tuple[FixturePaper, ...]


@dataclass(frozen=True)
class _VersionContext:
    fixture: FixtureVersion
    recall: RecallDecision
    resolution: IdentityResolution
    eligibility: PreAnalysisEligibility
    final_outcome: str
    rejection_reasons: tuple[str, ...]


@dataclass(frozen=True)
class ScreeningRun:
    report: Mapping[str, Any]
    manifest: Mapping[str, Any]
    curated_records: tuple[Mapping[str, Any], ...]
    report_path: Path
    manifest_path: Path
    curated_path: Path


def _hash_canonical(payload: Mapping[str, Any]) -> str:
    data = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _reject_json_constant(token: str) -> None:
    raise ValueError(f"non-standard JSON constant {token!r}")


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _json_depth(value: Any) -> int:
    max_depth = 0
    stack: list[tuple[Any, int]] = [(value, 0)]
    while stack:
        current, depth = stack.pop()
        if depth > max_depth:
            max_depth = depth
        if depth > MAX_JSON_DEPTH:
            return depth
        if isinstance(current, Mapping):
            for child in current.values():
                stack.append((child, depth + 1))
        elif isinstance(current, list):
            for child in current:
                stack.append((child, depth + 1))
    return max_depth


def _load_strict_json(path: Path, *, display: str) -> Any:
    try:
        stat = path.stat()
    except FileNotFoundError as exc:
        raise ScreeningInputError("missing_file", f"{display} does not exist") from exc
    except OSError as exc:
        raise ScreeningInputError("unreadable_file", f"cannot stat {display}: {exc}") from exc
    if not path.is_file():
        raise ScreeningInputError("missing_file", f"{display} is not a file")
    if stat.st_size > MAX_FIXTURE_BYTES:
        raise ScreeningInputError("file_too_large", f"{display} exceeds input size limit")
    try:
        raw_text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ScreeningInputError("unreadable_file", f"cannot read {display}: {exc}") from exc
    if len(raw_text.encode("utf-8")) > MAX_FIXTURE_BYTES:
        raise ScreeningInputError("file_too_large", f"{display} exceeds input size limit")
    try:
        parsed = json.loads(
            raw_text,
            parse_constant=_reject_json_constant,
            object_pairs_hook=_reject_duplicate_keys,
        )
    except (ValueError, RecursionError) as exc:
        raise ScreeningInputError("invalid_json", f"{display}: {exc}") from exc
    if _json_depth(parsed) > MAX_JSON_DEPTH:
        raise ScreeningInputError("invalid_json", f"{display} exceeds nesting limit")
    return parsed


def _mapping(value: Any, path: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ScreeningInputError("invalid_fixture", f"{path} must be an object")
    return value


def _fields(
    obj: Mapping[str, Any],
    *,
    path: str,
    required: set[str],
    allowed: set[str],
) -> None:
    extra = sorted(set(obj.keys()) - allowed)
    if extra:
        raise ScreeningInputError(
            "unexpected_field", f"{path} unexpected field(s): {', '.join(extra)}"
        )
    missing = sorted(required - set(obj.keys()))
    if missing:
        raise ScreeningInputError(
            "missing_field", f"{path} missing field(s): {', '.join(missing)}"
        )


def _optional_str(value: Any, path: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ScreeningInputError("invalid_fixture", f"{path} must be a string or null")
    return value


def _optional_int(value: Any, path: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ScreeningInputError("invalid_fixture", f"{path} must be an integer or null")
    return value


def _observation_id(value: Any, path: str) -> int | str:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ScreeningInputError(
            "invalid_fixture", f"{path} must be an integer or non-blank string"
        )
    if isinstance(value, str) and not value.strip():
        raise ScreeningInputError("invalid_fixture", f"{path} must be non-blank")
    return value


def _parse_metadata(
    raw: Any, *, arxiv_id: str, version: int, path: str
) -> PaperMetadata:
    obj = _mapping(raw, path)
    allowed = {
        "title",
        "summary",
        "authors",
        "content_hash",
        "comments",
        "journal_ref",
        "doi",
        "observation_id",
        "source",
        "source_version",
        "fetch_token",
        "revision",
        "observed_at",
        "identity_provenance",
    }
    required = {
        "title",
        "summary",
        "authors",
        "observation_id",
        "source",
        "source_version",
        "fetch_token",
        "revision",
        "observed_at",
        "identity_provenance",
    }
    _fields(obj, path=path, required=required, allowed=allowed)
    title = obj["title"]
    summary = obj["summary"]
    authors = obj["authors"]
    if not isinstance(title, str):
        raise ScreeningInputError("invalid_metadata", f"{path}.title must be a string")
    if not isinstance(summary, str):
        raise ScreeningInputError("invalid_metadata", f"{path}.summary must be a string")
    if isinstance(authors, (str, bytes, bytearray)) or not isinstance(
        authors, (list, tuple)
    ) or any(not isinstance(author, str) for author in authors):
        raise ScreeningInputError("invalid_metadata", f"{path}.authors must be strings")
    source = obj["source"]
    source_version = obj["source_version"]
    provenance = obj["identity_provenance"]
    for name, value in (
        ("source", source),
        ("source_version", source_version),
        ("identity_provenance", provenance),
    ):
        if not isinstance(value, str):
            raise ScreeningInputError(
                "invalid_metadata", f"{path}.{name} must be a string"
            )
    content_hash = obj.get("content_hash", "")
    if not isinstance(content_hash, str):
        raise ScreeningInputError(
            "invalid_metadata", f"{path}.content_hash must be a string"
        )
    computed_content_hash = compute_content_hash(title, summary, authors)
    if content_hash:
        if not _SHA256_HEX_RE.match(content_hash):
            raise ScreeningInputError(
                "invalid_metadata",
                f"{path}.content_hash must be 64 lowercase hex characters",
            )
        if content_hash != computed_content_hash:
            raise ScreeningInputError(
                "invalid_metadata",
                f"{path}.content_hash does not match title/summary/authors",
            )
    else:
        content_hash = computed_content_hash
    metadata = PaperMetadata(
        arxiv_id=arxiv_id,
        version=version,
        title=title,
        summary=summary,
        authors=tuple(authors),
        content_hash=content_hash,
        comments=_optional_str(obj.get("comments"), f"{path}.comments"),
        journal_ref=_optional_str(obj.get("journal_ref"), f"{path}.journal_ref"),
        doi=_optional_str(obj.get("doi"), f"{path}.doi"),
        observation_id=obj["observation_id"],
        source=source,
        source_version=source_version,
        fetch_token=_optional_int(obj["fetch_token"], f"{path}.fetch_token"),
        revision=_optional_int(obj["revision"], f"{path}.revision"),
        observed_at=_optional_int(obj["observed_at"], f"{path}.observed_at"),
        identity_provenance=provenance,
    )
    if not isinstance(metadata.observation_id, (int, str)) or isinstance(
        metadata.observation_id, bool
    ):
        raise ScreeningInputError(
            "invalid_metadata", f"{path}.observation_id must be integer or string"
        )
    if isinstance(metadata.observation_id, str) and not metadata.observation_id.strip():
        raise ScreeningInputError(
            "invalid_metadata", f"{path}.observation_id must be non-blank"
        )
    try:
        metadata_observation_fingerprint(metadata)
    except IdentityContractError as exc:
        raise ScreeningInputError("invalid_metadata", f"{path}: {exc}") from exc
    return metadata


def _parse_institution(raw: Any, path: str) -> WorkInstitution:
    obj = _mapping(raw, path)
    _fields(
        obj,
        path=path,
        required={"openalex_id", "name"},
        allowed={"openalex_id", "name"},
    )
    openalex_id = _optional_str(obj["openalex_id"], f"{path}.openalex_id")
    name = obj["name"]
    if not isinstance(name, str):
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.name must be a string"
        )
    return WorkInstitution(openalex_id=openalex_id, name=name)


def _parse_work_author(raw: Any, path: str) -> WorkAuthor:
    obj = _mapping(raw, path)
    _fields(
        obj,
        path=path,
        required={
            "name",
            "author_id",
            "institutions",
            "raw_affiliations",
            "collective",
        },
        allowed={
            "name",
            "author_id",
            "institutions",
            "raw_affiliations",
            "collective",
        },
    )
    if not isinstance(obj["name"], str):
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.name must be a string"
        )
    author_id = _optional_str(obj["author_id"], f"{path}.author_id")
    institutions_raw = obj["institutions"]
    if isinstance(institutions_raw, (str, bytes, bytearray)) or not isinstance(
        institutions_raw, list
    ):
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.institutions must be a list"
        )
    institutions = tuple(
        _parse_institution(item, f"{path}.institutions[{index}]")
        for index, item in enumerate(institutions_raw)
    )
    raw_affiliations = obj["raw_affiliations"]
    if isinstance(raw_affiliations, (str, bytes, bytearray)) or not isinstance(
        raw_affiliations, list
    ) or any(not isinstance(item, str) for item in raw_affiliations):
        raise ScreeningInputError(
            "invalid_work_observation",
            f"{path}.raw_affiliations must be a list of strings",
        )
    if not isinstance(obj["collective"], bool):
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.collective must be boolean"
        )
    return WorkAuthor(
        name=obj["name"],
        author_id=author_id,
        institutions=institutions,
        raw_affiliations=tuple(raw_affiliations),
        collective=obj["collective"],
    )


def _parse_work_observation(
    raw: Any,
    *,
    expected_arxiv_id: str,
    expected_version: int,
    path: str,
) -> WorkObservation:
    obj = _mapping(raw, path)
    allowed = {
        "provider",
        "work_id",
        "arxiv_id",
        "version",
        "title",
        "authors",
        "linked_dois",
        "doi",
        "authors_truncated",
        "observed_at",
        "observation_id",
        "fetch_token",
        "revision",
        "source_version",
        "identity_provenance",
    }
    _fields(obj, path=path, required=allowed, allowed=allowed)
    provider = obj["provider"]
    work_id = obj["work_id"]
    title = obj["title"]
    raw_arxiv_id = obj["arxiv_id"]
    raw_version = obj["version"]
    if not isinstance(provider, str) or provider not in {
        PROVIDER_OPENALEX,
        PROVIDER_SEMANTIC_SCHOLAR,
    }:
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.provider is unsupported"
        )
    if not isinstance(work_id, str) or not work_id.strip() or work_id != work_id.strip():
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.work_id must be a non-blank normalized string"
        )
    if provider == PROVIDER_OPENALEX and not _OPENALEX_WORK_ID_RE.match(work_id):
        raise ScreeningInputError(
            "invalid_work_observation",
            f"{path}.work_id is not a normalized OpenAlex Work identifier",
        )
    if provider == PROVIDER_SEMANTIC_SCHOLAR and any(ch.isspace() for ch in work_id):
        raise ScreeningInputError(
            "invalid_work_observation",
            f"{path}.work_id must not contain whitespace",
        )
    if not isinstance(raw_arxiv_id, str) or not isinstance(raw_version, int) or isinstance(
        raw_version, bool
    ):
        raise ScreeningInputError(
            "invalid_work_observation", f"{path} has invalid observation envelope"
        )
    if raw_arxiv_id != expected_arxiv_id or raw_version != expected_version:
        raise ScreeningInputError(
            "invalid_work_observation",
            f"{path} observation envelope does not match fixture paper/version",
        )
    if not isinstance(title, str):
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.title must be a string"
        )
    authors_raw = obj["authors"]
    if isinstance(authors_raw, (str, bytes, bytearray)) or not isinstance(
        authors_raw, list
    ):
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.authors must be a list"
        )
    authors = tuple(
        _parse_work_author(item, f"{path}.authors[{index}]")
        for index, item in enumerate(authors_raw)
    )
    linked_dois = obj["linked_dois"]
    if isinstance(linked_dois, (str, bytes, bytearray)) or not isinstance(
        linked_dois, list
    ) or any(not isinstance(item, str) for item in linked_dois):
        raise ScreeningInputError(
            "invalid_work_observation",
            f"{path}.linked_dois must be a list of strings",
        )
    if not isinstance(obj["authors_truncated"], bool):
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.authors_truncated must be boolean"
        )
    if not isinstance(obj["source_version"], str):
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}.source_version must be a string"
        )
    if not isinstance(obj["identity_provenance"], str):
        raise ScreeningInputError(
            "invalid_work_observation",
            f"{path}.identity_provenance must be a string",
        )
    observation = WorkObservation(
        provider=provider,
        work_id=work_id,
        arxiv_id=raw_arxiv_id,
        version=raw_version,
        title=title,
        authors=authors,
        linked_dois=tuple(linked_dois),
        doi=_optional_str(obj["doi"], f"{path}.doi"),
        authors_truncated=obj["authors_truncated"],
        observed_at=_optional_int(obj["observed_at"], f"{path}.observed_at"),
        observation_id=(
            _observation_id(obj["observation_id"], f"{path}.observation_id")
            if obj["observation_id"] is not None
            else None
        ),
        fetch_token=_optional_int(obj["fetch_token"], f"{path}.fetch_token"),
        revision=_optional_int(obj["revision"], f"{path}.revision"),
        source_version=obj["source_version"],
        identity_provenance=obj["identity_provenance"],
    )
    try:
        work_observation_payload_hash(observation)
    except IdentityContractError as exc:
        raise ScreeningInputError(
            "invalid_work_observation", f"{path}: {exc}"
        ) from exc
    return observation


def _parse_lookup(
    raw: Any, *, arxiv_id: str, version: int, path: str
) -> tuple[str, int | str, int, tuple[WorkObservation, ...]]:
    obj = _mapping(raw, path)
    allowed = {"provider", "status", "observation_id", "observed_at", "works"}
    _fields(obj, path=path, required=allowed, allowed=allowed)
    if obj["provider"] != LOOKUP_PROVIDER_OPENALEX:
        raise ScreeningInputError(
            "invalid_lookup", f"{path}.provider must be {LOOKUP_PROVIDER_OPENALEX!r}"
        )
    status = obj["status"]
    if not isinstance(status, str) or status not in {
        LOOKUP_STATUS_FOUND,
        LOOKUP_STATUS_NOT_FOUND,
    }:
        raise ScreeningInputError("invalid_lookup", f"{path}.status is invalid")
    observation_id = _observation_id(obj["observation_id"], f"{path}.observation_id")
    observed_at = obj["observed_at"]
    if isinstance(observed_at, bool) or not isinstance(observed_at, int):
        raise ScreeningInputError(
            "invalid_lookup", f"{path}.observed_at must be an integer"
        )
    works_raw = obj["works"]
    if not isinstance(works_raw, list):
        raise ScreeningInputError("invalid_lookup", f"{path}.works must be a list")
    works = tuple(
        _parse_work_observation(
            item,
            expected_arxiv_id=arxiv_id,
            expected_version=version,
            path=f"{path}.works[{index}]",
        )
        for index, item in enumerate(works_raw)
    )
    if status == LOOKUP_STATUS_NOT_FOUND and works:
        raise ScreeningInputError(
            "invalid_lookup", f"{path} not_found lookup must have no works"
        )
    if status == LOOKUP_STATUS_FOUND:
        if not works:
            raise ScreeningInputError(
                "invalid_lookup", f"{path} found lookup requires observation works"
            )
        if not any(work.provider == LOOKUP_PROVIDER_OPENALEX for work in works):
            raise ScreeningInputError(
                "invalid_lookup", f"{path} found lookup requires an OpenAlex Work"
            )
    return status, observation_id, observed_at, works


def _parse_analysis_results(
    raw: Any, path: str
) -> tuple[FixtureAnalysisResult, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ScreeningInputError(
            "invalid_analysis_result", f"{path} must be a list"
        )
    allowed = {"analysis_profile", "updated_at", "revision", "decision", "relevance"}
    seen_profiles: set[str] = set()
    results: list[FixtureAnalysisResult] = []
    for index, item in enumerate(raw):
        item_path = f"{path}[{index}]"
        obj = _mapping(item, item_path)
        _fields(obj, path=item_path, required=allowed, allowed=allowed)
        profile = obj["analysis_profile"]
        if not isinstance(profile, str) or not profile.strip():
            raise ScreeningInputError(
                "invalid_analysis_result", f"{item_path}.analysis_profile invalid"
            )
        if profile in seen_profiles:
            raise ScreeningInputError(
                "invalid_analysis_result",
                f"{item_path}.analysis_profile duplicate profile {profile!r}",
            )
        seen_profiles.add(profile)
        updated_at = obj["updated_at"]
        if isinstance(updated_at, bool) or not isinstance(updated_at, int):
            raise ScreeningInputError(
                "invalid_analysis_result", f"{item_path}.updated_at must be int"
            )
        revision = obj["revision"]
        if isinstance(revision, bool) or not (
            (isinstance(revision, int) and revision >= 0)
            or (isinstance(revision, str) and revision.strip())
        ):
            raise ScreeningInputError(
                "invalid_analysis_result", f"{item_path}.revision is invalid"
            )
        decision = obj["decision"]
        if not isinstance(decision, str) or decision not in ANALYSIS_DECISIONS:
            raise ScreeningInputError(
                "invalid_analysis_result", f"{item_path}.decision is invalid"
            )
        relevance = obj["relevance"]
        if relevance is not None:
            if isinstance(relevance, bool) or not isinstance(relevance, (int, float)):
                raise ScreeningInputError(
                    "invalid_analysis_result", f"{item_path}.relevance must be numeric"
                )
            try:
                decimal_relevance = Decimal(str(relevance))
            except InvalidOperation:
                decimal_relevance = Decimal("NaN")
            if not decimal_relevance.is_finite():
                raise ScreeningInputError(
                    "invalid_analysis_result", f"{item_path}.relevance must be finite"
                )
        results.append(
            FixtureAnalysisResult(
                analysis_profile=profile,
                updated_at=updated_at,
                revision=revision,
                decision=decision,
                relevance=relevance,
            )
        )
    return tuple(results)


def _parse_repositories(
    raw: Any, *, registry: RegistryBundle, path: str
) -> tuple[RepositoryEvidence, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ScreeningInputError(
            "invalid_repository_evidence", f"{path} must be a list"
        )
    allowed = {"project_id", "state", "verified", "observed_at"}
    result: list[RepositoryEvidence] = []
    for index, item in enumerate(raw):
        item_path = f"{path}[{index}]"
        obj = _mapping(item, item_path)
        _fields(obj, path=item_path, required=allowed, allowed=allowed)
        project_id = obj["project_id"]
        if not isinstance(project_id, str) or not project_id.strip():
            raise ScreeningInputError(
                "invalid_repository_evidence", f"{item_path}.project_id invalid"
            )
        if registry.get_project(project_id) is None:
            raise ScreeningInputError(
                "invalid_repository_evidence",
                f"{item_path}.project_id {project_id!r} is not in registry",
            )
        state = obj["state"]
        verified = obj["verified"]
        if not isinstance(state, str) or not isinstance(verified, bool):
            raise ScreeningInputError(
                "invalid_repository_evidence", f"{item_path} state/verified invalid"
            )
        if verified and state not in REPOSITORY_VERIFIED_STATES:
            raise ScreeningInputError(
                "invalid_repository_evidence",
                f"{item_path}.state invalid for verified evidence",
            )
        if not verified and state != REPOSITORY_DECLARED:
            raise ScreeningInputError(
                "invalid_repository_evidence",
                f"{item_path} unverified evidence must use state 'declared'",
            )
        observed_at = _optional_int(obj["observed_at"], f"{item_path}.observed_at")
        result.append(
            RepositoryEvidence(
                project_id=project_id,
                state=state,
                verified=verified,
                observed_at=observed_at,
            )
        )
    return tuple(result)


def _parse_venues(raw: Any, path: str) -> tuple[VenueEvidence, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ScreeningInputError("invalid_venue_evidence", f"{path} must be a list")
    allowed = {"venue_id", "year", "basis", "controlled", "verified", "observed_at"}
    result: list[VenueEvidence] = []
    for index, item in enumerate(raw):
        item_path = f"{path}[{index}]"
        obj = _mapping(item, item_path)
        _fields(obj, path=item_path, required=allowed, allowed=allowed)
        venue_id = obj["venue_id"]
        if not isinstance(venue_id, str) or not venue_id.strip():
            raise ScreeningInputError(
                "invalid_venue_evidence", f"{item_path}.venue_id invalid"
            )
        year = obj["year"]
        if (
            isinstance(year, bool)
            or not isinstance(year, int)
            or year < 1900
            or year > 2100
        ):
            raise ScreeningInputError(
                "invalid_venue_evidence", f"{item_path}.year is invalid"
            )
        basis = obj["basis"]
        controlled = obj["controlled"]
        verified = obj["verified"]
        if (
            not isinstance(basis, str)
            or not isinstance(controlled, bool)
            or not isinstance(verified, bool)
        ):
            raise ScreeningInputError(
                "invalid_venue_evidence", f"{item_path} flags/basis invalid"
            )
        observed_at = _optional_int(obj["observed_at"], f"{item_path}.observed_at")
        result.append(
            VenueEvidence(
                venue_id=venue_id,
                year=year,
                basis=basis,
                controlled=controlled,
                verified=verified,
                observed_at=observed_at,
            )
        )
    return tuple(result)


def _parse_version(
    raw: Any,
    *,
    arxiv_id: str,
    registry: RegistryBundle,
    path: str,
) -> FixtureVersion:
    obj = _mapping(raw, path)
    allowed = {
        "version",
        "metadata",
        "lookup",
        "analysis_results",
        "repositories",
        "venues",
    }
    required = {"version", "metadata", "lookup"}
    _fields(obj, path=path, required=required, allowed=allowed)
    version = obj["version"]
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise ScreeningInputError(
            "invalid_fixture", f"{path}.version must be a positive integer"
        )
    metadata = _parse_metadata(
        obj["metadata"],
        arxiv_id=arxiv_id,
        version=version,
        path=f"{path}.metadata",
    )
    status, observation_id, observed_at, works = _parse_lookup(
        obj["lookup"],
        arxiv_id=arxiv_id,
        version=version,
        path=f"{path}.lookup",
    )
    analysis_results = _parse_analysis_results(
        obj.get("analysis_results", []), f"{path}.analysis_results"
    )
    repositories = _parse_repositories(
        obj.get("repositories", []), registry=registry, path=f"{path}.repositories"
    )
    venues = _parse_venues(obj.get("venues", []), f"{path}.venues")
    return FixtureVersion(
        arxiv_id=arxiv_id,
        version=version,
        metadata=metadata,
        lookup_status=status,
        lookup_observation_id=observation_id,
        lookup_observed_at=observed_at,
        work_observations=works,
        analysis_results=analysis_results,
        repositories=repositories,
        venues=venues,
    )


def load_screening_fixture(
    path: str | Path, registry: RegistryBundle
) -> ScreeningFixture:
    source_path = Path(path)
    raw = _load_strict_json(source_path, display=str(source_path))
    obj = _mapping(raw, "fixture")
    allowed = {"schema_version", "snapshot_id", "papers"}
    _fields(obj, path="fixture", required=allowed, allowed=allowed)
    schema_version = obj["schema_version"]
    if isinstance(schema_version, bool) or not isinstance(schema_version, int):
        raise ScreeningInputError("invalid_fixture_schema", "schema_version must be int")
    if schema_version != SCREENING_FIXTURE_SCHEMA_VERSION:
        raise ScreeningInputError(
            "unsupported_fixture_schema",
            f"unsupported fixture schema_version {schema_version}",
        )
    snapshot_id = obj["snapshot_id"]
    if not isinstance(snapshot_id, str) or not _SNAPSHOT_ID_RE.match(snapshot_id):
        raise ScreeningInputError(
            "invalid_fixture", "snapshot_id must be sha256:<64 lowercase hex>"
        )
    papers_raw = obj["papers"]
    if not isinstance(papers_raw, list):
        raise ScreeningInputError("invalid_fixture", "papers must be a list")
    papers: list[FixturePaper] = []
    seen_ids: set[str] = set()
    metadata_identity_index: dict[tuple[str, int | str], tuple[Any, ...]] = {}
    lookup_identity_index: dict[tuple[str, int | str], tuple[Any, ...]] = {}
    work_identity_index: dict[tuple[str, int | str], tuple[Any, ...]] = {}

    def remember_identity(
        index: dict[tuple[str, int | str], tuple[Any, ...]],
        key: tuple[str, int | str],
        signature: tuple[Any, ...],
        description: str,
    ) -> None:
        previous = index.get(key)
        if previous is not None and previous != signature:
            raise ScreeningInputError(
                "duplicate_observation_id",
                f"observation identifier reused for conflicting {description}: {key!r}",
            )
        index[key] = signature

    for index, item in enumerate(papers_raw):
        paper_path = f"papers[{index}]"
        paper_obj = _mapping(item, paper_path)
        paper_allowed = {"arxiv_id", "paper_date", "versions"}
        _fields(
            paper_obj,
            path=paper_path,
            required=paper_allowed,
            allowed=paper_allowed,
        )
        arxiv_id = paper_obj["arxiv_id"]
        if not isinstance(arxiv_id, str):
            raise ScreeningInputError(
                "invalid_fixture", f"{paper_path}.arxiv_id must be a string"
            )
        base, _, has_explicit = parse_arxiv_id_version(arxiv_id)
        if has_explicit or base != arxiv_id or not is_valid_arxiv_id(arxiv_id):
            raise ScreeningInputError(
                "invalid_fixture", f"{paper_path}.arxiv_id is not canonical base"
            )
        if arxiv_id in seen_ids:
            raise ScreeningInputError(
                "duplicate_paper", f"duplicate arxiv_id {arxiv_id!r}"
            )
        seen_ids.add(arxiv_id)
        paper_date = paper_obj["paper_date"]
        if not isinstance(paper_date, str) or not is_valid_date_str(paper_date):
            raise ScreeningInputError(
                "invalid_fixture", f"{paper_path}.paper_date must be YYYY-MM-DD"
            )
        versions_raw = paper_obj["versions"]
        if not isinstance(versions_raw, list) or not versions_raw:
            raise ScreeningInputError(
                "invalid_fixture", f"{paper_path}.versions must be non-empty"
            )
        versions: list[FixtureVersion] = []
        seen_versions: set[int] = set()
        for v_index, version_raw in enumerate(versions_raw):
            version = _parse_version(
                version_raw,
                arxiv_id=arxiv_id,
                registry=registry,
                path=f"{paper_path}.versions[{v_index}]",
            )
            if version.version in seen_versions:
                raise ScreeningInputError(
                    "duplicate_version",
                    f"duplicate version {version.version} for {arxiv_id}",
                )
            seen_versions.add(version.version)
            metadata_fingerprint = metadata_observation_fingerprint(
                version.metadata
            )
            remember_identity(
                metadata_identity_index,
                (version.metadata.source, version.metadata.observation_id),
                (arxiv_id, version.version, metadata_fingerprint),
                "metadata observation",
            )
            lookup_signature = (
                arxiv_id,
                version.version,
                version.lookup_status,
                version.lookup_observed_at,
                tuple(
                    work_observation_payload_hash(work)
                    for work in version.work_observations
                ),
            )
            remember_identity(
                lookup_identity_index,
                (LOOKUP_PROVIDER_OPENALEX, version.lookup_observation_id),
                lookup_signature,
                "lookup observation",
            )
            for work in version.work_observations:
                if work.observation_id is not None:
                    remember_identity(
                        work_identity_index,
                        (work.provider, work.observation_id),
                        (
                            arxiv_id,
                            version.version,
                            work_observation_payload_hash(work),
                        ),
                        "provider observation",
                    )
            versions.append(version)
        versions.sort(key=lambda item: item.version)
        papers.append(
            FixturePaper(
                arxiv_id=arxiv_id,
                paper_date=paper_date,
                versions=tuple(versions),
            )
        )
    papers.sort(key=lambda item: item.arxiv_id)
    return ScreeningFixture(
        schema_version=SCREENING_FIXTURE_SCHEMA_VERSION,
        snapshot_id=snapshot_id,
        digest=_hash_canonical(raw),
        papers=tuple(papers),
    )


def _identity_payload(resolution: IdentityResolution) -> dict[str, Any]:
    payload = asdict(resolution)
    payload["matched_entity_ids"] = list(resolution.matched_entity_ids)
    return payload


def _final_outcome(
    resolution: IdentityResolution, eligibility: PreAnalysisEligibility
) -> tuple[str, tuple[str, ...]]:
    if eligibility.eligible:
        return OUTCOME_ELIGIBLE, ()
    reasons = tuple(sorted(set(eligibility.reasons)))
    if resolution.identity_status == "identity_conflict":
        return OUTCOME_CONFLICT, reasons
    if resolution.identity_status != "identity_verified":
        return OUTCOME_UNVERIFIED, reasons
    return OUTCOME_INELIGIBLE, reasons


def _version_record(context: _VersionContext, *, manifest_member: bool) -> dict[str, Any]:
    version = context.fixture
    resolution = context.resolution
    eligibility = context.eligibility
    return {
        "version": version.version,
        "lookup": {
            "provider": LOOKUP_PROVIDER_OPENALEX,
            "status": version.lookup_status,
            "observation_id": version.lookup_observation_id,
            "observed_at": version.lookup_observed_at,
            "works": len(version.work_observations),
        },
        "recall": {
            "is_candidate": context.recall.is_candidate,
            "reasons": list(context.recall.reasons),
            "author_candidate_ids": list(context.recall.author_candidate_ids),
            "project_candidate_ids": list(context.recall.project_candidate_ids),
        },
        "identity": _identity_payload(resolution),
        "eligibility": {
            "pre_analysis_eligible": eligibility.eligible,
            "reasons": list(eligibility.reasons),
            "resolution_fingerprint": eligibility.resolution_fingerprint,
            "metadata_observation_fingerprint": (
                eligibility.metadata_observation_fingerprint
            ),
            "registry_snapshot_id": eligibility.registry_snapshot_id,
        },
        "final_outcome": context.final_outcome,
        "rejection_reasons": list(context.rejection_reasons),
        "manifest_member": manifest_member,
    }


def _authorization_dict(authorization: Any) -> dict[str, Any]:
    return {
        "batch_id": authorization.batch_id,
        "report_id": authorization.report_id,
        "arxiv_id": authorization.arxiv_id,
        "version": authorization.version,
        "analysis_profile": authorization.analysis_profile,
        "resolution_fingerprint": authorization.resolution_fingerprint,
        "metadata_observation_fingerprint": (
            authorization.metadata_observation_fingerprint
        ),
        "registry_snapshot_id": authorization.registry_snapshot_id,
        "identity_rule_version": authorization.identity_rule_version,
        "eligibility_rule_version": authorization.eligibility_rule_version,
        "state": authorization.state,
        "expires_at_ms": authorization.expires_at_ms,
    }


def _winner_info(
    winner: Any, revision_map: Mapping[tuple[int, str], int | str]
) -> dict[str, Any]:
    return {
        "arxiv_id": winner.arxiv_id,
        "version": winner.version,
        "analysis_profile": winner.analysis_profile,
        "decision": winner.decision,
        "relevance": winner.relevance,
        "updated_at": winner.updated_at,
        "analysis_revision": revision_map[(winner.version, winner.analysis_profile)],
    }


def _validate_run_arguments(
    *,
    start_date: str,
    end_date: str,
    profile: str,
    cutoff_ms: int,
    legacy_profiles: Sequence[str],
    output_dir: str | Path,
    report_id: str | None,
    batch_id: str | None,
) -> tuple[int, tuple[str, ...]]:
    if not isinstance(start_date, str) or not is_valid_date_str(start_date):
        raise ScreeningInputError("invalid_date_interval", "start_date must be YYYY-MM-DD")
    if not isinstance(end_date, str) or not is_valid_date_str(end_date):
        raise ScreeningInputError("invalid_date_interval", "end_date must be YYYY-MM-DD")
    if start_date >= end_date:
        raise ScreeningInputError(
            "invalid_date_interval", "half-open interval requires start_date < end_date"
        )
    if not isinstance(profile, str) or not profile.strip():
        raise ScreeningInputError("invalid_profile", "profile must be non-empty")
    if (
        isinstance(cutoff_ms, bool)
        or not isinstance(cutoff_ms, int)
        or cutoff_ms < 0
    ):
        raise ScreeningInputError(
            "invalid_cutoff", "cutoff_ms must be a non-negative integer"
        )
    if isinstance(legacy_profiles, (str, bytes, bytearray)):
        raise ScreeningInputError(
            "invalid_profile", "legacy_profiles must be a sequence"
        )
    legacy: list[str] = []
    for item in legacy_profiles:
        if not isinstance(item, str) or not item.strip():
            raise ScreeningInputError(
                "invalid_profile", "legacy profile must be non-empty"
            )
        if item == profile:
            raise ScreeningInputError(
                "invalid_profile", "legacy profile must differ from current profile"
            )
        if item not in legacy:
            legacy.append(item)
    for field, value, code in (
        ("report_id", report_id, "invalid_report_id"),
        ("batch_id", batch_id, "invalid_batch_id"),
    ):
        if value is not None and (
            not isinstance(value, str)
            or not value.strip()
            or len(value) > 512
            or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
        ):
            raise ScreeningInputError(
                code, f"{field} must be a bounded non-empty string"
            )
    if not isinstance(output_dir, (str, Path)) or not str(output_dir).strip():
        raise ScreeningInputError("invalid_output_dir", "output_dir is required")
    return cutoff_ms, tuple(legacy)


def _input_protected_identities(
    fixture_path: str | Path, registry_path: str | Path
) -> set[tuple[int, int]]:
    protected: set[tuple[int, int]] = set()
    paths = [Path(fixture_path)]
    registry_dir = Path(registry_path)
    paths.extend(registry_dir / name for name in _REGISTRY_FILENAMES)
    for path in paths:
        try:
            info = os.stat(path)
        except OSError as exc:
            raise ScreeningInputError(
                "input_protection_failed",
                f"cannot identify required input {path}: {exc}",
            ) from exc
        protected.add((info.st_dev, info.st_ino))
    return protected


def _preflight_output_destination(
    dir_fd: int,
    name: str,
    protected_inputs: set[tuple[int, int]],
) -> None:
    try:
        info = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise ScreeningInputError(
            "invalid_output_destination", f"cannot inspect output {name}: {exc}"
        ) from exc
    if stat.S_ISLNK(info.st_mode):
        raise ScreeningInputError(
            "invalid_output_destination", f"output {name} is a symbolic link"
        )
    if not stat.S_ISREG(info.st_mode):
        raise ScreeningInputError(
            "invalid_output_destination", f"output {name} is not a regular file"
        )
    if info.st_nlink > 1:
        raise ScreeningInputError(
            "invalid_output_destination", f"output {name} is a hard link"
        )
    if (info.st_dev, info.st_ino) in protected_inputs:
        raise ScreeningInputError(
            "invalid_output_destination",
            f"output {name} collides with an input fixture or registry file",
        )


def _copy_fd_bytes(src_path: str, dst_path: str, dir_fd: int, mode: int) -> None:
    src_fd = os.open(
        src_path, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=dir_fd
    )
    try:
        dst_fd = os.open(
            dst_path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            mode,
            dir_fd=dir_fd,
        )
    except BaseException:
        os.close(src_fd)
        raise
    try:
        try:
            while True:
                chunk = os.read(src_fd, 65536)
                if not chunk:
                    break
                view = memoryview(chunk)
                while view:
                    written = os.write(dst_fd, view)
                    if written <= 0:
                        raise OSError("short write while backing up output")
                    view = view[written:]
            os.fsync(dst_fd)
        except BaseException:
            try:
                os.unlink(dst_path, dir_fd=dir_fd)
            except OSError:
                pass
            raise
    finally:
        os.close(src_fd)
        os.close(dst_fd)


def _write_outputs_safely(
    output_dir: str | Path,
    payloads: Mapping[str, str],
    protected_inputs: set[tuple[int, int]],
) -> None:
    target = Path(output_dir)
    try:
        info = os.lstat(target)
    except FileNotFoundError:
        try:
            target.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ScreeningInputError("invalid_output_dir", str(exc)) from exc
    except OSError as exc:
        raise ScreeningInputError("invalid_output_dir", str(exc)) from exc
    else:
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise ScreeningInputError(
                "invalid_output_dir", "output_dir must be a real directory"
            )
    try:
        dir_fd = os.open(
            target, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        )
    except OSError as exc:
        raise ScreeningInputError("invalid_output_dir", str(exc)) from exc
    names = list(payloads)
    staged: list[tuple[str, str]] = []
    backups: dict[str, str] = {}
    pending_stages: set[str] = set()
    backup_files: set[str] = set()
    retained_backups: set[str] = set()
    committed: list[str] = []
    try:
        for name in names:
            _preflight_output_destination(dir_fd, name, protected_inputs)
        for name in names:
            data = payloads[name].encode("utf-8")
            stage_name = f".{name}.stage.{os.getpid()}.{secrets.token_hex(8)}"
            try:
                fd = os.open(
                    stage_name,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                    0o600,
                    dir_fd=dir_fd,
                )
            except OSError as exc:
                raise ScreeningInputError("output_failed", str(exc)) from exc
            pending_stages.add(stage_name)
            try:
                view = memoryview(data)
                while view:
                    written = os.write(fd, view)
                    if written <= 0:
                        raise OSError("short write while staging output")
                    view = view[written:]
                os.fsync(fd)
            except OSError as exc:
                raise ScreeningInputError("output_failed", str(exc)) from exc
            finally:
                os.close(fd)
            staged.append((stage_name, name))
        for name in names:
            _preflight_output_destination(dir_fd, name, protected_inputs)
        for name in names:
            try:
                existing_info = os.stat(
                    name, dir_fd=dir_fd, follow_symlinks=False
                )
            except FileNotFoundError:
                continue
            backup_name = f".{name}.backup.{os.getpid()}.{secrets.token_hex(8)}"
            try:
                _copy_fd_bytes(
                    name,
                    backup_name,
                    dir_fd,
                    stat.S_IMODE(existing_info.st_mode),
                )
            except OSError as exc:
                raise ScreeningInputError("output_failed", str(exc)) from exc
            backup_files.add(backup_name)
            backups[name] = backup_name
        try:
            for stage_name, name in staged:
                try:
                    os.replace(
                        stage_name,
                        name,
                        src_dir_fd=dir_fd,
                        dst_dir_fd=dir_fd,
                    )
                except OSError as exc:
                    raise ScreeningInputError(
                        "output_failed", f"cannot replace {name}: {exc}"
                    ) from exc
                pending_stages.discard(stage_name)
                committed.append(name)
        except BaseException as commit_error:
            rollback_failures: list[tuple[str, str | None]] = []
            for name in reversed(committed):
                if name in backups:
                    backup_name = backups[name]
                    try:
                        os.replace(
                            backup_name,
                            name,
                            src_dir_fd=dir_fd,
                            dst_dir_fd=dir_fd,
                        )
                    except OSError:
                        retained_backups.add(backup_name)
                        rollback_failures.append((name, backup_name))
                    else:
                        backup_files.discard(backup_name)
                else:
                    try:
                        os.unlink(name, dir_fd=dir_fd)
                    except OSError:
                        rollback_failures.append((name, None))
            if rollback_failures:
                details = ", ".join(
                    (
                        f"{name} (recovery file {backup_name})"
                        if backup_name is not None
                        else f"{name} (newly created path could not be removed)"
                    )
                    for name, backup_name in rollback_failures
                )
                raise ScreeningInputError(
                    "incomplete_rollback",
                    "output rollback incomplete after commit failure "
                    f"({commit_error}); affected paths: {details}",
                ) from commit_error
            raise
        for backup_name in list(backup_files):
            try:
                os.unlink(backup_name, dir_fd=dir_fd)
                backup_files.discard(backup_name)
            except OSError:
                pass
    except BaseException:
        for stage_name in list(pending_stages):
            try:
                os.unlink(stage_name, dir_fd=dir_fd)
            except OSError:
                pass
        for backup_name in list(backup_files - retained_backups):
            try:
                os.unlink(backup_name, dir_fd=dir_fd)
                backup_files.discard(backup_name)
            except OSError:
                pass
        raise
    finally:
        os.close(dir_fd)


def screen_fixture(
    fixture_path: str | Path,
    registry_path: str | Path,
    *,
    start_date: str,
    end_date: str,
    profile: str,
    cutoff_ms: int,
    output_dir: str | Path,
    legacy_profiles: Sequence[str] = (),
    report_id: str | None = None,
    batch_id: str | None = None,
) -> ScreeningRun:
    """Run the offline screening slice and write deterministic output files."""
    cutoff, legacy = _validate_run_arguments(
        start_date=start_date,
        end_date=end_date,
        profile=profile,
        cutoff_ms=cutoff_ms,
        legacy_profiles=legacy_profiles,
        output_dir=output_dir,
        report_id=report_id,
        batch_id=batch_id,
    )
    try:
        registry = load_registry_bundle(Path(registry_path))
    except RegistryError as exc:
        raise ScreeningInputError("invalid_registry", str(exc)) from exc
    venue_table = load_venue_table()
    fixture = load_screening_fixture(fixture_path, registry)
    protected_inputs = _input_protected_identities(fixture_path, registry_path)

    run_key = _hash_canonical(
        {
            "fixture_digest": fixture.digest,
            "snapshot_id": fixture.snapshot_id,
            "start_date": start_date,
            "end_date": end_date,
            "profile": profile,
            "legacy_profiles": list(legacy),
            "cutoff_ms": cutoff,
            "registry_snapshot_id": registry.snapshot_id,
            "identity_rule_version": IDENTITY_RESOLUTION_RULE_VERSION,
            "eligibility_rule_version": PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
            "quality_rule_version": QUALITY_RULE_VERSION,
            "venue_table_version": venue_table.table_version,
            "venue_table_digest": venue_table.digest,
        }
    )
    run_hash = run_key.split(":", 1)[1][:16]
    resolved_report_id = report_id or f"report-v1-{run_hash}"
    resolved_batch_id = batch_id or f"batch-v1-{run_hash}"

    source = {
        "snapshot_id": fixture.snapshot_id,
        "fixture_schema_version": fixture.schema_version,
        "fixture_digest": fixture.digest,
        "date_interval": {
            "start": start_date,
            "end": end_date,
            "half_open": True,
        },
        "profile": profile,
        "legacy_profiles": list(legacy),
        "cutoff_ms": cutoff,
        "registry_snapshot_id": registry.snapshot_id,
        "registry_schema_version": registry.schema_version,
        "identity_rule_version": IDENTITY_RESOLUTION_RULE_VERSION,
        "eligibility_rule_version": PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
        "quality_rule_version": QUALITY_RULE_VERSION,
        "venue_table_version": venue_table.table_version,
        "venue_table_digest": venue_table.digest,
    }

    selected_papers = [
        paper
        for paper in fixture.papers
        if start_date <= paper.paper_date < end_date
    ]
    paper_reports: list[dict[str, Any]] = []
    manifest_entries: list[Any] = []
    curated_pending: list[
        tuple[
            Any,
            dict[str, Any],
            FixturePaper,
            Any,
            _VersionContext,
            FixtureAnalysisResult,
        ]
    ] = []
    outcome_counts = {outcome: 0 for outcome in FINAL_OUTCOMES}
    recall_signal_counts: dict[str, int] = {}
    lookup_status_counts = {LOOKUP_STATUS_FOUND: 0, LOOKUP_STATUS_NOT_FOUND: 0}
    identity_status_counts: dict[str, int] = {}
    counts_total_versions = 0
    counts_recalled = 0
    counts_eligible = 0
    counts_analyzed_papers = 0

    for paper in selected_papers:
        contexts: dict[int, _VersionContext] = {}
        version_reports: list[dict[str, Any]] = []
        for version in paper.versions:
            if version.lookup_observed_at > cutoff:
                raise ScreeningInputError(
                    "lookup_after_cutoff",
                    f"{paper.arxiv_id} v{version.version} lookup observed_at exceeds cutoff",
                )
            counts_total_versions += 1
            try:
                recall = recall_candidate(version.metadata, registry)
                resolution = resolve_identity(
                    version.metadata,
                    registry,
                    version.work_observations,
                    evidence_cutoff_ms=cutoff,
                )
                eligibility = pre_analysis_eligible(
                    version.metadata,
                    registry,
                    version.work_observations,
                    evidence_cutoff_ms=cutoff,
                )
            except IdentityContractError as exc:
                raise ScreeningInputError(
                    "identity_evaluation_failed",
                    f"{paper.arxiv_id} v{version.version}: {exc}",
                ) from exc
            if (
                resolution.resolution_fingerprint
                != eligibility.resolution_fingerprint
            ):
                raise ScreeningInputError(
                    "fingerprint_mismatch",
                    f"{paper.arxiv_id} v{version.version} fingerprints differ",
                )
            outcome, rejection = _final_outcome(resolution, eligibility)
            context = _VersionContext(
                fixture=version,
                recall=recall,
                resolution=resolution,
                eligibility=eligibility,
                final_outcome=outcome,
                rejection_reasons=rejection,
            )
            contexts[version.version] = context
            version_reports.append(
                _version_record(context, manifest_member=eligibility.eligible)
            )
            outcome_counts[outcome] += 1
            lookup_status_counts[version.lookup_status] = (
                lookup_status_counts.get(version.lookup_status, 0) + 1
            )
            identity_status_counts[resolution.identity_status] = (
                identity_status_counts.get(resolution.identity_status, 0) + 1
            )
            for reason in recall.reasons:
                recall_signal_counts[reason] = recall_signal_counts.get(reason, 0) + 1
            if recall.is_candidate:
                counts_recalled += 1
            if eligibility.eligible:
                counts_eligible += 1
                try:
                    authorization = build_analysis_authorization(
                        version.metadata,
                        registry,
                        version.work_observations,
                        batch_id=resolved_batch_id,
                        report_id=resolved_report_id,
                        analysis_profile=profile,
                        evidence_cutoff_ms=cutoff,
                    )
                except AuthorizationError as exc:
                    raise ScreeningInputError(
                        "authorization_failed",
                        f"{paper.arxiv_id} v{version.version}: {exc}",
                    ) from exc
                manifest_entries.append(authorization)

        if any(version.analysis_results for version in paper.versions):
            counts_analyzed_papers += 1
        candidates: list[AnalysisCandidate] = []
        revision_map: dict[tuple[int, str], int | str] = {}
        result_map: dict[tuple[int, str], FixtureAnalysisResult] = {}
        metadata_by_version: dict[tuple[str, int], PaperMetadata] = {}
        observations_by_version: dict[tuple[str, int], tuple[WorkObservation, ...]] = {}
        for version in paper.versions:
            metadata_by_version[(paper.arxiv_id, version.version)] = version.metadata
            observations_by_version[(paper.arxiv_id, version.version)] = (
                version.work_observations
            )
            for result in version.analysis_results:
                candidates.append(
                    AnalysisCandidate(
                        arxiv_id=paper.arxiv_id,
                        version=version.version,
                        analysis_profile=result.analysis_profile,
                        decision=result.decision,
                        relevance=result.relevance,
                        updated_at=result.updated_at,
                    )
                )
                revision_map[(version.version, result.analysis_profile)] = result.revision
                result_map[(version.version, result.analysis_profile)] = result
        publication = evaluate_curated_publication(
            candidates,
            registry=registry,
            metadata_by_version=metadata_by_version,
            observations_by_version=observations_by_version,
            current_profile=profile,
            legacy_profiles=legacy,
            decisions=("INCLUDE",),
            evidence_cutoff_ms=cutoff,
        )
        winner = publication.winner
        winner_payload = (
            _winner_info(winner, revision_map) if winner is not None else None
        )
        publication_report: dict[str, Any] = {
            "winner": winner_payload,
            "curated": publication.publishable,
            "reasons": list(publication.reasons),
            "quality": None,
            "quality_rank": None,
        }
        if publication.publishable:
            if winner is None:
                raise ScreeningInputError(
                    "internal_error", "publishable result missing winner"
                )
            result = result_map[(winner.version, winner.analysis_profile)]
            version_context = contexts[winner.version]
            version = version_context.fixture
            try:
                projection = project_quality(
                    ScoringInput(
                        arxiv_id=paper.arxiv_id,
                        version=winner.version,
                        analysis_profile=winner.analysis_profile,
                        analysis_revision=result.revision,
                        relevance=winner.relevance,
                        decision=winner.decision,
                        identity=version_context.resolution,
                        repositories=version.repositories,
                        venues=version.venues,
                        evidence_cutoff_ms=cutoff,
                    ),
                    registry,
                )
            except ScoringInputError as exc:
                raise ScreeningInputError(
                    "projection_failed",
                    f"{paper.arxiv_id} v{winner.version}: {exc}",
                ) from exc
            publication_report["quality"] = projection.to_dict()
            curated_pending.append(
                (
                    projection,
                    publication_report,
                    paper,
                    winner,
                    version_context,
                    result,
                )
            )

        paper_reports.append(
            {
                "arxiv_id": paper.arxiv_id,
                "paper_date": paper.paper_date,
                "versions": version_reports,
                "publication": publication_report,
            }
        )

    # Assign deterministic quality ranks and curated JSONL records.
    curated_pending.sort(key=lambda item: quality_sort_key(item[0]))
    curated_records: list[dict[str, Any]] = []
    for rank, (
        projection,
        publication_report,
        paper,
        winner,
        version_context,
        result,
    ) in enumerate(curated_pending, start=1):
        publication_report["quality_rank"] = rank
        version = version_context.fixture
        record = {
            "schema_version": CURATED_RECORD_SCHEMA_VERSION,
            "report_id": resolved_report_id,
            "batch_id": resolved_batch_id,
            "id": paper.arxiv_id,
            "arxiv_id": paper.arxiv_id,
            "version": winner.version,
            "date": paper.paper_date,
            "title": version.metadata.title,
            "summary": version.metadata.summary,
            "authors": list(version.metadata.authors),
            "analysis_profile": winner.analysis_profile,
            "analysis_revision": result.revision,
            "decision": winner.decision,
            "relevance": winner.relevance,
            "curated": True,
            "quality_rank": rank,
            "quality_score": projection.quality_score,
            "quality_coverage": projection.quality_coverage,
            "quality_rule_version": projection.quality_rule_version,
            "quality_components": projection.to_dict()["quality_components"],
            "quality_tags": list(projection.quality_tags),
            "registry_snapshot_id": registry.snapshot_id,
            "evidence_cutoff_ms": cutoff,
            "input_fingerprint": projection.input_fingerprint,
            "identity": {
                "status": version_context.resolution.identity_status,
                "resolution_fingerprint": (
                    version_context.resolution.resolution_fingerprint
                ),
                "metadata_observation_fingerprint": (
                    version_context.eligibility.metadata_observation_fingerprint
                ),
                "matched_entity_ids": list(
                    version_context.resolution.matched_entity_ids
                ),
            },
        }
        curated_records.append(record)

    manifest = build_authorization_manifest(
        batch_id=resolved_batch_id,
        report_id=resolved_report_id,
        source=source,
        entries=sorted(
            manifest_entries,
            key=lambda entry: (entry.arxiv_id, entry.version),
        ),
    )
    report = {
        "schema_version": REPORT_SCHEMA_VERSION,
        "report_id": resolved_report_id,
        "batch_id": resolved_batch_id,
        "source": source,
        "counts": {
            "papers": len(paper_reports),
            "versions": counts_total_versions,
            "recalled_versions": counts_recalled,
            "pre_analysis_eligible_versions": counts_eligible,
            "manifest_entries": len(manifest["entries"]),
            "analyzed_papers": counts_analyzed_papers,
            "curated_records": len(curated_records),
            "final_outcome_counts": {
                outcome: outcome_counts[outcome] for outcome in FINAL_OUTCOMES
            },
            "recall_signal_counts": {
                reason: recall_signal_counts[reason]
                for reason in sorted(recall_signal_counts)
            },
            "lookup_status_counts": {
                LOOKUP_STATUS_FOUND: lookup_status_counts.get(LOOKUP_STATUS_FOUND, 0),
                LOOKUP_STATUS_NOT_FOUND: lookup_status_counts.get(
                    LOOKUP_STATUS_NOT_FOUND, 0
                ),
            },
            "identity_status_counts": {
                status: identity_status_counts[status]
                for status in sorted(identity_status_counts)
            },
        },
        "papers": paper_reports,
    }

    report_path = Path(output_dir) / "report.json"
    manifest_path = Path(output_dir) / "manifest.json"
    curated_path = Path(output_dir) / "curated.jsonl"
    report_text = (
        json.dumps(
            report,
            ensure_ascii=False,
            sort_keys=True,
            indent=2,
            allow_nan=False,
        )
        + "\n"
    )
    manifest_text = (
        json.dumps(
            manifest,
            ensure_ascii=False,
            sort_keys=True,
            indent=2,
            allow_nan=False,
        )
        + "\n"
    )
    curated_text = "".join(
        json.dumps(
            record,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        + "\n"
        for record in curated_records
    )
    _write_outputs_safely(
        output_dir,
        {
            "report.json": report_text,
            "manifest.json": manifest_text,
            "curated.jsonl": curated_text,
        },
        protected_inputs,
    )
    return ScreeningRun(
        report=report,
        manifest=manifest,
        curated_records=tuple(curated_records),
        report_path=report_path,
        manifest_path=manifest_path,
        curated_path=curated_path,
    )


def screen_snapshot(
    snapshot_path: str | Path,
    registry_path: str | Path,
    *,
    start_date: str,
    end_date: str,
    profile: str,
    cutoff_ms: int,
    output_dir: str | Path,
    legacy_profiles: Sequence[str] = (),
    report_id: str | None = None,
    batch_id: str | None = None,
    non_candidate_sample_size: int = 20,
) -> ScreeningRun:
    """Run the offline read-only v6 snapshot report and manifest writer."""
    from quality.screening_snapshot import screen_snapshot as _screen_snapshot

    return _screen_snapshot(
        snapshot_path,
        registry_path,
        start_date=start_date,
        end_date=end_date,
        profile=profile,
        cutoff_ms=cutoff_ms,
        output_dir=output_dir,
        legacy_profiles=legacy_profiles,
        report_id=report_id,
        batch_id=batch_id,
        non_candidate_sample_size=non_candidate_sample_size,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the offline quality screening report"
    )
    source_group = parser.add_mutually_exclusive_group(required=True)
    source_group.add_argument("--fixture", default=None)
    source_group.add_argument("--snapshot", default=None)
    parser.add_argument("--registry", required=True)
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--profile", "--analysis-profile", dest="profile", required=True)
    parser.add_argument(
        "--cutoff-ms", "--evidence-cutoff-ms", dest="cutoff_ms", type=int, required=True
    )
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--legacy-profile", action="append", default=[])
    parser.add_argument("--report-id", default=None)
    parser.add_argument("--batch-id", default=None)
    parser.add_argument("--non-candidate-sample-size", type=int, default=20)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    try:
        if args.snapshot:
            screen_snapshot(
                args.snapshot,
                args.registry,
                start_date=args.start_date,
                end_date=args.end_date,
                profile=args.profile,
                cutoff_ms=args.cutoff_ms,
                output_dir=args.output_dir,
                legacy_profiles=args.legacy_profile,
                report_id=args.report_id,
                batch_id=args.batch_id,
                non_candidate_sample_size=args.non_candidate_sample_size,
            )
        else:
            screen_fixture(
                args.fixture,
                args.registry,
                start_date=args.start_date,
                end_date=args.end_date,
                profile=args.profile,
                cutoff_ms=args.cutoff_ms,
                output_dir=args.output_dir,
                legacy_profiles=args.legacy_profile,
                report_id=args.report_id,
                batch_id=args.batch_id,
            )
    except ScreeningInputError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"error: output_failed: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
