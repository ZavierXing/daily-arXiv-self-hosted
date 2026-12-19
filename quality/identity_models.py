"""Pure paper identity resolution, screening predicates, and publication selection.

This module contains no database, network, or model calls.  Raw provider Work
observations are kept separate from the reviewed registry snapshot; derived
identity resolutions and eligibility predicates are deterministic functions of
pinned inputs and emit canonical fingerprints.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from quality.registry import (
    ALIAS_STATUS_AMBIGUOUS, ALIAS_STATUS_RESOLVED, KIND_AUTHORS, KIND_LABS,
    KIND_ORGANIZATIONS, RegistryBundle, normalize_registry_alias,
)
from storage.schema import compute_content_hash, is_valid_arxiv_id, parse_arxiv_id_version

IDENTITY_RESOLUTION_RULE_VERSION = "v1"
PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION = "v1"

PROVIDER_OPENALEX = "openalex"
PROVIDER_SEMANTIC_SCHOLAR = "semantic_scholar"
IDENTITY_PROVENANCE_VERIFIED_EXACT = "verified_exact"
IDENTITY_STATUS_VERIFIED = "identity_verified"
IDENTITY_STATUS_UNVERIFIED = "identity_unverified"
IDENTITY_STATUS_CONFLICT = "identity_conflict"
TITLE_MATCH_EXACT = "exact_normalized"

CONFIDENCE_HIGH = "high"
CONFIDENCE_LOW = "low"
CONFIDENCE_NONE = "none"
AMBIGUITY_NONE = "none"
AMBIGUITY_UNRESOLVED = "unresolved"
SUPPLEMENTAL_NOT_PROVIDED = "not_provided"
SUPPLEMENTAL_CONSISTENT = "consistent"
SUPPLEMENTAL_INCOMPLETE = "incomplete"
SUPPLEMENTAL_CONFLICT = "conflict"
SUPPLEMENTAL_IGNORED_UNVERIFIED = "ignored_unverified"
ENDORSEMENT_TIER_A_AUTHOR = "verified_tier_a_author"
ENDORSEMENT_ORGANIZATION = "verified_organization"
ENDORSEMENT_UNIVERSITY = "verified_university"
ENDORSEMENT_LAB = "verified_lab"
ENDORSEMENT_PROJECT_CONTRIBUTOR = "verified_project_core_contributor"
QUALIFYING_ENDORSEMENTS = frozenset(
    {
        ENDORSEMENT_TIER_A_AUTHOR,
        ENDORSEMENT_ORGANIZATION,
        ENDORSEMENT_UNIVERSITY,
        ENDORSEMENT_LAB,
        ENDORSEMENT_PROJECT_CONTRIBUTOR,
    }
)

RECALL_AUTHOR_ALIAS = "author_alias_resolved"
RECALL_AUTHOR_AMBIGUOUS = "author_alias_ambiguous"
RECALL_PROJECT_KEYWORD = "project_keyword"
RECALL_DECLARED_REPOSITORY_URL = "declared_repository_url"

DECISION_INCLUDE = "INCLUDE"
PUBLICATION_DECISIONS = frozenset({"INCLUDE", "UNCERTAIN", "EXCLUDE"})
AUTHORIZATION_STATE_ACTIVE = "active"

_GITHUB_URL_RE = re.compile(
    r"https?://(?:www\.)?github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)", re.IGNORECASE
)
_DOI_PREFIXES = (
    "https://doi.org/", "http://doi.org/", "https://dx.doi.org/", "http://dx.doi.org/", "doi:"
)
_DOI_RE = re.compile(r"\A10\.(?!0{4,9}/)[0-9]{4,9}/[A-Za-z0-9._;()/:+\-]+\Z")


class IdentityContractError(ValueError):
    """Invalid identity, evidence, or publication-selection input."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(f"{code}: {message}")


class AuthorizationError(IdentityContractError):
    """An authorization record cannot be issued for the supplied paper."""


@dataclass(frozen=True)
class PaperMetadata:
    arxiv_id: str
    version: int
    title: str
    summary: str
    authors: Sequence[str]
    content_hash: str = ""
    comments: str | None = None
    journal_ref: str | None = None
    doi: str | None = None
    observation_id: int | str | None = None
    source: str = ""
    source_version: str = ""
    fetch_token: int | None = None
    revision: int | None = None
    observed_at: int | None = None
    identity_provenance: str = ""


@dataclass(frozen=True)
class WorkInstitution:
    openalex_id: str | None = None
    name: str = ""


@dataclass(frozen=True)
class WorkAuthor:
    name: str
    author_id: str | None = None
    institutions: Sequence[WorkInstitution] = ()
    raw_affiliations: Sequence[str] = ()
    collective: bool = False


@dataclass(frozen=True)
class WorkObservation:
    provider: str
    work_id: str
    arxiv_id: str | None = None
    version: int | None = None
    title: str = ""
    authors: Sequence[WorkAuthor] = ()
    linked_dois: Sequence[str] = ()
    doi: str | None = None
    authors_truncated: bool = False
    observed_at: int | None = None
    observation_id: int | str | None = None
    fetch_token: int | None = None
    revision: int | None = None
    source_version: str = ""
    identity_provenance: str = ""


@dataclass(frozen=True)
class MatchedAuthor:
    author_id: str
    registry_name: str
    position: int
    metadata_name: str
    work_name: str
    tier: str
    project_ids: tuple[str, ...]
    qualifying: bool


@dataclass(frozen=True)
class MatchedOrganization:
    openalex_id: str
    name: str
    organization_type: str
    position: int
    basis: str


@dataclass(frozen=True)
class MatchedLab:
    lab_id: str
    name: str
    organization_id: str
    position: int
    basis: str


@dataclass(frozen=True)
class MatchedProject:
    project_id: str
    name: str
    basis: str
    author_id: str | None
    verified: bool


@dataclass(frozen=True)
class IdentityResolution:
    arxiv_id: str
    version: int
    identity_status: str
    method: str | None
    work_id: str | None
    provider: str | None
    title_match: str | None
    matched_authors: tuple[MatchedAuthor, ...]
    matched_organizations: tuple[MatchedOrganization, ...]
    matched_labs: tuple[MatchedLab, ...]
    matched_projects: tuple[MatchedProject, ...]
    ambiguous_authors: tuple[str, ...]
    conflicts: tuple[str, ...]
    reasons: tuple[str, ...]
    endorsements: tuple[str, ...]
    relied_on_author_ids: tuple[str, ...]
    relied_on_author_positions: tuple[int, ...]
    relied_on_organization_ids: tuple[str, ...]
    relied_on_lab_ids: tuple[str, ...]
    relied_on_project_ids: tuple[str, ...]
    supplemental_status: str
    unresolved_entities: tuple[str, ...]
    confidence: str
    ambiguity_state: str
    identity_provenance: str
    registry_snapshot_id: str
    evidence_cutoff_ms: int | None
    resolution_fingerprint: str

    @property
    def matched_entity_ids(self) -> tuple[str, ...]:
        return tuple(
            sorted(
                {
                    item.author_id
                    for item in self.matched_authors
                }
                | {
                    item.openalex_id
                    for item in self.matched_organizations
                }
                | {item.lab_id for item in self.matched_labs}
                | {item.project_id for item in self.matched_projects}
            )
        )


@dataclass(frozen=True)
class PreAnalysisEligibility:
    eligible: bool
    reasons: tuple[str, ...]
    resolution_fingerprint: str
    metadata_observation_fingerprint: str
    registry_snapshot_id: str
    identity: IdentityResolution


@dataclass(frozen=True)
class RecallDecision:
    is_candidate: bool
    reasons: tuple[str, ...]
    author_candidate_ids: tuple[str, ...]
    project_candidate_ids: tuple[str, ...]


@dataclass(frozen=True)
class AnalysisAuthorization:
    batch_id: str
    report_id: str
    arxiv_id: str
    version: int
    analysis_profile: str
    resolution_fingerprint: str
    metadata_observation_fingerprint: str
    registry_snapshot_id: str
    identity_rule_version: str
    eligibility_rule_version: str
    state: str = AUTHORIZATION_STATE_ACTIVE
    expires_at_ms: int | None = None


@dataclass(frozen=True)
class AnalysisCandidate:
    arxiv_id: str
    version: int
    analysis_profile: str
    decision: str
    relevance: int | float | None = None
    updated_at: int = 0


@dataclass(frozen=True)
class CuratedPublicationResult:
    publishable: bool
    reasons: tuple[str, ...]
    winner: AnalysisCandidate | None
    eligibility: PreAnalysisEligibility | None


@dataclass(frozen=True)
class _MetadataView:
    arxiv_id: str
    version: int
    title: str
    summary: str
    authors: tuple[str, ...]
    content_hash: str
    comments: str | None
    journal_ref: str | None
    doi: str | None
    doi_normalized: str
    observation_id: int | str | None
    source: str
    source_version: str
    fetch_token: int | None
    revision: int | None
    observed_at: int | None
    identity_provenance: str
    metadata_fingerprint: str


def normalize_identity_text(value: Any) -> str:
    return normalize_registry_alias(value)


def normalize_doi(value: Any) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise IdentityContractError("invalid_doi", "DOI must be a string or null")
    text = value.strip()
    while True:
        lowered = text.lower()
        for prefix in _DOI_PREFIXES:
            if lowered.startswith(prefix):
                text = text[len(prefix) :].strip()
                break
        else:
            break
    normalized = text.lower()
    if len(normalized) > 512 or not _DOI_RE.match(normalized):
        return ""
    suffix = normalized.split("/", 1)[1]
    if set(suffix) <= {"0", ".", "-", "_"}:
        return ""
    return normalized


def canonical_arxiv_identity(arxiv_id: Any, version: Any) -> tuple[str, int]:
    if not isinstance(arxiv_id, str) or not arxiv_id.strip():
        raise IdentityContractError(
            "invalid_arxiv_identity", "arxiv_id must be a non-empty string"
        )
    base, parsed_version, has_explicit = parse_arxiv_id_version(arxiv_id)
    _, _, base_has_explicit = parse_arxiv_id_version(base)
    if base_has_explicit or not is_valid_arxiv_id(base):
        raise IdentityContractError(
            "invalid_arxiv_identity", f"invalid arXiv identifier {arxiv_id!r}"
        )
    if (
        isinstance(version, bool)
        or not isinstance(version, int)
        or version < 1
    ):
        raise IdentityContractError(
            "invalid_arxiv_identity", "version must be a positive integer"
        )
    if has_explicit and parsed_version != version:
        raise IdentityContractError(
            "invalid_arxiv_identity",
            "arXiv identifier version does not match explicit version",
        )
    return base, int(version)


def canonical_arxiv_doi(base_arxiv_id: str) -> str:
    return f"10.48550/arxiv.{base_arxiv_id.strip().lower()}"


def _require_optional_int(value: Any, field: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise IdentityContractError(
            "invalid_input", f"{field} must be an integer or null"
        )
    return value


def _require_optional_str(value: Any, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise IdentityContractError(
            "invalid_input", f"{field} must be a string or null"
        )
    return value


def _require_observation_id(value: Any) -> int | str | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise IdentityContractError(
            "invalid_input", "observation_id must be an integer, string, or null"
        )
    return value


def _metadata_view(metadata: PaperMetadata) -> _MetadataView:
    if not isinstance(metadata, PaperMetadata):
        raise IdentityContractError(
            "invalid_metadata", "metadata must be a PaperMetadata instance"
        )
    base_id, version = canonical_arxiv_identity(
        metadata.arxiv_id, metadata.version
    )
    if not isinstance(metadata.title, str):
        raise IdentityContractError("invalid_metadata", "title must be a string")
    if metadata.summary is None:
        summary = ""
    elif isinstance(metadata.summary, str):
        summary = metadata.summary
    else:
        raise IdentityContractError("invalid_metadata", "summary must be a string")
    raw_authors = metadata.authors
    if isinstance(raw_authors, (str, bytes, bytearray)) or not isinstance(
        raw_authors, (list, tuple)
    ):
        raise IdentityContractError(
            "invalid_metadata", "authors must be a list or tuple of strings"
        )
    authors = tuple(raw_authors)
    if any(not isinstance(author, str) for author in authors):
        raise IdentityContractError(
            "invalid_metadata", "authors must contain only strings"
        )
    if not isinstance(metadata.content_hash, str):
        raise IdentityContractError(
            "invalid_metadata", "content_hash must be a string"
        )
    content_hash = metadata.content_hash or compute_content_hash(
        metadata.title, summary, authors
    )
    comments = _require_optional_str(metadata.comments, "comments")
    journal_ref = _require_optional_str(metadata.journal_ref, "journal_ref")
    doi = _require_optional_str(metadata.doi, "doi")
    doi_normalized = normalize_doi(doi) if doi is not None else ""
    source = metadata.source
    source_version = metadata.source_version
    identity_provenance = metadata.identity_provenance
    if not isinstance(source, str):
        raise IdentityContractError("invalid_metadata", "source must be a string")
    if not isinstance(source_version, str):
        raise IdentityContractError(
            "invalid_metadata", "source_version must be a string"
        )
    if not isinstance(identity_provenance, str):
        raise IdentityContractError(
            "invalid_metadata", "identity_provenance must be a string"
        )
    observation_id = _require_observation_id(metadata.observation_id)
    fetch_token = _require_optional_int(metadata.fetch_token, "fetch_token")
    revision = _require_optional_int(metadata.revision, "revision")
    observed_at = _require_optional_int(metadata.observed_at, "observed_at")
    fingerprint_payload = {
        "fingerprint_contract": "metadata_observation_v1",
        "arxiv_id": base_id,
        "version": version,
        "content_hash": content_hash,
        "title": metadata.title,
        "summary": summary,
        "authors": list(authors),
        "comments": comments,
        "journal_ref": journal_ref,
        "doi": doi,
        "observation_id": observation_id,
        "source": source,
        "source_version": source_version,
        "fetch_token": fetch_token,
        "revision": revision,
        "observed_at": observed_at,
        "identity_provenance": identity_provenance,
    }
    return _MetadataView(
        arxiv_id=base_id,
        version=version,
        title=metadata.title,
        summary=summary,
        authors=authors,
        content_hash=content_hash,
        comments=comments,
        journal_ref=journal_ref,
        doi=doi,
        doi_normalized=doi_normalized,
        observation_id=observation_id,
        source=source,
        source_version=source_version,
        fetch_token=fetch_token,
        revision=revision,
        observed_at=observed_at,
        identity_provenance=identity_provenance,
        metadata_fingerprint=_hash_canonical(fingerprint_payload),
    )


def metadata_observation_fingerprint(metadata: PaperMetadata) -> str:
    """Hash content_hash plus all exact metadata observation identity fields."""
    return _metadata_view(metadata).metadata_fingerprint


def _work_observation_payload(observation: WorkObservation) -> dict[str, Any]:
    if not isinstance(observation, WorkObservation):
        raise IdentityContractError(
            "invalid_observation", "work observation must be WorkObservation"
        )
    if not isinstance(observation.provider, str) or not observation.provider:
        raise IdentityContractError(
            "invalid_observation", "provider must be a non-empty string"
        )
    if not isinstance(observation.work_id, str):
        raise IdentityContractError("invalid_observation", "work_id must be a string")
    if observation.arxiv_id is not None and not isinstance(observation.arxiv_id, str):
        raise IdentityContractError(
            "invalid_observation", "observation arxiv_id must be a string or null"
        )
    if observation.version is not None and (
        isinstance(observation.version, bool)
        or not isinstance(observation.version, int)
    ):
        raise IdentityContractError(
            "invalid_observation", "observation version must be an integer or null"
        )
    if observation.arxiv_id is not None and observation.version is not None:
        try:
            envelope_arxiv_id, envelope_version = canonical_arxiv_identity(
                observation.arxiv_id, observation.version
            )
        except IdentityContractError:
            envelope_arxiv_id, envelope_version = (
                observation.arxiv_id,
                observation.version,
            )
    else:
        envelope_arxiv_id = observation.arxiv_id
        envelope_version = observation.version
    if not isinstance(observation.title, str):
        raise IdentityContractError(
            "invalid_observation", "work title must be a string"
        )
    if isinstance(observation.authors, (str, bytes, bytearray)) or not isinstance(
        observation.authors, (list, tuple)
    ):
        raise IdentityContractError(
            "invalid_observation", "authors must be a sequence"
        )
    authors_payload = []
    for author in observation.authors:
        if not isinstance(author, WorkAuthor):
            raise IdentityContractError(
                "invalid_observation", "authors must be WorkAuthor records"
            )
        if not isinstance(author.name, str):
            raise IdentityContractError(
                "invalid_observation", "author name must be a string"
            )
        if author.author_id is not None and not isinstance(author.author_id, str):
            raise IdentityContractError(
                "invalid_observation", "author_id must be a string or null"
            )
        if isinstance(author.institutions, (str, bytes, bytearray)) or not isinstance(
            author.institutions, (list, tuple)
        ):
            raise IdentityContractError(
                "invalid_observation", "institutions must be a sequence"
            )
        institutions_payload = []
        for institution in author.institutions:
            if not isinstance(institution, WorkInstitution):
                raise IdentityContractError(
                    "invalid_observation",
                    "institutions must be WorkInstitution records",
                )
            if institution.openalex_id is not None and not isinstance(
                institution.openalex_id, str
            ):
                raise IdentityContractError(
                    "invalid_observation",
                    "institution openalex_id must be a string or null",
                )
            if not isinstance(institution.name, str):
                raise IdentityContractError(
                    "invalid_observation",
                    "institution name must be a string",
                )
            institutions_payload.append(
                {
                    "openalex_id": institution.openalex_id,
                    "name": institution.name,
                }
            )
        if isinstance(
            author.raw_affiliations, (str, bytes, bytearray)
        ) or not isinstance(author.raw_affiliations, (list, tuple)):
            raise IdentityContractError(
                "invalid_observation", "raw_affiliations must be a sequence"
            )
        raw_affiliations = []
        for raw in author.raw_affiliations:
            if not isinstance(raw, str):
                raise IdentityContractError(
                    "invalid_observation",
                    "raw affiliations must be strings",
                )
            raw_affiliations.append(raw)
        if not isinstance(author.collective, bool):
            raise IdentityContractError(
                "invalid_observation", "collective must be boolean"
            )
        authors_payload.append(
            {
                "name": author.name,
                "author_id": author.author_id,
                "collective": author.collective,
                "institutions": institutions_payload,
                "raw_affiliations": raw_affiliations,
            }
        )
    if isinstance(observation.linked_dois, (str, bytes, bytearray)) or not isinstance(
        observation.linked_dois, (list, tuple)
    ):
        raise IdentityContractError(
            "invalid_observation", "linked_dois must be a sequence"
        )
    linked_dois = set()
    for doi in observation.linked_dois:
        normalized = normalize_doi(doi)
        if normalized:
            linked_dois.add(normalized)
    if observation.doi is not None:
        normalized = normalize_doi(observation.doi)
        if normalized:
            linked_dois.add(normalized)
    if not isinstance(observation.authors_truncated, bool):
        raise IdentityContractError(
            "invalid_observation", "authors_truncated must be boolean"
        )
    observed_at = _require_optional_int(observation.observed_at, "observed_at")
    observation_id = _require_observation_id(observation.observation_id)
    fetch_token = _require_optional_int(observation.fetch_token, "fetch_token")
    revision = _require_optional_int(observation.revision, "revision")
    if not isinstance(observation.source_version, str):
        raise IdentityContractError(
            "invalid_observation", "source_version must be a string"
        )
    if not isinstance(observation.identity_provenance, str):
        raise IdentityContractError(
            "invalid_observation", "identity_provenance must be a string"
        )
    return {
        "provider": observation.provider,
        "work_id": observation.work_id,
        "arxiv_id": envelope_arxiv_id,
        "version": envelope_version,
        "doi": (normalize_doi(observation.doi) or None)
        if observation.doi is not None
        else None,
        "linked_dois": sorted(linked_dois),
        "title": observation.title,
        "authors": authors_payload,
        "authors_truncated": observation.authors_truncated,
        "observed_at": observed_at,
        "observation_id": observation_id,
        "fetch_token": fetch_token,
        "revision": revision,
        "source_version": observation.source_version,
        "identity_provenance": observation.identity_provenance,
    }


def work_observation_payload_hash(observation: WorkObservation) -> str:
    return _hash_canonical(_work_observation_payload(observation))


def _hash_canonical(payload: Mapping[str, Any]) -> str:
    data = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return f"sha256:{hashlib.sha256(data).hexdigest()}"
