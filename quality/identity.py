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
    source: str = "arxiv"
    source_version: str = "v1"
    fetch_token: int | None = None
    revision: int | None = None
    observed_at: int | None = None
    identity_provenance: str = IDENTITY_PROVENANCE_VERIFIED_EXACT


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
    title: str = ""
    authors: Sequence[WorkAuthor] = ()
    linked_dois: Sequence[str] = ()
    doi: str | None = None
    authors_truncated: bool = False
    observed_at: int | None = None
    observation_id: int | str | None = None
    fetch_token: int | None = None
    revision: int | None = None
    source_version: str = "v1"
    identity_provenance: str = IDENTITY_PROVENANCE_VERIFIED_EXACT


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
    return text.lower()


def canonical_arxiv_identity(arxiv_id: Any, version: Any) -> tuple[str, int]:
    if not isinstance(arxiv_id, str) or not arxiv_id.strip():
        raise IdentityContractError(
            "invalid_arxiv_identity", "arxiv_id must be a non-empty string"
        )
    base, parsed_version, has_explicit = parse_arxiv_id_version(arxiv_id)
    if not is_valid_arxiv_id(base):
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
    if not isinstance(source, str) or not source.strip():
        raise IdentityContractError("invalid_metadata", "source must be non-empty")
    if not isinstance(source_version, str) or not source_version.strip():
        raise IdentityContractError(
            "invalid_metadata", "source_version must be non-empty"
        )
    if not isinstance(identity_provenance, str) or not identity_provenance.strip():
        raise IdentityContractError(
            "invalid_metadata", "identity_provenance must be non-empty"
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
    if not isinstance(observation.source_version, str) or not observation.source_version:
        raise IdentityContractError(
            "invalid_observation", "source_version must be non-empty"
        )
    if (
        not isinstance(observation.identity_provenance, str)
        or not observation.identity_provenance
    ):
        raise IdentityContractError(
            "invalid_observation", "identity_provenance must be non-empty"
        )
    return {
        "provider": observation.provider,
        "work_id": observation.work_id,
        "doi": normalize_doi(observation.doi) if observation.doi is not None else None,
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


def _validate_cutoff(evidence_cutoff_ms: Any) -> int | None:
    if evidence_cutoff_ms is None:
        return None
    if isinstance(evidence_cutoff_ms, bool) or not isinstance(
        evidence_cutoff_ms, int
    ):
        raise IdentityContractError(
            "invalid_evidence_cutoff", "evidence_cutoff_ms must be an integer or null"
        )
    return evidence_cutoff_ms


def _observation_included(
    observation: WorkObservation, evidence_cutoff_ms: int | None
) -> bool:
    if evidence_cutoff_ms is None or observation.observed_at is None:
        return True
    return observation.observed_at <= evidence_cutoff_ms


def _work_dois(observation: WorkObservation) -> set[str]:
    payload = _work_observation_payload(observation)
    return set(payload["linked_dois"])


def _github_repository_keys(text: str) -> set[str]:
    repositories: set[str] = set()
    if not text:
        return repositories
    for match in _GITHUB_URL_RE.finditer(text):
        owner = match.group(1).rstrip(".,;:!?)]}")
        repo = match.group(2).rstrip(".,;:!?)]}")
        if repo.lower().endswith(".git"):
            repo = repo[:-4]
        if owner in {".", ".."} or repo in {".", ".."}:
            continue
        if not owner or not repo:
            continue
        repositories.add(f"{owner}/{repo}".lower())
    return repositories


def _metadata_repositories(view: _MetadataView) -> tuple[str, ...]:
    repositories = set()
    for text in (view.summary, view.comments or ""):
        repositories.update(_github_repository_keys(text))
    return tuple(sorted(repositories))


def _project_repository_keys(project: Any) -> set[str]:
    keys = {project.repo.lower()}
    for url in project.urls:
        keys.update(_github_repository_keys(url))
    return keys


def recall_candidate(
    metadata: PaperMetadata, registry: RegistryBundle
) -> RecallDecision:
    """Return candidate hints only; recall never gates or authorizes anything."""
    if not isinstance(registry, RegistryBundle):
        raise IdentityContractError(
            "invalid_registry", "registry must be a RegistryBundle"
        )
    view = _metadata_view(metadata)
    reasons: set[str] = set()
    author_ids: set[str] = set()
    project_ids: set[str] = set()

    for author in view.authors:
        normalized = normalize_identity_text(author)
        if not normalized:
            continue
        resolution = registry.resolve_alias(KIND_AUTHORS, author)
        if resolution.status == ALIAS_STATUS_RESOLVED:
            reasons.add(RECALL_AUTHOR_ALIAS)
            author_ids.update(resolution.entity_ids)
        elif resolution.status == ALIAS_STATUS_AMBIGUOUS:
            reasons.add(RECALL_AUTHOR_AMBIGUOUS)
            author_ids.update(resolution.entity_ids)

    text = " ".join(
        part for part in (view.title, view.summary, view.comments or "") if part
    )
    normalized_text = f" {normalize_identity_text(text)} "
    for project in registry.projects:
        for alias in project.aliases:
            if len(alias) >= 3 and f" {alias} " in normalized_text:
                reasons.add(RECALL_PROJECT_KEYWORD)
                project_ids.add(project.project_id)
                break

    repositories = set(_metadata_repositories(view))
    if repositories:
        reasons.add(RECALL_DECLARED_REPOSITORY_URL)
        for project in registry.projects:
            if repositories & _project_repository_keys(project):
                project_ids.add(project.project_id)

    return RecallDecision(
        is_candidate=bool(reasons),
        reasons=tuple(sorted(reasons)),
        author_candidate_ids=tuple(sorted(author_ids)),
        project_candidate_ids=tuple(sorted(project_ids)),
    )


def _evaluate_work_alignment(
    view: _MetadataView, observation: WorkObservation
) -> tuple[str, tuple[str, ...], tuple[str, ...]]:
    conflicts: set[str] = set()
    reasons: set[str] = set()
    if not observation.work_id.strip():
        reasons.add("work_id_missing")
    work_dois = _work_dois(observation)
    if view.doi_normalized and work_dois and view.doi_normalized not in work_dois:
        conflicts.add("journal_doi_mismatch")
    meta_title = normalize_identity_text(view.title)
    work_title = normalize_identity_text(observation.title)
    if not meta_title:
        reasons.add("metadata_title_missing")
    if not work_title:
        reasons.add("work_title_missing")
    elif meta_title and work_title != meta_title:
        conflicts.add("title_mismatch")

    authors = tuple(observation.authors)
    if not view.authors:
        reasons.add("metadata_authors_missing")
    elif not authors:
        reasons.add("work_authors_missing")
    else:
        name_missing = any(
            not isinstance(author, WorkAuthor)
            or not isinstance(author.name, str)
            or not author.name.strip()
            for author in authors
        )
        if observation.authors_truncated:
            if name_missing:
                reasons.add("work_author_name_missing")
            for position in range(min(len(view.authors), len(authors))):
                author = authors[position]
                if (
                    isinstance(author, WorkAuthor)
                    and isinstance(author.name, str)
                    and author.name.strip()
                    and normalize_identity_text(author.name)
                    != normalize_identity_text(view.authors[position])
                ):
                    conflicts.add("author_order_mismatch")
            reasons.add("work_authors_truncated")
        else:
            if len(authors) != len(view.authors):
                conflicts.add("author_count_mismatch")
            if name_missing:
                reasons.add("work_author_name_missing")
            for position in range(min(len(view.authors), len(authors))):
                author = authors[position]
                if not (
                    isinstance(author, WorkAuthor)
                    and isinstance(author.name, str)
                    and author.name.strip()
                ):
                    continue
                if normalize_identity_text(author.name) != normalize_identity_text(
                    view.authors[position]
                ):
                    conflicts.add("author_order_mismatch")
    if conflicts:
        return "conflict", tuple(sorted(conflicts)), tuple(sorted(reasons))
    if reasons:
        return "incomplete", (), tuple(sorted(reasons))
    return "exact", (), ()


def _work_identity_signature(observation: WorkObservation) -> tuple[Any, ...]:
    authors = tuple(observation.authors)
    return (
        normalize_identity_text(observation.title),
        tuple(
            (
                normalize_identity_text(author.name),
                author.author_id or "",
                bool(author.collective),
            )
            for author in authors
        ),
        tuple(
            tuple(
                (
                    institution.openalex_id or "",
                    normalize_registry_alias(institution.name),
                )
                for institution in author.institutions
            )
            for author in authors
        ),
        tuple(
            tuple(
                normalize_registry_alias(raw)
                for raw in author.raw_affiliations
            )
            for author in authors
        ),
    )


def _match_affiliations(
    work_author: WorkAuthor,
    registry: RegistryBundle,
    position: int,
) -> tuple[
    list[MatchedOrganization],
    list[MatchedLab],
    set[str],
    set[str],
]:
    organizations: list[MatchedOrganization] = []
    labs: list[MatchedLab] = []
    conflicts: set[str] = set()
    notes: set[str] = set()
    institution_org_ids: set[str] = set()
    raw_org_ids: set[str] = set()

    for institution in tuple(work_author.institutions):
        if not isinstance(institution, WorkInstitution):
            raise IdentityContractError(
                "invalid_observation", "institution must be WorkInstitution"
            )
        normalized_name = normalize_registry_alias(institution.name)
        if institution.openalex_id:
            organization = registry.get_organization(institution.openalex_id)
            if organization is None:
                notes.add("organization_not_in_registry")
            else:
                if normalized_name:
                    alias_matches = [
                        item
                        for item in registry.organizations
                        if normalized_name in item.aliases
                    ]
                    alias_ids = {item.openalex_id for item in alias_matches}
                    if alias_ids and organization.openalex_id not in alias_ids:
                        conflicts.add("affiliation_id_name_conflict")
                organizations.append(
                    MatchedOrganization(
                        openalex_id=organization.openalex_id,
                        name=organization.name,
                        organization_type=organization.organization_type,
                        position=position,
                        basis="work_authorship_institution_id",
                    )
                )
                institution_org_ids.add(organization.openalex_id)
        elif normalized_name:
            organization_resolution = registry.resolve_alias(
                KIND_ORGANIZATIONS, institution.name
            )
            if organization_resolution.status == ALIAS_STATUS_RESOLVED:
                organization = registry.get_organization(
                    organization_resolution.entity_ids[0]
                )
                if organization is not None:
                    organizations.append(
                        MatchedOrganization(
                            openalex_id=organization.openalex_id,
                            name=organization.name,
                            organization_type=organization.organization_type,
                            position=position,
                            basis="work_authorship_institution_alias",
                        )
                    )
                    institution_org_ids.add(organization.openalex_id)
            elif organization_resolution.status == ALIAS_STATUS_AMBIGUOUS:
                notes.add("ambiguous_organization_alias")
        if normalized_name:
            lab_resolution = registry.resolve_alias(KIND_LABS, institution.name)
            if lab_resolution.status == ALIAS_STATUS_RESOLVED:
                lab = registry.get_lab(lab_resolution.entity_ids[0])
                if lab is not None:
                    labs.append(
                        MatchedLab(
                            lab_id=lab.lab_id,
                            name=lab.name,
                            organization_id=lab.organization_id,
                            position=position,
                            basis="work_authorship_institution_alias",
                        )
                    )
            elif lab_resolution.status == ALIAS_STATUS_AMBIGUOUS:
                notes.add("ambiguous_lab_alias")

    for raw_affiliation in tuple(work_author.raw_affiliations):
        if not isinstance(raw_affiliation, str) or not raw_affiliation.strip():
            continue
        organization_resolution = registry.resolve_alias(
            KIND_ORGANIZATIONS, raw_affiliation
        )
        if organization_resolution.status == ALIAS_STATUS_RESOLVED:
            organization = registry.get_organization(
                organization_resolution.entity_ids[0]
            )
            if organization is not None:
                organizations.append(
                    MatchedOrganization(
                        openalex_id=organization.openalex_id,
                        name=organization.name,
                        organization_type=organization.organization_type,
                        position=position,
                        basis="work_authorship_raw_affiliation",
                    )
                )
                raw_org_ids.add(organization.openalex_id)
        elif organization_resolution.status == ALIAS_STATUS_AMBIGUOUS:
            notes.add("ambiguous_organization_alias")
        lab_resolution = registry.resolve_alias(KIND_LABS, raw_affiliation)
        if lab_resolution.status == ALIAS_STATUS_RESOLVED:
            lab = registry.get_lab(lab_resolution.entity_ids[0])
            if lab is not None:
                labs.append(
                    MatchedLab(
                        lab_id=lab.lab_id,
                        name=lab.name,
                        organization_id=lab.organization_id,
                        position=position,
                        basis="work_authorship_raw_affiliation",
                    )
                )
        elif lab_resolution.status == ALIAS_STATUS_AMBIGUOUS:
            notes.add("ambiguous_lab_alias")

    if (
        institution_org_ids
        and raw_org_ids
        and institution_org_ids.isdisjoint(raw_org_ids)
    ):
        conflicts.add("affiliation_conflict")
    return organizations, labs, conflicts, notes


def _declared_project_matches(
    view: _MetadataView, registry: RegistryBundle
) -> list[MatchedProject]:
    repositories = set(_metadata_repositories(view))
    if not repositories:
        return []
    matches: list[MatchedProject] = []
    for project in registry.projects:
        if repositories & _project_repository_keys(project):
            matches.append(
                MatchedProject(
                    project_id=project.project_id,
                    name=project.name,
                    basis="declared_repository_url",
                    author_id=None,
                    verified=False,
                )
            )
    return matches


def _supplemental_check(
    view: _MetadataView,
    registry: RegistryBundle,
    supplemental_observations: Sequence[WorkObservation],
    *,
    relied_on_positions: set[int],
    relied_on_org_ids: set[str],
    relied_on_lab_ids: set[str],
) -> tuple[str, set[str], set[str]]:
    if not supplemental_observations:
        return SUPPLEMENTAL_NOT_PROVIDED, set(), set()
    exact = [
        observation
        for observation in supplemental_observations
        if observation.identity_provenance == IDENTITY_PROVENANCE_VERIFIED_EXACT
    ]
    if not exact:
        return SUPPLEMENTAL_IGNORED_UNVERIFIED, set(), {"supplemental_not_verified_exact"}
    conflicts: set[str] = set()
    notes: set[str] = set()
    meta_title = normalize_identity_text(view.title)
    for observation in exact:
        title = normalize_identity_text(observation.title)
        if title:
            if meta_title and title != meta_title:
                conflicts.add("supplemental_title_conflict")
        else:
            notes.add("supplemental_title_missing")
        authors = tuple(observation.authors)
        if not authors or observation.authors_truncated:
            notes.add("supplemental_authors_incomplete")
        else:
            for position in range(min(len(authors), len(view.authors))):
                author = authors[position]
                name = normalize_identity_text(author.name)
                expected = normalize_identity_text(view.authors[position])
                if not name:
                    notes.add("supplemental_author_name_missing")
                    continue
                if expected and name != expected:
                    if position in relied_on_positions:
                        conflicts.add("supplemental_author_conflict")
                    else:
                        notes.add("supplemental_coauthor_mismatch")
        supplemental_org_ids: set[str] = set()
        supplemental_lab_ids: set[str] = set()
        for author in authors:
            orgs, labs, _, _ = _match_affiliations(author, registry, 0)
            supplemental_org_ids.update(match.openalex_id for match in orgs)
            supplemental_lab_ids.update(match.lab_id for match in labs)
        if (
            relied_on_org_ids
            and supplemental_org_ids
            and supplemental_org_ids.isdisjoint(relied_on_org_ids)
        ):
            conflicts.add("supplemental_affiliation_conflict")
        if (
            relied_on_lab_ids
            and supplemental_lab_ids
            and supplemental_lab_ids.isdisjoint(relied_on_lab_ids)
        ):
            conflicts.add("supplemental_lab_conflict")
    if conflicts:
        return SUPPLEMENTAL_CONFLICT, conflicts, notes
    if notes:
        return SUPPLEMENTAL_INCOMPLETE, set(), notes
    return SUPPLEMENTAL_CONSISTENT, set(), notes


def _resolution_outcome_payload(
    *,
    identity_status: str,
    method: str | None,
    work_id: str | None,
    provider: str | None,
    title_match: str | None,
    matched_authors: tuple[MatchedAuthor, ...],
    matched_organizations: tuple[MatchedOrganization, ...],
    matched_labs: tuple[MatchedLab, ...],
    matched_projects: tuple[MatchedProject, ...],
    ambiguous_authors: tuple[str, ...],
    conflicts: tuple[str, ...],
    reasons: tuple[str, ...],
    endorsements: tuple[str, ...],
    relied_on_author_ids: tuple[str, ...],
    relied_on_author_positions: tuple[int, ...],
    relied_on_organization_ids: tuple[str, ...],
    relied_on_lab_ids: tuple[str, ...],
    relied_on_project_ids: tuple[str, ...],
    supplemental_status: str,
    unresolved_entities: tuple[str, ...],
) -> dict[str, Any]:
    return {
        "identity_status": identity_status,
        "method": method,
        "work_id": work_id,
        "provider": provider,
        "title_match": title_match,
        "matched_authors": [
            {
                "author_id": item.author_id,
                "registry_name": item.registry_name,
                "position": item.position,
                "metadata_name": item.metadata_name,
                "work_name": item.work_name,
                "tier": item.tier,
                "project_ids": list(item.project_ids),
                "qualifying": item.qualifying,
            }
            for item in matched_authors
        ],
        "matched_organizations": [
            {
                "openalex_id": item.openalex_id,
                "name": item.name,
                "organization_type": item.organization_type,
                "position": item.position,
                "basis": item.basis,
            }
            for item in matched_organizations
        ],
        "matched_labs": [
            {
                "lab_id": item.lab_id,
                "name": item.name,
                "organization_id": item.organization_id,
                "position": item.position,
                "basis": item.basis,
            }
            for item in matched_labs
        ],
        "matched_projects": [
            {
                "project_id": item.project_id,
                "name": item.name,
                "basis": item.basis,
                "author_id": item.author_id,
                "verified": item.verified,
            }
            for item in matched_projects
        ],
        "ambiguous_authors": list(ambiguous_authors),
        "conflicts": list(conflicts),
        "reasons": list(reasons),
        "endorsements": list(endorsements),
        "relied_on_author_ids": list(relied_on_author_ids),
        "relied_on_author_positions": list(relied_on_author_positions),
        "relied_on_organization_ids": list(relied_on_organization_ids),
        "relied_on_lab_ids": list(relied_on_lab_ids),
        "relied_on_project_ids": list(relied_on_project_ids),
        "supplemental_status": supplemental_status,
        "unresolved_entities": list(unresolved_entities),
    }


def _make_resolution(
    view: _MetadataView,
    registry: RegistryBundle,
    observations: tuple[WorkObservation, ...],
    evidence_cutoff_ms: int | None,
    *,
    identity_status: str,
    method: str | None = None,
    work_id: str | None = None,
    provider: str | None = None,
    title_match: str | None = None,
    matched_authors: Sequence[MatchedAuthor] = (),
    matched_organizations: Sequence[MatchedOrganization] = (),
    matched_labs: Sequence[MatchedLab] = (),
    matched_projects: Sequence[MatchedProject] = (),
    ambiguous_authors: Sequence[str] = (),
    conflicts: Sequence[str] = (),
    reasons: Sequence[str] = (),
    endorsements: Sequence[str] = (),
    relied_on_author_ids: Sequence[str] = (),
    relied_on_author_positions: Sequence[int] = (),
    relied_on_organization_ids: Sequence[str] = (),
    relied_on_lab_ids: Sequence[str] = (),
    relied_on_project_ids: Sequence[str] = (),
    supplemental_status: str = SUPPLEMENTAL_NOT_PROVIDED,
    unresolved_entities: Sequence[str] = (),
) -> IdentityResolution:
    authors = tuple(
        sorted(
            set(matched_authors),
            key=lambda item: (item.position, item.author_id, item.metadata_name),
        )
    )
    organizations = tuple(
        sorted(
            set(matched_organizations),
            key=lambda item: (item.position, item.openalex_id, item.basis),
        )
    )
    labs = tuple(
        sorted(
            set(matched_labs),
            key=lambda item: (item.position, item.lab_id, item.basis),
        )
    )
    projects = tuple(
        sorted(
            set(matched_projects),
            key=lambda item: (
                item.project_id,
                item.basis,
                item.author_id or "",
                item.name,
            ),
        )
    )
    ambiguous = tuple(sorted(set(ambiguous_authors)))
    conflict_tuple = tuple(sorted(set(conflicts)))
    reason_tuple = tuple(sorted(set(reasons)))
    endorsement_tuple = tuple(sorted(set(endorsements)))
    relied_authors = tuple(sorted(set(relied_on_author_ids)))
    relied_positions = tuple(sorted(set(relied_on_author_positions)))
    relied_orgs = tuple(sorted(set(relied_on_organization_ids)))
    relied_labs = tuple(sorted(set(relied_on_lab_ids)))
    relied_projects = tuple(sorted(set(relied_on_project_ids)))
    unresolved = tuple(sorted(set(unresolved_entities)))
    if identity_status == IDENTITY_STATUS_VERIFIED:
        confidence = CONFIDENCE_HIGH
    elif identity_status == IDENTITY_STATUS_CONFLICT:
        confidence = CONFIDENCE_NONE
    else:
        confidence = CONFIDENCE_LOW
    ambiguity_state = (
        AMBIGUITY_UNRESOLVED if ambiguous else AMBIGUITY_NONE
    )

    observation_entries = []
    for observation in observations:
        payload_hash = work_observation_payload_hash(observation)
        observation_entries.append(
            {
                "provider": observation.provider,
                "work_id": observation.work_id,
                "observation_id": observation.observation_id,
                "fetch_token": observation.fetch_token,
                "identity_provenance": observation.identity_provenance,
                "included": _observation_included(
                    observation, evidence_cutoff_ms
                ),
                "payload_hash": payload_hash,
            }
        )
    observation_entries.sort(
        key=lambda entry: json.dumps(
            entry, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
    )
    outcome_payload = _resolution_outcome_payload(
        identity_status=identity_status,
        method=method,
        work_id=work_id,
        provider=provider,
        title_match=title_match,
        matched_authors=authors,
        matched_organizations=organizations,
        matched_labs=labs,
        matched_projects=projects,
        ambiguous_authors=ambiguous,
        conflicts=conflict_tuple,
        reasons=reason_tuple,
        endorsements=endorsement_tuple,
        relied_on_author_ids=relied_authors,
        relied_on_author_positions=relied_positions,
        relied_on_organization_ids=relied_orgs,
        relied_on_lab_ids=relied_labs,
        relied_on_project_ids=relied_projects,
        supplemental_status=supplemental_status,
        unresolved_entities=unresolved,
    )
    fingerprint_payload = {
        "identity_rule_version": IDENTITY_RESOLUTION_RULE_VERSION,
        "registry_snapshot_id": registry.snapshot_id,
        "evidence_cutoff_ms": evidence_cutoff_ms,
        "metadata_identity": {
            "arxiv_id": view.arxiv_id,
            "version": view.version,
            "title": view.title,
            "authors": list(view.authors),
            "doi": view.doi,
            "doi_normalized": view.doi_normalized,
            "identity_provenance": view.identity_provenance,
        },
        "observations": observation_entries,
        "outcome": outcome_payload,
    }
    return IdentityResolution(
        arxiv_id=view.arxiv_id,
        version=view.version,
        identity_status=identity_status,
        method=method,
        work_id=work_id,
        provider=provider,
        title_match=title_match,
        matched_authors=authors,
        matched_organizations=organizations,
        matched_labs=labs,
        matched_projects=projects,
        ambiguous_authors=ambiguous,
        conflicts=conflict_tuple,
        reasons=reason_tuple,
        endorsements=endorsement_tuple,
        relied_on_author_ids=relied_authors,
        relied_on_author_positions=relied_positions,
        relied_on_organization_ids=relied_orgs,
        relied_on_lab_ids=relied_labs,
        relied_on_project_ids=relied_projects,
        supplemental_status=supplemental_status,
        unresolved_entities=unresolved,
        confidence=confidence,
        ambiguity_state=ambiguity_state,
        identity_provenance=view.identity_provenance,
        registry_snapshot_id=registry.snapshot_id,
        evidence_cutoff_ms=evidence_cutoff_ms,
        resolution_fingerprint=_hash_canonical(fingerprint_payload),
    )


def _registered_contributor_projects(
    registry: RegistryBundle, author_id: str
) -> tuple[str, ...]:
    project_ids: set[str] = set()
    for project in registry.projects:
        for contributor in project.core_contributors:
            if contributor.author_id == author_id and contributor.evidence.strip():
                project_ids.add(project.project_id)
                break
    return tuple(sorted(project_ids))


def resolve_identity(
    metadata: PaperMetadata,
    registry: RegistryBundle,
    work_observations: Sequence[WorkObservation] = (),
    *,
    evidence_cutoff_ms: int | None = None,
) -> IdentityResolution:
    if not isinstance(registry, RegistryBundle):
        raise IdentityContractError(
            "invalid_registry", "registry must be a RegistryBundle"
        )
    if isinstance(work_observations, (WorkObservation, str, bytes)):
        raise IdentityContractError(
            "invalid_observation", "work_observations must be a sequence"
        )
    observations = tuple(work_observations)
    for observation in observations:
        if not isinstance(observation, WorkObservation):
            raise IdentityContractError(
                "invalid_observation",
                "every observation must be a WorkObservation",
            )
        _work_observation_payload(observation)
    cutoff = _validate_cutoff(evidence_cutoff_ms)
    view = _metadata_view(metadata)

    def empty(
        status: str,
        *,
        conflicts: Sequence[str] = (),
        reasons: Sequence[str] = (),
    ) -> IdentityResolution:
        return _make_resolution(
            view,
            registry,
            observations,
            cutoff,
            identity_status=status,
            conflicts=conflicts,
            reasons=reasons,
        )

    if view.identity_provenance != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        return empty(
            IDENTITY_STATUS_UNVERIFIED,
            reasons=("metadata_not_verified_exact",),
        )

    included = [
        observation
        for observation in observations
        if _observation_included(observation, cutoff)
    ]
    primary_all = [
        observation
        for observation in included
        if observation.provider == PROVIDER_OPENALEX
    ]
    supplemental_all = [
        observation
        for observation in included
        if observation.provider == PROVIDER_SEMANTIC_SCHOLAR
    ]
    primary_exact = [
        observation
        for observation in primary_all
        if observation.identity_provenance == IDENTITY_PROVENANCE_VERIFIED_EXACT
    ]
    if not primary_exact:
        if primary_all:
            return empty(
                IDENTITY_STATUS_UNVERIFIED,
                reasons=("work_observation_not_verified_exact",),
            )
        return empty(
            IDENTITY_STATUS_UNVERIFIED,
            reasons=("work_not_found",),
        )

    arxiv_doi = canonical_arxiv_doi(view.arxiv_id)
    linked: list[tuple[WorkObservation, str]] = []
    mismatched: list[WorkObservation] = []
    for observation in primary_exact:
        dois = _work_dois(observation)
        if not dois:
            continue
        if arxiv_doi in dois:
            linked.append((observation, "openalex_work_doi_authorships"))
        elif view.doi_normalized and view.doi_normalized in dois:
            linked.append(
                (observation, "openalex_work_journal_doi_alias_authorships")
            )
        else:
            mismatched.append(observation)
    if not linked:
        if mismatched:
            return empty(
                IDENTITY_STATUS_CONFLICT,
                conflicts=("doi_mismatch",),
            )
        return empty(
            IDENTITY_STATUS_UNVERIFIED,
            reasons=("work_doi_missing",),
        )

    evaluations = []
    for observation, method in linked:
        status, conflicts, reasons = _evaluate_work_alignment(view, observation)
        evaluations.append((observation, method, status, conflicts, reasons))

    chosen: WorkObservation | None = None
    chosen_method: str | None = None
    extra_reasons: set[str] = set()
    if len(evaluations) == 1:
        observation, method, status, conflicts, reasons = evaluations[0]
        if status == "conflict":
            return empty(IDENTITY_STATUS_CONFLICT, conflicts=conflicts, reasons=reasons)
        if status == "incomplete":
            return empty(IDENTITY_STATUS_UNVERIFIED, reasons=reasons)
        chosen, chosen_method = observation, method
    else:
        exact_entries = [
            entry for entry in evaluations if entry[2] == "exact"
        ]
        conflict_reasons = sorted(
            {
                code
                for _, _, _, conflicts, _ in evaluations
                for code in conflicts
            }
        )
        if len(exact_entries) == len(evaluations):
            signatures = {
                _work_identity_signature(entry[0])
                for entry in exact_entries
            }
            if len(signatures) != 1:
                return empty(
                    IDENTITY_STATUS_CONFLICT,
                    conflicts=("multiple_works_conflict",),
                )
            exact_entries.sort(
                key=lambda entry: (
                    entry[0].work_id,
                    str(entry[0].observation_id),
                    entry[1],
                )
            )
            chosen, chosen_method = exact_entries[0][0], exact_entries[0][1]
            extra_reasons.add("multiple_consistent_works")
        elif exact_entries:
            if conflict_reasons:
                return empty(
                    IDENTITY_STATUS_CONFLICT,
                    conflicts=("multiple_works_conflict", *conflict_reasons),
                )
            return empty(
                IDENTITY_STATUS_UNVERIFIED,
                reasons=("multiple_incomplete_works",),
            )
        else:
            if conflict_reasons:
                return empty(
                    IDENTITY_STATUS_CONFLICT,
                    conflicts=tuple(conflict_reasons),
                )
            return empty(
                IDENTITY_STATUS_UNVERIFIED,
                reasons=("multiple_incomplete_works",),
            )
    assert chosen is not None and chosen_method is not None

    aligned_authors = tuple(chosen.authors)
    matched_authors: list[MatchedAuthor] = []
    matched_organizations: list[MatchedOrganization] = []
    matched_labs: list[MatchedLab] = []
    matched_projects: list[MatchedProject] = list(
        _declared_project_matches(view, registry)
    )
    ambiguous_authors: set[str] = set()
    unresolved_entities: set[str] = set()
    conflicts: set[str] = set()
    reasons: set[str] = set(extra_reasons)
    endorsements: set[str] = set()
    relied_author_ids: set[str] = set()
    relied_positions: set[int] = set()
    relied_org_ids: set[str] = set()
    relied_lab_ids: set[str] = set()
    relied_project_ids: set[str] = set()

    for position, work_author in enumerate(aligned_authors):
        metadata_name = view.authors[position]
        normalized_name = normalize_identity_text(metadata_name)
        author_id = work_author.author_id
        matched_author_id: str | None = None
        if author_id and not work_author.collective:
            resolution = registry.resolve_alias(
                KIND_AUTHORS, metadata_name, exact_ids=[author_id]
            )
            if (
                resolution.status == ALIAS_STATUS_RESOLVED
                and resolution.entity_ids == (author_id,)
            ):
                record = registry.get_author(author_id)
                if record is not None:
                    matched_author_id = record.openalex_id
                    contributor_projects = _registered_contributor_projects(
                        registry, author_id
                    )
                    qualifying = record.tier == "A" or bool(contributor_projects)
                    matched_authors.append(
                        MatchedAuthor(
                            author_id=record.openalex_id,
                            registry_name=record.name,
                            position=position,
                            metadata_name=metadata_name,
                            work_name=work_author.name,
                            tier=record.tier,
                            project_ids=contributor_projects,
                            qualifying=qualifying,
                        )
                    )
                    if record.tier == "A":
                        endorsements.add(ENDORSEMENT_TIER_A_AUTHOR)
                    for project_id in contributor_projects:
                        project = registry.get_project(project_id)
                        matched_projects.append(
                            MatchedProject(
                                project_id=project_id,
                                name=project.name if project is not None else project_id,
                                basis="core_contributor",
                                author_id=record.openalex_id,
                                verified=True,
                            )
                        )
                        endorsements.add(ENDORSEMENT_PROJECT_CONTRIBUTOR)
                        relied_project_ids.add(project_id)
                    if qualifying:
                        relied_author_ids.add(record.openalex_id)
                        relied_positions.add(position)
        if matched_author_id is None and not work_author.collective and normalized_name:
            unresolved_entities.add(
                f"author:{position}:{normalized_name}:"
                f"{author_id or 'missing_openalex_id'}"
            )
            alias_resolution = registry.resolve_alias(KIND_AUTHORS, metadata_name)
            if alias_resolution.status == ALIAS_STATUS_AMBIGUOUS:
                ambiguous_authors.add(normalized_name)
                reasons.add("unresolved_ambiguous_author")
        for institution in tuple(work_author.institutions):
            if (
                isinstance(institution, WorkInstitution)
                and institution.openalex_id
                and registry.get_organization(institution.openalex_id) is None
            ):
                unresolved_entities.add(
                    f"organization:{institution.openalex_id}"
                )

        organizations, labs, affiliation_conflicts, affiliation_notes = (
            _match_affiliations(work_author, registry, position)
        )
        matched_organizations.extend(organizations)
        matched_labs.extend(labs)
        conflicts.update(affiliation_conflicts)
        reasons.update(affiliation_notes)
        for organization in organizations:
            if organization.organization_type == "university":
                endorsements.add(ENDORSEMENT_UNIVERSITY)
            else:
                endorsements.add(ENDORSEMENT_ORGANIZATION)
            relied_org_ids.add(organization.openalex_id)
        for lab in labs:
            endorsements.add(ENDORSEMENT_LAB)
            relied_lab_ids.add(lab.lab_id)
            relied_org_ids.add(lab.organization_id)

    supplemental_status, supplemental_conflicts, supplemental_notes = (
        _supplemental_check(
            view,
            registry,
            supplemental_all,
            relied_on_positions=relied_positions,
            relied_on_org_ids=relied_org_ids,
            relied_on_lab_ids=relied_lab_ids,
        )
    )
    conflicts.update(supplemental_conflicts)
    reasons.update(supplemental_notes)

    if matched_projects:
        declared_only = any(not item.verified for item in matched_projects)
        if declared_only:
            reasons.add("declared_repository_url_hint")

    status = IDENTITY_STATUS_CONFLICT if conflicts else IDENTITY_STATUS_VERIFIED
    return _make_resolution(
        view,
        registry,
        observations,
        cutoff,
        identity_status=status,
        method=chosen_method,
        work_id=chosen.work_id,
        provider=chosen.provider,
        title_match=TITLE_MATCH_EXACT,
        matched_authors=matched_authors,
        matched_organizations=matched_organizations,
        matched_labs=matched_labs,
        matched_projects=matched_projects,
        ambiguous_authors=ambiguous_authors,
        conflicts=conflicts,
        reasons=reasons,
        endorsements=endorsements,
        relied_on_author_ids=relied_author_ids,
        relied_on_author_positions=relied_positions,
        relied_on_organization_ids=relied_org_ids,
        relied_on_lab_ids=relied_lab_ids,
        relied_on_project_ids=relied_project_ids,
        supplemental_status=supplemental_status,
        unresolved_entities=unresolved_entities,
    )


def pre_analysis_eligible(
    metadata: PaperMetadata,
    registry: RegistryBundle,
    work_observations: Sequence[WorkObservation] = (),
    *,
    evidence_cutoff_ms: int | None = None,
) -> PreAnalysisEligibility:
    view = _metadata_view(metadata)
    resolution = resolve_identity(
        metadata,
        registry,
        work_observations,
        evidence_cutoff_ms=evidence_cutoff_ms,
    )
    reasons: set[str] = set()
    if view.identity_provenance != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        reasons.add("metadata_not_verified_exact")
    if resolution.identity_status == IDENTITY_STATUS_CONFLICT:
        if resolution.conflicts:
            reasons.update(resolution.conflicts)
        else:
            reasons.add("identity_conflict")
    elif resolution.identity_status != IDENTITY_STATUS_VERIFIED:
        if resolution.reasons:
            reasons.update(resolution.reasons)
        else:
            reasons.add("identity_unverified")
    elif not resolution.endorsements:
        reasons.add("no_qualifying_endorsement")
        reasons.update(resolution.reasons)
    if resolution.conflicts:
        reasons.update(resolution.conflicts)
    eligible = (
        not reasons
        and view.identity_provenance == IDENTITY_PROVENANCE_VERIFIED_EXACT
        and resolution.identity_status == IDENTITY_STATUS_VERIFIED
        and bool(resolution.endorsements)
    )
    return PreAnalysisEligibility(
        eligible=eligible,
        reasons=tuple(sorted(reasons)),
        resolution_fingerprint=resolution.resolution_fingerprint,
        metadata_observation_fingerprint=view.metadata_fingerprint,
        registry_snapshot_id=registry.snapshot_id,
        identity=resolution,
    )


def _require_non_empty_str(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise AuthorizationError(
            "invalid_authorization", f"{field} must be a non-empty string"
        )
    return value


def build_analysis_authorization(
    metadata: PaperMetadata,
    registry: RegistryBundle,
    work_observations: Sequence[WorkObservation] = (),
    *,
    batch_id: str,
    report_id: str,
    analysis_profile: str,
    evidence_cutoff_ms: int | None = None,
    expires_at_ms: int | None = None,
) -> AnalysisAuthorization:
    batch_id = _require_non_empty_str(batch_id, "batch_id")
    report_id = _require_non_empty_str(report_id, "report_id")
    analysis_profile = _require_non_empty_str(analysis_profile, "analysis_profile")
    expires_at_ms = _require_optional_int(expires_at_ms, "expires_at_ms")
    eligibility = pre_analysis_eligible(
        metadata,
        registry,
        work_observations,
        evidence_cutoff_ms=evidence_cutoff_ms,
    )
    if not eligibility.eligible:
        raise AuthorizationError(
            "ineligible_for_authorization",
            "pre_analysis_eligible is required before authorization",
        )
    return AnalysisAuthorization(
        batch_id=batch_id,
        report_id=report_id,
        arxiv_id=eligibility.identity.arxiv_id,
        version=eligibility.identity.version,
        analysis_profile=analysis_profile,
        resolution_fingerprint=eligibility.resolution_fingerprint,
        metadata_observation_fingerprint=(
            eligibility.metadata_observation_fingerprint
        ),
        registry_snapshot_id=eligibility.registry_snapshot_id,
        identity_rule_version=IDENTITY_RESOLUTION_RULE_VERSION,
        eligibility_rule_version=PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
        state=AUTHORIZATION_STATE_ACTIVE,
        expires_at_ms=expires_at_ms,
    )


def analysis_authorized(
    metadata: PaperMetadata,
    registry: RegistryBundle,
    work_observations: Sequence[WorkObservation],
    authorization: AnalysisAuthorization,
    *,
    analysis_profile: str,
    evidence_cutoff_ms: int | None = None,
    now_ms: int | None = None,
) -> bool:
    if not isinstance(authorization, AnalysisAuthorization):
        return False
    if not isinstance(analysis_profile, str) or not analysis_profile.strip():
        return False
    if not all(
        isinstance(value, str) and value.strip()
        for value in (
            authorization.batch_id,
            authorization.report_id,
            authorization.analysis_profile,
        )
    ):
        return False
    if authorization.state != AUTHORIZATION_STATE_ACTIVE:
        return False
    if authorization.expires_at_ms is not None:
        if now_ms is None or isinstance(now_ms, bool) or not isinstance(now_ms, int):
            return False
        if now_ms >= authorization.expires_at_ms:
            return False
    if (
        authorization.identity_rule_version
        != IDENTITY_RESOLUTION_RULE_VERSION
        or authorization.eligibility_rule_version
        != PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION
        or authorization.registry_snapshot_id != registry.snapshot_id
        or authorization.analysis_profile != analysis_profile
    ):
        return False
    try:
        view = _metadata_view(metadata)
    except IdentityContractError:
        return False
    if (
        authorization.arxiv_id != view.arxiv_id
        or authorization.version != view.version
    ):
        return False
    eligibility = pre_analysis_eligible(
        metadata,
        registry,
        work_observations,
        evidence_cutoff_ms=evidence_cutoff_ms,
    )
    if not eligibility.eligible:
        return False
    return (
        authorization.resolution_fingerprint
        == eligibility.resolution_fingerprint
        and authorization.metadata_observation_fingerprint
        == eligibility.metadata_observation_fingerprint
    )


def select_publication_winner(
    candidates: Sequence[AnalysisCandidate],
    *,
    current_profile: str,
    legacy_profiles: Sequence[str] = (),
) -> AnalysisCandidate | None:
    if not isinstance(current_profile, str) or not current_profile.strip():
        raise IdentityContractError(
            "invalid_profile", "current_profile must be a non-empty string"
        )
    legacy = tuple(str(profile) for profile in legacy_profiles)
    legacy_rank = {profile: index for index, profile in enumerate(legacy)}
    eligible_candidates = [
        candidate
        for candidate in candidates
        if candidate.analysis_profile == current_profile
        or candidate.analysis_profile in legacy_rank
    ]
    if not eligible_candidates:
        return None

    def sort_key(candidate: AnalysisCandidate) -> tuple[Any, ...]:
        is_current = candidate.analysis_profile == current_profile
        profile_rank = (
            0 if is_current else 1 + legacy_rank[candidate.analysis_profile]
        )
        return (
            0 if is_current else 1,
            -candidate.version if is_current else 0,
            0 if is_current else -candidate.version,
            profile_rank,
            -candidate.updated_at,
            candidate.analysis_profile,
        )

    return min(eligible_candidates, key=sort_key)


def _normalize_decisions(decisions: Sequence[str]) -> tuple[str, ...]:
    if isinstance(decisions, str):
        raise IdentityContractError(
            "invalid_decisions", "decisions must be a sequence"
        )
    normalized = tuple(
        dict.fromkeys(
            str(item).strip().upper() for item in decisions if str(item).strip()
        )
    )
    if not normalized or any(item not in PUBLICATION_DECISIONS for item in normalized):
        raise IdentityContractError(
            "invalid_decisions", "decisions must be a non-empty valid decision subset"
        )
    return normalized


def _curated_reasons(
    winner: AnalysisCandidate,
    metadata: PaperMetadata,
    registry: RegistryBundle,
    work_observations: Sequence[WorkObservation],
    decisions: tuple[str, ...],
    evidence_cutoff_ms: int | None,
) -> tuple[tuple[str, ...], PreAnalysisEligibility | None]:
    reasons: set[str] = set()
    if winner.decision not in decisions:
        reasons.add("decision_not_configured")
    if winner.decision != DECISION_INCLUDE:
        reasons.add("decision_not_include")
    try:
        view = _metadata_view(metadata)
        winner_base, winner_version = canonical_arxiv_identity(
            winner.arxiv_id, winner.version
        )
    except IdentityContractError:
        return ("invalid_winner_version",), None
    if view.arxiv_id != winner_base or view.version != winner_version:
        reasons.add("winner_version_mismatch")
        return tuple(sorted(reasons)), None
    eligibility = pre_analysis_eligible(
        metadata,
        registry,
        work_observations,
        evidence_cutoff_ms=evidence_cutoff_ms,
    )
    if not eligibility.eligible:
        if eligibility.reasons:
            reasons.update(eligibility.reasons)
        else:
            reasons.add("not_curated_publishable")
    return tuple(sorted(reasons)), eligibility


def curated_publishable(
    winner: AnalysisCandidate,
    metadata: PaperMetadata,
    registry: RegistryBundle,
    work_observations: Sequence[WorkObservation] = (),
    *,
    decisions: Sequence[str] = (DECISION_INCLUDE,),
    evidence_cutoff_ms: int | None = None,
) -> bool:
    normalized_decisions = _normalize_decisions(decisions)
    reasons, _ = _curated_reasons(
        winner,
        metadata,
        registry,
        work_observations,
        normalized_decisions,
        evidence_cutoff_ms,
    )
    return not reasons


def evaluate_curated_publication(
    candidates: Sequence[AnalysisCandidate],
    *,
    registry: RegistryBundle,
    metadata_by_version: Mapping[tuple[str, int], PaperMetadata],
    observations_by_version: Mapping[tuple[str, int], Sequence[WorkObservation]]
    | None = None,
    current_profile: str,
    legacy_profiles: Sequence[str] = (),
    decisions: Sequence[str] = (DECISION_INCLUDE,),
    evidence_cutoff_ms: int | None = None,
) -> CuratedPublicationResult:
    normalized_decisions = _normalize_decisions(decisions)
    winner = select_publication_winner(
        candidates,
        current_profile=current_profile,
        legacy_profiles=legacy_profiles,
    )
    if winner is None:
        return CuratedPublicationResult(
            publishable=False,
            reasons=("no_candidates",),
            winner=None,
            eligibility=None,
        )
    try:
        winner_base, winner_version = canonical_arxiv_identity(
            winner.arxiv_id, winner.version
        )
    except IdentityContractError:
        return CuratedPublicationResult(
            publishable=False,
            reasons=("invalid_winner_version",),
            winner=winner,
            eligibility=None,
        )
    key = (winner_base, winner_version)
    metadata = metadata_by_version.get(key)
    if metadata is None:
        metadata = metadata_by_version.get((winner.arxiv_id, winner.version))
    if metadata is None:
        return CuratedPublicationResult(
            publishable=False,
            reasons=("winner_evidence_missing",),
            winner=winner,
            eligibility=None,
        )
    observations: Sequence[WorkObservation] = ()
    if observations_by_version is not None:
        observations = observations_by_version.get(key, ())
        if not observations:
            observations = observations_by_version.get(
                (winner.arxiv_id, winner.version), ()
            )
    reasons, eligibility = _curated_reasons(
        winner,
        metadata,
        registry,
        observations,
        normalized_decisions,
        evidence_cutoff_ms,
    )
    return CuratedPublicationResult(
        publishable=not reasons,
        reasons=reasons,
        winner=winner,
        eligibility=eligibility,
    )
