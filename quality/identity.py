"""Pure paper identity resolution, screening predicates, and publication selection.

This module contains no database, network, or model calls.  Raw provider Work
observations are kept separate from the reviewed registry snapshot; derived
identity resolutions and eligibility predicates are deterministic functions of
pinned inputs and emit canonical fingerprints.
"""

from __future__ import annotations

import json
import re
from typing import Any, Mapping, Sequence

from quality.identity_models import (
    AUTHORIZATION_STATE_ACTIVE,
    AMBIGUITY_NONE,
    AMBIGUITY_UNRESOLVED,
    CONFIDENCE_HIGH,
    CONFIDENCE_LOW,
    CONFIDENCE_NONE,
    DECISION_INCLUDE,
    ENDORSEMENT_LAB,
    ENDORSEMENT_ORGANIZATION,
    ENDORSEMENT_PROJECT_CONTRIBUTOR,
    ENDORSEMENT_TIER_A_AUTHOR,
    ENDORSEMENT_UNIVERSITY,
    IDENTITY_PROVENANCE_VERIFIED_EXACT,
    IDENTITY_RESOLUTION_RULE_VERSION,
    IDENTITY_STATUS_CONFLICT,
    IDENTITY_STATUS_UNVERIFIED,
    IDENTITY_STATUS_VERIFIED,
    PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION,
    PROVIDER_OPENALEX,
    PROVIDER_SEMANTIC_SCHOLAR,
    PUBLICATION_DECISIONS,
    QUALIFYING_ENDORSEMENTS,
    RECALL_AUTHOR_ALIAS,
    RECALL_AUTHOR_AMBIGUOUS,
    RECALL_DECLARED_REPOSITORY_URL,
    RECALL_PROJECT_KEYWORD,
    SUPPLEMENTAL_CONFLICT,
    SUPPLEMENTAL_CONSISTENT,
    SUPPLEMENTAL_IGNORED_UNVERIFIED,
    SUPPLEMENTAL_INCOMPLETE,
    SUPPLEMENTAL_NOT_PROVIDED,
    TITLE_MATCH_EXACT,
    AnalysisAuthorization,
    AnalysisCandidate,
    AuthorizationError,
    CuratedPublicationResult,
    IdentityContractError,
    IdentityResolution,
    MatchedAuthor,
    MatchedLab,
    MatchedOrganization,
    MatchedProject,
    PaperMetadata,
    PreAnalysisEligibility,
    RecallDecision,
    WorkAuthor,
    WorkInstitution,
    WorkObservation,
    _MetadataView,
    _hash_canonical,
    _metadata_view,
    _require_optional_int,
    _work_observation_payload,
    canonical_arxiv_doi,
    canonical_arxiv_identity,
    metadata_observation_fingerprint,
    normalize_doi,
    normalize_identity_text,
    work_observation_payload_hash,
)
from quality.models import ARXIV_SOURCE
from quality.outcomes import parse_github_declarations
from quality.registry import (
    ALIAS_STATUS_AMBIGUOUS,
    ALIAS_STATUS_RESOLVED,
    KIND_AUTHORS,
    KIND_LABS,
    KIND_ORGANIZATIONS,
    RegistryBundle,
    normalize_registry_alias,
)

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
    if evidence_cutoff_ms is None:
        return True
    if observation.observed_at is None:
        return False
    return observation.observed_at <= evidence_cutoff_ms


def _observation_id_traceable(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    return isinstance(value, int) and not isinstance(value, bool)


def _work_observation_traceable(observation: WorkObservation) -> bool:
    if not _observation_id_traceable(observation.observation_id):
        return False
    if observation.fetch_token is None:
        return False
    if not isinstance(observation.source_version, str) or not observation.source_version.strip():
        return False
    return True


def _work_envelope(observation: WorkObservation) -> tuple[str | None, int | None, str]:
    if observation.arxiv_id is None or observation.version is None:
        if observation.arxiv_id is None and observation.version is None:
            return None, None, "missing"
        return None, None, "missing"
    try:
        base, version = canonical_arxiv_identity(
            observation.arxiv_id, observation.version
        )
    except IdentityContractError:
        return None, None, "invalid"
    return base, version, "ok"


def _work_dois(observation: WorkObservation) -> set[str]:
    payload = _work_observation_payload(observation)
    return set(payload["linked_dois"])


def _github_repository_keys(text: str) -> set[str]:
    if not isinstance(text, str) or not text:
        return set()
    return {repository.key for repository in parse_github_declarations(text)}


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
        metadata_name_missing = any(
            not normalize_identity_text(author) for author in view.authors
        )
        if metadata_name_missing:
            reasons.add("metadata_author_name_missing")
        name_missing = any(
            not isinstance(author, WorkAuthor)
            or not isinstance(author.name, str)
            or not author.name.strip()
            or not normalize_identity_text(author.name)
            for author in authors
        )
        if observation.authors_truncated:
            if len(authors) > len(view.authors):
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
                work_name = normalize_identity_text(author.name)
                metadata_name = normalize_identity_text(view.authors[position])
                if work_name and metadata_name and work_name != metadata_name:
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
                work_name = normalize_identity_text(author.name)
                metadata_name = normalize_identity_text(view.authors[position])
                if not work_name or not metadata_name:
                    continue
                if work_name != metadata_name:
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
    set[str],
]:
    organizations: list[MatchedOrganization] = []
    labs: list[MatchedLab] = []
    conflicts: set[str] = set()
    notes: set[str] = set()
    unresolved: set[str] = set()
    institution_org_ids: set[str] = set()
    raw_org_ids: set[str] = set()

    for institution in tuple(work_author.institutions):
        if not isinstance(institution, WorkInstitution):
            raise IdentityContractError(
                "invalid_observation", "institution must be WorkInstitution"
            )
        normalized_name = normalize_registry_alias(institution.name)
        resolved_org = False
        resolved_lab = False
        ambiguous_org = False
        ambiguous_lab = False
        if institution.openalex_id:
            organization = registry.get_organization(institution.openalex_id)
            if organization is None:
                notes.add("organization_not_in_registry")
                unresolved.add(f"organization:{institution.openalex_id}")
            else:
                if normalized_name and normalized_name not in organization.aliases:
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
                resolved_org = True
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
                    resolved_org = True
            elif organization_resolution.status == ALIAS_STATUS_AMBIGUOUS:
                notes.add("ambiguous_organization_alias")
                unresolved.add(f"ambiguous_organization_alias:{normalized_name}")
                ambiguous_org = True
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
                    institution_org_ids.add(lab.organization_id)
                    resolved_lab = True
            elif lab_resolution.status == ALIAS_STATUS_AMBIGUOUS:
                notes.add("ambiguous_lab_alias")
                unresolved.add(f"ambiguous_lab_alias:{normalized_name}")
                ambiguous_lab = True
        if (
            not institution.openalex_id
            and normalized_name
            and not resolved_org
            and not resolved_lab
            and not ambiguous_org
            and not ambiguous_lab
        ):
            unresolved.add(f"affiliation:{normalized_name}")

    for raw_affiliation in tuple(work_author.raw_affiliations):
        if not isinstance(raw_affiliation, str) or not raw_affiliation.strip():
            continue
        normalized_raw = normalize_registry_alias(raw_affiliation)
        resolved_org = False
        resolved_lab = False
        ambiguous_org = False
        ambiguous_lab = False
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
                resolved_org = True
        elif organization_resolution.status == ALIAS_STATUS_AMBIGUOUS:
            notes.add("ambiguous_organization_alias")
            unresolved.add(f"ambiguous_organization_alias:{normalized_raw}")
            ambiguous_org = True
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
                raw_org_ids.add(lab.organization_id)
                resolved_lab = True
        elif lab_resolution.status == ALIAS_STATUS_AMBIGUOUS:
            notes.add("ambiguous_lab_alias")
            unresolved.add(f"ambiguous_lab_alias:{normalized_raw}")
            ambiguous_lab = True
        if (
            normalized_raw
            and not resolved_org
            and not resolved_lab
            and not ambiguous_org
            and not ambiguous_lab
        ):
            unresolved.add(f"affiliation:{normalized_raw}")

    if (
        institution_org_ids
        and raw_org_ids
        and institution_org_ids.isdisjoint(raw_org_ids)
    ):
        conflicts.add("affiliation_conflict")
    return organizations, labs, conflicts, notes, unresolved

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
    relied_org_ids_by_position: Mapping[int, set[str]],
    relied_lab_ids_by_position: Mapping[int, set[str]],
) -> tuple[str, set[str], set[str], set[str]]:
    if not supplemental_observations:
        return SUPPLEMENTAL_NOT_PROVIDED, set(), set(), set()
    provenance_exact = [
        observation
        for observation in supplemental_observations
        if observation.identity_provenance == IDENTITY_PROVENANCE_VERIFIED_EXACT
    ]
    if not provenance_exact:
        return (
            SUPPLEMENTAL_IGNORED_UNVERIFIED,
            set(),
            {"supplemental_not_verified_exact"},
            set(),
        )
    conflicts: set[str] = set()
    notes: set[str] = set()
    unresolved_entities: set[str] = set()
    exact: list[WorkObservation] = []
    for observation in provenance_exact:
        if not _work_observation_traceable(observation):
            notes.add("supplemental_identity_missing")
            continue
        env_base, env_version, env_status = _work_envelope(observation)
        if env_status != "ok" or env_base != view.arxiv_id or env_version != view.version:
            notes.add(
                "supplemental_envelope_mismatch"
                if env_status == "ok"
                else f"supplemental_envelope_{env_status}"
            )
            continue
        exact.append(observation)
    if not exact:
        return SUPPLEMENTAL_INCOMPLETE, set(), notes, unresolved_entities
    meta_title = normalize_identity_text(view.title)
    for observation in exact:
        title = normalize_identity_text(observation.title)
        if title:
            if meta_title and title != meta_title:
                conflicts.add("supplemental_title_conflict")
        else:
            notes.add("supplemental_title_missing")
        authors = tuple(observation.authors)
        if not authors:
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
            if observation.authors_truncated:
                notes.add("supplemental_authors_truncated")
            for position, author in enumerate(authors):
                orgs, labs, aff_conflicts, _, aff_unresolved = _match_affiliations(
                    author, registry, position
                )
                supplemental_org_ids = {match.openalex_id for match in orgs}
                supplemental_org_ids.update(
                    match.organization_id for match in labs
                )
                supplemental_lab_ids = {match.lab_id for match in labs}
                primary_orgs = relied_org_ids_by_position.get(position, set())
                primary_labs = relied_lab_ids_by_position.get(position, set())
                affiliation_relied = bool(primary_orgs or primary_labs)
                if (
                    primary_orgs
                    and supplemental_org_ids
                    and supplemental_org_ids.isdisjoint(primary_orgs)
                ):
                    conflicts.add("supplemental_affiliation_conflict")
                if (
                    primary_labs
                    and supplemental_lab_ids
                    and supplemental_lab_ids.isdisjoint(primary_labs)
                ):
                    conflicts.add("supplemental_lab_conflict")
                if aff_conflicts and affiliation_relied:
                    conflicts.add("supplemental_affiliation_conflict")
                if aff_unresolved:
                    notes.add("supplemental_affiliation_unresolved")
                    unresolved_entities.update(
                        f"supplemental:{item}" for item in aff_unresolved
                    )
    if conflicts:
        return SUPPLEMENTAL_CONFLICT, conflicts, notes, unresolved_entities
    if notes:
        return SUPPLEMENTAL_INCOMPLETE, set(), notes, unresolved_entities
    return SUPPLEMENTAL_CONSISTENT, set(), notes, unresolved_entities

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

    if view.source != ARXIV_SOURCE:
        return empty(
            IDENTITY_STATUS_UNVERIFIED,
            reasons=("metadata_source_not_arxiv",),
        )
    if view.identity_provenance != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        return empty(
            IDENTITY_STATUS_UNVERIFIED,
            reasons=("metadata_not_verified_exact",),
        )
    if (
        not _observation_id_traceable(view.observation_id)
        or view.fetch_token is None
        or not view.source.strip()
        or not view.source_version.strip()
    ):
        return empty(
            IDENTITY_STATUS_UNVERIFIED,
            reasons=("metadata_observation_identity_missing",),
        )
    if cutoff is not None:
        if view.observed_at is None:
            return empty(
                IDENTITY_STATUS_UNVERIFIED,
                reasons=("metadata_observation_undated",),
            )
        if view.observed_at > cutoff:
            return empty(
                IDENTITY_STATUS_UNVERIFIED,
                reasons=("metadata_observation_after_cutoff",),
            )

    included = [
        observation
        for observation in observations
        if _observation_included(observation, cutoff)
    ]
    primary_original = [
        observation
        for observation in observations
        if observation.provider == PROVIDER_OPENALEX
    ]
    supplemental_all = [
        observation
        for observation in included
        if observation.provider == PROVIDER_SEMANTIC_SCHOLAR
    ]
    primary_included = [
        observation
        for observation in included
        if observation.provider == PROVIDER_OPENALEX
    ]
    primary_usable: list[WorkObservation] = []
    unusable_reasons: set[str] = set()
    for observation in primary_included:
        if observation.identity_provenance != IDENTITY_PROVENANCE_VERIFIED_EXACT:
            unusable_reasons.add("work_observation_not_verified_exact")
            continue
        if not _work_observation_traceable(observation):
            unusable_reasons.add("work_observation_identity_missing")
            continue
        env_base, env_version, env_status = _work_envelope(observation)
        if env_status == "missing":
            unusable_reasons.add("work_envelope_missing")
            continue
        if env_status == "invalid":
            unusable_reasons.add("work_envelope_invalid")
            continue
        if env_base != view.arxiv_id or env_version != view.version:
            return empty(
                IDENTITY_STATUS_CONFLICT,
                conflicts=("work_envelope_mismatch",),
            )
        primary_usable.append(observation)
    if not primary_usable:
        excluded_reasons: set[str] = set()
        if cutoff is not None:
            for observation in primary_original:
                if observation.observed_at is None:
                    excluded_reasons.add("work_observation_undated")
                elif observation.observed_at > cutoff:
                    excluded_reasons.add("work_observation_after_cutoff")
        reasons = unusable_reasons | excluded_reasons
        if reasons:
            return empty(
                IDENTITY_STATUS_UNVERIFIED,
                reasons=tuple(reasons),
            )
        return empty(
            IDENTITY_STATUS_UNVERIFIED,
            reasons=("work_not_found",),
        )

    arxiv_doi = canonical_arxiv_doi(view.arxiv_id)
    if view.doi_normalized.startswith("10.48550/arxiv.") and view.doi_normalized != arxiv_doi:
        return empty(
            IDENTITY_STATUS_CONFLICT,
            conflicts=("arxiv_doi_conflict",),
        )
    linked: list[tuple[WorkObservation, str]] = []
    mismatched: list[WorkObservation] = []
    missing_doi: list[WorkObservation] = []
    conflicting_arxiv: list[WorkObservation] = []
    for observation in primary_usable:
        dois = _work_dois(observation)
        if not dois:
            missing_doi.append(observation)
            continue
        work_arxiv_dois = {doi for doi in dois if doi.startswith("10.48550/arxiv.")}
        if work_arxiv_dois and work_arxiv_dois != {arxiv_doi}:
            conflicting_arxiv.append(observation)
            continue
        if arxiv_doi in dois:
            linked.append((observation, "openalex_work_doi_authorships"))
        elif view.doi_normalized and view.doi_normalized in dois:
            linked.append(
                (observation, "openalex_work_journal_doi_alias_authorships")
            )
        else:
            mismatched.append(observation)
    if conflicting_arxiv:
        return empty(
            IDENTITY_STATUS_CONFLICT,
            conflicts=("arxiv_doi_conflict",),
        )
    if mismatched:
        return empty(
            IDENTITY_STATUS_CONFLICT,
            conflicts=("doi_mismatch",),
        )
    if linked and missing_doi:
        return empty(
            IDENTITY_STATUS_CONFLICT,
            conflicts=("unlinked_work_conflict",),
        )
    if not linked:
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
            def _exact_tiebreak(entry: tuple[Any, ...]) -> tuple[Any, ...]:
                observation = entry[0]
                return (
                    observation.work_id,
                    observation.title,
                    observation.doi or "",
                    tuple(observation.linked_dois),
                    tuple(
                        (
                            author.name,
                            author.author_id or "",
                            author.collective,
                            tuple(
                                (inst.openalex_id or "", inst.name)
                                for inst in author.institutions
                            ),
                            tuple(author.raw_affiliations),
                        )
                        for author in observation.authors
                    ),
                    observation.authors_truncated,
                    observation.provider,
                    observation.source_version,
                    entry[1],
                )

            exact_entries.sort(key=_exact_tiebreak)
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
    relied_org_ids_by_position: dict[int, set[str]] = {}
    relied_lab_ids_by_position: dict[int, set[str]] = {}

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
        organizations, labs, affiliation_conflicts, affiliation_notes, affiliation_unresolved = (
            _match_affiliations(work_author, registry, position)
        )
        matched_organizations.extend(organizations)
        matched_labs.extend(labs)
        conflicts.update(affiliation_conflicts)
        reasons.update(affiliation_notes)
        unresolved_entities.update(affiliation_unresolved)
        if organizations:
            relied_positions.add(position)
        if labs:
            relied_positions.add(position)
        for organization in organizations:
            if organization.organization_type == "university":
                endorsements.add(ENDORSEMENT_UNIVERSITY)
            else:
                endorsements.add(ENDORSEMENT_ORGANIZATION)
            relied_org_ids.add(organization.openalex_id)
            relied_org_ids_by_position.setdefault(position, set()).add(
                organization.openalex_id
            )
        for lab in labs:
            endorsements.add(ENDORSEMENT_LAB)
            relied_lab_ids.add(lab.lab_id)
            relied_org_ids.add(lab.organization_id)
            relied_lab_ids_by_position.setdefault(position, set()).add(lab.lab_id)
            relied_org_ids_by_position.setdefault(position, set()).add(
                lab.organization_id
            )

    (
        supplemental_status,
        supplemental_conflicts,
        supplemental_notes,
        supplemental_unresolved,
    ) = _supplemental_check(
        view,
        registry,
        supplemental_all,
        relied_on_positions=relied_positions,
        relied_org_ids_by_position=relied_org_ids_by_position,
        relied_lab_ids_by_position=relied_lab_ids_by_position,
    )
    conflicts.update(supplemental_conflicts)
    reasons.update(supplemental_notes)
    unresolved_entities.update(supplemental_unresolved)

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


def _sequence_values(value: Any) -> tuple[Any, ...]:
    if isinstance(value, (str, bytes, bytearray)) or not isinstance(
        value, (tuple, list)
    ):
        return ()
    return tuple(value)


def _sequence_contains_id(value: Any, item: Any) -> bool:
    if not isinstance(item, str) or not item:
        return False
    if isinstance(value, (str, bytes, bytearray)) or not isinstance(
        value, (tuple, list, set, frozenset)
    ):
        return False
    return item in value


def _endorsement_problem_reasons(
    resolution: IdentityResolution,
) -> tuple[str, ...]:
    endorsements = resolution.endorsements
    if isinstance(endorsements, (str, bytes, bytearray)) or not isinstance(
        endorsements, (tuple, list)
    ):
        return ("invalid_endorsement",)
    if not endorsements:
        return ()
    matched_authors = _sequence_values(resolution.matched_authors)
    matched_organizations = _sequence_values(resolution.matched_organizations)
    matched_labs = _sequence_values(resolution.matched_labs)
    matched_projects = _sequence_values(resolution.matched_projects)
    relied_authors = resolution.relied_on_author_ids
    relied_orgs = resolution.relied_on_organization_ids
    relied_labs = resolution.relied_on_lab_ids
    relied_projects = resolution.relied_on_project_ids
    problems: set[str] = set()
    for token in endorsements:
        if not isinstance(token, str) or token not in QUALIFYING_ENDORSEMENTS:
            problems.add("invalid_endorsement")
            continue
        supported = False
        if token == ENDORSEMENT_TIER_A_AUTHOR:
            supported = any(
                isinstance(author, MatchedAuthor)
                and author.tier == "A"
                and author.qualifying is True
                and _sequence_contains_id(relied_authors, author.author_id)
                for author in matched_authors
            )
        elif token == ENDORSEMENT_ORGANIZATION:
            supported = any(
                isinstance(org, MatchedOrganization)
                and isinstance(org.organization_type, str)
                and bool(org.organization_type.strip())
                and org.organization_type != "university"
                and _sequence_contains_id(relied_orgs, org.openalex_id)
                for org in matched_organizations
            )
        elif token == ENDORSEMENT_UNIVERSITY:
            supported = any(
                isinstance(org, MatchedOrganization)
                and org.organization_type == "university"
                and _sequence_contains_id(relied_orgs, org.openalex_id)
                for org in matched_organizations
            )
        elif token == ENDORSEMENT_LAB:
            supported = any(
                isinstance(lab, MatchedLab)
                and _sequence_contains_id(relied_labs, lab.lab_id)
                and _sequence_contains_id(relied_orgs, lab.organization_id)
                for lab in matched_labs
            )
        elif token == ENDORSEMENT_PROJECT_CONTRIBUTOR:
            for project in matched_projects:
                if (
                    not isinstance(project, MatchedProject)
                    or project.verified is not True
                    or project.basis != "core_contributor"
                    or not _sequence_contains_id(relied_projects, project.project_id)
                    or not _sequence_contains_id(relied_authors, project.author_id)
                ):
                    continue
                if any(
                    isinstance(author, MatchedAuthor)
                    and author.author_id == project.author_id
                    and author.qualifying is True
                    and project.project_id in _sequence_values(author.project_ids)
                    for author in matched_authors
                ):
                    supported = True
                    break
        if not supported:
            problems.add("unqualified_endorsement")
    return tuple(sorted(problems))


def _pre_analysis_eligibility_outcome(
    resolution: IdentityResolution, *, identity_provenance: str
) -> tuple[bool, tuple[str, ...]]:
    reasons: set[str] = set()
    endorsement_problems = _endorsement_problem_reasons(resolution)
    if identity_provenance != IDENTITY_PROVENANCE_VERIFIED_EXACT:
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
    elif endorsement_problems:
        reasons.update(endorsement_problems)
    if resolution.conflicts:
        reasons.update(resolution.conflicts)
    eligible = (
        not reasons
        and identity_provenance == IDENTITY_PROVENANCE_VERIFIED_EXACT
        and resolution.identity_status == IDENTITY_STATUS_VERIFIED
        and bool(resolution.endorsements)
        and not endorsement_problems
    )
    return eligible, tuple(sorted(reasons))


def pre_analysis_endorsement_problems(
    eligibility: PreAnalysisEligibility,
) -> tuple[str, ...]:
    """Return invalid or unsupported endorsement claims for a resolution."""
    if not isinstance(eligibility, PreAnalysisEligibility) or not isinstance(
        eligibility.identity, IdentityResolution
    ):
        raise IdentityContractError(
            "invalid_eligibility", "eligibility must be a PreAnalysisEligibility"
        )
    return _endorsement_problem_reasons(eligibility.identity)


def pre_analysis_eligibility_invariants(
    eligibility: PreAnalysisEligibility,
) -> tuple[bool, tuple[str, ...]]:
    """Return the pure eligible flag and reasons implied by a stored resolution."""
    if not isinstance(eligibility, PreAnalysisEligibility) or not isinstance(
        eligibility.identity, IdentityResolution
    ):
        raise IdentityContractError(
            "invalid_eligibility", "eligibility must be a PreAnalysisEligibility"
        )
    return _pre_analysis_eligibility_outcome(
        eligibility.identity,
        identity_provenance=eligibility.identity.identity_provenance,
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
    eligible, reason_tuple = _pre_analysis_eligibility_outcome(
        resolution, identity_provenance=view.identity_provenance
    )
    return PreAnalysisEligibility(
        eligible=eligible,
        reasons=reason_tuple,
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


_FINGERPRINT_RE = re.compile(r"\Asha256:[0-9a-f]{64}\Z")


def _valid_authorization(authorization: Any) -> bool:
    if not isinstance(authorization, AnalysisAuthorization):
        return False
    for field in (
        "batch_id",
        "report_id",
        "analysis_profile",
        "identity_rule_version",
        "eligibility_rule_version",
        "state",
    ):
        value = getattr(authorization, field)
        if not isinstance(value, str) or not value.strip():
            return False
    if not isinstance(authorization.arxiv_id, str) or not authorization.arxiv_id.strip():
        return False
    if (
        isinstance(authorization.version, bool)
        or not isinstance(authorization.version, int)
        or authorization.version < 1
    ):
        return False
    try:
        base, version = canonical_arxiv_identity(
            authorization.arxiv_id, authorization.version
        )
    except IdentityContractError:
        return False
    if authorization.arxiv_id != base or authorization.version != version:
        return False
    for field in (
        "resolution_fingerprint",
        "metadata_observation_fingerprint",
        "registry_snapshot_id",
    ):
        value = getattr(authorization, field)
        if not isinstance(value, str) or not _FINGERPRINT_RE.match(value):
            return False
    if authorization.expires_at_ms is not None and (
        isinstance(authorization.expires_at_ms, bool)
        or not isinstance(authorization.expires_at_ms, int)
    ):
        return False
    return True


def _authorization_tuple(
    authorization: AnalysisAuthorization,
) -> tuple[Any, ...]:
    return (
        authorization.batch_id,
        authorization.report_id,
        authorization.arxiv_id,
        authorization.version,
        authorization.analysis_profile,
        authorization.resolution_fingerprint,
        authorization.metadata_observation_fingerprint,
        authorization.registry_snapshot_id,
        authorization.identity_rule_version,
        authorization.eligibility_rule_version,
        authorization.expires_at_ms,
        authorization.state,
    )


def analysis_authorized(
    metadata: PaperMetadata,
    registry: RegistryBundle,
    work_observations: Sequence[WorkObservation],
    authorization: AnalysisAuthorization,
    *,
    trusted_authorization: AnalysisAuthorization | None = None,
    analysis_profile: str,
    evidence_cutoff_ms: int | None = None,
    now_ms: int | None = None,
) -> bool:
    if not _valid_authorization(authorization):
        return False
    if not _valid_authorization(trusted_authorization):
        return False
    assert trusted_authorization is not None
    if not isinstance(analysis_profile, str) or not analysis_profile.strip():
        return False
    if _authorization_tuple(authorization) != _authorization_tuple(
        trusted_authorization
    ):
        return False
    if trusted_authorization.state != AUTHORIZATION_STATE_ACTIVE:
        return False
    if trusted_authorization.expires_at_ms is not None:
        if now_ms is None or isinstance(now_ms, bool) or not isinstance(now_ms, int):
            return False
        if now_ms >= trusted_authorization.expires_at_ms:
            return False
    if (
        trusted_authorization.identity_rule_version
        != IDENTITY_RESOLUTION_RULE_VERSION
        or trusted_authorization.eligibility_rule_version
        != PRE_ANALYSIS_ELIGIBILITY_RULE_VERSION
        or trusted_authorization.registry_snapshot_id != registry.snapshot_id
        or trusted_authorization.analysis_profile != analysis_profile
    ):
        return False
    try:
        view = _metadata_view(metadata)
    except IdentityContractError:
        return False
    if (
        trusted_authorization.arxiv_id != view.arxiv_id
        or trusted_authorization.version != view.version
    ):
        return False
    try:
        eligibility = pre_analysis_eligible(
            metadata,
            registry,
            work_observations,
            evidence_cutoff_ms=evidence_cutoff_ms,
        )
    except IdentityContractError:
        return False
    if not eligibility.eligible:
        return False
    return (
        trusted_authorization.resolution_fingerprint
        == eligibility.resolution_fingerprint
        and trusted_authorization.metadata_observation_fingerprint
        == eligibility.metadata_observation_fingerprint
    )

def _normalize_legacy_profiles(legacy_profiles: Sequence[str]) -> tuple[str, ...]:
    if isinstance(legacy_profiles, (str, bytes, bytearray)):
        raise IdentityContractError(
            "invalid_profile", "legacy_profiles must be a sequence"
        )
    try:
        raw_profiles = list(legacy_profiles)
    except TypeError as exc:
        raise IdentityContractError(
            "invalid_profile", "legacy_profiles must be a sequence"
        ) from exc
    normalized: list[str] = []
    for profile in raw_profiles:
        if not isinstance(profile, str) or not profile.strip():
            raise IdentityContractError(
                "invalid_profile", "legacy profile must be a non-empty string"
            )
        if profile not in normalized:
            normalized.append(profile)
    return tuple(normalized)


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
    legacy = _normalize_legacy_profiles(legacy_profiles)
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
    allowed_profiles: set[str],
) -> tuple[tuple[str, ...], PreAnalysisEligibility | None]:
    reasons: set[str] = set()
    if winner.analysis_profile not in allowed_profiles:
        reasons.add("profile_not_configured")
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
    current_profile: str = "current",
    legacy_profiles: Sequence[str] = (),
    evidence_cutoff_ms: int | None = None,
) -> bool:
    if not isinstance(current_profile, str) or not current_profile.strip():
        raise IdentityContractError(
            "invalid_profile", "current_profile must be a non-empty string"
        )
    normalized_decisions = _normalize_decisions(decisions)
    legacy = _normalize_legacy_profiles(legacy_profiles)
    allowed_profiles = {current_profile, *legacy}
    reasons, _ = _curated_reasons(
        winner,
        metadata,
        registry,
        work_observations,
        normalized_decisions,
        evidence_cutoff_ms,
        allowed_profiles,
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
    legacy = _normalize_legacy_profiles(legacy_profiles)
    winner = select_publication_winner(
        candidates,
        current_profile=current_profile,
        legacy_profiles=legacy,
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
    allowed_profiles = {current_profile, *legacy}
    reasons, eligibility = _curated_reasons(
        winner,
        metadata,
        registry,
        observations,
        normalized_decisions,
        evidence_cutoff_ms,
        allowed_profiles,
    )
    return CuratedPublicationResult(
        publishable=not reasons,
        reasons=reasons,
        winner=winner,
        eligibility=eligibility,
    )
