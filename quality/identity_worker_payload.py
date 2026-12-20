"""Payload serialization helpers for the OpenAlex identity worker."""

from __future__ import annotations

from typing import Any, Mapping

from quality.identity_models import (
    IDENTITY_PROVENANCE_VERIFIED_EXACT,
    PROVIDER_OPENALEX,
    WorkAuthor,
    WorkInstitution,
    WorkObservation,
    canonical_arxiv_doi,
    normalize_doi,
)
from quality.openalex import (
    OPENALEX_STATUS_FOUND,
    OPENALEX_STATUS_MISMATCHED,
    OPENALEX_STATUS_MULTIPLE,
    OPENALEX_STATUS_NOT_FOUND,
    OPENALEX_STATUS_PARTIAL,
    classify_openalex_record_set,
    normalize_openalex_metadata_doi,
)


class IdentityWorkerError(ValueError):
    """Raised for invalid identity worker configuration or inputs."""


def _serialize_work_observation(
    observation: WorkObservation, *, expected_arxiv_id: str, expected_version: int
) -> dict[str, Any]:
    if not isinstance(observation, WorkObservation):
        raise IdentityWorkerError("invalid_observation")
    if observation.provider != PROVIDER_OPENALEX:
        raise IdentityWorkerError("invalid_observation_provider")
    if observation.arxiv_id != expected_arxiv_id or observation.version != expected_version:
        raise IdentityWorkerError("invalid_observation_envelope")
    authors = []
    for author in observation.authors:
        if not isinstance(author, WorkAuthor):
            raise IdentityWorkerError("invalid_observation_author")
        authors.append(
            {
                "name": author.name,
                "author_id": author.author_id,
                "collective": author.collective,
                "institutions": [
                    {
                        "openalex_id": institution.openalex_id,
                        "name": institution.name,
                    }
                    for institution in author.institutions
                ],
                "raw_affiliations": list(author.raw_affiliations),
            }
        )
    return {
        "provider": observation.provider,
        "work_id": observation.work_id,
        "arxiv_id": observation.arxiv_id,
        "version": observation.version,
        "title": observation.title,
        "authors": authors,
        "linked_dois": list(observation.linked_dois),
        "doi": observation.doi,
        "authors_truncated": observation.authors_truncated,
    }



def _validate_persisted_doi_fields(
    raw_linked: Any, raw_primary: Any
) -> tuple[tuple[str, ...], str | None]:
    if not isinstance(raw_linked, list) or any(
        not isinstance(value, str) for value in raw_linked
    ):
        raise IdentityWorkerError("invalid_observation_dois")
    validated: list[str] = []
    seen: set[str] = set()
    for value in raw_linked:
        normalized = normalize_doi(value)
        if not normalized or normalized != value:
            raise IdentityWorkerError("invalid_linked_doi")
        if value in seen:
            raise IdentityWorkerError("duplicate_linked_doi")
        seen.add(value)
        validated.append(value)
    if validated != sorted(validated):
        raise IdentityWorkerError("unsorted_linked_dois")
    if len(validated) > 2:
        raise IdentityWorkerError("too_many_linked_dois")
    if raw_primary is None:
        if validated:
            raise IdentityWorkerError("primary_doi_missing")
        primary = None
    else:
        if not isinstance(raw_primary, str):
            raise IdentityWorkerError("invalid_primary_doi")
        normalized_primary = normalize_doi(raw_primary)
        if not normalized_primary or normalized_primary != raw_primary:
            raise IdentityWorkerError("invalid_primary_doi")
        if raw_primary not in seen:
            raise IdentityWorkerError("primary_doi_not_linked")
        primary = raw_primary
    if len(validated) == 2 and not any(
        value.startswith("10.48550/arxiv.") for value in validated
    ):
        raise IdentityWorkerError("conflicting_doi")
    return tuple(validated), primary


def _observation_partial_reasons(observation: WorkObservation) -> tuple[str, ...]:
    reasons: set[str] = set()
    if not observation.title.strip():
        reasons.add("work_title_missing")
    if not observation.authors:
        reasons.add("work_authors_missing")
    if any(not author.name.strip() for author in observation.authors):
        reasons.add("work_author_name_missing")
    if observation.authors_truncated:
        reasons.add("work_authors_truncated")
    if not observation.linked_dois:
        reasons.add("work_doi_missing")
    return tuple(sorted(reasons))


def _deserialize_work_observations(
    payload: Mapping[str, Any],
    *,
    row_id: int,
    row_observed_at: int,
    row_fetch_token: int,
    row_source_version: str,
    row_provenance: str,
    expected_arxiv_id: str,
    expected_version: int,
) -> tuple[WorkObservation, ...]:
    if row_provenance != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        raise IdentityWorkerError("observation_not_verified_exact")
    payload_version = payload.get("payload_version")
    if (
        isinstance(payload_version, bool)
        or not isinstance(payload_version, int)
        or payload_version != 1
    ):
        raise IdentityWorkerError("unsupported_payload_version")
    if payload.get("provider") != PROVIDER_OPENALEX:
        raise IdentityWorkerError("invalid_payload_provider")
    requested_arxiv = payload.get("requested_arxiv_id")
    if not isinstance(requested_arxiv, str) or requested_arxiv != expected_arxiv_id:
        raise IdentityWorkerError("payload_arxiv_mismatch")
    requested_version = payload.get("requested_version")
    if (
        isinstance(requested_version, bool)
        or not isinstance(requested_version, int)
        or requested_version != expected_version
    ):
        raise IdentityWorkerError("payload_version_mismatch")
    expected_requested_doi = canonical_arxiv_doi(expected_arxiv_id)
    if payload.get("requested_doi") != expected_requested_doi:
        raise IdentityWorkerError("payload_request_doi_mismatch")
    outcome_status = payload.get("outcome_status")
    if not isinstance(outcome_status, str) or outcome_status not in (
        OPENALEX_STATUS_FOUND,
        OPENALEX_STATUS_PARTIAL,
        OPENALEX_STATUS_MISMATCHED,
        OPENALEX_STATUS_MULTIPLE,
        OPENALEX_STATUS_NOT_FOUND,
    ):
        raise IdentityWorkerError("invalid_payload_outcome_status")
    outcome_reason = payload.get("outcome_reason")
    if outcome_reason is not None and (
        not isinstance(outcome_reason, str) or not outcome_reason.strip()
    ):
        raise IdentityWorkerError("invalid_payload_outcome_reason")
    metadata_doi = payload.get("metadata_doi")
    try:
        normalize_openalex_metadata_doi(metadata_doi)
    except ValueError as exc:
        raise IdentityWorkerError("invalid_payload_metadata_doi") from exc
    raw_observations = payload.get("observations")
    if not isinstance(raw_observations, list):
        raise IdentityWorkerError("invalid_payload_observations")
    result: list[WorkObservation] = []
    for index, item in enumerate(raw_observations):
        if not isinstance(item, Mapping):
            raise IdentityWorkerError("invalid_observation_entry")
        if item.get("provider") != PROVIDER_OPENALEX:
            raise IdentityWorkerError("invalid_observation_provider")
        item_arxiv = item.get("arxiv_id")
        item_version = item.get("version")
        if (
            not isinstance(item_arxiv, str)
            or item_arxiv != expected_arxiv_id
            or isinstance(item_version, bool)
            or not isinstance(item_version, int)
            or item_version != expected_version
        ):
            raise IdentityWorkerError("invalid_observation_envelope")
        raw_authors = item.get("authors")
        if not isinstance(raw_authors, list):
            raise IdentityWorkerError("invalid_observation_authors")
        authors: list[WorkAuthor] = []
        for author in raw_authors:
            if not isinstance(author, Mapping):
                raise IdentityWorkerError("invalid_observation_author")
            name = author.get("name")
            author_id = author.get("author_id")
            collective = author.get("collective")
            if (
                not isinstance(name, str)
                or (author_id is not None and not isinstance(author_id, str))
                or not isinstance(collective, bool)
            ):
                raise IdentityWorkerError("invalid_observation_author")
            raw_institutions = author.get("institutions")
            if not isinstance(raw_institutions, list):
                raise IdentityWorkerError("invalid_observation_institution")
            institutions: list[WorkInstitution] = []
            for institution in raw_institutions:
                if not isinstance(institution, Mapping):
                    raise IdentityWorkerError("invalid_observation_institution")
                inst_id = institution.get("openalex_id")
                inst_name = institution.get("name")
                if (
                    (inst_id is not None and not isinstance(inst_id, str))
                    or not isinstance(inst_name, str)
                ):
                    raise IdentityWorkerError("invalid_observation_institution")
                institutions.append(
                    WorkInstitution(openalex_id=inst_id, name=inst_name)
                )
            raw_affiliations = author.get("raw_affiliations")
            if not isinstance(raw_affiliations, list) or any(
                not isinstance(value, str) for value in raw_affiliations
            ):
                raise IdentityWorkerError("invalid_observation_affiliations")
            authors.append(
                WorkAuthor(
                    name=name,
                    author_id=author_id,
                    institutions=tuple(institutions),
                    raw_affiliations=tuple(raw_affiliations),
                    collective=collective,
                )
            )
        title = item.get("title")
        work_id = item.get("work_id")
        doi = item.get("doi")
        truncated = item.get("authors_truncated")
        if (
            not isinstance(title, str)
            or not isinstance(work_id, str)
            or not work_id.strip()
            or not isinstance(truncated, bool)
        ):
            raise IdentityWorkerError("invalid_observation_fields")
        validated_linked, validated_primary = _validate_persisted_doi_fields(
            item.get("linked_dois"), doi
        )
        result.append(
            WorkObservation(
                provider=PROVIDER_OPENALEX,
                work_id=work_id,
                arxiv_id=expected_arxiv_id,
                version=expected_version,
                title=title,
                authors=tuple(authors),
                linked_dois=validated_linked,
                doi=validated_primary,
                authors_truncated=truncated,
                observed_at=row_observed_at,
                observation_id=f"{row_id}:{index}",
                fetch_token=row_fetch_token,
                revision=row_fetch_token,
                source_version=row_source_version,
                identity_provenance=IDENTITY_PROVENANCE_VERIFIED_EXACT,
            )
        )
    if outcome_status == OPENALEX_STATUS_NOT_FOUND:
        if result:
            raise IdentityWorkerError("contradictory_not_found_observations")
        if outcome_reason not in ("not_found", "no_matching_work"):
            raise IdentityWorkerError("contradictory_outcome_reason")
        return ()
    if outcome_status == OPENALEX_STATUS_PARTIAL and outcome_reason == "incomplete_results":
        if result:
            raise IdentityWorkerError("contradictory_partial_observations")
        return ()
    if outcome_status == OPENALEX_STATUS_MISMATCHED and not result:
        if outcome_reason != "requested_doi_not_linked":
            raise IdentityWorkerError("contradictory_outcome_reason")
        return ()
    if not result:
        raise IdentityWorkerError("contradictory_empty_observations")
    try:
        classification = classify_openalex_record_set(
            [
                (observation.linked_dois, _observation_partial_reasons(observation))
                for observation in result
            ],
            requested_arxiv_id=expected_arxiv_id,
            metadata_doi=metadata_doi,
        )
    except ValueError as exc:
        raise IdentityWorkerError("invalid_payload_metadata_doi") from exc
    if (
        not classification.include_observations
        or classification.status != outcome_status
        or classification.reason != outcome_reason
    ):
        raise IdentityWorkerError("contradictory_payload_outcome")
    return tuple(result)




__all__ = [
    "IdentityWorkerError",
    "_deserialize_work_observations",
    "_serialize_work_observation",
]
