"""Payload serialization helpers for the OpenAlex identity worker."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Mapping

from quality.identity_models import (
    IDENTITY_PROVENANCE_VERIFIED_EXACT,
    PROVIDER_OPENALEX,
    PROVIDER_SEMANTIC_SCHOLAR,
    WorkAuthor,
    WorkInstitution,
    WorkObservation,
    canonical_arxiv_doi,
    normalize_doi,
)
from quality.semantic_scholar import (
    S2_STATUS_AMBIGUOUS,
    S2_STATUS_MISMATCHED,
    S2_STATUS_NOT_FOUND,
    S2_STATUS_VERIFIED,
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


def _serialize_semantic_scholar_observation(
    observation: WorkObservation, *, expected_arxiv_id: str, expected_version: int
) -> dict[str, Any]:
    if not isinstance(observation, WorkObservation):
        raise IdentityWorkerError("invalid_observation")
    if observation.provider != PROVIDER_SEMANTIC_SCHOLAR:
        raise IdentityWorkerError("invalid_observation_provider")
    if observation.arxiv_id != expected_arxiv_id or observation.version != expected_version:
        raise IdentityWorkerError("invalid_observation_envelope")
    authors = []
    for author in observation.authors:
        if not isinstance(author, WorkAuthor):
            raise IdentityWorkerError("invalid_observation_author")
        if not isinstance(author.name, str):
            raise IdentityWorkerError("invalid_observation_author")
        if author.author_id is not None and not isinstance(author.author_id, str):
            raise IdentityWorkerError("invalid_observation_author")
        if not isinstance(author.collective, bool):
            raise IdentityWorkerError("invalid_observation_author")
        if not isinstance(author.raw_affiliations, (list, tuple)) or any(
            not isinstance(value, str) for value in author.raw_affiliations
        ):
            raise IdentityWorkerError("invalid_observation_affiliations")
        institutions = []
        for institution in author.institutions:
            if not isinstance(institution, WorkInstitution):
                raise IdentityWorkerError("invalid_observation_institution")
            if institution.openalex_id is not None and not isinstance(
                institution.openalex_id, str
            ):
                raise IdentityWorkerError("invalid_observation_institution")
            if not isinstance(institution.name, str):
                raise IdentityWorkerError("invalid_observation_institution")
            institutions.append(
                {
                    "openalex_id": institution.openalex_id,
                    "name": institution.name,
                }
            )
        authors.append(
            {
                "name": author.name,
                "author_id": author.author_id,
                "collective": author.collective,
                "institutions": institutions,
                "raw_affiliations": list(author.raw_affiliations),
            }
        )
    if not isinstance(observation.linked_dois, (list, tuple)) or any(
        not isinstance(value, str) for value in observation.linked_dois
    ):
        raise IdentityWorkerError("invalid_observation_dois")
    if observation.doi is not None and not isinstance(observation.doi, str):
        raise IdentityWorkerError("invalid_observation_dois")
    if not isinstance(observation.title, str):
        raise IdentityWorkerError("invalid_observation_fields")
    if not isinstance(observation.work_id, str) or not observation.work_id.strip():
        raise IdentityWorkerError("invalid_observation_fields")
    if not isinstance(observation.authors_truncated, bool):
        raise IdentityWorkerError("invalid_observation_fields")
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


def _deserialize_semantic_scholar_observations(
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
    if not isinstance(payload, Mapping):
        raise IdentityWorkerError("invalid_payload")
    payload_version = payload.get("payload_version")
    if (
        isinstance(payload_version, bool)
        or not isinstance(payload_version, int)
        or payload_version != 1
    ):
        raise IdentityWorkerError("unsupported_payload_version")
    if payload.get("provider") != PROVIDER_SEMANTIC_SCHOLAR:
        raise IdentityWorkerError("invalid_payload_provider")
    metadata_fp = payload.get("metadata_observation_fingerprint")
    if not isinstance(metadata_fp, str) or not metadata_fp.strip():
        raise IdentityWorkerError("invalid_payload_metadata_fingerprint")
    metadata_id = payload.get("metadata_observation_id")
    if metadata_id is not None and (
        isinstance(metadata_id, bool)
        or not isinstance(metadata_id, (int, str))
        or (isinstance(metadata_id, str) and not metadata_id.strip())
    ):
        raise IdentityWorkerError("invalid_payload_metadata_id")
    if payload.get("requested_arxiv_id") != expected_arxiv_id:
        raise IdentityWorkerError("payload_arxiv_mismatch")
    requested_version = payload.get("requested_version")
    if (
        isinstance(requested_version, bool)
        or not isinstance(requested_version, int)
        or requested_version != expected_version
    ):
        raise IdentityWorkerError("payload_version_mismatch")
    outcome_status = payload.get("outcome_status")
    if outcome_status not in (
        S2_STATUS_VERIFIED,
        S2_STATUS_AMBIGUOUS,
        S2_STATUS_NOT_FOUND,
        S2_STATUS_MISMATCHED,
    ):
        raise IdentityWorkerError("invalid_payload_outcome_status")
    outcome_reason = payload.get("outcome_reason")
    if outcome_reason is not None and (
        not isinstance(outcome_reason, str) or not outcome_reason.strip()
    ):
        raise IdentityWorkerError("invalid_payload_outcome_reason")
    audit = payload.get("semantic_scholar")
    if not isinstance(audit, Mapping):
        raise IdentityWorkerError("invalid_semantic_scholar_audit")
    audit_status = audit.get("status")
    allowed_audit_status = {outcome_status}
    if outcome_status == S2_STATUS_MISMATCHED:
        allowed_audit_status.add("error")
    if audit_status not in allowed_audit_status:
        raise IdentityWorkerError("contradictory_audit_status")
    paper_id = audit.get("paper_id")
    if paper_id is not None and not isinstance(paper_id, str):
        raise IdentityWorkerError("invalid_semantic_scholar_audit")
    if outcome_status in (S2_STATUS_VERIFIED, S2_STATUS_AMBIGUOUS) and (
        not isinstance(paper_id, str) or not paper_id.strip()
    ):
        raise IdentityWorkerError("invalid_semantic_scholar_audit")
    if not isinstance(audit.get("author_ids"), list) or any(
        not isinstance(value, str) for value in audit.get("author_ids")
    ):
        raise IdentityWorkerError("invalid_semantic_scholar_audit")
    if not isinstance(audit.get("affiliations"), list) or any(
        not isinstance(value, str) for value in audit.get("affiliations")
    ):
        raise IdentityWorkerError("invalid_semantic_scholar_audit")
    for key in ("venue", "publication_venue"):
        if audit.get(key) is not None and not isinstance(audit.get(key), str):
            raise IdentityWorkerError("invalid_semantic_scholar_audit")
    attempts = audit.get("attempts")
    if (
        isinstance(attempts, bool)
        or not isinstance(attempts, int)
        or attempts < 0
    ):
        raise IdentityWorkerError("invalid_semantic_scholar_audit")
    observed_at_ms = audit.get("observed_at_ms")
    if (
        isinstance(observed_at_ms, bool)
        or not isinstance(observed_at_ms, int)
        or observed_at_ms < 0
    ):
        raise IdentityWorkerError("invalid_semantic_scholar_audit")
    raw_observations = payload.get("observations")
    if not isinstance(raw_observations, list):
        raise IdentityWorkerError("invalid_payload_observations")
    result: list[WorkObservation] = []
    for index, item in enumerate(raw_observations):
        if not isinstance(item, Mapping):
            raise IdentityWorkerError("invalid_observation_entry")
        if item.get("provider") != PROVIDER_SEMANTIC_SCHOLAR:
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
                or collective is not False
            ):
                raise IdentityWorkerError("invalid_observation_author")
            if isinstance(author_id, str) and not author_id.strip():
                raise IdentityWorkerError("invalid_observation_author")
            raw_institutions = author.get("institutions")
            if not isinstance(raw_institutions, list) or raw_institutions:
                raise IdentityWorkerError("invalid_observation_institution")
            raw_affiliations = author.get("raw_affiliations")
            if not isinstance(raw_affiliations, list) or any(
                not isinstance(value, str) for value in raw_affiliations
            ):
                raise IdentityWorkerError("invalid_observation_affiliations")
            authors.append(
                WorkAuthor(
                    name=name,
                    author_id=author_id,
                    institutions=(),
                    raw_affiliations=tuple(raw_affiliations),
                    collective=False,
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
            or truncated is not False
        ):
            raise IdentityWorkerError("invalid_observation_fields")
        validated_linked, validated_primary = _validate_persisted_doi_fields(
            item.get("linked_dois"), doi
        )
        result.append(
            WorkObservation(
                provider=PROVIDER_SEMANTIC_SCHOLAR,
                work_id=work_id,
                arxiv_id=expected_arxiv_id,
                version=expected_version,
                title=title,
                authors=tuple(authors),
                linked_dois=validated_linked,
                doi=validated_primary,
                authors_truncated=False,
                observed_at=row_observed_at,
                observation_id=f"{row_id}:{index}",
                fetch_token=row_fetch_token,
                revision=row_fetch_token,
                source_version=row_source_version,
                identity_provenance=IDENTITY_PROVENANCE_VERIFIED_EXACT,
            )
        )
    if observed_at_ms != row_observed_at:
        raise IdentityWorkerError("observation_observed_at_mismatch")
    if outcome_status in (S2_STATUS_NOT_FOUND, S2_STATUS_MISMATCHED):
        if result:
            raise IdentityWorkerError("contradictory_not_found_observations")
        if audit.get("author_ids") != [] or audit.get("affiliations") != []:
            raise IdentityWorkerError("contradictory_semantic_scholar_audit")
        return ()
    if len(result) != 1:
        raise IdentityWorkerError("contradictory_observation_count")
    observation = result[0]
    if paper_id is None or observation.work_id != paper_id:
        raise IdentityWorkerError("contradictory_work_id")
    canonical_arxiv = canonical_arxiv_doi(expected_arxiv_id)
    arxiv_dois = {
        value
        for value in observation.linked_dois
        if value.startswith("10.48550/arxiv.")
    }
    if (
        canonical_arxiv not in observation.linked_dois
        or arxiv_dois != {canonical_arxiv}
    ):
        raise IdentityWorkerError("contradictory_arxiv_doi")
    seen_author_ids: set[str] = set()
    extracted_author_ids: list[str] = []
    extracted_affiliations: list[str] = []
    seen_affiliations: set[str] = set()
    ambiguous = not observation.authors
    for author in observation.authors:
        if not author.name.strip() or author.author_id is None:
            ambiguous = True
        if author.author_id is not None:
            if author.author_id in seen_author_ids:
                ambiguous = True
            seen_author_ids.add(author.author_id)
            extracted_author_ids.append(author.author_id)
        for affiliation in author.raw_affiliations:
            if affiliation not in seen_affiliations:
                seen_affiliations.add(affiliation)
                extracted_affiliations.append(affiliation)
    expected_status = S2_STATUS_AMBIGUOUS if ambiguous else S2_STATUS_VERIFIED
    if outcome_status != expected_status:
        raise IdentityWorkerError("contradictory_outcome_status")
    if (
        audit.get("author_ids") != extracted_author_ids
        or audit.get("affiliations") != extracted_affiliations
    ):
        raise IdentityWorkerError("contradictory_semantic_scholar_audit")
    return tuple(result)


def _resolution_evidence_fingerprint(
    eligibility: Any,
    metadata_fingerprint: str,
    observed_at: int,
    *,
    latest_resolution_id: int | None = None,
) -> str:
    payload = {
        "resolution_fingerprint": eligibility.resolution_fingerprint,
        "metadata_observation_fingerprint": metadata_fingerprint,
        "observed_at": observed_at,
    }
    if latest_resolution_id is not None:
        payload["latest_resolution_id"] = int(latest_resolution_id)
    raw = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(raw).hexdigest()


__all__ = [
    "IdentityWorkerError",
    "_deserialize_work_observations",
    "_serialize_work_observation",
    "_deserialize_semantic_scholar_observations",
    "_serialize_semantic_scholar_observation",
    "_resolution_evidence_fingerprint",
]
