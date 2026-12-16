"""Bounded preparation and transport of exact-version arXiv metadata observations."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Any, Mapping

from quality.models import (
    MAX_ARXIV_COMMENTS_LENGTH,
    MAX_ARXIV_DOI_LENGTH,
    MAX_ARXIV_JOURNAL_REF_LENGTH,
    MAX_ARXIV_SUMMARY_LENGTH,
    MAX_ARXIV_TITLE_LENGTH,
    SQLITE_MAX_INT,
)
from quality.outcomes import (
    parse_github_declarations_from_fields,
    parse_provider_arxiv_id,
    strict_normalize_arxiv_id,
)
from storage.schema import dumps_json_strict, parse_json_strict

_METADATA_TEXT_LIMITS: dict[str, int] = {
    "title": MAX_ARXIV_TITLE_LENGTH,
    "summary": MAX_ARXIV_SUMMARY_LENGTH,
    "comments": MAX_ARXIV_COMMENTS_LENGTH,
    "journal_ref": MAX_ARXIV_JOURNAL_REF_LENGTH,
    "doi": MAX_ARXIV_DOI_LENGTH,
}
_MAX_SOURCE_VERSION_LENGTH = 128
_PREPARED_FIELDS = frozenset(
    {
        "arxiv_id",
        "version",
        "comments",
        "journal_ref",
        "doi",
        "summary",
        "title",
        "returned_id",
        "source_version",
        "declarations",
        "fingerprint",
    }
)


class ArxivMetadataPreparationError(ValueError):
    """A bounded metadata preparation failure with a stable outcome/reason."""

    def __init__(
        self,
        *,
        outcome: str,
        reason: str,
        field: str | None = None,
    ) -> None:
        super().__init__(reason)
        self.outcome = outcome
        self.reason = reason
        self.field = field


@dataclass(frozen=True)
class PreparedArxivObservation:
    arxiv_id: str
    version: int
    comments: str | None
    journal_ref: str | None
    doi: str | None
    summary: str | None
    title: str | None
    returned_id: str
    source_version: str
    declarations: tuple[tuple[str, str], ...]
    fingerprint: str


def _validate_metadata_text(
    value: Any, *, field_name: str
) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_text_type", field=field_name
        )
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input",
            reason="invalid_text_encoding",
            field=field_name,
        ) from exc
    if "\x00" in value:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input",
            reason="invalid_text_control",
            field=field_name,
        )
    limit = _METADATA_TEXT_LIMITS[field_name]
    if len(value) > limit:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="text_too_long", field=field_name
        )
    stripped = value.strip()
    return stripped or None


def _fingerprint_payload(
    fields: Mapping[str, Any],
    declarations: tuple[tuple[str, str], ...] = (),
) -> str:
    payload = {
        "arxiv_id": fields["arxiv_id"],
        "version": fields["version"],
        "comments": fields["comments"],
        "journal_ref": fields["journal_ref"],
        "doi": fields["doi"],
        "summary": fields["summary"],
        "title": fields["title"],
        "returned_id": fields["returned_id"],
        "source_version": fields["source_version"],
        "declarations": [[key, url] for key, url in declarations],
    }
    return hashlib.sha256(
        dumps_json_strict(payload).encode("utf-8")
    ).hexdigest()


def _derive_declarations(
    *,
    title: str | None,
    summary: str | None,
    comments: str | None,
    journal_ref: str | None,
    doi: str | None,
) -> tuple[tuple[str, str], ...]:
    parsed = parse_github_declarations_from_fields(
        title, summary, comments, journal_ref, doi
    )
    return tuple(sorted((item.key, item.canonical_url) for item in parsed))


def prepare_arxiv_metadata_observation(
    *,
    arxiv_id: str,
    version: int,
    comments: Any = None,
    journal_ref: Any = None,
    doi: Any = None,
    summary: Any = None,
    title: Any = None,
    returned_id: Any = None,
    returned_version: Any = None,
    source_version: Any = "arxiv_metadata_v1",
) -> PreparedArxivObservation:
    """Validate source metadata and derive its declarations before persistence."""
    if not isinstance(arxiv_id, str):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_arxiv_id"
        )
    base = strict_normalize_arxiv_id(arxiv_id.strip())
    if base is None:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_arxiv_id"
        )
    if (
        isinstance(version, bool)
        or not isinstance(version, int)
        or version <= 0
        or version > SQLITE_MAX_INT
    ):
        raise ArxivMetadataPreparationError(
            outcome="no_arxiv_version", reason="no_arxiv_version"
        )
    cleaned_comments = _validate_metadata_text(comments, field_name="comments")
    cleaned_journal = _validate_metadata_text(journal_ref, field_name="journal_ref")
    cleaned_doi = _validate_metadata_text(doi, field_name="doi")
    cleaned_summary = _validate_metadata_text(summary, field_name="summary")
    cleaned_title = _validate_metadata_text(title, field_name="title")
    if (
        not isinstance(source_version, str)
        or not source_version.strip()
        or len(source_version) > _MAX_SOURCE_VERSION_LENGTH
    ):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_source_version"
        )
    if returned_id is None:
        raise ArxivMetadataPreparationError(
            outcome="identity_mismatch", reason="missing_returned_id"
        )
    if not isinstance(returned_id, str):
        raise ArxivMetadataPreparationError(
            outcome="identity_mismatch", reason="invalid_returned_id"
        )
    parsed_returned = parse_provider_arxiv_id(returned_id)
    if parsed_returned is None:
        raise ArxivMetadataPreparationError(
            outcome="identity_mismatch", reason="invalid_returned_id"
        )
    returned_base, returned_ver, has_returned_version = parsed_returned
    if returned_base != base:
        raise ArxivMetadataPreparationError(
            outcome="identity_mismatch", reason="returned_base_mismatch"
        )
    explicit_version: int | None = returned_ver if has_returned_version else None
    if returned_version is not None:
        if isinstance(returned_version, bool) or not isinstance(returned_version, int):
            raise ArxivMetadataPreparationError(
                outcome="identity_mismatch", reason="invalid_returned_version"
            )
        if explicit_version is not None and returned_version != explicit_version:
            raise ArxivMetadataPreparationError(
                outcome="identity_mismatch", reason="returned_version_mismatch"
            )
        explicit_version = returned_version
    if explicit_version is None:
        raise ArxivMetadataPreparationError(
            outcome="identity_mismatch", reason="unversioned_returned_id"
        )
    if explicit_version != version:
        raise ArxivMetadataPreparationError(
            outcome="identity_mismatch", reason="returned_version_mismatch"
        )
    declarations = _derive_declarations(
        title=cleaned_title,
        summary=cleaned_summary,
        comments=cleaned_comments,
        journal_ref=cleaned_journal,
        doi=cleaned_doi,
    )
    fields = {
        "arxiv_id": base,
        "version": int(version),
        "comments": cleaned_comments,
        "journal_ref": cleaned_journal,
        "doi": cleaned_doi,
        "summary": cleaned_summary,
        "title": cleaned_title,
        "returned_id": f"{base}v{version}",
        "source_version": source_version,
    }
    return PreparedArxivObservation(
        **fields,
        declarations=declarations,
        fingerprint=_fingerprint_payload(fields, declarations),
    )


def prepared_observation_to_json(prepared: PreparedArxivObservation) -> str:
    return dumps_json_strict(
        {
            "arxiv_id": prepared.arxiv_id,
            "version": prepared.version,
            "comments": prepared.comments,
            "journal_ref": prepared.journal_ref,
            "doi": prepared.doi,
            "summary": prepared.summary,
            "title": prepared.title,
            "returned_id": prepared.returned_id,
            "source_version": prepared.source_version,
            "declarations": [[key, url] for key, url in prepared.declarations],
            "fingerprint": prepared.fingerprint,
        }
    )


def prepared_observation_from_json(raw: Any) -> PreparedArxivObservation:
    """Decode a producer sidecar strictly and reject incomplete/mismatched data."""
    try:
        payload = parse_json_strict(raw) if isinstance(raw, str) else raw
    except Exception as exc:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_json"
        ) from exc
    if not isinstance(payload, Mapping) or set(payload.keys()) != _PREPARED_FIELDS:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_shape"
        )
    raw_declarations = payload["declarations"]
    if not isinstance(raw_declarations, list):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_declarations"
        )
    declarations = _parse_prepared_declarations(raw_declarations)
    fields = {
        "arxiv_id": payload["arxiv_id"],
        "version": payload["version"],
        "comments": payload["comments"],
        "journal_ref": payload["journal_ref"],
        "doi": payload["doi"],
        "summary": payload["summary"],
        "title": payload["title"],
        "returned_id": payload["returned_id"],
        "source_version": payload["source_version"],
    }
    if payload["fingerprint"] != _fingerprint_payload(fields, declarations):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="prepared_fingerprint_mismatch"
        )
    try:
        recomputed = prepare_arxiv_metadata_observation(
            arxiv_id=payload["arxiv_id"],
            version=payload["version"],
            comments=payload["comments"],
            journal_ref=payload["journal_ref"],
            doi=payload["doi"],
            summary=payload["summary"],
            title=payload["title"],
            returned_id=payload["returned_id"],
            source_version=payload["source_version"],
        )
    except ArxivMetadataPreparationError as exc:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_metadata"
        ) from exc
    if (
        declarations != recomputed.declarations
        or recomputed.fingerprint != payload["fingerprint"]
    ):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="prepared_declaration_mismatch"
        )
    return recomputed


def _parse_prepared_declarations(
    raw_declarations: Any,
) -> tuple[tuple[str, str], ...]:
    if not isinstance(raw_declarations, list):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_declarations"
        )
    declarations: list[tuple[str, str]] = []
    for pair in raw_declarations:
        if (
            not isinstance(pair, list)
            or len(pair) != 2
            or not all(isinstance(part, str) for part in pair)
        ):
            raise ArxivMetadataPreparationError(
                outcome="invalid_input", reason="invalid_prepared_declarations"
            )
        declarations.append((pair[0], pair[1]))
    normalized = tuple(sorted(declarations))
    if len(set(normalized)) != len(normalized) or normalized != tuple(declarations):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_declarations"
        )
    return normalized


def prepared_observation_from_handoff_json(raw: Any) -> PreparedArxivObservation:
    """Decode a connection-local prepared handoff without re-deriving declarations."""
    try:
        payload = parse_json_strict(raw) if isinstance(raw, str) else raw
    except Exception as exc:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_json"
        ) from exc
    if not isinstance(payload, Mapping) or set(payload.keys()) != _PREPARED_FIELDS:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_shape"
        )
    declarations = _parse_prepared_declarations(payload["declarations"])
    try:
        cleaned_comments = _validate_metadata_text(
            payload["comments"], field_name="comments"
        )
        cleaned_journal = _validate_metadata_text(
            payload["journal_ref"], field_name="journal_ref"
        )
        cleaned_doi = _validate_metadata_text(payload["doi"], field_name="doi")
        cleaned_summary = _validate_metadata_text(
            payload["summary"], field_name="summary"
        )
        cleaned_title = _validate_metadata_text(
            payload["title"], field_name="title"
        )
    except ArxivMetadataPreparationError as exc:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_metadata"
        ) from exc
    raw_arxiv = payload["arxiv_id"]
    version = payload["version"]
    if not isinstance(raw_arxiv, str):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_arxiv_id"
        )
    base = strict_normalize_arxiv_id(raw_arxiv.strip())
    if base is None:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_arxiv_id"
        )
    if (
        isinstance(version, bool)
        or not isinstance(version, int)
        or version <= 0
        or version > SQLITE_MAX_INT
    ):
        raise ArxivMetadataPreparationError(
            outcome="no_arxiv_version", reason="no_arxiv_version"
        )
    source_version = payload["source_version"]
    if (
        not isinstance(source_version, str)
        or not source_version.strip()
        or len(source_version) > _MAX_SOURCE_VERSION_LENGTH
    ):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_source_version"
        )
    returned_id = payload["returned_id"]
    if not isinstance(returned_id, str) or returned_id != f"{base}v{version}":
        raise ArxivMetadataPreparationError(
            outcome="identity_mismatch", reason="invalid_returned_id"
        )
    fields = {
        "arxiv_id": base,
        "version": int(version),
        "comments": cleaned_comments,
        "journal_ref": cleaned_journal,
        "doi": cleaned_doi,
        "summary": cleaned_summary,
        "title": cleaned_title,
        "returned_id": returned_id,
        "source_version": source_version,
    }
    if payload["fingerprint"] != _fingerprint_payload(fields, declarations):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="prepared_fingerprint_mismatch"
        )
    return PreparedArxivObservation(
        **fields,
        declarations=declarations,
        fingerprint=str(payload["fingerprint"]),
    )


def verify_prepared_observation(
    prepared: PreparedArxivObservation,
) -> PreparedArxivObservation:
    """Verify an in-memory prepared observation without re-entering the parser."""
    if not isinstance(prepared, PreparedArxivObservation):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_shape"
        )
    declarations = tuple(prepared.declarations)
    normalized = tuple(sorted(declarations))
    if len(set(normalized)) != len(normalized) or normalized != declarations:
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="invalid_prepared_declarations"
        )
    payload = {
        "arxiv_id": prepared.arxiv_id,
        "version": prepared.version,
        "comments": prepared.comments,
        "journal_ref": prepared.journal_ref,
        "doi": prepared.doi,
        "summary": prepared.summary,
        "title": prepared.title,
        "returned_id": prepared.returned_id,
        "source_version": prepared.source_version,
    }
    if prepared.fingerprint != _fingerprint_payload(payload, declarations):
        raise ArxivMetadataPreparationError(
            outcome="invalid_input", reason="prepared_fingerprint_mismatch"
        )
    return prepared


__all__ = [
    "ArxivMetadataPreparationError",
    "PreparedArxivObservation",
    "prepare_arxiv_metadata_observation",
    "prepared_observation_from_handoff_json",
    "prepared_observation_from_json",
    "prepared_observation_to_json",
    "verify_prepared_observation",
]
