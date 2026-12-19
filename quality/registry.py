"""Versioned, deterministic reviewed entity registry bundle.

The registry contains authors, organizations, labs, and projects.  Each bundle
records explicit provenance, confidence, and review dates.  Alias lookups are
normalized conservatively; aliases shared by distinct canonical identities must
be declared as ambiguous with provenance and only resolve to one identity when
matching exact evidence identifies a single target.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any, Iterable, Mapping, Sequence

from storage.schema import is_valid_date_str

REGISTRY_SCHEMA_VERSION = 1
REGISTRY_SNAPSHOT_PREFIX = "sha256:"

KIND_AUTHORS = "authors"
KIND_ORGANIZATIONS = "organizations"
KIND_LABS = "labs"
KIND_PROJECTS = "projects"
REGISTRY_ENTITY_KINDS = (
    KIND_AUTHORS,
    KIND_ORGANIZATIONS,
    KIND_LABS,
    KIND_PROJECTS,
)

_KIND_COLLECTION_KEYS = {
    KIND_AUTHORS: "authors",
    KIND_ORGANIZATIONS: "organizations",
    KIND_LABS: "labs",
    KIND_PROJECTS: "projects",
}
_KIND_ID_FIELDS = {
    KIND_AUTHORS: "openalex_id",
    KIND_ORGANIZATIONS: "openalex_id",
    KIND_LABS: "id",
    KIND_PROJECTS: "project_id",
}
_KIND_RECORD_ID_FIELDS = {
    KIND_AUTHORS: "openalex_id",
    KIND_ORGANIZATIONS: "openalex_id",
    KIND_LABS: "lab_id",
    KIND_PROJECTS: "project_id",
}
_MANIFEST_FILENAME = "manifest.json"
_DOCUMENT_KEYS = frozenset({"manifest", *REGISTRY_ENTITY_KINDS})

ALIAS_STATUS_RESOLVED = "resolved"
ALIAS_STATUS_AMBIGUOUS = "ambiguous_alias"
ALIAS_STATUS_UNRESOLVED = "unresolved"

ALIAS_MATCH_UNIQUE = "unique_alias"
ALIAS_MATCH_DECLARED = "declared_alias"
ALIAS_MATCH_EXACT = "exact_evidence"
ALIAS_MATCH_NONE = "none"

AUTHOR_TIERS = frozenset({"A", "B"})
ORGANIZATION_TYPES = frozenset({"company", "university", "research_institute"})
PROJECT_CONTRIBUTOR_ROLES = frozenset(
    {"maintainer", "core_contributor", "contributor"}
)

MAX_JSON_FILE_BYTES = 4 * 1024 * 1024
MAX_JSON_DEPTH = 32
MAX_ENTITY_COUNTS = {
    KIND_AUTHORS: 5000,
    KIND_ORGANIZATIONS: 2000,
    KIND_LABS: 1000,
    KIND_PROJECTS: 2000,
}
MAX_NAME_LENGTH = 512
MAX_ID_LENGTH = 128
MAX_ALIAS_LENGTH = 256
MAX_ALIASES_PER_ENTITY = 64
MAX_PROVENANCE_ITEMS = 32
MAX_PROVENANCE_LENGTH = 256
MAX_REFERENCE_ITEMS = 128
MAX_FOCUS_ITEMS = 32
MAX_FOCUS_LENGTH = 256
MAX_URL_ITEMS = 32
MAX_URL_LENGTH = 2048
MAX_CONTRIBUTORS = 128
MAX_EVIDENCE_LENGTH = 512
MAX_AMBIGUOUS_DECLARATIONS_PER_KIND = 1000
MAX_AMBIGUOUS_TARGETS = 64
MAX_MANIFEST_SOURCES = 64

ERROR_INVALID_JSON = "invalid_json"
ERROR_UNREADABLE_FILE = "unreadable_file"
ERROR_MISSING_FILE = "missing_file"
ERROR_FILE_TOO_LARGE = "file_too_large"
ERROR_INVALID_ROOT = "invalid_root"
ERROR_MISSING_DOCUMENT = "missing_document"
ERROR_INVALID_SCHEMA_VERSION = "invalid_schema_version"
ERROR_UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"
ERROR_INVALID_MANIFEST = "invalid_manifest"
ERROR_SNAPSHOT_ID_MISMATCH = "snapshot_id_mismatch"
ERROR_MANIFEST_COUNT_MISMATCH = "manifest_count_mismatch"
ERROR_EMPTY_BUNDLE = "empty_bundle"
ERROR_TOO_MANY_ENTRIES = "too_many_entries"
ERROR_DUPLICATE_ID = "duplicate_id"
ERROR_MISSING_FIELD = "missing_field"
ERROR_INVALID_FIELD = "invalid_field"
ERROR_MISSING_PROVENANCE = "missing_provenance"
ERROR_INVALID_ALIAS = "invalid_alias"
ERROR_ALIAS_CONFLICT = "alias_conflict"
ERROR_INVALID_AMBIGUOUS_ALIAS = "invalid_ambiguous_alias"
ERROR_MISSING_REFERENCE = "missing_reference"

_OPENALEX_AUTHOR_ID_RE = re.compile(r"\AA[0-9]+\Z")
_OPENALEX_ORGANIZATION_ID_RE = re.compile(r"\AI[0-9]+\Z")
_ENTITY_ID_RE = re.compile(r"\A[a-z0-9][a-z0-9_.-]{0,127}\Z")
_GITHUB_LOGIN_RE = re.compile(
    r"\A[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?\Z"
)
_REPOSITORY_RE = re.compile(r"\A[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")
_SNAPSHOT_ID_RE = re.compile(r"\Asha256:[0-9a-f]{64}\Z")


class RegistryError(ValueError):
    """Base error with a stable machine-readable code."""

    def __init__(self, code: str, message: str, *, path: str | None = None):
        self.code = code
        self.path = path
        prefix = f"{code} at {path}" if path else code
        super().__init__(f"{prefix}: {message}")


class RegistryFormatError(RegistryError):
    """Unreadable, missing, or syntactically malformed registry input."""


class RegistryVersionError(RegistryError):
    """Unsupported registry schema version."""


class RegistryValidationError(RegistryError):
    """Registry content violates the versioned contract."""


@dataclass(frozen=True)
class AmbiguousAliasDeclaration:
    kind: str
    alias: str
    target_ids: tuple[str, ...]
    provenance: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "alias": self.alias,
            "targets": list(self.target_ids),
            "provenance": list(self.provenance),
        }


@dataclass(frozen=True)
class AuthorRecord:
    openalex_id: str
    name: str
    aliases: tuple[str, ...]
    organization_ids: tuple[str, ...]
    lab_ids: tuple[str, ...]
    project_ids: tuple[str, ...]
    github_login: str | None
    tier: str
    provenance: tuple[str, ...]
    confidence: float
    updated_at: str


@dataclass(frozen=True)
class OrganizationRecord:
    openalex_id: str
    name: str
    aliases: tuple[str, ...]
    organization_type: str
    focus: tuple[str, ...]
    provenance: tuple[str, ...]
    confidence: float
    updated_at: str


@dataclass(frozen=True)
class LabRecord:
    lab_id: str
    name: str
    aliases: tuple[str, ...]
    organization_id: str
    leader_ids: tuple[str, ...]
    member_ids: tuple[str, ...]
    focus: tuple[str, ...]
    provenance: tuple[str, ...]
    confidence: float
    updated_at: str


@dataclass(frozen=True)
class ProjectContributor:
    author_id: str
    role: str
    evidence: str
    github_login: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "author_id": self.author_id,
            "role": self.role,
            "evidence": self.evidence,
            "github_login": self.github_login,
        }


@dataclass(frozen=True)
class ProjectRecord:
    project_id: str
    name: str
    aliases: tuple[str, ...]
    repo: str
    urls: tuple[str, ...]
    organization_id: str | None
    core_contributors: tuple[ProjectContributor, ...]
    provenance: tuple[str, ...]
    confidence: float
    updated_at: str


@dataclass(frozen=True)
class AliasResolution:
    kind: str
    normalized_alias: str
    status: str
    entity_ids: tuple[str, ...]
    declared_ambiguous: bool
    matched_via: str


@dataclass(frozen=True)
class RegistryBundle:
    schema_version: int
    snapshot_id: str
    generated_at: str
    sources: tuple[str, ...]
    authors: tuple[AuthorRecord, ...]
    organizations: tuple[OrganizationRecord, ...]
    labs: tuple[LabRecord, ...]
    projects: tuple[ProjectRecord, ...]
    ambiguous_aliases: Mapping[str, tuple[AmbiguousAliasDeclaration, ...]]
    alias_index: Mapping[tuple[str, str], tuple[str, ...]] = field(
        repr=False, compare=False
    )
    author_map: Mapping[str, AuthorRecord] = field(repr=False, compare=False)
    organization_map: Mapping[str, OrganizationRecord] = field(
        repr=False, compare=False
    )
    lab_map: Mapping[str, LabRecord] = field(repr=False, compare=False)
    project_map: Mapping[str, ProjectRecord] = field(repr=False, compare=False)

    def get_author(self, openalex_id: str) -> AuthorRecord | None:
        return self.author_map.get(openalex_id)

    def get_organization(self, openalex_id: str) -> OrganizationRecord | None:
        return self.organization_map.get(openalex_id)

    def get_lab(self, lab_id: str) -> LabRecord | None:
        return self.lab_map.get(lab_id)

    def get_project(self, project_id: str) -> ProjectRecord | None:
        return self.project_map.get(project_id)

    def entity_ids(self, kind: str) -> tuple[str, ...]:
        _require_kind(kind)
        if kind == KIND_AUTHORS:
            return tuple(record.openalex_id for record in self.authors)
        if kind == KIND_ORGANIZATIONS:
            return tuple(record.openalex_id for record in self.organizations)
        if kind == KIND_LABS:
            return tuple(record.lab_id for record in self.labs)
        return tuple(record.project_id for record in self.projects)

    def ambiguous_declarations(
        self, kind: str
    ) -> tuple[AmbiguousAliasDeclaration, ...]:
        _require_kind(kind)
        return tuple(self.ambiguous_aliases.get(kind, ()))

    def resolve_alias(
        self,
        kind: str,
        alias: str,
        *,
        exact_ids: Iterable[str] | None = None,
    ) -> AliasResolution:
        _require_kind(kind)
        if not isinstance(alias, str):
            raise RegistryValidationError(
                ERROR_INVALID_FIELD, "alias must be a string", path=kind
            )
        normalized = normalize_registry_alias(alias)
        if not normalized:
            return AliasResolution(
                kind=kind,
                normalized_alias="",
                status=ALIAS_STATUS_UNRESOLVED,
                entity_ids=(),
                declared_ambiguous=False,
                matched_via=ALIAS_MATCH_NONE,
            )
        candidates = tuple(self.alias_index.get((kind, normalized), ()))
        declared = any(
            declaration.alias == normalized
            for declaration in self.ambiguous_aliases.get(kind, ())
        )
        is_ambiguous = declared or len(candidates) > 1
        if exact_ids is not None:
            if isinstance(exact_ids, str):
                observed = {exact_ids}
            else:
                observed = {item for item in exact_ids if isinstance(item, str)}
            matched = tuple(sorted(set(candidates) & observed))
            if len(matched) == 1:
                return AliasResolution(
                    kind=kind,
                    normalized_alias=normalized,
                    status=ALIAS_STATUS_RESOLVED,
                    entity_ids=matched,
                    declared_ambiguous=is_ambiguous,
                    matched_via=ALIAS_MATCH_EXACT,
                )
            if len(matched) > 1:
                return AliasResolution(
                    kind=kind,
                    normalized_alias=normalized,
                    status=ALIAS_STATUS_AMBIGUOUS,
                    entity_ids=matched,
                    declared_ambiguous=True,
                    matched_via=ALIAS_MATCH_EXACT,
                )
            return AliasResolution(
                kind=kind,
                normalized_alias=normalized,
                status=ALIAS_STATUS_UNRESOLVED,
                entity_ids=(),
                declared_ambiguous=is_ambiguous,
                matched_via=ALIAS_MATCH_EXACT,
            )
        if not candidates:
            return AliasResolution(
                kind=kind,
                normalized_alias=normalized,
                status=ALIAS_STATUS_UNRESOLVED,
                entity_ids=(),
                declared_ambiguous=False,
                matched_via=ALIAS_MATCH_NONE,
            )
        if is_ambiguous:
            return AliasResolution(
                kind=kind,
                normalized_alias=normalized,
                status=ALIAS_STATUS_AMBIGUOUS,
                entity_ids=candidates,
                declared_ambiguous=True,
                matched_via=(
                    ALIAS_MATCH_DECLARED if declared else ALIAS_MATCH_UNIQUE
                ),
            )
        return AliasResolution(
            kind=kind,
            normalized_alias=normalized,
            status=ALIAS_STATUS_RESOLVED,
            entity_ids=candidates,
            declared_ambiguous=False,
            matched_via=ALIAS_MATCH_UNIQUE,
        )

    def canonical_payload(self) -> dict[str, Any]:
        return _canonical_payload(
            self.sources,
            self.authors,
            self.organizations,
            self.labs,
            self.projects,
            self.ambiguous_aliases,
        )

    def to_documents(self) -> dict[str, dict[str, Any]]:
        counts = {
            kind: len(self.entity_ids(kind)) for kind in REGISTRY_ENTITY_KINDS
        }
        documents: dict[str, dict[str, Any]] = {
            "manifest": {
                "schema_version": REGISTRY_SCHEMA_VERSION,
                "snapshot_id": self.snapshot_id,
                "generated_at": self.generated_at,
                "sources": list(self.sources),
                "counts": counts,
            },
            KIND_AUTHORS: {
                "schema_version": REGISTRY_SCHEMA_VERSION,
                "authors": [_author_dict(record) for record in self.authors],
                "ambiguous_aliases": [
                    declaration.to_dict()
                    for declaration in self.ambiguous_aliases.get(KIND_AUTHORS, ())
                ],
            },
            KIND_ORGANIZATIONS: {
                "schema_version": REGISTRY_SCHEMA_VERSION,
                "organizations": [
                    _organization_dict(record) for record in self.organizations
                ],
                "ambiguous_aliases": [
                    declaration.to_dict()
                    for declaration in self.ambiguous_aliases.get(
                        KIND_ORGANIZATIONS, ()
                    )
                ],
            },
            KIND_LABS: {
                "schema_version": REGISTRY_SCHEMA_VERSION,
                "labs": [_lab_dict(record) for record in self.labs],
                "ambiguous_aliases": [
                    declaration.to_dict()
                    for declaration in self.ambiguous_aliases.get(KIND_LABS, ())
                ],
            },
            KIND_PROJECTS: {
                "schema_version": REGISTRY_SCHEMA_VERSION,
                "projects": [_project_dict(record) for record in self.projects],
                "ambiguous_aliases": [
                    declaration.to_dict()
                    for declaration in self.ambiguous_aliases.get(KIND_PROJECTS, ())
                ],
            },
        }
        return documents


def normalize_registry_alias(value: Any) -> str:
    """Normalize an alias with NFKD accent stripping, casefold, and spacing."""
    if not isinstance(value, str):
        return ""
    decomposed = unicodedata.normalize("NFKD", value)
    stripped = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    pieces: list[str] = []
    for ch in stripped.casefold():
        pieces.append(ch if ch.isalnum() else " ")
    return " ".join("".join(pieces).split())


def _has_invalid_text_char(value: str) -> bool:
    return any(
        ord(ch) < 32 or ord(ch) == 127 or 0xD800 <= ord(ch) <= 0xDFFF
        for ch in value
    )


def _clean_text(value: Any, path: str, *, max_len: int) -> str:
    if not isinstance(value, str):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "expected a string", path=path
        )
    if len(value) > max_len:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"string exceeds maximum length {max_len}",
            path=path,
        )
    if _has_invalid_text_char(value):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            "string contains control characters or invalid Unicode",
            path=path,
        )
    cleaned = " ".join(value.split())
    if not cleaned:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "string must be non-empty", path=path
        )
    return cleaned


def _check_object(value: Any, path: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "expected an object", path=path
        )
    return value


def _check_allowed_keys(
    obj: Mapping[str, Any], allowed: frozenset[str], path: str
) -> None:
    extra = sorted(set(obj.keys()) - set(allowed))
    if extra:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"unexpected field(s): {', '.join(str(item) for item in extra)}",
            path=path,
        )


def _get_required(obj: Mapping[str, Any], key: str, path: str) -> Any:
    if key not in obj:
        raise RegistryValidationError(
            ERROR_MISSING_FIELD, f"missing required field {key!r}", path=path
        )
    return obj[key]


def _parse_string_list(
    raw: Any,
    path: str,
    *,
    max_items: int,
    max_len: int,
) -> tuple[str, ...]:
    if not isinstance(raw, list):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "expected a list of strings", path=path
        )
    if len(raw) > max_items:
        raise RegistryValidationError(
            ERROR_TOO_MANY_ENTRIES,
            f"list exceeds maximum size {max_items}",
            path=path,
        )
    values: set[str] = set()
    for index, item in enumerate(raw):
        values.add(_clean_text(item, f"{path}[{index}]", max_len=max_len))
    return tuple(sorted(values))


def _parse_optional_string_list(
    obj: Mapping[str, Any],
    key: str,
    path: str,
    *,
    max_items: int,
    max_len: int,
) -> tuple[str, ...]:
    if key not in obj:
        return ()
    return _parse_string_list(
        obj[key], f"{path}.{key}", max_items=max_items, max_len=max_len
    )


def _parse_aliases(obj: Mapping[str, Any], path: str) -> tuple[str, ...]:
    raw = _get_required(obj, "aliases", path)
    if not isinstance(raw, list):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "aliases must be a list of strings", path=f"{path}.aliases"
        )
    if len(raw) > MAX_ALIASES_PER_ENTITY:
        raise RegistryValidationError(
            ERROR_TOO_MANY_ENTRIES,
            f"aliases exceed maximum size {MAX_ALIASES_PER_ENTITY}",
            path=f"{path}.aliases",
        )
    normalized: set[str] = set()
    for index, item in enumerate(raw):
        item_path = f"{path}.aliases[{index}]"
        if not isinstance(item, str):
            raise RegistryValidationError(
                ERROR_INVALID_FIELD, "alias must be a string", path=item_path
            )
        if len(item) > MAX_ALIAS_LENGTH:
            raise RegistryValidationError(
                ERROR_INVALID_FIELD,
                f"alias exceeds maximum length {MAX_ALIAS_LENGTH}",
                path=item_path,
            )
        if _has_invalid_text_char(item):
            raise RegistryValidationError(
                ERROR_INVALID_FIELD,
                "alias contains control characters or invalid Unicode",
                path=item_path,
            )
        value = normalize_registry_alias(item)
        if not value:
            raise RegistryValidationError(
                ERROR_INVALID_ALIAS, "alias normalizes to empty", path=item_path
            )
        if len(value) > MAX_ALIAS_LENGTH:
            raise RegistryValidationError(
                ERROR_INVALID_ALIAS,
                f"normalized alias exceeds maximum length {MAX_ALIAS_LENGTH}",
                path=item_path,
            )
        normalized.add(value)
    return tuple(sorted(normalized))


def _parse_provenance(
    obj: Mapping[str, Any], path: str
) -> tuple[str, ...]:
    if "provenance" not in obj:
        raise RegistryValidationError(
            ERROR_MISSING_PROVENANCE,
            "missing required provenance",
            path=f"{path}.provenance",
        )
    raw = obj["provenance"]
    if not isinstance(raw, list) or not raw:
        raise RegistryValidationError(
            ERROR_MISSING_PROVENANCE,
            "provenance must be a non-empty list",
            path=f"{path}.provenance",
        )
    return _parse_string_list(
        raw,
        f"{path}.provenance",
        max_items=MAX_PROVENANCE_ITEMS,
        max_len=MAX_PROVENANCE_LENGTH,
    )


def _parse_confidence(obj: Mapping[str, Any], path: str) -> float:
    raw = _get_required(obj, "confidence", path)
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "confidence must be numeric", path=f"{path}.confidence"
        )
    try:
        value = float(raw)
    except OverflowError as exc:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            "confidence must be finite and within [0, 1]",
            path=f"{path}.confidence",
        ) from exc
    if not math.isfinite(value) or value < 0.0 or value > 1.0:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            "confidence must be finite and within [0, 1]",
            path=f"{path}.confidence",
        )
    if value == 0.0:
        value = 0.0
    return value


def _parse_updated_at(obj: Mapping[str, Any], path: str) -> str:
    raw = _get_required(obj, "updated_at", path)
    if not isinstance(raw, str) or not is_valid_date_str(raw):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            "updated_at must be an ASCII YYYY-MM-DD calendar date",
            path=f"{path}.updated_at",
        )
    return raw


def _parse_required_text(
    obj: Mapping[str, Any],
    key: str,
    path: str,
    *,
    max_len: int,
) -> str:
    raw = _get_required(obj, key, path)
    return _clean_text(raw, f"{path}.{key}", max_len=max_len)


def _parse_openalex_id(
    obj: Mapping[str, Any],
    key: str,
    path: str,
    *,
    author: bool,
) -> str:
    raw = _get_required(obj, key, path)
    if not isinstance(raw, str) or len(raw) > MAX_ID_LENGTH:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"{key} must be a bounded string",
            path=f"{path}.{key}",
        )
    pattern = _OPENALEX_AUTHOR_ID_RE if author else _OPENALEX_ORGANIZATION_ID_RE
    if not pattern.match(raw):
        label = "author" if author else "organization"
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"invalid OpenAlex {label} identifier",
            path=f"{path}.{key}",
        )
    return raw


def _parse_entity_id(obj: Mapping[str, Any], key: str, path: str) -> str:
    raw = _get_required(obj, key, path)
    if not isinstance(raw, str) or len(raw) > MAX_ID_LENGTH:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"{key} must be a bounded string",
            path=f"{path}.{key}",
        )
    if not _ENTITY_ID_RE.match(raw):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"invalid entity identifier {raw!r}",
            path=f"{path}.{key}",
        )
    return raw


def _parse_optional_reference_list(
    obj: Mapping[str, Any],
    key: str,
    path: str,
) -> tuple[str, ...]:
    if key not in obj:
        return ()
    raw = obj[key]
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"{key} must be a list of identifiers",
            path=f"{path}.{key}",
        )
    if len(raw) > MAX_REFERENCE_ITEMS:
        raise RegistryValidationError(
            ERROR_TOO_MANY_ENTRIES,
            f"{key} exceeds maximum size {MAX_REFERENCE_ITEMS}",
            path=f"{path}.{key}",
        )
    identifiers: set[str] = set()
    for index, item in enumerate(raw):
        item_path = f"{path}.{key}[{index}]"
        if not isinstance(item, str) or not item or len(item) > MAX_ID_LENGTH:
            raise RegistryValidationError(
                ERROR_INVALID_FIELD,
                "reference identifier must be a bounded string",
                path=item_path,
            )
        identifiers.add(item)
    return tuple(sorted(identifiers))


def _parse_optional_github_login(
    obj: Mapping[str, Any], key: str, path: str
) -> str | None:
    if key not in obj or obj[key] is None:
        return None
    raw = obj[key]
    if not isinstance(raw, str) or not _GITHUB_LOGIN_RE.match(raw):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "invalid GitHub login", path=f"{path}.{key}"
        )
    return raw


def _parse_focus(obj: Mapping[str, Any], path: str) -> tuple[str, ...]:
    return _parse_optional_string_list(
        obj,
        "focus",
        path,
        max_items=MAX_FOCUS_ITEMS,
        max_len=MAX_FOCUS_LENGTH,
    )


def _parse_repository(obj: Mapping[str, Any], path: str) -> str:
    raw = _get_required(obj, "repo", path)
    if not isinstance(raw, str) or len(raw) > MAX_URL_LENGTH:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            "repo must be a bounded owner/name string",
            path=f"{path}.repo",
        )
    if not _REPOSITORY_RE.match(raw):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "repo must have owner/name shape", path=f"{path}.repo"
        )
    owner, name = raw.split("/", 1)
    if owner in {".", ".."} or name in {".", ".."}:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "repo path must not contain dot segments", path=f"{path}.repo"
        )
    return raw


def _parse_urls(obj: Mapping[str, Any], path: str) -> tuple[str, ...]:
    if "urls" not in obj:
        return ()
    raw = obj["urls"]
    if not isinstance(raw, list):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "urls must be a list of strings", path=f"{path}.urls"
        )
    if len(raw) > MAX_URL_ITEMS:
        raise RegistryValidationError(
            ERROR_TOO_MANY_ENTRIES,
            f"urls exceed maximum size {MAX_URL_ITEMS}",
            path=f"{path}.urls",
        )
    urls: set[str] = set()
    for index, item in enumerate(raw):
        item_path = f"{path}.urls[{index}]"
        if not isinstance(item, str) or len(item) > MAX_URL_LENGTH:
            raise RegistryValidationError(
                ERROR_INVALID_FIELD, "url must be a bounded string", path=item_path
            )
        if any(ch.isspace() for ch in item) or _has_invalid_text_char(item):
            raise RegistryValidationError(
                ERROR_INVALID_FIELD, "url contains invalid characters", path=item_path
            )
        if not (item.startswith("https://") or item.startswith("http://")):
            raise RegistryValidationError(
                ERROR_INVALID_FIELD, "url must use http or https", path=item_path
            )
        urls.add(item)
    return tuple(sorted(urls))


def _parse_optional_organization_reference(
    obj: Mapping[str, Any], path: str
) -> str | None:
    if "organization_id" not in obj or obj["organization_id"] is None:
        return None
    raw = obj["organization_id"]
    if not isinstance(raw, str) or not raw or len(raw) > MAX_ID_LENGTH:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            "organization_id must be a bounded string",
            path=f"{path}.organization_id",
        )
    return raw


def _parse_core_contributors(
    obj: Mapping[str, Any], path: str
) -> tuple[ProjectContributor, ...]:
    raw = _get_required(obj, "core_contributors", path)
    if not isinstance(raw, list):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            "core_contributors must be a list",
            path=f"{path}.core_contributors",
        )
    if len(raw) > MAX_CONTRIBUTORS:
        raise RegistryValidationError(
            ERROR_TOO_MANY_ENTRIES,
            f"core_contributors exceed maximum size {MAX_CONTRIBUTORS}",
            path=f"{path}.core_contributors",
        )
    allowed = frozenset({"author_id", "role", "evidence", "github_login"})
    contributors: set[ProjectContributor] = set()
    for index, item in enumerate(raw):
        item_path = f"{path}.core_contributors[{index}]"
        entry = _check_object(item, item_path)
        _check_allowed_keys(entry, allowed, item_path)
        author_id = _parse_openalex_id(
            entry, "author_id", item_path, author=True
        )
        role = _parse_required_text(
            entry, "role", item_path, max_len=MAX_ID_LENGTH
        )
        if role not in PROJECT_CONTRIBUTOR_ROLES:
            raise RegistryValidationError(
                ERROR_INVALID_FIELD,
                f"invalid contributor role {role!r}",
                path=f"{item_path}.role",
            )
        evidence = _parse_required_text(
            entry, "evidence", item_path, max_len=MAX_EVIDENCE_LENGTH
        )
        github_login = _parse_optional_github_login(
            entry, "github_login", item_path
        )
        contributors.add(
            ProjectContributor(
                author_id=author_id,
                role=role,
                evidence=evidence,
                github_login=github_login,
            )
        )
    return tuple(
        sorted(
            contributors,
            key=lambda item: (
                item.author_id,
                item.role,
                item.evidence,
                item.github_login or "",
            ),
        )
    )


def _parse_author(raw: Any, path: str) -> AuthorRecord:
    allowed = frozenset(
        {
            "openalex_id",
            "name",
            "aliases",
            "organization_ids",
            "lab_ids",
            "project_ids",
            "github_login",
            "tier",
            "provenance",
            "confidence",
            "updated_at",
        }
    )
    obj = _check_object(raw, path)
    _check_allowed_keys(obj, allowed, path)
    openalex_id = _parse_openalex_id(obj, "openalex_id", path, author=True)
    name = _parse_required_text(obj, "name", path, max_len=MAX_NAME_LENGTH)
    normalized_name = normalize_registry_alias(name)
    if not normalized_name:
        raise RegistryValidationError(
            ERROR_INVALID_ALIAS,
            "name normalizes to empty",
            path=f"{path}.name",
        )
    if len(normalized_name) > MAX_ALIAS_LENGTH:
        raise RegistryValidationError(
            ERROR_INVALID_ALIAS,
            f"normalized name exceeds maximum alias length {MAX_ALIAS_LENGTH}",
            path=f"{path}.name",
        )
    aliases = _parse_aliases(obj, path)
    tier = _parse_required_text(obj, "tier", path, max_len=8)
    if tier not in AUTHOR_TIERS:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, f"invalid author tier {tier!r}", path=f"{path}.tier"
        )
    provenance = _parse_provenance(obj, path)
    confidence = _parse_confidence(obj, path)
    updated_at = _parse_updated_at(obj, path)
    return AuthorRecord(
        openalex_id=openalex_id,
        name=name,
        aliases=tuple(sorted(set(aliases) | {normalize_registry_alias(name)})),
        organization_ids=_parse_optional_reference_list(
            obj, "organization_ids", path
        ),
        lab_ids=_parse_optional_reference_list(obj, "lab_ids", path),
        project_ids=_parse_optional_reference_list(obj, "project_ids", path),
        github_login=_parse_optional_github_login(obj, "github_login", path),
        tier=tier,
        provenance=provenance,
        confidence=confidence,
        updated_at=updated_at,
    )


def _parse_organization(raw: Any, path: str) -> OrganizationRecord:
    allowed = frozenset(
        {
            "openalex_id",
            "name",
            "aliases",
            "type",
            "focus",
            "provenance",
            "confidence",
            "updated_at",
        }
    )
    obj = _check_object(raw, path)
    _check_allowed_keys(obj, allowed, path)
    openalex_id = _parse_openalex_id(
        obj, "openalex_id", path, author=False
    )
    name = _parse_required_text(obj, "name", path, max_len=MAX_NAME_LENGTH)
    normalized_name = normalize_registry_alias(name)
    if not normalized_name:
        raise RegistryValidationError(
            ERROR_INVALID_ALIAS,
            "name normalizes to empty",
            path=f"{path}.name",
        )
    if len(normalized_name) > MAX_ALIAS_LENGTH:
        raise RegistryValidationError(
            ERROR_INVALID_ALIAS,
            f"normalized name exceeds maximum alias length {MAX_ALIAS_LENGTH}",
            path=f"{path}.name",
        )
    aliases = _parse_aliases(obj, path)
    organization_type = _parse_required_text(obj, "type", path, max_len=64)
    if organization_type not in ORGANIZATION_TYPES:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"invalid organization type {organization_type!r}",
            path=f"{path}.type",
        )
    return OrganizationRecord(
        openalex_id=openalex_id,
        name=name,
        aliases=tuple(sorted(set(aliases) | {normalize_registry_alias(name)})),
        organization_type=organization_type,
        focus=_parse_focus(obj, path),
        provenance=_parse_provenance(obj, path),
        confidence=_parse_confidence(obj, path),
        updated_at=_parse_updated_at(obj, path),
    )


def _parse_lab(raw: Any, path: str) -> LabRecord:
    allowed = frozenset(
        {
            "id",
            "name",
            "aliases",
            "organization_id",
            "leader_ids",
            "member_ids",
            "focus",
            "provenance",
            "confidence",
            "updated_at",
        }
    )
    obj = _check_object(raw, path)
    _check_allowed_keys(obj, allowed, path)
    lab_id = _parse_entity_id(obj, "id", path)
    name = _parse_required_text(obj, "name", path, max_len=MAX_NAME_LENGTH)
    normalized_name = normalize_registry_alias(name)
    if not normalized_name:
        raise RegistryValidationError(
            ERROR_INVALID_ALIAS,
            "name normalizes to empty",
            path=f"{path}.name",
        )
    if len(normalized_name) > MAX_ALIAS_LENGTH:
        raise RegistryValidationError(
            ERROR_INVALID_ALIAS,
            f"normalized name exceeds maximum alias length {MAX_ALIAS_LENGTH}",
            path=f"{path}.name",
        )
    aliases = _parse_aliases(obj, path)
    organization_id = _parse_required_text(
        obj, "organization_id", path, max_len=MAX_ID_LENGTH
    )
    return LabRecord(
        lab_id=lab_id,
        name=name,
        aliases=tuple(sorted(set(aliases) | {normalize_registry_alias(name)})),
        organization_id=organization_id,
        leader_ids=_parse_optional_reference_list(obj, "leader_ids", path),
        member_ids=_parse_optional_reference_list(obj, "member_ids", path),
        focus=_parse_focus(obj, path),
        provenance=_parse_provenance(obj, path),
        confidence=_parse_confidence(obj, path),
        updated_at=_parse_updated_at(obj, path),
    )


def _parse_project(raw: Any, path: str) -> ProjectRecord:
    allowed = frozenset(
        {
            "project_id",
            "name",
            "aliases",
            "repo",
            "urls",
            "organization_id",
            "core_contributors",
            "provenance",
            "confidence",
            "updated_at",
        }
    )
    obj = _check_object(raw, path)
    _check_allowed_keys(obj, allowed, path)
    project_id = _parse_entity_id(obj, "project_id", path)
    name = _parse_required_text(obj, "name", path, max_len=MAX_NAME_LENGTH)
    normalized_name = normalize_registry_alias(name)
    if not normalized_name:
        raise RegistryValidationError(
            ERROR_INVALID_ALIAS,
            "name normalizes to empty",
            path=f"{path}.name",
        )
    if len(normalized_name) > MAX_ALIAS_LENGTH:
        raise RegistryValidationError(
            ERROR_INVALID_ALIAS,
            f"normalized name exceeds maximum alias length {MAX_ALIAS_LENGTH}",
            path=f"{path}.name",
        )
    aliases = _parse_aliases(obj, path)
    return ProjectRecord(
        project_id=project_id,
        name=name,
        aliases=tuple(sorted(set(aliases) | {normalize_registry_alias(name)})),
        repo=_parse_repository(obj, path),
        urls=_parse_urls(obj, path),
        organization_id=_parse_optional_organization_reference(obj, path),
        core_contributors=_parse_core_contributors(obj, path),
        provenance=_parse_provenance(obj, path),
        confidence=_parse_confidence(obj, path),
        updated_at=_parse_updated_at(obj, path),
    )


def _parse_ambiguous_declarations(
    doc: Mapping[str, Any], kind: str, path: str
) -> tuple[AmbiguousAliasDeclaration, ...]:
    raw = doc.get("ambiguous_aliases", [])
    if not isinstance(raw, list):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            "ambiguous_aliases must be a list",
            path=f"{path}.ambiguous_aliases",
        )
    if len(raw) > MAX_AMBIGUOUS_DECLARATIONS_PER_KIND:
        raise RegistryValidationError(
            ERROR_TOO_MANY_ENTRIES,
            f"ambiguous_aliases exceed maximum size {MAX_AMBIGUOUS_DECLARATIONS_PER_KIND}",
            path=f"{path}.ambiguous_aliases",
        )
    allowed = frozenset({"alias", "targets", "provenance"})
    declarations: dict[str, AmbiguousAliasDeclaration] = {}
    for index, item in enumerate(raw):
        item_path = f"{path}.ambiguous_aliases[{index}]"
        obj = _check_object(item, item_path)
        _check_allowed_keys(obj, allowed, item_path)
        raw_alias = _get_required(obj, "alias", item_path)
        if not isinstance(raw_alias, str) or len(raw_alias) > MAX_ALIAS_LENGTH:
            raise RegistryValidationError(
                ERROR_INVALID_FIELD,
                "ambiguous alias must be a bounded string",
                path=f"{item_path}.alias",
            )
        if _has_invalid_text_char(raw_alias):
            raise RegistryValidationError(
                ERROR_INVALID_FIELD,
                "ambiguous alias contains control characters or invalid Unicode",
                path=f"{item_path}.alias",
            )
        alias = normalize_registry_alias(raw_alias)
        if not alias:
            raise RegistryValidationError(
                ERROR_INVALID_ALIAS,
                "ambiguous alias normalizes to empty",
                path=f"{item_path}.alias",
            )
        if len(alias) > MAX_ALIAS_LENGTH:
            raise RegistryValidationError(
                ERROR_INVALID_ALIAS,
                f"normalized ambiguous alias exceeds maximum length {MAX_ALIAS_LENGTH}",
                path=f"{item_path}.alias",
            )
        if alias in declarations:
            raise RegistryValidationError(
                ERROR_INVALID_AMBIGUOUS_ALIAS,
                f"duplicate ambiguous alias declaration {alias!r}",
                path=item_path,
            )
        raw_targets = _get_required(obj, "targets", item_path)
        if not isinstance(raw_targets, list):
            raise RegistryValidationError(
                ERROR_INVALID_AMBIGUOUS_ALIAS,
                "targets must be a list of identifiers",
                path=f"{item_path}.targets",
            )
        if len(raw_targets) > MAX_AMBIGUOUS_TARGETS:
            raise RegistryValidationError(
                ERROR_TOO_MANY_ENTRIES,
                f"targets exceed maximum size {MAX_AMBIGUOUS_TARGETS}",
                path=f"{item_path}.targets",
            )
        targets: set[str] = set()
        for target_index, target in enumerate(raw_targets):
            if (
                not isinstance(target, str)
                or not target
                or len(target) > MAX_ID_LENGTH
            ):
                raise RegistryValidationError(
                    ERROR_INVALID_AMBIGUOUS_ALIAS,
                    "target must be a bounded string identifier",
                    path=f"{item_path}.targets[{target_index}]",
                )
            targets.add(target)
        if len(targets) < 2:
            raise RegistryValidationError(
                ERROR_INVALID_AMBIGUOUS_ALIAS,
                "ambiguous alias declaration requires at least two distinct targets",
                path=f"{item_path}.targets",
            )
        provenance = _parse_provenance(obj, item_path)
        declarations[alias] = AmbiguousAliasDeclaration(
            kind=kind,
            alias=alias,
            target_ids=tuple(sorted(targets)),
            provenance=provenance,
        )
    return tuple(declarations[key] for key in sorted(declarations))


def _validate_document_version(doc: Any, path: str) -> Mapping[str, Any]:
    if not isinstance(doc, Mapping):
        raise RegistryFormatError(
            ERROR_INVALID_ROOT, "registry document must be an object", path=path
        )
    if "schema_version" not in doc:
        raise RegistryValidationError(
            ERROR_INVALID_SCHEMA_VERSION,
            "missing schema_version",
            path=f"{path}.schema_version",
        )
    version = doc["schema_version"]
    if isinstance(version, bool) or not isinstance(version, int):
        raise RegistryValidationError(
            ERROR_INVALID_SCHEMA_VERSION,
            "schema_version must be an integer",
            path=f"{path}.schema_version",
        )
    if version != REGISTRY_SCHEMA_VERSION:
        raise RegistryVersionError(
            ERROR_UNSUPPORTED_SCHEMA_VERSION,
            f"unsupported registry schema_version {version}",
            path=f"{path}.schema_version",
        )
    return doc


def _parse_manifest(
    raw: Any, path: str
) -> tuple[str, str, tuple[str, ...], dict[str, int]]:
    obj = _validate_document_version(raw, path)
    allowed = frozenset(
        {"schema_version", "snapshot_id", "generated_at", "sources", "counts"}
    )
    _check_allowed_keys(obj, allowed, path)
    snapshot_id = _get_required(obj, "snapshot_id", path)
    if not isinstance(snapshot_id, str) or not _SNAPSHOT_ID_RE.match(snapshot_id):
        raise RegistryValidationError(
            ERROR_INVALID_MANIFEST,
            "snapshot_id must be sha256:<64 lowercase hex>",
            path=f"{path}.snapshot_id",
        )
    generated_at = _get_required(obj, "generated_at", path)
    if not isinstance(generated_at, str) or not is_valid_date_str(generated_at):
        raise RegistryValidationError(
            ERROR_INVALID_MANIFEST,
            "generated_at must be an ASCII YYYY-MM-DD calendar date",
            path=f"{path}.generated_at",
        )
    raw_sources = _get_required(obj, "sources", path)
    try:
        sources = _parse_string_list(
            raw_sources,
            f"{path}.sources",
            max_items=MAX_MANIFEST_SOURCES,
            max_len=MAX_NAME_LENGTH,
        )
    except RegistryValidationError as exc:
        raise RegistryValidationError(
            ERROR_INVALID_MANIFEST,
            f"sources are invalid ({exc.code})",
            path=exc.path,
        ) from exc
    if not sources:
        raise RegistryValidationError(
            ERROR_INVALID_MANIFEST,
            "sources must be non-empty",
            path=f"{path}.sources",
        )
    raw_counts = _get_required(obj, "counts", path)
    if not isinstance(raw_counts, Mapping):
        raise RegistryValidationError(
            ERROR_INVALID_MANIFEST,
            "counts must be an object",
            path=f"{path}.counts",
        )
    if set(raw_counts.keys()) != set(REGISTRY_ENTITY_KINDS):
        raise RegistryValidationError(
            ERROR_INVALID_MANIFEST,
            "counts must contain exactly authors, organizations, labs, and projects",
            path=f"{path}.counts",
        )
    counts: dict[str, int] = {}
    for kind in REGISTRY_ENTITY_KINDS:
        value = raw_counts[kind]
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise RegistryValidationError(
                ERROR_INVALID_MANIFEST,
                "counts must be non-negative integers",
                path=f"{path}.counts.{kind}",
            )
        counts[kind] = value
    return snapshot_id, generated_at, sources, counts


def _parse_collection(
    doc: Mapping[str, Any], kind: str, parser
) -> tuple[Any, ...]:
    path = kind
    allowed = frozenset({"schema_version", _KIND_COLLECTION_KEYS[kind], "ambiguous_aliases"})
    _check_allowed_keys(doc, allowed, path)
    collection_key = _KIND_COLLECTION_KEYS[kind]
    raw_items = doc.get(collection_key)
    if collection_key not in doc:
        raise RegistryValidationError(
            ERROR_MISSING_FIELD,
            f"missing required collection {collection_key!r}",
            path=f"{path}.{collection_key}",
        )
    if not isinstance(raw_items, list):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"{collection_key} must be a list",
            path=f"{path}.{collection_key}",
        )
    if len(raw_items) > MAX_ENTITY_COUNTS[kind]:
        raise RegistryValidationError(
            ERROR_TOO_MANY_ENTRIES,
            f"{collection_key} exceeds maximum size {MAX_ENTITY_COUNTS[kind]}",
            path=f"{path}.{collection_key}",
        )
    records = []
    seen_ids: set[str] = set()
    id_field = _KIND_RECORD_ID_FIELDS[kind]
    for index, item in enumerate(raw_items):
        item_path = f"{path}.{collection_key}[{index}]"
        record = parser(item, item_path)
        entity_id = getattr(record, id_field)
        if entity_id in seen_ids:
            raise RegistryValidationError(
                ERROR_DUPLICATE_ID,
                f"duplicate {kind} identifier {entity_id!r}",
                path=item_path,
            )
        seen_ids.add(entity_id)
        records.append(record)
    records.sort(key=lambda record: getattr(record, id_field))
    return tuple(records)


def _build_alias_index(
    kind: str,
    records: Sequence[Any],
    declarations: tuple[AmbiguousAliasDeclaration, ...],
) -> Mapping[tuple[str, str], tuple[str, ...]]:
    id_field = _KIND_RECORD_ID_FIELDS[kind]
    occurrences: dict[str, set[str]] = {}
    for record in records:
        entity_id = getattr(record, id_field)
        for alias in record.aliases:
            occurrences.setdefault(alias, set()).add(entity_id)
    declared_by_alias = {item.alias: item for item in declarations}
    for alias, entity_ids in occurrences.items():
        declaration = declared_by_alias.get(alias)
        if declaration is None:
            if len(entity_ids) > 1:
                raise RegistryValidationError(
                    ERROR_ALIAS_CONFLICT,
                    f"alias {alias!r} maps to multiple identities without an ambiguity declaration",
                    path=f"{kind}.aliases",
                )
            continue
        if not entity_ids.issubset(set(declaration.target_ids)):
            raise RegistryValidationError(
                ERROR_ALIAS_CONFLICT,
                f"alias {alias!r} has undeclared additional identity",
                path=f"{kind}.aliases",
            )
    effective: dict[tuple[str, str], tuple[str, ...]] = {}
    all_aliases = set(occurrences) | set(declared_by_alias)
    for alias in sorted(all_aliases):
        declaration = declared_by_alias.get(alias)
        if declaration is not None:
            effective[(kind, alias)] = declaration.target_ids
        else:
            effective[(kind, alias)] = tuple(sorted(occurrences[alias]))
    return MappingProxyType(effective)


def _parse_document_set(
    documents: Mapping[str, Any], *, verify_manifest: bool
) -> RegistryBundle:
    if not isinstance(documents, Mapping):
        raise RegistryFormatError(
            ERROR_INVALID_ROOT, "registry bundle must be a mapping of documents"
        )
    provided = set(documents.keys())
    missing = sorted(_DOCUMENT_KEYS - provided)
    if missing:
        raise RegistryFormatError(
            ERROR_MISSING_DOCUMENT,
            f"missing registry document(s): {', '.join(missing)}",
        )
    extra = sorted(provided - _DOCUMENT_KEYS)
    if extra:
        raise RegistryFormatError(
            ERROR_INVALID_ROOT,
            f"unexpected registry document(s): {', '.join(str(item) for item in extra)}",
        )

    validated_docs: dict[str, Mapping[str, Any]] = {}
    for key in sorted(_DOCUMENT_KEYS):
        validated_docs[key] = _validate_document_version(
            documents[key], key
        )

    (
        declared_snapshot_id,
        generated_at,
        sources,
        declared_counts,
    ) = _parse_manifest(validated_docs["manifest"], "manifest")

    authors = _parse_collection(
        validated_docs[KIND_AUTHORS], KIND_AUTHORS, _parse_author
    )
    organizations = _parse_collection(
        validated_docs[KIND_ORGANIZATIONS],
        KIND_ORGANIZATIONS,
        _parse_organization,
    )
    labs = _parse_collection(validated_docs[KIND_LABS], KIND_LABS, _parse_lab)
    projects = _parse_collection(
        validated_docs[KIND_PROJECTS], KIND_PROJECTS, _parse_project
    )

    if not authors and not organizations and not labs and not projects:
        raise RegistryValidationError(
            ERROR_EMPTY_BUNDLE,
            "registry bundle must contain at least one entity",
        )

    collections = {
        KIND_AUTHORS: authors,
        KIND_ORGANIZATIONS: organizations,
        KIND_LABS: labs,
        KIND_PROJECTS: projects,
    }
    maps = {
        kind: {
            getattr(record, _KIND_RECORD_ID_FIELDS[kind]): record
            for record in collections[kind]
        }
        for kind in REGISTRY_ENTITY_KINDS
    }
    ambiguous: dict[str, tuple[AmbiguousAliasDeclaration, ...]] = {}
    for kind in REGISTRY_ENTITY_KINDS:
        declarations = _parse_ambiguous_declarations(
            validated_docs[kind], kind, kind
        )
        known_ids = maps[kind]
        for declaration in declarations:
            for target_id in declaration.target_ids:
                if target_id not in known_ids:
                    raise RegistryValidationError(
                        ERROR_MISSING_REFERENCE,
                        f"ambiguous alias target {target_id!r} does not exist in {kind}",
                        path=f"{kind}.ambiguous_aliases[{declaration.alias!r}]",
                    )
        ambiguous[kind] = declarations

    for author in authors:
        for organization_id in author.organization_ids:
            if organization_id not in maps[KIND_ORGANIZATIONS]:
                raise RegistryValidationError(
                    ERROR_MISSING_REFERENCE,
                    f"organization reference {organization_id!r} does not exist",
                    path=f"authors[{author.openalex_id!r}].organization_ids",
                )
        for lab_id in author.lab_ids:
            if lab_id not in maps[KIND_LABS]:
                raise RegistryValidationError(
                    ERROR_MISSING_REFERENCE,
                    f"lab reference {lab_id!r} does not exist",
                    path=f"authors[{author.openalex_id!r}].lab_ids",
                )
        for project_id in author.project_ids:
            if project_id not in maps[KIND_PROJECTS]:
                raise RegistryValidationError(
                    ERROR_MISSING_REFERENCE,
                    f"project reference {project_id!r} does not exist",
                    path=f"authors[{author.openalex_id!r}].project_ids",
                )
    for lab in labs:
        if lab.organization_id not in maps[KIND_ORGANIZATIONS]:
            raise RegistryValidationError(
                ERROR_MISSING_REFERENCE,
                f"organization reference {lab.organization_id!r} does not exist",
                path=f"labs[{lab.lab_id!r}].organization_id",
            )
        for author_id in sorted(set(lab.leader_ids) | set(lab.member_ids)):
            if author_id not in maps[KIND_AUTHORS]:
                raise RegistryValidationError(
                    ERROR_MISSING_REFERENCE,
                    f"author reference {author_id!r} does not exist",
                    path=f"labs[{lab.lab_id!r}]",
                )
    for project in projects:
        if (
            project.organization_id is not None
            and project.organization_id not in maps[KIND_ORGANIZATIONS]
        ):
            raise RegistryValidationError(
                ERROR_MISSING_REFERENCE,
                f"organization reference {project.organization_id!r} does not exist",
                path=f"projects[{project.project_id!r}].organization_id",
            )
        for contributor in project.core_contributors:
            if contributor.author_id not in maps[KIND_AUTHORS]:
                raise RegistryValidationError(
                    ERROR_MISSING_REFERENCE,
                    f"author reference {contributor.author_id!r} does not exist",
                    path=f"projects[{project.project_id!r}].core_contributors",
                )

    alias_index: dict[tuple[str, str], tuple[str, ...]] = {}
    for kind in REGISTRY_ENTITY_KINDS:
        kind_index = _build_alias_index(
            kind, collections[kind], ambiguous[kind]
        )
        alias_index.update(kind_index)

    canonical = _canonical_payload(
        sources, authors, organizations, labs, projects, ambiguous
    )
    snapshot_id = _hash_canonical_payload(canonical)
    actual_counts = {
        kind: len(collections[kind]) for kind in REGISTRY_ENTITY_KINDS
    }
    if verify_manifest:
        if declared_snapshot_id != snapshot_id:
            raise RegistryValidationError(
                ERROR_SNAPSHOT_ID_MISMATCH,
                f"manifest snapshot_id {declared_snapshot_id} does not match computed {snapshot_id}",
                path="manifest.snapshot_id",
            )
        if declared_counts != actual_counts:
            raise RegistryValidationError(
                ERROR_MANIFEST_COUNT_MISMATCH,
                "manifest counts do not match registry contents",
                path="manifest.counts",
            )

    return RegistryBundle(
        schema_version=REGISTRY_SCHEMA_VERSION,
        snapshot_id=snapshot_id,
        generated_at=generated_at,
        sources=sources,
        authors=authors,
        organizations=organizations,
        labs=labs,
        projects=projects,
        ambiguous_aliases=MappingProxyType(ambiguous),
        alias_index=MappingProxyType(alias_index),
        author_map=MappingProxyType(maps[KIND_AUTHORS]),
        organization_map=MappingProxyType(maps[KIND_ORGANIZATIONS]),
        lab_map=MappingProxyType(maps[KIND_LABS]),
        project_map=MappingProxyType(maps[KIND_PROJECTS]),
    )


def parse_registry_bundle(documents: Mapping[str, Any]) -> RegistryBundle:
    """Validate and normalize parsed registry documents against the manifest."""
    return _parse_document_set(documents, verify_manifest=True)


def create_registry_bundle(
    *,
    authors: Sequence[Mapping[str, Any]],
    organizations: Sequence[Mapping[str, Any]],
    labs: Sequence[Mapping[str, Any]],
    projects: Sequence[Mapping[str, Any]],
    sources: Sequence[str],
    generated_at: str,
    ambiguous_aliases: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
) -> RegistryBundle:
    """Build a normalized bundle and compute its canonical manifest identity."""
    declarations = ambiguous_aliases or {}
    if not isinstance(declarations, Mapping):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "ambiguous_aliases must be a mapping by kind"
        )
    unexpected_kinds = sorted(set(declarations.keys()) - set(REGISTRY_ENTITY_KINDS))
    if unexpected_kinds:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"unexpected ambiguous alias kind(s): {', '.join(unexpected_kinds)}",
        )

    def sequence_items(value: Any, path: str) -> list[Any]:
        if isinstance(value, (str, bytes, bytearray)) or not isinstance(
            value, (list, tuple)
        ):
            raise RegistryValidationError(
                ERROR_INVALID_FIELD,
                "expected a list or tuple",
                path=path,
            )
        return list(value)

    def declaration_items(kind: str) -> list[Any]:
        if kind not in declarations:
            return []
        return sequence_items(
            declarations[kind], f"ambiguous_aliases.{kind}"
        )

    placeholder = f"{REGISTRY_SNAPSHOT_PREFIX}{'0' * 64}"
    documents: dict[str, Any] = {
        "manifest": {
            "schema_version": REGISTRY_SCHEMA_VERSION,
            "snapshot_id": placeholder,
            "generated_at": generated_at,
            "sources": sequence_items(sources, "sources"),
            "counts": {kind: 0 for kind in REGISTRY_ENTITY_KINDS},
        },
        KIND_AUTHORS: {
            "schema_version": REGISTRY_SCHEMA_VERSION,
            "authors": sequence_items(authors, "authors"),
            "ambiguous_aliases": declaration_items(KIND_AUTHORS),
        },
        KIND_ORGANIZATIONS: {
            "schema_version": REGISTRY_SCHEMA_VERSION,
            "organizations": sequence_items(organizations, "organizations"),
            "ambiguous_aliases": declaration_items(KIND_ORGANIZATIONS),
        },
        KIND_LABS: {
            "schema_version": REGISTRY_SCHEMA_VERSION,
            "labs": sequence_items(labs, "labs"),
            "ambiguous_aliases": declaration_items(KIND_LABS),
        },
        KIND_PROJECTS: {
            "schema_version": REGISTRY_SCHEMA_VERSION,
            "projects": sequence_items(projects, "projects"),
            "ambiguous_aliases": declaration_items(KIND_PROJECTS),
        },
    }
    return _parse_document_set(documents, verify_manifest=False)


def _reject_json_constant(token: str) -> None:
    raise ValueError(f"non-standard JSON constant {token!r} is forbidden")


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


def _load_json_file(path: Path, *, display_path: str) -> Any:
    try:
        stat = path.stat()
    except FileNotFoundError as exc:
        raise RegistryFormatError(
            ERROR_MISSING_FILE, "registry file does not exist", path=display_path
        ) from exc
    except OSError as exc:
        raise RegistryFormatError(
            ERROR_UNREADABLE_FILE, f"cannot stat registry file: {exc}", path=display_path
        ) from exc
    if not path.is_file():
        raise RegistryFormatError(
            ERROR_MISSING_FILE, "registry path is not a file", path=display_path
        )
    if stat.st_size > MAX_JSON_FILE_BYTES:
        raise RegistryFormatError(
            ERROR_FILE_TOO_LARGE,
            f"registry file exceeds maximum size {MAX_JSON_FILE_BYTES}",
            path=display_path,
        )
    try:
        raw_text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise RegistryFormatError(
            ERROR_UNREADABLE_FILE,
            f"cannot read UTF-8 registry file: {exc}",
            path=display_path,
        ) from exc
    if len(raw_text.encode("utf-8")) > MAX_JSON_FILE_BYTES:
        raise RegistryFormatError(
            ERROR_FILE_TOO_LARGE,
            f"registry file exceeds maximum size {MAX_JSON_FILE_BYTES}",
            path=display_path,
        )
    try:
        parsed = json.loads(
            raw_text,
            parse_constant=_reject_json_constant,
            object_pairs_hook=_reject_duplicate_keys,
        )
    except (ValueError, RecursionError) as exc:
        raise RegistryFormatError(
            ERROR_INVALID_JSON, f"invalid registry JSON: {exc}", path=display_path
        ) from exc
    if _json_depth(parsed) > MAX_JSON_DEPTH:
        raise RegistryFormatError(
            ERROR_INVALID_JSON,
            f"registry JSON exceeds maximum nesting depth {MAX_JSON_DEPTH}",
            path=display_path,
        )
    return parsed


def load_registry_bundle(path: str | Path) -> RegistryBundle:
    """Load, validate, and verify a registry bundle directory."""
    directory = Path(path)
    if not directory.exists():
        raise RegistryFormatError(
            ERROR_MISSING_FILE,
            "registry bundle directory does not exist",
            path=str(directory),
        )
    if not directory.is_dir():
        raise RegistryFormatError(
            ERROR_MISSING_FILE,
            "registry bundle path is not a directory",
            path=str(directory),
        )
    documents: dict[str, Any] = {}
    manifest_path = directory / _MANIFEST_FILENAME
    documents["manifest"] = _load_json_file(
        manifest_path, display_path=_MANIFEST_FILENAME
    )
    for kind in REGISTRY_ENTITY_KINDS:
        filename = f"{kind}.json"
        documents[kind] = _load_json_file(
            directory / filename, display_path=filename
        )
    return parse_registry_bundle(documents)


def write_registry_bundle(directory: str | Path, bundle: RegistryBundle) -> None:
    """Write canonical registry documents for deterministic reload."""
    if not isinstance(bundle, RegistryBundle):
        raise RegistryValidationError(
            ERROR_INVALID_FIELD, "bundle must be a RegistryBundle"
        )
    target = Path(directory)
    target.mkdir(parents=True, exist_ok=True)
    documents = bundle.to_documents()
    ordered = [("manifest", documents["manifest"])]
    ordered.extend(
        (kind, documents[kind]) for kind in REGISTRY_ENTITY_KINDS
    )
    for name, document in ordered:
        filename = _MANIFEST_FILENAME if name == "manifest" else f"{name}.json"
        payload = (
            json.dumps(
                document,
                ensure_ascii=False,
                allow_nan=False,
                sort_keys=True,
                indent=2,
            )
            + "\n"
        )
        (target / filename).write_text(payload, encoding="utf-8")


def _require_kind(kind: str) -> None:
    if kind not in REGISTRY_ENTITY_KINDS:
        raise RegistryValidationError(
            ERROR_INVALID_FIELD,
            f"unknown registry kind {kind!r}",
        )


def _author_dict(record: AuthorRecord) -> dict[str, Any]:
    return {
        "openalex_id": record.openalex_id,
        "name": record.name,
        "aliases": list(record.aliases),
        "organization_ids": list(record.organization_ids),
        "lab_ids": list(record.lab_ids),
        "project_ids": list(record.project_ids),
        "github_login": record.github_login,
        "tier": record.tier,
        "provenance": list(record.provenance),
        "confidence": record.confidence,
        "updated_at": record.updated_at,
    }


def _organization_dict(record: OrganizationRecord) -> dict[str, Any]:
    return {
        "openalex_id": record.openalex_id,
        "name": record.name,
        "aliases": list(record.aliases),
        "type": record.organization_type,
        "focus": list(record.focus),
        "provenance": list(record.provenance),
        "confidence": record.confidence,
        "updated_at": record.updated_at,
    }


def _lab_dict(record: LabRecord) -> dict[str, Any]:
    return {
        "id": record.lab_id,
        "name": record.name,
        "aliases": list(record.aliases),
        "organization_id": record.organization_id,
        "leader_ids": list(record.leader_ids),
        "member_ids": list(record.member_ids),
        "focus": list(record.focus),
        "provenance": list(record.provenance),
        "confidence": record.confidence,
        "updated_at": record.updated_at,
    }


def _project_dict(record: ProjectRecord) -> dict[str, Any]:
    return {
        "project_id": record.project_id,
        "name": record.name,
        "aliases": list(record.aliases),
        "repo": record.repo,
        "urls": list(record.urls),
        "organization_id": record.organization_id,
        "core_contributors": [
            contributor.to_dict() for contributor in record.core_contributors
        ],
        "provenance": list(record.provenance),
        "confidence": record.confidence,
        "updated_at": record.updated_at,
    }


def _canonical_payload(
    sources: tuple[str, ...],
    authors: tuple[AuthorRecord, ...],
    organizations: tuple[OrganizationRecord, ...],
    labs: tuple[LabRecord, ...],
    projects: tuple[ProjectRecord, ...],
    ambiguous_aliases: Mapping[str, tuple[AmbiguousAliasDeclaration, ...]],
) -> dict[str, Any]:
    return {
        "schema_version": REGISTRY_SCHEMA_VERSION,
        "sources": list(sources),
        "authors": [_author_dict(record) for record in authors],
        "organizations": [
            _organization_dict(record) for record in organizations
        ],
        "labs": [_lab_dict(record) for record in labs],
        "projects": [_project_dict(record) for record in projects],
        "ambiguous_aliases": {
            kind: [
                declaration.to_dict()
                for declaration in ambiguous_aliases.get(kind, ())
            ]
            for kind in REGISTRY_ENTITY_KINDS
        },
    }


def _hash_canonical_payload(payload: Mapping[str, Any]) -> str:
    data = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    digest = hashlib.sha256(data).hexdigest()
    return f"{REGISTRY_SNAPSHOT_PREFIX}{digest}"
