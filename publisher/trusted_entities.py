"""Explicit trusted author/institution allowlist matching and score boosting.

The allowlist is generated from public OpenAlex metadata and stored as a plain
JSON snapshot.  Matching is intentionally conservative: normalized full-name
matches only, no fuzzy surname matching.  Publication keeps the model score in
``base_relevance_score`` and records the explicit boost and matches.
"""

from __future__ import annotations

import json
import os
import unicodedata
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping, Sequence

from storage.config import get_repo_root

DEFAULT_TRUSTED_ENTITIES_PATH = Path("ai") / "trusted_entities.json"
DEFAULT_PER_MATCH_BOOST = 1
DEFAULT_MAX_BOOST = 1
DEFAULT_SCORE_CAP = 10
DEFAULT_MIN_RELEVANCE = 7


class TrustedEntitiesError(ValueError):
    """Invalid or unreadable trusted-entities allowlist configuration."""


def normalize_entity_name(value: Any) -> str:
    """Return a case/accent/punctuation-insensitive normalized name."""
    if not isinstance(value, str):
        return ""
    decomposed = unicodedata.normalize("NFKD", value)
    stripped = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    out: list[str] = []
    for ch in stripped.casefold():
        if ch.isalnum():
            out.append(ch)
        else:
            out.append(" ")
    return " ".join("".join(out).split())


def _name_variants(value: str) -> set[str]:
    variants: set[str] = set()
    normalized = normalize_entity_name(value)
    if normalized:
        variants.add(normalized)
    # OpenAlex sometimes includes middle names (e.g. Ion Gabriel Stoica);
    # arXiv author strings usually use first + last name (Ion Stoica).
    if "," in value:
        last_raw, first_raw = value.split(",", 1)
        last = normalize_entity_name(last_raw)
        first = normalize_entity_name(first_raw)
        if first and last:
            variants.add(f"{first} {last}")
    tokens = normalized.split()
    if len(tokens) >= 3:
        variants.add(f"{tokens[0]} {tokens[-1]}")
    return variants


def _normal_number(value: Any, default: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return float(default)
    number = float(value)
    if number != number or number in (float("inf"), float("-inf")):
        return float(default)
    return number


@dataclass(frozen=True)
class TrustedEntityEntry:
    kind: str
    name: str
    openalex_id: str | None
    aliases: tuple[str, ...]
    institutions: tuple[str, ...] = ()


@dataclass(frozen=True)
class TrustedEntities:
    authors: tuple[TrustedEntityEntry, ...]
    institutions: tuple[TrustedEntityEntry, ...]
    author_aliases: Mapping[str, TrustedEntityEntry]
    institution_aliases: Mapping[str, TrustedEntityEntry]
    per_match_boost: float
    max_boost: float
    score_cap: float
    min_relevance: float


def resolve_trusted_entities_path(
    path: str | os.PathLike[str] | None = None,
) -> Path:
    if path is not None:
        return Path(path).expanduser().resolve()
    raw = os.environ.get("TRUSTED_ENTITIES_PATH", "").strip()
    if raw:
        candidate = Path(raw).expanduser()
        if not candidate.is_absolute():
            candidate = get_repo_root() / candidate
        return candidate.resolve()
    return (get_repo_root() / DEFAULT_TRUSTED_ENTITIES_PATH).resolve()


def _parse_entries(
    raw: Any, kind: str
) -> tuple[tuple[TrustedEntityEntry, ...], dict[str, TrustedEntityEntry]]:
    if not isinstance(raw, list):
        raise TrustedEntitiesError(f"trusted entities {kind} must be a list")
    entries: list[TrustedEntityEntry] = []
    candidates: dict[str, list[TrustedEntityEntry]] = {}
    for index, item in enumerate(raw):
        if not isinstance(item, Mapping):
            raise TrustedEntitiesError(f"{kind}[{index}] must be an object")
        name = item.get("name")
        if not isinstance(name, str) or not name.strip():
            raise TrustedEntitiesError(f"{kind}[{index}] missing non-empty name")
        raw_aliases = item.get("aliases")
        if raw_aliases is None:
            raw_aliases = []
        if not isinstance(raw_aliases, list) or not all(
            isinstance(alias, str) for alias in raw_aliases
        ):
            raise TrustedEntitiesError(f"{kind}[{index}].aliases must be a list of strings")
        raw_institutions = item.get("institutions")
        if raw_institutions is None:
            raw_institutions = []
        if not isinstance(raw_institutions, list) or not all(
            isinstance(value, str) and value.strip() for value in raw_institutions
        ):
            raise TrustedEntitiesError(
                f"{kind}[{index}].institutions must be a list of non-empty strings"
            )
        openalex_id = item.get("openalex_id")
        if openalex_id is not None and not isinstance(openalex_id, str):
            raise TrustedEntitiesError(f"{kind}[{index}].openalex_id must be a string")
        variants: set[str] = set()
        for value in [name, *raw_aliases]:
            if isinstance(value, str):
                variants.update(_name_variants(value))
        entry = TrustedEntityEntry(
            kind=kind,
            name=name.strip(),
            openalex_id=openalex_id,
            aliases=tuple(sorted(variants)),
            institutions=tuple(str(value).strip() for value in raw_institutions),
        )
        entries.append(entry)
        for alias in variants:
            candidates.setdefault(alias, []).append(entry)
    unique: dict[str, TrustedEntityEntry] = {}
    for alias, matches in candidates.items():
        distinct = {(entry.kind, entry.name, entry.openalex_id) for entry in matches}
        if len(distinct) == 1:
            unique[alias] = matches[0]
    return tuple(entries), unique


def _parse_trusted_entities(raw: Any) -> TrustedEntities:
    if not isinstance(raw, Mapping):
        raise TrustedEntitiesError("trusted entities root must be an object")
    version = raw.get("schema_version")
    if isinstance(version, bool) or version != 1:
        raise TrustedEntitiesError("trusted entities schema_version must be 1")
    boost = raw.get("boost")
    if boost is None:
        boost = {}
    if not isinstance(boost, Mapping):
        raise TrustedEntitiesError("trusted entities boost must be an object")
    authors, author_aliases = _parse_entries(raw.get("authors", []), "author")
    institutions, institution_aliases = _parse_entries(
        raw.get("institutions", []), "institution"
    )
    return TrustedEntities(
        authors=authors,
        institutions=institutions,
        author_aliases=author_aliases,
        institution_aliases=institution_aliases,
        per_match_boost=_normal_number(
            boost.get("per_match"), DEFAULT_PER_MATCH_BOOST
        ),
        max_boost=_normal_number(boost.get("max_boost"), DEFAULT_MAX_BOOST),
        score_cap=_normal_number(boost.get("score_cap"), DEFAULT_SCORE_CAP),
        min_relevance=_normal_number(
            boost.get("min_relevance"), DEFAULT_MIN_RELEVANCE
        ),
    )


@lru_cache(maxsize=8)
def _load_trusted_entities_cached(
    path_text: str, mtime_ns: int, size: int
) -> TrustedEntities:
    del mtime_ns, size  # cache-key material
    try:
        raw = json.loads(Path(path_text).read_text(encoding="utf-8"))
    except OSError as exc:
        raise TrustedEntitiesError(f"cannot read trusted entities file: {exc}") from exc
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedEntitiesError(f"invalid trusted entities JSON: {exc}") from exc
    return _parse_trusted_entities(raw)


def load_trusted_entities(
    path: str | os.PathLike[str] | None = None,
) -> TrustedEntities:
    resolved = resolve_trusted_entities_path(path)
    try:
        stat = resolved.stat()
    except OSError as exc:
        raise TrustedEntitiesError(
            f"trusted entities file not found: {resolved}"
        ) from exc
    if not resolved.is_file():
        raise TrustedEntitiesError(f"trusted entities path is not a file: {resolved}")
    return _load_trusted_entities_cached(str(resolved), stat.st_mtime_ns, stat.st_size)


def match_trusted_entities(
    entities: TrustedEntities,
    authors: Sequence[Any],
    affiliations: Sequence[Any] = (),
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    matched_authors: list[str] = []
    seen_author_keys: set[tuple[str, str | None]] = set()
    associated_institutions: set[str] = set()
    for author in authors:
        if not isinstance(author, str):
            continue
        entry: TrustedEntityEntry | None = None
        for variant in _name_variants(author):
            candidate = entities.author_aliases.get(variant)
            if candidate is not None:
                entry = candidate
                break
        if entry is None:
            continue
        key = (entry.name, entry.openalex_id)
        if key not in seen_author_keys:
            seen_author_keys.add(key)
            matched_authors.append(entry.name)
        associated_institutions.update(entry.institutions)
    matched_institutions: list[str] = list(associated_institutions)
    seen_institutions = set(matched_institutions)
    for affiliation in affiliations:
        if not isinstance(affiliation, str):
            continue
        for variant in _name_variants(affiliation):
            entry = entities.institution_aliases.get(variant)
            if entry is not None and entry.name not in seen_institutions:
                seen_institutions.add(entry.name)
                matched_institutions.append(entry.name)
    return tuple(sorted(matched_authors)), tuple(sorted(matched_institutions))


def apply_relevance_boost(
    base_relevance: Any,
    authors: Sequence[Any],
    *,
    affiliations: Sequence[Any] = (),
    entities: TrustedEntities | None = None,
    path: str | os.PathLike[str] | None = None,
) -> tuple[Any, dict[str, Any]]:
    """Return (boosted_score, provenance_fields); invalid/base-low scores unchanged."""
    if base_relevance is None or isinstance(base_relevance, bool):
        return base_relevance, {}
    if not isinstance(base_relevance, (int, float)):
        return base_relevance, {}
    if base_relevance != base_relevance or base_relevance in (float("inf"), float("-inf")):
        return base_relevance, {}
    effective = entities if entities is not None else load_trusted_entities(path)
    if base_relevance < effective.min_relevance:
        return base_relevance, {}
    matched_authors, matched_institutions = match_trusted_entities(
        effective, authors, affiliations
    )
    associated_institutions: set[str] = set()
    for entry in effective.authors:
        if entry.name in matched_authors:
            associated_institutions.update(entry.institutions)
    explicit_institution_matches = [
        name for name in matched_institutions if name not in associated_institutions
    ]
    match_count = len(matched_authors) + len(explicit_institution_matches)
    if match_count <= 0:
        return base_relevance, {}
    boost = min(
        effective.max_boost,
        float(effective.per_match_boost) * float(match_count),
    )
    if boost <= 0:
        return base_relevance, {}
    boosted = min(float(effective.score_cap), float(base_relevance) + boost)
    if boosted == int(boosted):
        boosted = int(boosted)
    if boost == int(boost):
        boost = int(boost)
    fields: dict[str, Any] = {
        "base_relevance_score": base_relevance,
        "trusted_relevance_boost": boost,
        "trusted_author_matches": list(matched_authors),
    }
    if matched_institutions:
        fields["trusted_institution_matches"] = list(matched_institutions)
    return boosted, fields
