"""Pure quality scoring, projection, ordering, and display-only thresholds.

The scoring rule is frozen at v1 in docs/scoring-v1.md.  It consumes pinned
identity/registry/repository/venue evidence and never mutates semantic decision
or stored relevance values, never changes publication winner selection, and
never turns score or coverage into an eligibility gate.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, localcontext
from fractions import Fraction
from functools import lru_cache
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from quality.identity_models import (
    IDENTITY_PROVENANCE_VERIFIED_EXACT,
    IDENTITY_STATUS_CONFLICT,
    IDENTITY_STATUS_VERIFIED,
    IdentityContractError,
    IdentityResolution,
    canonical_arxiv_identity,
)
from quality.registry import RegistryBundle

QUALITY_RULE_VERSION = "v1"

COMPONENT_RELEVANCE = "relevance"
COMPONENT_ENGINEERING_INNOVATION = "engineering_innovation"
COMPONENT_EXPERIMENT_CREDIBILITY = "experiment_credibility"
COMPONENT_AUTHOR = "author_track_record"
COMPONENT_ORGANIZATION = "organization_lab"
COMPONENT_CODE = "code_reproducibility"
COMPONENT_VENUE = "venue"

COMPONENT_ORDER = (
    COMPONENT_RELEVANCE,
    COMPONENT_ENGINEERING_INNOVATION,
    COMPONENT_EXPERIMENT_CREDIBILITY,
    COMPONENT_AUTHOR,
    COMPONENT_ORGANIZATION,
    COMPONENT_CODE,
    COMPONENT_VENUE,
)
QUALITY_WEIGHTS = MappingProxyType(
    {
        COMPONENT_RELEVANCE: 25,
        COMPONENT_ENGINEERING_INNOVATION: 20,
        COMPONENT_EXPERIMENT_CREDIBILITY: 15,
        COMPONENT_AUTHOR: 15,
        COMPONENT_ORGANIZATION: 10,
        COMPONENT_CODE: 10,
        COMPONENT_VENUE: 5,
    }
)

COMPONENT_KNOWN = "known"
COMPONENT_INFERRED = "inferred"
COMPONENT_UNKNOWN = "unknown"
COMPONENT_STATES = frozenset(
    {COMPONENT_KNOWN, COMPONENT_INFERRED, COMPONENT_UNKNOWN}
)

REPOSITORY_ACCESSIBLE = "accessible"
REPOSITORY_ARCHIVED = "archived"
REPOSITORY_INACCESSIBLE = "inaccessible"
REPOSITORY_DECLARED = "declared"
REPOSITORY_VERIFIED_STATES = frozenset(
    {REPOSITORY_ACCESSIBLE, REPOSITORY_ARCHIVED, REPOSITORY_INACCESSIBLE}
)

VENUE_BASIS_COMMENTS = "comments"
VENUE_BASIS_JOURNAL_REF = "journal_ref"
VENUE_BASIS_DOI_ACCEPTANCE = "doi_acceptance"
VENUE_ACCEPTANCE_BASES = frozenset(
    {
        VENUE_BASIS_COMMENTS,
        VENUE_BASIS_JOURNAL_REF,
        VENUE_BASIS_DOI_ACCEPTANCE,
    }
)
VENUE_REJECTED_BASES = frozenset({"doi", "doi_only"})
VENUE_TABLE_VERSION = "v1"
_VENUE_TABLE_PATH = Path(__file__).with_name("venues_v1.json")

STAGE_B_DISABLED_REASON = "stage_b_llm_disabled"


class ScoringInputError(ValueError):
    """Invalid scoring/projection input."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(f"{code}: {message}")


@dataclass(frozen=True)
class RepositoryEvidence:
    project_id: str
    state: str
    verified: bool | None = None
    observed_at: int | None = None


@dataclass(frozen=True)
class VenueEvidence:
    venue_id: str
    year: int
    basis: str
    controlled: bool = False
    verified: bool = False
    observed_at: int | None = None


@dataclass(frozen=True)
class VenueTable:
    table_version: str
    venues: Mapping[str, tuple[int, ...]]
    digest: str


@dataclass(frozen=True)
class ScoringInput:
    arxiv_id: str
    version: int
    analysis_profile: str
    analysis_revision: int | str
    relevance: int | float | None
    decision: str | None = None
    identity: IdentityResolution | None = None
    repositories: Sequence[RepositoryEvidence] = ()
    venues: Sequence[VenueEvidence] = ()
    evidence_cutoff_ms: int | None = None
    stage_b_values: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class ComponentInput:
    name: str
    state: str
    value: float | None = None
    source: str = ""
    matched: Sequence[str] = ()
    reason: str | None = None
    decimal_value: str | None = None


@dataclass(frozen=True)
class ComponentScore:
    name: str
    weight: int
    state: str
    value: float | None
    effective_value: float
    contribution: float
    known: bool
    source: str
    matched: tuple[str, ...]
    reason: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "weight": self.weight,
            "state": self.state,
            "value": self.value,
            "effective_value": self.effective_value,
            "contribution": self.contribution,
            "known": self.known,
            "source": self.source,
            "matched": list(self.matched),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class QualityBreakdown:
    components: Mapping[str, ComponentScore]
    quality_score: float
    quality_coverage: float
    quality_rule_version: str = QUALITY_RULE_VERSION


@dataclass(frozen=True)
class QualityProjection:
    arxiv_id: str
    version: int
    analysis_profile: str
    analysis_revision: int | str
    decision: str | None
    relevance: int | float | None
    quality_score: float
    quality_coverage: float
    quality_rule_version: str
    registry_snapshot_id: str
    evidence_cutoff_ms: int | None
    components: Mapping[str, ComponentScore]
    quality_tags: tuple[str, ...]
    input_fingerprint: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "arxiv_id": self.arxiv_id,
            "version": self.version,
            "analysis_profile": self.analysis_profile,
            "analysis_revision": self.analysis_revision,
            "decision": self.decision,
            "relevance": self.relevance,
            "quality_score": self.quality_score,
            "quality_coverage": self.quality_coverage,
            "quality_rule_version": self.quality_rule_version,
            "registry_snapshot_id": self.registry_snapshot_id,
            "evidence_cutoff_ms": self.evidence_cutoff_ms,
            "quality_components": {
                name: self.components[name].to_dict()
                for name in COMPONENT_ORDER
            },
            "quality_tags": list(self.quality_tags),
            "input_fingerprint": self.input_fingerprint,
        }


@dataclass(frozen=True)
class DisplayThresholds:
    min_score: float | None = None
    min_coverage: float | None = None


def _hash_canonical(payload: Mapping[str, Any]) -> str:
    data = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _as_fraction(value: float | int | str) -> Fraction:
    return Fraction(str(value))


@lru_cache(maxsize=1)
def load_venue_table(path: str | None = None) -> VenueTable:
    table_path = Path(path) if path is not None else _VENUE_TABLE_PATH
    try:
        raw = json.loads(table_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError) as exc:
        raise ScoringInputError(
            "invalid_venue_table", f"cannot load venue table: {exc}"
        ) from exc
    if not isinstance(raw, Mapping):
        raise ScoringInputError("invalid_venue_table", "venue table must be an object")
    schema_version = raw.get("schema_version")
    if (
        isinstance(schema_version, bool)
        or not isinstance(schema_version, int)
        or schema_version != 1
    ):
        raise ScoringInputError("invalid_venue_table", "unsupported venue table schema")
    table_version = raw.get("table_version")
    if not isinstance(table_version, str) or table_version != VENUE_TABLE_VERSION:
        raise ScoringInputError(
            "invalid_venue_table", "unsupported venue table version"
        )
    entries = raw.get("venues")
    if not isinstance(entries, list) or not entries:
        raise ScoringInputError("invalid_venue_table", "venues must be non-empty")
    venues: dict[str, tuple[int, ...]] = {}
    for entry in entries:
        if not isinstance(entry, Mapping):
            raise ScoringInputError("invalid_venue_table", "venue entry must be object")
        venue_id = entry.get("venue_id")
        years = entry.get("years")
        if not isinstance(venue_id, str) or not venue_id.strip():
            raise ScoringInputError("invalid_venue_table", "invalid venue_id")
        if venue_id in venues:
            raise ScoringInputError("invalid_venue_table", "duplicate venue_id")
        if (
            isinstance(years, (str, bytes, bytearray))
            or not isinstance(years, list)
            or not years
            or any(
                isinstance(year, bool)
                or not isinstance(year, int)
                or year < 1900
                or year > 2100
                for year in years
            )
        ):
            raise ScoringInputError("invalid_venue_table", "invalid venue years")
        if len(set(years)) != len(years):
            raise ScoringInputError("invalid_venue_table", "duplicate venue years")
        venues[venue_id] = tuple(sorted(years))
    canonical = {
        "schema_version": 1,
        "table_version": table_version,
        "venues": {key: list(venues[key]) for key in sorted(venues)},
    }
    return VenueTable(
        table_version=VENUE_TABLE_VERSION,
        venues=MappingProxyType(dict(sorted(venues.items()))),
        digest=_hash_canonical(canonical),
    )


def _validate_numeric_unit(value: Any, path: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ScoringInputError("invalid_component_value", f"{path} must be numeric")
    try:
        number = float(value)
    except (OverflowError, ValueError) as exc:
        raise ScoringInputError(
            "invalid_component_value", f"{path} must be finite and within [0, 1]"
        ) from exc
    if not math.isfinite(number) or number < 0.0 or number > 1.0:
        raise ScoringInputError(
            "invalid_component_value",
            f"{path} must be finite and within [0, 1]",
        )
    return number


def _validate_component_input(
    item: Any, expected_name: str | None = None
) -> tuple[ComponentInput, Decimal | None]:
    if not isinstance(item, ComponentInput):
        raise ScoringInputError(
            "invalid_component_input", "component must be a ComponentInput"
        )
    if not isinstance(item.name, str) or item.name not in QUALITY_WEIGHTS:
        raise ScoringInputError(
            "unknown_component", f"unknown component {item.name!r}"
        )
    if expected_name is not None and item.name != expected_name:
        raise ScoringInputError(
            "component_name_mismatch",
            f"component key {expected_name!r} does not match {item.name!r}",
        )
    if not isinstance(item.state, str) or item.state not in COMPONENT_STATES:
        raise ScoringInputError(
            "invalid_component_state", f"invalid state {item.state!r}"
        )
    if isinstance(item.matched, (str, bytes, bytearray)) or not isinstance(
        item.matched, (list, tuple)
    ):
        raise ScoringInputError("invalid_component_matched", "matched must be a sequence")
    if any(not isinstance(value, str) for value in item.matched):
        raise ScoringInputError("invalid_component_matched", "matched must contain strings")
    if item.source is None or not isinstance(item.source, str):
        raise ScoringInputError("invalid_component_source", "source must be a string")
    if item.reason is not None and not isinstance(item.reason, str):
        raise ScoringInputError("invalid_component_reason", "reason must be a string or null")
    validated_decimal: Decimal | None = None
    if item.decimal_value is not None:
        if not isinstance(item.decimal_value, str):
            raise ScoringInputError(
                "invalid_component_value", "decimal_value must be a string or null"
            )
        try:
            decimal_value = Decimal(item.decimal_value)
        except InvalidOperation as exc:
            raise ScoringInputError(
                "invalid_component_value", "decimal_value must be decimal text"
            ) from exc
        if (
            not decimal_value.is_finite()
            or decimal_value < Decimal("0")
            or decimal_value > Decimal("1")
        ):
            raise ScoringInputError(
                "invalid_component_value",
                "decimal_value must be finite and within [0, 1]",
            )
        validated_decimal = decimal_value
    if item.state in {COMPONENT_KNOWN, COMPONENT_INFERRED}:
        numeric_value = _validate_numeric_unit(item.value, f"{item.name}.value")
        if validated_decimal is not None and float(validated_decimal) != numeric_value:
            raise ScoringInputError(
                "invalid_component_value",
                "decimal_value disagrees with numeric component value",
            )
    else:
        validated_decimal = None
    return item, validated_decimal


def score_components(
    components: Mapping[str, ComponentInput] | Sequence[ComponentInput],
) -> QualityBreakdown:
    """Score explicit component inputs using the frozen v1 formula."""
    if sum(QUALITY_WEIGHTS.values()) != 100:
        raise ScoringInputError("invalid_weights", "weights must total 100")
    entries: dict[str, tuple[ComponentInput, Decimal | None]] = {}
    if isinstance(components, Mapping):
        for name, item in components.items():
            if name not in QUALITY_WEIGHTS:
                raise ScoringInputError(
                    "unknown_component", f"unknown component {name!r}"
                )
            entries[name] = _validate_component_input(item, expected_name=name)
    elif isinstance(components, Sequence) and not isinstance(
        components, (str, bytes, bytearray)
    ):
        for item in components:
            validated, validated_decimal = _validate_component_input(item)
            if validated.name in entries:
                raise ScoringInputError(
                    "duplicate_component",
                    f"duplicate component {validated.name!r}",
                )
            entries[validated.name] = (validated, validated_decimal)
    else:
        raise ScoringInputError(
            "invalid_components", "components must be a mapping or sequence"
        )

    scores: dict[str, ComponentScore] = {}
    total = Fraction(0)
    known_weight = 0
    for name in COMPONENT_ORDER:
        weight = QUALITY_WEIGHTS[name]
        entry = entries.get(name)
        if entry is None:
            item = ComponentInput(
                name=name,
                state=COMPONENT_UNKNOWN,
                value=None,
                source="",
                matched=(),
                reason="missing_component",
            )
            validated_decimal = None
        else:
            item, validated_decimal = entry
        if item.state in {COMPONENT_KNOWN, COMPONENT_INFERRED}:
            base_fraction = (
                Fraction(validated_decimal)
                if validated_decimal is not None
                else _as_fraction(float(item.value))
            )
        else:
            base_fraction = None
        if item.state == COMPONENT_KNOWN:
            base_value = float(base_fraction)
            effective = base_fraction
            known = True
            known_weight += weight
        elif item.state == COMPONENT_INFERRED:
            base_value = float(base_fraction)
            effective = min(base_fraction, Fraction(1, 2)) * Fraction(1, 2)
            known = False
        else:
            base_value = None
            effective = Fraction(0)
            known = False
        contribution = Fraction(weight) * effective
        total += contribution
        scores[name] = ComponentScore(
            name=name,
            weight=weight,
            state=item.state,
            value=base_value,
            effective_value=float(effective),
            contribution=float(contribution),
            known=known,
            source=item.source,
            matched=tuple(sorted(set(item.matched))),
            reason=item.reason,
        )
    scaled = total * 100
    rounded_cents = int(scaled + Fraction(1, 2))
    rounded_score = Fraction(rounded_cents, 100)
    coverage = Fraction(known_weight, 100)
    return QualityBreakdown(
        components=MappingProxyType(scores),
        quality_score=float(rounded_score),
        quality_coverage=float(coverage),
        quality_rule_version=QUALITY_RULE_VERSION,
    )


def _validate_revision(value: Any) -> int | str:
    if isinstance(value, bool) or value is None:
        raise ScoringInputError("missing_analysis_revision", "analysis_revision is required")
    if isinstance(value, int):
        if value < 0:
            raise ScoringInputError(
                "invalid_analysis_revision", "integer revision must be non-negative"
            )
        return value
    if isinstance(value, str):
        if not value.strip():
            raise ScoringInputError(
                "missing_analysis_revision", "analysis_revision must be non-blank"
            )
        return value
    raise ScoringInputError(
        "invalid_analysis_revision", "analysis_revision must be int or non-blank string"
    )


def _validate_profile(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ScoringInputError("missing_analysis_profile", "analysis_profile is required")
    return value


def _validate_cutoff(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ScoringInputError(
            "invalid_evidence_cutoff", "evidence_cutoff_ms must be an integer or null"
        )
    return value


def _observation_fresh(observed_at: int | None, cutoff: int | None) -> bool:
    if cutoff is None:
        return True
    if observed_at is None:
        return False
    return observed_at <= cutoff


def _sanitize_relevance(
    relevance: Any,
) -> tuple[ComponentInput, int | float | None, int | float | None]:
    source = "llm"
    if relevance is None:
        return (
            ComponentInput(
                name=COMPONENT_RELEVANCE,
                state=COMPONENT_UNKNOWN,
                value=None,
                source=source,
                reason="missing_relevance",
            ),
            None,
            None,
        )
    if isinstance(relevance, bool) or not isinstance(relevance, (int, float)):
        return (
            ComponentInput(
                name=COMPONENT_RELEVANCE,
                state=COMPONENT_UNKNOWN,
                value=None,
                source=source,
                reason="invalid_relevance",
            ),
            None,
            None,
        )
    try:
        raw_decimal = Decimal(str(relevance))
    except InvalidOperation:
        raw_decimal = Decimal("NaN")
    if not raw_decimal.is_finite():
        return (
            ComponentInput(
                name=COMPONENT_RELEVANCE,
                state=COMPONENT_UNKNOWN,
                value=None,
                source=source,
                reason="invalid_relevance",
            ),
            None,
            None,
        )
    digits = len(raw_decimal.as_tuple().digits)
    with localcontext() as context:
        context.prec = max(60, digits + 20)
        clamped = max(Decimal("0"), min(Decimal("10"), raw_decimal))
        normalized = clamped / Decimal("10")
        normalized_text = str(normalized)
    stored = relevance
    fingerprint_value: int | float = relevance
    return (
        ComponentInput(
            name=COMPONENT_RELEVANCE,
            state=COMPONENT_KNOWN,
            value=float(Decimal(normalized_text)),
            source=source,
            reason=None,
            decimal_value=normalized_text,
        ),
        stored,
        fingerprint_value,
    )


def _identity_evidence_reason(identity: IdentityResolution | None) -> str | None:
    if identity is None:
        return "no_identity_resolution"
    if identity.conflicts or identity.identity_status == IDENTITY_STATUS_CONFLICT:
        return "identity_conflict"
    if identity.identity_status != IDENTITY_STATUS_VERIFIED:
        return "identity_unverified"
    if identity.identity_provenance != IDENTITY_PROVENANCE_VERIFIED_EXACT:
        return "identity_provenance_not_verified_exact"
    return None


def _author_component(identity: IdentityResolution | None) -> ComponentInput:
    reason = _identity_evidence_reason(identity)
    if reason is not None:
        return ComponentInput(
            name=COMPONENT_AUTHOR,
            state=COMPONENT_UNKNOWN,
            source="registry_identity",
            reason=reason,
        )
    values: dict[str, float] = {}
    for match in identity.matched_authors:
        candidate: float | None = None
        if match.tier == "A" or match.project_ids:
            candidate = 1.0
        elif match.tier == "B":
            candidate = 0.4
        if candidate is not None:
            values[match.author_id] = max(values.get(match.author_id, 0.0), candidate)
    for project in identity.matched_projects:
        if project.verified and project.basis == "core_contributor":
            if project.author_id:
                values[project.author_id] = 1.0
    if not values:
        return ComponentInput(
            name=COMPONENT_AUTHOR,
            state=COMPONENT_UNKNOWN,
            source="registry_identity",
            reason="no_verified_author",
        )
    best = max(values.values())
    return ComponentInput(
        name=COMPONENT_AUTHOR,
        state=COMPONENT_KNOWN,
        value=best,
        source="registry_identity",
        matched=tuple(values.keys()),
    )


def _organization_component(identity: IdentityResolution | None) -> ComponentInput:
    reason = _identity_evidence_reason(identity)
    if reason is not None:
        return ComponentInput(
            name=COMPONENT_ORGANIZATION,
            state=COMPONENT_UNKNOWN,
            source="registry_identity",
            reason=reason,
        )
    lab_ids = sorted({match.lab_id for match in identity.matched_labs})
    org_ids = sorted({match.openalex_id for match in identity.matched_organizations})
    matched = tuple(sorted(set(lab_ids) | set(org_ids)))
    if lab_ids:
        return ComponentInput(
            name=COMPONENT_ORGANIZATION,
            state=COMPONENT_KNOWN,
            value=1.0,
            source="registry_identity",
            matched=matched,
        )
    if org_ids:
        return ComponentInput(
            name=COMPONENT_ORGANIZATION,
            state=COMPONENT_KNOWN,
            value=0.8,
            source="registry_identity",
            matched=matched,
        )
    return ComponentInput(
        name=COMPONENT_ORGANIZATION,
        state=COMPONENT_UNKNOWN,
        source="registry_identity",
        reason="no_verified_affiliation",
    )


def _validate_repository_evidence(
    input_value: ScoringInput, registry: RegistryBundle
) -> tuple[RepositoryEvidence, ...]:
    raw = input_value.repositories
    if isinstance(raw, (str, bytes, bytearray)) or not isinstance(
        raw, (list, tuple)
    ):
        raise ScoringInputError(
            "invalid_repositories", "repositories must be a sequence"
        )
    validated: list[RepositoryEvidence] = []
    for item in raw:
        if not isinstance(item, RepositoryEvidence):
            raise ScoringInputError(
                "invalid_repositories", "repositories must contain RepositoryEvidence"
            )
        if not isinstance(item.project_id, str) or not item.project_id.strip():
            raise ScoringInputError(
                "invalid_repository_project", "project_id must be non-empty"
            )
        if registry.get_project(item.project_id) is None:
            raise ScoringInputError(
                "unknown_repository_project",
                f"project {item.project_id!r} is not in registry",
            )
        if not isinstance(item.verified, bool):
            raise ScoringInputError(
                "invalid_repository_verified", "verified must be boolean"
            )
        if not isinstance(item.state, str):
            raise ScoringInputError(
                "invalid_repository_state", "state must be a string"
            )
        if item.verified and item.state not in REPOSITORY_VERIFIED_STATES:
            raise ScoringInputError(
                "invalid_repository_state", f"invalid verified state {item.state!r}"
            )
        if not item.verified and item.state != REPOSITORY_DECLARED:
            raise ScoringInputError(
                "invalid_repository_state",
                "unverified repository evidence must use state 'declared'",
            )
        if item.observed_at is not None and (
            isinstance(item.observed_at, bool) or not isinstance(item.observed_at, int)
        ):
            raise ScoringInputError(
                "invalid_repository_observed_at", "observed_at must be int or null"
            )
        validated.append(item)
    return tuple(validated)


def _validate_venue_evidence(input_value: ScoringInput) -> tuple[VenueEvidence, ...]:
    raw = input_value.venues
    if isinstance(raw, (str, bytes, bytearray)) or not isinstance(
        raw, (list, tuple)
    ):
        raise ScoringInputError("invalid_venues", "venues must be a sequence")
    validated: list[VenueEvidence] = []
    for item in raw:
        if not isinstance(item, VenueEvidence):
            raise ScoringInputError(
                "invalid_venues", "venues must contain VenueEvidence"
            )
        if not isinstance(item.venue_id, str) or not item.venue_id.strip():
            raise ScoringInputError(
                "invalid_venue_id", "venue_id must be non-empty"
            )
        if (
            isinstance(item.year, bool)
            or not isinstance(item.year, int)
            or item.year < 1900
            or item.year > 2100
        ):
            raise ScoringInputError(
                "invalid_venue_year", "year must be an integer within [1900, 2100]"
            )
        if not isinstance(item.basis, str):
            raise ScoringInputError("invalid_venue_basis", "basis must be a string")
        if not isinstance(item.controlled, bool) or not isinstance(item.verified, bool):
            raise ScoringInputError(
                "invalid_venue_flags", "controlled and verified must be boolean"
            )
        if item.observed_at is not None and (
            isinstance(item.observed_at, bool) or not isinstance(item.observed_at, int)
        ):
            raise ScoringInputError(
                "invalid_venue_observed_at", "observed_at must be int or null"
            )
        validated.append(item)
    return tuple(validated)


def _code_component(
    input_value: ScoringInput,
    registry: RegistryBundle,
    repositories: tuple[RepositoryEvidence, ...],
    cutoff: int | None,
) -> ComponentInput:
    fresh = [
        item
        for item in repositories
        if _observation_fresh(item.observed_at, cutoff)
    ]
    verified_projects = {
        item.project_id for item in fresh if item.verified
    }
    candidates: list[tuple[float, str, str]] = []
    for item in fresh:
        if not item.verified:
            if item.project_id in verified_projects:
                continue
            candidates.append((0.5, COMPONENT_INFERRED, item.project_id))
            continue
        if item.state == REPOSITORY_ACCESSIBLE:
            candidates.append((1.0, COMPONENT_KNOWN, item.project_id))
        elif item.state == REPOSITORY_ARCHIVED:
            candidates.append((0.25, COMPONENT_KNOWN, item.project_id))
        else:
            candidates.append((0.0, COMPONENT_KNOWN, item.project_id))
    if input_value.identity is not None and _identity_evidence_reason(input_value.identity) is None:
        seen_declared = set()
        for match in input_value.identity.matched_projects:
            if match.verified or match.basis != "declared_repository_url":
                continue
            if match.project_id in verified_projects or match.project_id in seen_declared:
                continue
            if registry.get_project(match.project_id) is None:
                continue
            seen_declared.add(match.project_id)
            candidates.append((0.5, COMPONENT_INFERRED, match.project_id))
    if not candidates:
        reason = "no_repository_evidence"
        if input_value.identity is not None and any(
            match.basis == "declared_repository_url" and not match.verified
            for match in input_value.identity.matched_projects
        ):
            identity_reason = _identity_evidence_reason(input_value.identity)
            if identity_reason is not None and identity_reason != "no_identity_resolution":
                reason = identity_reason
        return ComponentInput(
            name=COMPONENT_CODE,
            state=COMPONENT_UNKNOWN,
            source="repository_evidence",
            reason=reason,
        )
    best_value = max(item[0] for item in candidates)
    best_states = {
        item[1]
        for item in candidates
        if item[0] == best_value
    }
    state = COMPONENT_KNOWN if COMPONENT_KNOWN in best_states else COMPONENT_INFERRED
    return ComponentInput(
        name=COMPONENT_CODE,
        state=state,
        value=best_value,
        source="repository_evidence",
        matched=tuple(sorted({item[2] for item in candidates})),
    )


def _venue_component(
    venues: tuple[VenueEvidence, ...],
    cutoff: int | None,
    table: VenueTable,
) -> ComponentInput:
    accepted = sorted(
        {
            item.venue_id
            for item in venues
            if _observation_fresh(item.observed_at, cutoff)
            and item.controlled
            and item.verified
            and item.basis in VENUE_ACCEPTANCE_BASES
            and item.venue_id in table.venues
            and item.year in table.venues[item.venue_id]
        }
    )
    if not accepted:
        return ComponentInput(
            name=COMPONENT_VENUE,
            state=COMPONENT_UNKNOWN,
            source="venue_evidence",
            reason="no_controlled_venue_acceptance",
        )
    return ComponentInput(
        name=COMPONENT_VENUE,
        state=COMPONENT_KNOWN,
        value=1.0,
        source="venue_evidence",
        matched=tuple(accepted),
    )


def _quality_tags(components: Mapping[str, ComponentScore]) -> tuple[str, ...]:
    tags: set[str] = set()
    author = components[COMPONENT_AUTHOR]
    organization = components[COMPONENT_ORGANIZATION]
    code = components[COMPONENT_CODE]
    venue = components[COMPONENT_VENUE]
    if author.known:
        tags.add("verified_author")
        if author.value == 1.0:
            tags.add("trusted_author")
    if organization.known:
        tags.add("verified_organization")
        if organization.value == 1.0:
            tags.add("verified_lab")
    if code.known:
        tags.add("verified_repo")
    if code.state == COMPONENT_INFERRED:
        tags.add("declared_repo")
    if venue.known:
        tags.add("verified_venue")
    if (
        components[COMPONENT_ENGINEERING_INNOVATION].state == COMPONENT_UNKNOWN
        and components[COMPONENT_EXPERIMENT_CREDIBILITY].state == COMPONENT_UNKNOWN
    ):
        tags.add("abstract_only")
    if any(component.state == COMPONENT_INFERRED for component in components.values()):
        tags.add("inferred_evidence")
    return tuple(sorted(tags))


def _repository_payload(item: RepositoryEvidence) -> dict[str, Any]:
    return {
        "project_id": item.project_id,
        "state": item.state,
        "verified": item.verified,
        "observed_at": item.observed_at,
    }


def _venue_payload(item: VenueEvidence) -> dict[str, Any]:
    return {
        "venue_id": item.venue_id,
        "year": item.year,
        "basis": item.basis,
        "controlled": item.controlled,
        "verified": item.verified,
        "observed_at": item.observed_at,
    }


def _canonical_sorted_items(items: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    canonical: dict[str, dict[str, Any]] = {}
    for item in items:
        payload = dict(item)
        key = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
        canonical[key] = payload
    return [canonical[key] for key in sorted(canonical)]


def project_quality(
    input_value: ScoringInput, registry: RegistryBundle
) -> QualityProjection:
    """Project frozen v1 component scores and fingerprint from pinned evidence."""
    if not isinstance(input_value, ScoringInput):
        raise ScoringInputError("invalid_scoring_input", "expected ScoringInput")
    if not isinstance(registry, RegistryBundle):
        raise ScoringInputError("invalid_registry", "expected RegistryBundle")
    try:
        base_id, version = canonical_arxiv_identity(
            input_value.arxiv_id, input_value.version
        )
    except IdentityContractError as exc:
        raise ScoringInputError(
            "invalid_arxiv_identity", str(exc)
        ) from exc
    profile = _validate_profile(input_value.analysis_profile)
    revision = _validate_revision(input_value.analysis_revision)
    cutoff = _validate_cutoff(input_value.evidence_cutoff_ms)
    if input_value.decision is not None and not isinstance(input_value.decision, str):
        raise ScoringInputError("invalid_decision", "decision must be a string or null")
    if input_value.stage_b_values is not None:
        if not isinstance(input_value.stage_b_values, Mapping):
            raise ScoringInputError(
                "invalid_stage_b_values", "stage_b_values must be a mapping or null"
            )
        if input_value.stage_b_values:
            raise ScoringInputError(
                "stage_b_disabled", "Stage B values are unavailable while disabled"
            )
    identity = input_value.identity
    if identity is not None:
        if not isinstance(identity, IdentityResolution):
            raise ScoringInputError(
                "invalid_identity", "identity must be an IdentityResolution or null"
            )
        if (
            not isinstance(identity.version, int)
            or isinstance(identity.version, bool)
            or identity.arxiv_id != base_id
            or identity.version != version
        ):
            raise ScoringInputError(
                "identity_version_mismatch",
                "identity resolution must match the projected paper version",
            )
        if identity.registry_snapshot_id != registry.snapshot_id:
            raise ScoringInputError(
                "identity_registry_mismatch",
                "identity resolution must match the scoring registry snapshot",
            )
        if (
            identity.evidence_cutoff_ms is not None
            and (
                not isinstance(identity.evidence_cutoff_ms, int)
                or isinstance(identity.evidence_cutoff_ms, bool)
            )
        ) or identity.evidence_cutoff_ms != cutoff:
            raise ScoringInputError(
                "identity_cutoff_mismatch",
                "identity resolution must be pinned to the projection cutoff",
            )
    if input_value.repositories is None or input_value.venues is None:
        raise ScoringInputError(
            "invalid_evidence", "repositories and venues must be sequences"
        )
    repositories = _validate_repository_evidence(input_value, registry)
    venues = _validate_venue_evidence(input_value)
    venue_table = load_venue_table()

    relevance_input, stored_relevance, fingerprint_relevance = _sanitize_relevance(
        input_value.relevance
    )
    component_inputs: dict[str, ComponentInput] = {
        COMPONENT_RELEVANCE: relevance_input,
        COMPONENT_ENGINEERING_INNOVATION: ComponentInput(
            name=COMPONENT_ENGINEERING_INNOVATION,
            state=COMPONENT_UNKNOWN,
            source="none",
            reason=STAGE_B_DISABLED_REASON,
        ),
        COMPONENT_EXPERIMENT_CREDIBILITY: ComponentInput(
            name=COMPONENT_EXPERIMENT_CREDIBILITY,
            state=COMPONENT_UNKNOWN,
            source="none",
            reason=STAGE_B_DISABLED_REASON,
        ),
        COMPONENT_AUTHOR: _author_component(identity),
        COMPONENT_ORGANIZATION: _organization_component(identity),
        COMPONENT_CODE: _code_component(input_value, registry, repositories, cutoff),
        COMPONENT_VENUE: _venue_component(venues, cutoff, venue_table),
    }
    breakdown = score_components(component_inputs)
    tags = _quality_tags(breakdown.components)
    fingerprint_payload = {
        "quality_rule_version": QUALITY_RULE_VERSION,
        "registry_snapshot_id": registry.snapshot_id,
        "registry_schema_version": registry.schema_version,
        "venue_table_version": venue_table.table_version,
        "venue_table_digest": venue_table.digest,
        "evidence_cutoff_ms": cutoff,
        "winner": {
            "arxiv_id": base_id,
            "version": version,
            "analysis_profile": profile,
            "analysis_revision": revision,
        },
        "semantic": {
            "decision": input_value.decision,
            "relevance": fingerprint_relevance,
        },
        "identity": {
            "resolution_fingerprint": (
                identity.resolution_fingerprint if identity is not None else None
            ),
            "identity_status": (
                identity.identity_status if identity is not None else None
            ),
        },
        "repositories": _canonical_sorted_items(
            [_repository_payload(item) for item in repositories]
        ),
        "venues": _canonical_sorted_items(
            [_venue_payload(item) for item in venues]
        ),
        "components": {
            name: breakdown.components[name].to_dict()
            for name in COMPONENT_ORDER
        },
    }
    return QualityProjection(
        arxiv_id=base_id,
        version=version,
        analysis_profile=profile,
        analysis_revision=revision,
        decision=input_value.decision,
        relevance=stored_relevance,
        quality_score=breakdown.quality_score,
        quality_coverage=breakdown.quality_coverage,
        quality_rule_version=breakdown.quality_rule_version,
        registry_snapshot_id=registry.snapshot_id,
        evidence_cutoff_ms=cutoff,
        components=breakdown.components,
        quality_tags=tags,
        input_fingerprint=_hash_canonical(fingerprint_payload),
    )


def quality_sort_key(
    projection: QualityProjection,
) -> tuple[float, float, int, Decimal, str]:
    if not isinstance(projection, QualityProjection):
        raise ScoringInputError("invalid_projection", "expected QualityProjection")
    relevance_value: Decimal | None = None
    relevance_input = projection.relevance
    if not isinstance(relevance_input, bool) and isinstance(
        relevance_input, (int, float)
    ):
        try:
            candidate = Decimal(str(relevance_input))
        except InvalidOperation:
            candidate = Decimal("NaN")
        if candidate.is_finite():
            relevance_value = candidate
    if relevance_value is None:
        return (
            -projection.quality_score,
            -projection.quality_coverage,
            1,
            Decimal("0"),
            projection.arxiv_id,
        )
    return (
        -projection.quality_score,
        -projection.quality_coverage,
        0,
        relevance_value.copy_negate(),
        projection.arxiv_id,
    )


def rank_quality_projections(
    projections: Sequence[QualityProjection],
) -> tuple[QualityProjection, ...]:
    if isinstance(projections, (str, bytes, bytearray)):
        raise ScoringInputError(
            "invalid_projections", "projections must be a sequence"
        )
    items = tuple(projections)
    if any(not isinstance(item, QualityProjection) for item in items):
        raise ScoringInputError(
            "invalid_projections", "entries must be QualityProjection records"
        )
    return tuple(sorted(items, key=quality_sort_key))


def _validate_thresholds(thresholds: DisplayThresholds | None) -> tuple[float | None, float | None]:
    if thresholds is None:
        return None, None
    if not isinstance(thresholds, DisplayThresholds):
        raise ScoringInputError(
            "invalid_thresholds", "thresholds must be DisplayThresholds or null"
        )
    min_score = thresholds.min_score
    min_coverage = thresholds.min_coverage
    if min_score is not None:
        if isinstance(min_score, bool) or not isinstance(min_score, (int, float)):
            raise ScoringInputError("invalid_thresholds", "min_score must be numeric")
        try:
            min_score = float(min_score)
        except (OverflowError, ValueError) as exc:
            raise ScoringInputError(
                "invalid_thresholds", "min_score must be finite and within [0, 100]"
            ) from exc
        if not math.isfinite(min_score) or min_score < 0.0 or min_score > 100.0:
            raise ScoringInputError(
                "invalid_thresholds", "min_score must be within [0, 100]"
            )
    if min_coverage is not None:
        if isinstance(min_coverage, bool) or not isinstance(min_coverage, (int, float)):
            raise ScoringInputError(
                "invalid_thresholds", "min_coverage must be numeric"
            )
        try:
            min_coverage = float(min_coverage)
        except (OverflowError, ValueError) as exc:
            raise ScoringInputError(
                "invalid_thresholds", "min_coverage must be finite and within [0, 1]"
            ) from exc
        if not math.isfinite(min_coverage) or min_coverage < 0.0 or min_coverage > 1.0:
            raise ScoringInputError(
                "invalid_thresholds", "min_coverage must be within [0, 1]"
            )
    return min_score, min_coverage


def passes_display_thresholds(
    projection: QualityProjection, thresholds: DisplayThresholds | None = None
) -> bool:
    if not isinstance(projection, QualityProjection):
        raise ScoringInputError("invalid_projection", "expected QualityProjection")
    min_score, min_coverage = _validate_thresholds(thresholds)
    if min_score is not None and projection.quality_score < min_score:
        return False
    if min_coverage is not None and projection.quality_coverage < min_coverage:
        return False
    return True


def filter_for_display(
    projections: Sequence[QualityProjection],
    thresholds: DisplayThresholds | None = None,
) -> tuple[QualityProjection, ...]:
    if isinstance(projections, (str, bytes, bytearray)):
        raise ScoringInputError(
            "invalid_projections", "projections must be a sequence"
        )
    items = tuple(projections)
    _validate_thresholds(thresholds)
    if any(not isinstance(item, QualityProjection) for item in items):
        raise ScoringInputError(
            "invalid_projections", "entries must be QualityProjection records"
        )
    return tuple(
        projection
        for projection in items
        if passes_display_thresholds(projection, thresholds)
    )
