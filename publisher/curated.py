"""Curated publication configuration, winner gate, projection, and fingerprints."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sqlite3
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from quality.authorization import (
    load_current_verified_metadata,
    load_current_verified_observations,
)
from quality.identity import (
    AnalysisCandidate,
    IdentityContractError,
    curated_publishable,
    metadata_observation_fingerprint,
    pre_analysis_eligible,
)
from quality.identity_models import QUALIFYING_ENDORSEMENTS
from quality.registry import RegistryBundle, RegistryError, load_registry_bundle
from quality.scoring import (
    QUALITY_RULE_VERSION,
    REPOSITORY_DECLARED,
    QualityProjection,
    RepositoryEvidence,
    ScoringInput,
    ScoringInputError,
    VenueTable,
    load_venue_table,
    project_quality,
    quality_sort_key,
)
from quality.scoring_evidence import (
    load_repository_attempt_rows,
    project_matches_repo as _project_matches_repo,
    repository_evidence_from_observations,
    venue_evidence_from_metadata,
)
from storage.schema import (
    dumps_json_strict,
    is_valid_date_str,
    parse_json_strict,
    parse_managed_english_filename,
)


_SHA256_RE = re.compile(r"\Asha256:[0-9a-f]{64}\Z")
CURATED_CUTOFF_KEY = "quality_curated_evidence_cutoff_v1"
_CURATED_REQUIRED_FIELDS = (
    "curated",
    "quality_rank",
    "quality_score",
    "quality_coverage",
    "quality_rule_version",
    "quality_components",
    "quality_tags",
    "registry_matches",
    "identity_resolution",
    "registry_snapshot_id",
    "evidence_cutoff_ms",
    "input_fingerprint",
)
_LEGACY_BOOST_FIELDS = (
    "base_relevance_score",
    "trusted_relevance_boost",
    "trusted_author_matches",
    "trusted_institution_matches",
)
_IDENTITY_RESOLUTION_REQUIRED_FIELDS = (
    "identity_status",
    "method",
    "work_id",
    "provider",
    "title_match",
    "matched_authors",
    "matched_organizations",
    "matched_labs",
    "matched_projects",
    "ambiguous_authors",
    "conflicts",
    "endorsements",
    "confidence",
    "identity_provenance",
    "registry_snapshot_id",
    "evidence_cutoff_ms",
    "resolution_fingerprint",
    "metadata_observation_fingerprint",
)


def validate_curated_record_fields(record: Mapping[str, Any]) -> None:
    for key in _CURATED_REQUIRED_FIELDS:
        if key not in record:
            raise _publisher_error(f"curated record missing field: {key}")
    for key in _LEGACY_BOOST_FIELDS:
        if key in record:
            raise _publisher_error(f"curated record leaks legacy boost field: {key}")
    if record.get("curated") is not True:
        raise _publisher_error("curated must be true")
    rank = record.get("quality_rank")
    if isinstance(rank, bool) or not isinstance(rank, int) or rank < 1:
        raise _publisher_error("quality_rank must be a positive integer")
    score = record.get("quality_score")
    coverage = record.get("quality_coverage")
    if (
        isinstance(score, bool)
        or not isinstance(score, (int, float))
        or not math.isfinite(float(score))
        or not 0 <= float(score) <= 100
    ):
        raise _publisher_error("quality_score must be a finite number in 0..100")
    if (
        isinstance(coverage, bool)
        or not isinstance(coverage, (int, float))
        or not math.isfinite(float(coverage))
        or not 0 <= float(coverage) <= 1
    ):
        raise _publisher_error("quality_coverage must be a finite number in 0..1")
    rule_version = record.get("quality_rule_version")
    if not isinstance(rule_version, str) or rule_version != QUALITY_RULE_VERSION:
        raise _publisher_error("quality_rule_version must be v1")
    components = record.get("quality_components")
    if not isinstance(components, Mapping) or not components:
        raise _publisher_error("quality_components must be a non-empty object")
    tags = record.get("quality_tags")
    if not isinstance(tags, list) or any(
        not isinstance(tag, str) or not tag for tag in tags
    ):
        raise _publisher_error("quality_tags must be a list of non-empty strings")
    matches = record.get("registry_matches")
    if not isinstance(matches, Mapping):
        raise _publisher_error("registry_matches must be an object")
    for key in ("authors", "organizations", "labs", "projects"):
        values = matches.get(key)
        if not isinstance(values, list) or any(
            not isinstance(value, str) for value in values
        ):
            raise _publisher_error(f"registry_matches.{key} must be a list of strings")
    resolution = record.get("identity_resolution")
    if not isinstance(resolution, Mapping):
        raise _publisher_error("identity_resolution must be an object")
    for key in _IDENTITY_RESOLUTION_REQUIRED_FIELDS:
        if key not in resolution:
            raise _publisher_error(f"identity_resolution missing field: {key}")
    if resolution.get("identity_status") != "identity_verified":
        raise _publisher_error("identity_resolution must be identity_verified")
    if resolution.get("identity_provenance") != "verified_exact":
        raise _publisher_error("identity_resolution must be verified_exact")
    if resolution.get("conflicts") != []:
        raise _publisher_error("identity_resolution conflicts must be empty")
    endorsements = resolution.get("endorsements")
    if (
        not isinstance(endorsements, list)
        or not endorsements
        or any(
            not isinstance(item, str) or item not in QUALIFYING_ENDORSEMENTS
            for item in endorsements
        )
    ):
        raise _publisher_error(
            "identity_resolution endorsements must be non-empty qualifying endorsements"
        )
    for key in (
        "matched_authors",
        "matched_organizations",
        "matched_labs",
        "matched_projects",
    ):
        values = resolution.get(key)
        if not isinstance(values, list) or any(
            not isinstance(item, Mapping) for item in values
        ):
            raise _publisher_error(f"identity_resolution {key} must be a list of objects")
    ambiguous_authors = resolution.get("ambiguous_authors")
    if not isinstance(ambiguous_authors, list) or any(
        not isinstance(item, str) for item in ambiguous_authors
    ):
        raise _publisher_error("identity_resolution ambiguous_authors must be list of strings")
    verified_project_names = {
        str(item["name"])
        for item in resolution["matched_projects"]
        if item.get("verified") is True and isinstance(item.get("name"), str)
    }
    if any(name not in verified_project_names for name in matches["projects"]):
        raise _publisher_error(
            "registry_matches.projects must contain only verified project matches"
        )
    for key in ("resolution_fingerprint", "metadata_observation_fingerprint"):
        value = resolution.get(key)
        if not isinstance(value, str) or not _SHA256_RE.match(value):
            raise _publisher_error(f"identity_resolution {key} must be sha256")
    registry_snapshot = record.get("registry_snapshot_id")
    if not isinstance(registry_snapshot, str) or not _SHA256_RE.match(registry_snapshot):
        raise _publisher_error("registry_snapshot_id must be sha256")
    if resolution.get("registry_snapshot_id") != registry_snapshot:
        raise _publisher_error("identity_resolution registry_snapshot_id mismatch")
    cutoff = record.get("evidence_cutoff_ms")
    if cutoff is not None and (
        isinstance(cutoff, bool) or not isinstance(cutoff, int) or cutoff < 0
    ):
        raise _publisher_error("evidence_cutoff_ms must be a non-negative integer or null")
    if resolution.get("evidence_cutoff_ms") != cutoff:
        raise _publisher_error("identity_resolution evidence_cutoff_ms mismatch")
    fingerprint = record.get("input_fingerprint")
    if not isinstance(fingerprint, str) or not _SHA256_RE.match(fingerprint):
        raise _publisher_error("input_fingerprint must be sha256")


def _publisher_error(message: str) -> Exception:
    from publisher.publisher import PublisherError

    return PublisherError(message)


@dataclass(frozen=True)
class CuratedPublicationConfig:
    curated_only: bool = False
    registry_path: Path | None = None
    rule_version: str = QUALITY_RULE_VERSION
    curated_start_date: str | None = None
    registry: RegistryBundle | None = field(default=None, compare=False, repr=False)
    venue_table: VenueTable | None = field(default=None, compare=False, repr=False)


@dataclass(frozen=True)
class CuratedPublicationContext:
    config: CuratedPublicationConfig
    registry: RegistryBundle
    venue_table: VenueTable


@dataclass(frozen=True)
class _EvaluatedCuratedRow:
    row: dict[str, Any]
    projection: QualityProjection
    identity: Any
    metadata_fingerprint: str
    relevance: int | float | None


def _parse_bool(value: bool | str | None, name: str, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        text = value.strip().lower()
        if text in ("1", "true", "yes", "on"):
            return True
        if text in ("0", "false", "no", "off"):
            return False
    raise _publisher_error(f"Invalid boolean for {name}={value!r}")


def _load_curated_resources(
    registry_path: Path | None, rule_version: str
) -> tuple[RegistryBundle, VenueTable]:
    if rule_version != QUALITY_RULE_VERSION:
        raise _publisher_error(
            f"Unsupported QUALITY_RANKING_RULE_VERSION={rule_version!r}; expected {QUALITY_RULE_VERSION!r}"
        )
    if registry_path is None:
        raise _publisher_error(
            "Curated publication requires QUALITY_RANKING_REGISTRY_DIR"
        )
    try:
        registry = load_registry_bundle(registry_path)
    except (RegistryError, OSError, ValueError, UnicodeError) as exc:
        raise _publisher_error(f"Invalid curated registry bundle: {exc}") from exc
    try:
        venue_table = load_venue_table()
    except (ScoringInputError, OSError, ValueError) as exc:
        raise _publisher_error(f"Invalid venue table: {exc}") from exc
    return registry, venue_table


def resolve_curated_config(
    *,
    curated_only: bool | None = None,
    registry_path: str | os.PathLike[str] | None = None,
    rule_version: str | None = None,
    curated_start_date: str | None = None,
) -> CuratedPublicationConfig:
    """Resolve explicit or environment curated-publication settings fail closed."""
    resolved_only = _parse_bool(
        curated_only if curated_only is not None else os.environ.get("QUALITY_CURATED_ONLY"),
        "QUALITY_CURATED_ONLY",
        False,
    )
    raw_registry = (
        registry_path
        if registry_path is not None
        else os.environ.get("QUALITY_RANKING_REGISTRY_DIR")
    )
    resolved_registry_path: Path | None = None
    if raw_registry is not None and str(raw_registry).strip():
        resolved_registry_path = Path(str(raw_registry).strip())
    resolved_rule = (
        rule_version
        if rule_version is not None
        else os.environ.get("QUALITY_RANKING_RULE_VERSION", "").strip()
        or QUALITY_RULE_VERSION
    )
    if not isinstance(resolved_rule, str) or not resolved_rule.strip():
        raise _publisher_error("QUALITY_RANKING_RULE_VERSION must be a non-empty string")
    resolved_rule = resolved_rule.strip()
    raw_start = (
        curated_start_date
        if curated_start_date is not None
        else os.environ.get("QUALITY_CURATED_START_DATE")
    )
    resolved_start: str | None = None
    if raw_start is not None and str(raw_start).strip():
        resolved_start = str(raw_start).strip()
        if not is_valid_date_str(resolved_start):
            raise _publisher_error(
                f"QUALITY_CURATED_START_DATE must be YYYY-MM-DD, got {raw_start!r}"
            )
    if not resolved_only:
        return CuratedPublicationConfig(
            curated_only=False,
            registry_path=resolved_registry_path,
            rule_version=resolved_rule,
            curated_start_date=resolved_start,
        )
    registry, venue_table = _load_curated_resources(
        resolved_registry_path, resolved_rule
    )
    return CuratedPublicationConfig(
        curated_only=True,
        registry_path=resolved_registry_path,
        rule_version=resolved_rule,
        curated_start_date=resolved_start,
        registry=registry,
        venue_table=venue_table,
    )


def load_curated_context(
    config: CuratedPublicationConfig | None,
) -> CuratedPublicationContext | None:
    if config is None:
        return None
    if not isinstance(config, CuratedPublicationConfig):
        raise _publisher_error("curated config must be a CuratedPublicationConfig")
    if not config.curated_only:
        return None
    registry = config.registry
    venue_table = config.venue_table
    if registry is None or venue_table is None:
        registry, venue_table = _load_curated_resources(
            config.registry_path, config.rule_version
        )
    return CuratedPublicationContext(
        config=config, registry=registry, venue_table=venue_table
    )


def _load_curated_evidence_cutoffs(conn: sqlite3.Connection) -> dict[str, int]:
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (CURATED_CUTOFF_KEY,)
    ).fetchone()
    if row is None:
        return {}
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise _publisher_error("corrupt curated evidence cutoff metadata") from exc
    if (
        not isinstance(payload, dict)
        or set(payload.keys()) != {"version", "dates"}
        or payload.get("version") != 1
        or not isinstance(payload.get("dates"), dict)
    ):
        raise _publisher_error("corrupt curated evidence cutoff metadata")
    result: dict[str, int] = {}
    for date_str, cutoff in payload["dates"].items():
        if (
            not isinstance(date_str, str)
            or not is_valid_date_str(date_str)
            or isinstance(cutoff, bool)
            or not isinstance(cutoff, int)
            or cutoff < 0
        ):
            raise _publisher_error("corrupt curated evidence cutoff metadata")
        result[date_str] = int(cutoff)
    return result


def _curated_evidence_high_ts(
    conn: sqlite3.Connection, paper_date: str, now_ms: int
) -> int:
    row = conn.execute(
        """WITH date_papers AS (
               SELECT arxiv_id FROM papers WHERE paper_date = ?
           ),
           date_repos AS (
               SELECT ra.repo_key
                 FROM quality_repository_associations ra
                 JOIN date_papers p ON p.arxiv_id = ra.arxiv_id
               UNION
               SELECT rd.repo_key
                 FROM quality_repository_declarations rd
                 JOIN date_papers p ON p.arxiv_id = rd.arxiv_id
           )
           SELECT MAX(ts) AS high_ts FROM (
               SELECT mo.observed_at AS ts
                 FROM quality_arxiv_metadata_observations mo
                 JOIN date_papers p ON p.arxiv_id = mo.arxiv_id
               UNION ALL
               SELECT io.observed_at AS ts
                 FROM quality_identity_observations io
                 JOIN date_papers p ON p.arxiv_id = io.arxiv_id
               UNION ALL
               SELECT ir.observed_at AS ts
                 FROM quality_identity_resolutions ir
                 JOIN date_papers p ON p.arxiv_id = ir.arxiv_id
               UNION ALL
               SELECT rd.declared_at AS ts
                 FROM quality_repository_declarations rd
                 JOIN date_papers p ON p.arxiv_id = rd.arxiv_id
               UNION ALL
               SELECT ra.started_at AS ts
                 FROM quality_repository_associations ra
                 JOIN date_papers p ON p.arxiv_id = ra.arxiv_id
               UNION ALL
               SELECT ra.ended_at AS ts
                 FROM quality_repository_associations ra
                 JOIN date_papers p ON p.arxiv_id = ra.arxiv_id
                WHERE ra.ended_at IS NOT NULL
               UNION ALL
               SELECT ao.linked_at AS ts
                 FROM quality_repository_association_observations ao
                 JOIN quality_repository_associations ra
                   ON ra.association_id = ao.association_id
                 JOIN date_papers p ON p.arxiv_id = ra.arxiv_id
               UNION ALL
               SELECT ro.observed_at AS ts
                 FROM quality_repository_observations ro
                 JOIN quality_repository_association_observations ao
                   ON ao.observation_id = ro.observation_id
                 JOIN quality_repository_associations ra
                   ON ra.association_id = ao.association_id
                 JOIN date_papers p ON p.arxiv_id = ra.arxiv_id
               UNION ALL
               SELECT e.attempted_at AS ts
                 FROM quality_repository_attempt_events e
                 JOIN date_repos r ON LOWER(r.repo_key) = LOWER(e.repo_key)
               UNION ALL
               SELECT e.definitive_attempted_at AS ts
                 FROM quality_repository_attempt_events e
                 JOIN date_repos r ON LOWER(r.repo_key) = LOWER(e.repo_key)
                WHERE e.definitive_attempted_at IS NOT NULL
               UNION ALL
               SELECT a.last_attempt_at AS ts
                 FROM quality_repository_attempts a
                 JOIN date_repos r ON LOWER(r.repo_key) = LOWER(a.repo_key)
               UNION ALL
               SELECT a.definitive_attempted_at AS ts
                 FROM quality_repository_attempts a
                 JOIN date_repos r ON LOWER(r.repo_key) = LOWER(a.repo_key)
                WHERE a.definitive_attempted_at IS NOT NULL
               UNION ALL
               SELECT ar.updated_at AS ts
                 FROM analysis_results ar
                 JOIN date_papers p ON p.arxiv_id = ar.arxiv_id
           )
           WHERE ts IS NOT NULL AND ts <= ?""",
        (paper_date, int(now_ms)),
    ).fetchone()
    if row is None or row["high_ts"] is None:
        return 0
    return int(row["high_ts"])


def curated_effective_cutoff_ms(
    conn: sqlite3.Connection,
    paper_date: str,
    now_ms: int,
    *,
    cutoffs: Mapping[str, int] | None = None,
) -> int:
    """Return the per-date pinned evidence cutoff, advancing only for visible inputs."""
    current = int(now_ms)
    stored_map = _load_curated_evidence_cutoffs(conn) if cutoffs is None else cutoffs
    stored = stored_map.get(paper_date)
    base = current if stored is None else int(stored)
    high = _curated_evidence_high_ts(conn, paper_date, current)
    return min(current, max(base, high))


def _normalized_curated_cutoffs(
    cutoffs: Mapping[str, int], dates: Iterable[str]
) -> dict[str, int]:
    return {
        str(date_str): int(cutoffs[date_str])
        for date_str in sorted(set(dates))
        if date_str in cutoffs
    }


def _save_curated_evidence_cutoffs_if_changed(
    conn: sqlite3.Connection,
    cutoffs: Mapping[str, int],
    dates: Iterable[str],
) -> None:
    existing = _load_curated_evidence_cutoffs(conn)
    next_map = _normalized_curated_cutoffs(cutoffs, dates)
    if next_map == existing:
        return
    payload = {"version": 1, "dates": next_map}
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (CURATED_CUTOFF_KEY, dumps_json_strict(payload)),
    )


def parse_jsonl_payload(row: Mapping[str, Any], context: str) -> dict[str, Any]:
    try:
        payload = parse_json_strict(row["payload_json"])
    except Exception as exc:
        raise _publisher_error(f"Invalid payload_json for {context}: {exc}") from exc
    if not isinstance(payload, dict):
        raise _publisher_error(f"payload_json must be an object for {context}")
    return payload


def unboosted_relevance(
    row: Mapping[str, Any],
    payload: Mapping[str, Any] | None = None,
) -> int | float | None:
    context = str(row["arxiv_id"])
    if payload is None:
        payload = parse_jsonl_payload(row, context)
    for key in ("legacy_relevance_exact", "base_relevance_score"):
        if key in payload:
            exact = payload[key]
            if exact is not None and (
                isinstance(exact, bool)
                or not isinstance(exact, (int, float))
                or (isinstance(exact, float) and not math.isfinite(exact))
            ):
                raise _publisher_error(
                    f"Invalid {key} type for {context}: {type(exact).__name__}"
                )
            if exact is not None:
                return exact
    raw = row["relevance"]
    if raw is None:
        return None
    if isinstance(raw, bool):
        raise _publisher_error(f"Invalid boolean relevance for {context}")
    if isinstance(raw, (int, float)):
        return raw
    raise _publisher_error(
        f"Invalid relevance type for {context}: {type(raw).__name__}"
    )


def load_curated_repository_evidence(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    registry: RegistryBundle,
    as_of_ms: int,
) -> tuple[RepositoryEvidence, ...]:
    """Load cutoff-bound verified/active repository evidence for one winner version."""
    cutoff = int(as_of_ms)
    declaration_rows = conn.execute(
        """SELECT d.declaration_id, d.repo_key, d.declared_url, d.declared_at,
                  d.declaration_provenance,
                  mo.observed_at AS metadata_observed_at,
                  mo.identity_provenance AS metadata_identity_provenance,
                  mo.source AS metadata_source
           FROM quality_repository_declarations d
           JOIN quality_arxiv_metadata_observations mo
             ON mo.observation_id = d.observation_id
            AND mo.arxiv_id = d.arxiv_id
            AND mo.version = d.version
           WHERE d.arxiv_id = ? AND d.version = ?
             AND mo.observed_at <= ? AND d.declared_at <= ?
           ORDER BY d.declaration_id""",
        (arxiv_id, int(version), cutoff, cutoff),
    ).fetchall()
    association_rows = conn.execute(
        """SELECT repo_key,
                  MAX(CASE WHEN started_at <= ?
                             AND (ended_at IS NULL OR ended_at > ?)
                           THEN 1 ELSE 0 END) AS active,
                  MAX(CASE WHEN ended_at IS NOT NULL AND ended_at <= ?
                           THEN 1 ELSE 0 END) AS ended
           FROM quality_repository_associations
           WHERE arxiv_id = ? AND version = ?
           GROUP BY repo_key""",
        (cutoff, cutoff, cutoff, arxiv_id, int(version)),
    ).fetchall()
    association_states = {
        str(row["repo_key"]).strip().lower(): {
            "active": bool(row["active"]),
            "ended": bool(row["ended"]),
        }
        for row in association_rows
    }
    observation_rows = conn.execute(
        """SELECT DISTINCT a.association_id, o.observation_id, o.repo_key,
                  o.canonical_url, o.archived, o.observed_at, o.fetch_token,
                  o.fact_provenance,
                  a.declaration_provenance AS association_provenance,
                  mo.identity_provenance AS metadata_identity_provenance,
                  mo.source AS metadata_source
           FROM quality_repository_associations a
           JOIN quality_arxiv_metadata_observations mo
             ON mo.observation_id = a.started_observation_id
            AND mo.arxiv_id = a.arxiv_id
            AND mo.version = a.version
           JOIN quality_repository_association_observations ao
             ON ao.association_id = a.association_id
           JOIN quality_repository_observations o
             ON o.observation_id = ao.observation_id
           WHERE a.arxiv_id = ? AND a.version = ?
             AND mo.observed_at <= ?
             AND o.observed_at <= ? AND a.started_at <= ? AND ao.linked_at <= ?
             AND (a.ended_at IS NULL OR a.ended_at > ?)
           ORDER BY o.observation_id""",
        (arxiv_id, int(version), cutoff, cutoff, cutoff, cutoff, cutoff),
    ).fetchall()
    projects = list(registry.projects)
    evidence: list[RepositoryEvidence] = []
    seen: set[tuple[str, str]] = set()
    verified_repo_urls: dict[str, str] = {}
    for row in declaration_rows:
        if (
            row["declaration_provenance"] != "verified_exact"
            or row["metadata_identity_provenance"] != "verified_exact"
            or row["metadata_source"] != "arxiv"
        ):
            continue
        repo_key = str(row["repo_key"]).strip().lower()
        state = association_states.get(repo_key)
        if state is not None and state["ended"] and not state["active"]:
            continue
        url = str(row["declared_url"]).strip().lower()
        verified_repo_urls.setdefault(repo_key, url)
        for project in projects:
            if not _project_matches_repo(project, repo_key, url):
                continue
            marker = (project.project_id, REPOSITORY_DECLARED)
            if marker in seen:
                continue
            seen.add(marker)
            evidence.append(
                RepositoryEvidence(
                    project_id=project.project_id,
                    state=REPOSITORY_DECLARED,
                    verified=False,
                    observed_at=int(row["declared_at"]),
                )
            )
    eligible_observations: list[dict[str, Any]] = []
    seen_observations: set[int] = set()
    for row in observation_rows:
        if (
            row["fact_provenance"] != "verified_exact"
            or row["association_provenance"] != "verified_exact"
            or row["metadata_identity_provenance"] != "verified_exact"
            or row["metadata_source"] != "arxiv"
        ):
            continue
        observation_id = int(row["observation_id"])
        if observation_id in seen_observations:
            continue
        seen_observations.add(observation_id)
        repo_key = str(row["repo_key"]).strip().lower()
        verified_repo_urls.setdefault(
            repo_key, str(row["canonical_url"]).strip().lower()
        )
        eligible_observations.append(
            {
                "observation_id": observation_id,
                "repo_key": row["repo_key"],
                "canonical_url": row["canonical_url"],
                "archived": row["archived"],
                "observed_at": row["observed_at"],
                "fetch_token": row["fetch_token"],
            }
        )
    attempt_rows = load_repository_attempt_rows(
        conn,
        verified_repo_urls.keys(),
        cutoff_ms=cutoff,
        canonical_urls=verified_repo_urls,
    )
    evidence.extend(
        repository_evidence_from_observations(
            eligible_observations,
            projects,
            attempt_rows=attempt_rows,
            cutoff_ms=cutoff,
        )
    )
    return tuple(evidence)


def _registry_matches(identity: Any) -> dict[str, list[str]]:
    return {
        "authors": sorted(
            {str(item.registry_name) for item in identity.matched_authors}
        ),
        "organizations": sorted(
            {str(item.name) for item in identity.matched_organizations}
        ),
        "labs": sorted({str(item.name) for item in identity.matched_labs}),
        "projects": sorted(
            {str(item.name) for item in identity.matched_projects if item.verified}
        ),
    }


def _identity_resolution_payload(
    identity: Any, metadata_fingerprint: str
) -> dict[str, Any]:
    payload = {
        "identity_status": identity.identity_status,
        "method": identity.method,
        "work_id": identity.work_id,
        "provider": identity.provider,
        "title_match": identity.title_match,
        "matched_authors": [asdict(item) for item in identity.matched_authors],
        "matched_organizations": [
            asdict(item) for item in identity.matched_organizations
        ],
        "matched_labs": [asdict(item) for item in identity.matched_labs],
        "matched_projects": [asdict(item) for item in identity.matched_projects],
        "ambiguous_authors": list(identity.ambiguous_authors),
        "conflicts": list(identity.conflicts),
        "endorsements": list(identity.endorsements),
        "confidence": identity.confidence,
        "identity_provenance": identity.identity_provenance,
        "registry_snapshot_id": identity.registry_snapshot_id,
        "evidence_cutoff_ms": identity.evidence_cutoff_ms,
        "resolution_fingerprint": identity.resolution_fingerprint,
        "metadata_observation_fingerprint": metadata_fingerprint,
    }
    return json.loads(dumps_json_strict(payload))


def _evaluate_curated_row(
    conn: sqlite3.Connection,
    row: Mapping[str, Any],
    *,
    selection_context: Any,
    context: CuratedPublicationContext,
    as_of_ms: int,
) -> _EvaluatedCuratedRow | None:
    if str(row.get("decision", "")).upper() != "INCLUDE":
        return None
    arxiv_id = str(row["arxiv_id"])
    version = int(row["version"])
    analysis_profile = str(row["analysis_profile"])
    payload = parse_jsonl_payload(row, arxiv_id)
    relevance = unboosted_relevance(row, payload)
    try:
        metadata = load_current_verified_metadata(
            conn, arxiv_id, version, as_of_ms=int(as_of_ms)
        )
    except (IdentityContractError, ValueError, TypeError):
        return None
    if metadata is None or metadata.identity_provenance != "verified_exact":
        return None
    try:
        metadata_fp = metadata_observation_fingerprint(metadata)
        work_observations = load_current_verified_observations(
            conn, metadata, metadata_fp, as_of_ms=int(as_of_ms)
        )
    except (IdentityContractError, ValueError, TypeError):
        return None
    if work_observations is None:
        return None
    candidate = AnalysisCandidate(
        arxiv_id=arxiv_id,
        version=version,
        analysis_profile=analysis_profile,
        decision=str(row["decision"]),
        relevance=relevance,
        updated_at=int(row["updated_at"]),
    )
    try:
        publishable = curated_publishable(
            candidate,
            metadata,
            context.registry,
            work_observations,
            decisions=selection_context.decisions,
            current_profile=selection_context.current_profile,
            legacy_profiles=selection_context.legacy_profiles,
            evidence_cutoff_ms=int(as_of_ms),
        )
        if not publishable:
            return None
        eligibility = pre_analysis_eligible(
            metadata,
            context.registry,
            work_observations,
            evidence_cutoff_ms=int(as_of_ms),
        )
    except (IdentityContractError, ValueError, TypeError):
        return None
    if not eligibility.eligible:
        return None
    repository_evidence = load_curated_repository_evidence(
        conn,
        arxiv_id=arxiv_id,
        version=version,
        registry=context.registry,
        as_of_ms=int(as_of_ms),
    )
    venue_evidence = venue_evidence_from_metadata(metadata, context.venue_table)
    try:
        projection = project_quality(
            ScoringInput(
                arxiv_id=arxiv_id,
                version=version,
                analysis_profile=analysis_profile,
                analysis_revision=int(row["updated_at"]),
                relevance=relevance,
                decision=str(row["decision"]),
                identity=eligibility.identity,
                repositories=repository_evidence,
                venues=venue_evidence,
                evidence_cutoff_ms=int(as_of_ms),
            ),
            context.registry,
        )
    except (ScoringInputError, IdentityContractError, ValueError, TypeError):
        return None
    return _EvaluatedCuratedRow(
        row=dict(row),
        projection=projection,
        identity=eligibility.identity,
        metadata_fingerprint=metadata_fp,
        relevance=relevance,
    )


def _curated_payload(
    item: _EvaluatedCuratedRow,
    *,
    rank: int,
    context: CuratedPublicationContext,
    as_of_ms: int,
) -> dict[str, Any]:
    projection_dict = item.projection.to_dict()
    return {
        "curated": True,
        "quality_rank": int(rank),
        "quality_score": item.projection.quality_score,
        "quality_coverage": item.projection.quality_coverage,
        "quality_rule_version": item.projection.quality_rule_version,
        "quality_components": projection_dict["quality_components"],
        "quality_tags": list(item.projection.quality_tags),
        "registry_matches": _registry_matches(item.identity),
        "identity_resolution": _identity_resolution_payload(
            item.identity, item.metadata_fingerprint
        ),
        "registry_snapshot_id": context.registry.snapshot_id,
        "evidence_cutoff_ms": int(as_of_ms),
        "input_fingerprint": item.projection.input_fingerprint,
    }


def select_curated_records(
    conn: sqlite3.Connection,
    selection_context: Any,
    *,
    context: CuratedPublicationContext,
    as_of_ms: int,
    paper_date: str | None = None,
    pin_evidence_cutoff: bool = False,
) -> list[dict[str, Any]]:
    """Select single winners, apply the curated gate, and order/rank within dates."""
    from publisher.selection import select_displayed_records

    if "INCLUDE" not in selection_context.decisions:
        return []
    raw_rows = select_displayed_records(
        conn, selection_context, paper_date=paper_date
    )
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in raw_rows:
        if str(row.get("decision", "")).upper() != "INCLUDE":
            continue
        grouped.setdefault(str(row["paper_date"]), []).append(dict(row))
    dates = sorted(grouped) if paper_date is None else [paper_date]
    stored_cutoffs = (
        _load_curated_evidence_cutoffs(conn) if pin_evidence_cutoff else {}
    )
    result: list[dict[str, Any]] = []
    for pdate in dates:
        effective_as_of = (
            curated_effective_cutoff_ms(
                conn, pdate, int(as_of_ms), cutoffs=stored_cutoffs
            )
            if pin_evidence_cutoff
            else int(as_of_ms)
        )
        evaluated: list[_EvaluatedCuratedRow] = []
        for row in grouped.get(pdate, ()):
            item = _evaluate_curated_row(
                conn,
                row,
                selection_context=selection_context,
                context=context,
                as_of_ms=effective_as_of,
            )
            if item is not None:
                evaluated.append(item)
        evaluated.sort(key=lambda item: quality_sort_key(item.projection))
        for rank, item in enumerate(evaluated, start=1):
            out_row = dict(item.row)
            out_row["_curated_payload"] = _curated_payload(
                item, rank=rank, context=context, as_of_ms=effective_as_of
            )
            out_row["_curated_relevance"] = item.relevance
            result.append(out_row)
    return result


def curated_fingerprint_for_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    selection_context: Any,
    context: CuratedPublicationContext,
    as_of_ms: int,
) -> str:
    winners: list[list[Any]] = []
    for row in rows:
        payload = row.get("_curated_payload")
        if not isinstance(payload, Mapping):
            raise _publisher_error("curated row missing curated payload")
        identity_payload = payload.get("identity_resolution")
        if not isinstance(identity_payload, Mapping):
            raise _publisher_error("curated row missing identity resolution")
        winners.append(
            [
                str(row["arxiv_id"]),
                int(row["version"]),
                str(row["analysis_profile"]),
                int(row["updated_at"]),
                str(row["decision"]),
                row.get("_curated_relevance"),
                str(identity_payload["resolution_fingerprint"]),
                str(payload["input_fingerprint"]),
                int(payload["quality_rank"]),
            ]
        )
    digest_payload = {
        "version": 1,
        "curated_only": True,
        "registry_snapshot_id": context.registry.snapshot_id,
        "quality_rule_version": QUALITY_RULE_VERSION,
        "venue_table_version": context.venue_table.table_version,
        "venue_table_digest": context.venue_table.digest,
        "as_of_ms": int(as_of_ms),
        "selection_context": {
            "current_profile": selection_context.current_profile,
            "legacy_profiles": list(selection_context.legacy_profiles),
            "decisions": list(selection_context.decisions),
            "excluded_categories": list(selection_context.excluded_categories),
        },
        "winners": winners,
    }
    return hashlib.sha256(dumps_json_strict(digest_payload).encode("utf-8")).hexdigest()


def curated_historical_en_names(captured: Any) -> set[str]:
    historical = getattr(captured, "curated_historical_dates", set())
    return {
        str(name)
        for name in getattr(captured, "preserved_en", ())
        if str(name)[:10] in historical
    }


def _analysis_db_dates(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute(
        """SELECT DISTINCT p.paper_date
           FROM papers p
           WHERE EXISTS (
               SELECT 1 FROM analysis_results r
               WHERE r.arxiv_id = p.arxiv_id
           )"""
    ).fetchall()
    return {
        str(row["paper_date"])
        for row in rows
        if is_valid_date_str(str(row["paper_date"]))
    }


def _manifest_english_dates(manifest_entries: Iterable[str]) -> set[str]:
    dates: set[str] = set()
    for entry in manifest_entries:
        date_str = parse_managed_english_filename(str(entry))
        if date_str is not None:
            dates.add(date_str)
    return dates


def refresh_legacy_fingerprints_for_drain(
    conn: sqlite3.Connection,
    selection_context: Any,
    captured: Any,
    as_of_ms: int,
) -> set[str]:
    """Mark legacy dates dirty when stored fingerprints differ or are stale."""
    from publisher import publisher as pub

    with pub.read_tx(conn):
        db_dates = _analysis_db_dates(conn)
        published_dates = {
            str(date_str)
            for date_str, locales in captured.provenance.items()
            if isinstance(locales, Mapping)
            and locales.get("English") == "db_published"
        }
        candidate_dates = sorted(db_dates | published_dates)
        current = pub._compute_selection_fingerprints(
            conn, selection_context, candidate_dates
        )
        stored = pub._load_selection_fingerprints(conn)
    captured.selection_fingerprints = dict(current)
    changed = {
        date_str
        for date_str in candidate_dates
        if (date_str in published_dates and date_str not in stored)
        or (date_str in stored and stored[date_str] != current.get(date_str))
    }
    changed.update(date_str for date_str in stored if date_str not in current)
    captured.selection_changed_dates.update(changed)
    if changed:
        with pub.write_tx(conn):
            pub.mark_dates_dirty(conn, sorted(changed), int(as_of_ms))
    return changed


def refresh_legacy_fingerprints_for_commit(
    conn: sqlite3.Connection,
    selection_context: Any,
    captured: Any,
    manifest_entries: Iterable[str],
) -> dict[str, str]:
    """Persist selection fingerprints for legacy English files being published."""
    from publisher import publisher as pub

    dates = sorted(_manifest_english_dates(manifest_entries))
    with pub.read_tx(conn):
        current = pub._compute_selection_fingerprints(
            conn, selection_context, dates
        )
    captured.selection_fingerprints = dict(current)
    return current


def refresh_selection_fingerprints_for_drain(
    conn: sqlite3.Connection,
    selection_context: Any,
    captured: Any,
    context: CuratedPublicationContext | None,
    as_of_ms: int,
) -> set[str]:
    if context is not None:
        return refresh_curated_fingerprints_for_drain(
            conn, selection_context, captured, context, as_of_ms
        )
    return refresh_legacy_fingerprints_for_drain(
        conn, selection_context, captured, as_of_ms
    )


def refresh_selection_fingerprints_for_commit(
    conn: sqlite3.Connection,
    selection_context: Any,
    captured: Any,
    context: CuratedPublicationContext | None,
    as_of_ms: int,
    *,
    manifest_entries: Iterable[str],
) -> Mapping[str, str]:
    if context is not None:
        return refresh_curated_fingerprints_for_commit(
            conn,
            selection_context,
            captured,
            context,
            as_of_ms,
            manifest_entries=manifest_entries,
        )
    return refresh_legacy_fingerprints_for_commit(
        conn, selection_context, captured, manifest_entries
    )


def refresh_curated_fingerprints_for_drain(
    conn: sqlite3.Connection,
    selection_context: Any,
    captured: Any,
    context: CuratedPublicationContext,
    as_of_ms: int,
) -> set[str]:
    """Mark curated dates dirty when their selection/content fingerprint changed."""
    from publisher import publisher as pub

    historical = set(getattr(captured, "curated_historical_dates", set()))
    with pub.read_tx(conn):
        db_dates = _analysis_db_dates(conn)
        published_dates = {
            str(date_str)
            for date_str, locales in captured.provenance.items()
            if isinstance(locales, Mapping)
            and locales.get("English") == "db_published"
        }
        unregistered_non_historical = {
            str(date_str)
            for date_str in getattr(captured, "unregistered_preserved_en_dates", set())
        } - historical
        candidate_dates = sorted(
            (db_dates | published_dates | unregistered_non_historical)
            - historical
        )
        current = pub._compute_selection_fingerprints(
            conn,
            selection_context,
            candidate_dates,
            curated_context=context,
            as_of_ms=as_of_ms,
        )
        stored = pub._load_selection_fingerprints(conn)
    captured.selection_fingerprints = dict(current)
    changed = {
        date_str
        for date_str in candidate_dates
        if stored.get(date_str) != current.get(date_str)
    }
    changed.update(
        date_str for date_str in stored if date_str not in current
    )
    changed.update(unregistered_non_historical)
    changed -= historical
    captured.selection_changed_dates.update(changed)
    if changed:
        with pub.write_tx(conn):
            pub.mark_dates_dirty(conn, sorted(changed), int(as_of_ms))
    return changed


def refresh_curated_fingerprints_for_commit(
    conn: sqlite3.Connection,
    selection_context: Any,
    captured: Any,
    context: CuratedPublicationContext,
    as_of_ms: int,
    *,
    manifest_entries: Iterable[str],
) -> dict[str, str]:
    """Compute fingerprints for exact post-commit active curated-managed dates."""
    from publisher import publisher as pub

    historical = set(getattr(captured, "curated_historical_dates", set()))
    with pub.read_tx(conn):
        active_dates = sorted(
            (
                _analysis_db_dates(conn)
                | _manifest_english_dates(manifest_entries)
            )
            - historical
        )
        current = pub._compute_selection_fingerprints(
            conn,
            selection_context,
            active_dates,
            curated_context=context,
            as_of_ms=as_of_ms,
        )
        stored_cutoffs = _load_curated_evidence_cutoffs(conn)
        current_cutoffs = {
            date_str: curated_effective_cutoff_ms(
                conn, date_str, int(as_of_ms), cutoffs=stored_cutoffs
            )
            for date_str in active_dates
        }
    if _normalized_curated_cutoffs(current_cutoffs, active_dates) != stored_cutoffs:
        with pub.write_tx(conn):
            _save_curated_evidence_cutoffs_if_changed(
                conn, current_cutoffs, active_dates
            )
    captured.selection_fingerprints = dict(current)
    return current


def refresh_curated_cutoffs_for_commit(
    conn: sqlite3.Connection,
    captured: Any,
    as_of_ms: int,
    *,
    manifest_entries: Iterable[str],
) -> None:
    """Persist cutoffs for active curated dates without re-running scoring."""
    from publisher import publisher as pub

    historical = set(getattr(captured, "curated_historical_dates", set()))
    with pub.read_tx(conn):
        active_dates = sorted(
            (
                _analysis_db_dates(conn)
                | _manifest_english_dates(manifest_entries)
            )
            - historical
        )
        stored_cutoffs = _load_curated_evidence_cutoffs(conn)
        current_cutoffs = {
            date_str: curated_effective_cutoff_ms(
                conn, date_str, int(as_of_ms), cutoffs=stored_cutoffs
            )
            for date_str in active_dates
        }
    if _normalized_curated_cutoffs(current_cutoffs, active_dates) != stored_cutoffs:
        with pub.write_tx(conn):
            _save_curated_evidence_cutoffs_if_changed(
                conn, current_cutoffs, active_dates
            )


def curated_historical_dates(
    provenance: Mapping[str, Mapping[str, str]],
    config: CuratedPublicationConfig | None,
    *,
    conn: sqlite3.Connection | None = None,
    unregistered_preserved_en_dates: Iterable[str] = (),
) -> set[str]:
    if config is None or not config.curated_only:
        return set()
    historical: set[str] = set()
    start = config.curated_start_date
    unregistered = {str(date_str) for date_str in unregistered_preserved_en_dates}
    for date_str, locales in provenance.items():
        if not is_valid_date_str(str(date_str)):
            continue
        if start is not None and str(date_str) < start:
            historical.add(str(date_str))
        elif (
            isinstance(locales, Mapping)
            and locales.get("English") == "preserved_snapshot"
            and str(date_str) not in unregistered
        ):
            historical.add(str(date_str))
    if start is not None and conn is not None:
        for row in conn.execute("SELECT DISTINCT paper_date FROM papers").fetchall():
            date_str = str(row["paper_date"])
            if is_valid_date_str(date_str) and date_str < start:
                historical.add(date_str)
    return historical

__all__ = [
    "CuratedPublicationConfig",
    "CuratedPublicationContext",
    "curated_fingerprint_for_rows",
    "curated_historical_dates",
    "curated_historical_en_names",
    "refresh_curated_cutoffs_for_commit",
    "refresh_curated_fingerprints_for_drain",
    "refresh_legacy_fingerprints_for_commit",
    "refresh_legacy_fingerprints_for_drain",
    "refresh_selection_fingerprints_for_commit",
    "refresh_selection_fingerprints_for_drain",
    "load_curated_context",
    "load_curated_repository_evidence",
    "parse_jsonl_payload",
    "refresh_curated_fingerprints_for_commit",
    "resolve_curated_config",
    "select_curated_records",
    "unboosted_relevance",
    "validate_curated_record_fields",
]
