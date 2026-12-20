"""Shared cutoff-bound repository and venue evidence selection for scoring."""

from __future__ import annotations

import re
from typing import Any, Iterable, Sequence

from quality.scoring import (
    REPOSITORY_ACCESSIBLE,
    REPOSITORY_ARCHIVED,
    RepositoryEvidence,
    VenueEvidence,
    VenueTable,
)

_YEAR_RE = re.compile(r"(?<!\d)((?:19|20)\d{2})(?!\d)")
_NEGATIVE_VENUE_RE = re.compile(
    r"\b(?:reject(?:ed|ion)?|submi(?:ssion|tted|tting|t)|under\s+review|"
    r"in\s+review|withdrawn|withdraw|declined|not\s+accepted|unpublished|"
    r"preprint|resubmit(?:ted)?|resubmission|awaiting\s+(?:decision|review)|"
    r"decision\s+pending|major\s+revision|minor\s+revision|revise[dn]?)\b",
    re.IGNORECASE,
)
_ACCEPTANCE_BEFORE_VENUE_RE = re.compile(
    r"\b(?:accepted(?:\s+(?:at|to|in|for|by))?|"
    r"to\s+appear(?:\s+(?:in|at))?|appears?\s+in|appearing|"
    r"published(?:\s+(?:in|at|by))?|publication(?:\s+(?:in|at|of))?|"
    r"proceedings\s+of|presented(?:\s+at)?|oral|spotlight|poster|"
    r"camera[-\s]?ready|in\s+press)\b"
    r"(?:\s+(?:the|a|an|at|to|in|for|by|of|on|and|proc\.?|proceedings|"
    r"publication|presentation|conference|track|paper|main|full|technical|"
    r"research|(?:19|20)\d{2})){0,8}\s*$",
    re.IGNORECASE,
)
_WORKSHOP_RE = re.compile(
    r"\b(?:workshop|tutorial|doctoral|competition|challenge)s?\b",
    re.IGNORECASE,
)


def project_matches_repo(project: Any, repo_key: str, url: str) -> bool:
    """Match a declared/observed repository to a registry project by key or URL."""
    normalized_key = str(repo_key or "").strip().lower()
    if normalized_key and normalized_key == str(project.repo).strip().lower():
        return True
    project_urls = {
        str(item).strip().lower()
        for item in (project.urls or ())
        if str(item).strip()
    }
    normalized_url = str(url or "").strip().lower()
    return bool(normalized_url) and normalized_url in project_urls


def latest_repository_observations(
    rows: Iterable[Any],
) -> list[dict[str, Any]]:
    """Return one latest eligible observation per repository key.

    Rows are expected to already be filtered by caller-side cutoff, active
    association and provenance checks. Duplicate association joins for the same
    observation id are collapsed first; ties use the higher observation id.
    """
    seen_observation_ids: set[int] = set()
    latest: dict[str, dict[str, Any]] = {}
    for row in rows:
        observation_id = int(row["observation_id"])
        if observation_id in seen_observation_ids:
            continue
        seen_observation_ids.add(observation_id)
        repo_key = str(row["repo_key"] or "").strip().lower()
        canonical_url = str(row["canonical_url"] or "").strip().lower()
        identity = repo_key or canonical_url
        if not identity:
            continue
        observed_at = int(row["observed_at"])
        candidate = {
            "observation_id": observation_id,
            "repo_key": str(row["repo_key"] or ""),
            "canonical_url": str(row["canonical_url"] or ""),
            "archived": bool(row["archived"]),
            "observed_at": observed_at,
        }
        prior = latest.get(identity)
        if prior is None or (observed_at, observation_id) > (
            int(prior["observed_at"]),
            int(prior["observation_id"]),
        ):
            latest[identity] = candidate
    return [latest[key] for key in sorted(latest)]


def repository_evidence_from_observations(
    rows: Iterable[Any],
    projects: Sequence[Any],
) -> tuple[RepositoryEvidence, ...]:
    """Map latest eligible observations per repository to project evidence."""
    evidence: list[RepositoryEvidence] = []
    for row in latest_repository_observations(rows):
        repo_key = str(row["repo_key"]).strip().lower()
        url = str(row["canonical_url"]).strip().lower()
        state = (
            REPOSITORY_ARCHIVED if row["archived"] else REPOSITORY_ACCESSIBLE
        )
        for project in projects:
            if not project_matches_repo(project, repo_key, url):
                continue
            evidence.append(
                RepositoryEvidence(
                    project_id=project.project_id,
                    state=state,
                    verified=True,
                    observed_at=int(row["observed_at"]),
                )
            )
    return tuple(evidence)


def _venue_token_pattern(venue_id: str) -> re.Pattern[str]:
    return re.compile(
        rf"(?<![A-Za-z0-9]){re.escape(venue_id)}(?![A-Za-z0-9])",
        re.IGNORECASE,
    )


def _verified_metadata_allows_venue(metadata: Any) -> bool:
    if getattr(metadata, "identity_provenance", None) != "verified_exact":
        return False
    if getattr(metadata, "source", None) != "arxiv":
        return False
    observed_at = getattr(metadata, "observed_at", None)
    if observed_at is not None and (
        isinstance(observed_at, bool) or not isinstance(observed_at, int)
    ):
        return False
    return True


def _field_venue_evidence(
    text: Any,
    *,
    basis: str,
    venue_table: VenueTable,
    observed_at: int | None,
) -> list[VenueEvidence]:
    if not isinstance(text, str) or not text.strip():
        return []
    found: list[VenueEvidence] = []
    for segment in re.split(r"[.;\n]+", text):
        if (
            not segment.strip()
            or _NEGATIVE_VENUE_RE.search(segment)
            or _WORKSHOP_RE.search(segment)
        ):
            continue
        years = [
            (int(match.group(1)), match.start(), match.end())
            for match in _YEAR_RE.finditer(segment)
        ]
        if not years:
            continue
        for venue_id in sorted(venue_table.venues):
            pattern = _venue_token_pattern(venue_id)
            for match in pattern.finditer(segment):
                start, end = match.start(), match.end()
                if basis == "comments" and not _ACCEPTANCE_BEFORE_VENUE_RE.search(
                    segment[:start]
                ):
                    continue
                best: tuple[int, int, int] | None = None
                for year, y_start, y_end in years:
                    distance = (
                        y_start - end if y_start >= end else start - y_end
                    )
                    distance = max(0, distance)
                    if (
                        best is None
                        or distance < best[0]
                        or (distance == best[0] and year < best[1])
                    ):
                        best = (distance, year, 1)
                if best is None:
                    continue
                year = best[1]
                if year not in venue_table.venues[venue_id]:
                    continue
                found.append(
                    VenueEvidence(
                        venue_id=venue_id,
                        year=year,
                        basis=basis,
                        controlled=True,
                        verified=True,
                        observed_at=observed_at,
                    )
                )
    return found


def venue_evidence_from_metadata(
    metadata: Any,
    venue_table: VenueTable,
) -> tuple[VenueEvidence, ...]:
    """Derive controlled venue acceptance evidence from verified metadata.

    Only exact controlled venue ids adjacent to an accepted table year in
    verified arXiv ``comments``/``journal_ref`` count. DOI-only metadata is
    deliberately ignored and never awards venue credit.
    """
    if not _verified_metadata_allows_venue(metadata):
        return ()
    observed_at = getattr(metadata, "observed_at", None)
    if observed_at is not None:
        observed_at = int(observed_at)
    evidence: list[VenueEvidence] = []
    seen: set[tuple[str, int, str]] = set()
    for field_name, basis in (
        ("comments", "comments"),
        ("journal_ref", "journal_ref"),
    ):
        for item in _field_venue_evidence(
            getattr(metadata, field_name, None),
            basis=basis,
            venue_table=venue_table,
            observed_at=observed_at,
        ):
            marker = (item.venue_id, item.year, item.basis)
            if marker not in seen:
                seen.add(marker)
                evidence.append(item)
    return tuple(
        sorted(
            evidence,
            key=lambda item: (item.venue_id, item.year, item.basis),
        )
    )


__all__ = [
    "latest_repository_observations",
    "project_matches_repo",
    "repository_evidence_from_observations",
    "venue_evidence_from_metadata",
]
