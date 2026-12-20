"""Shared cutoff-bound repository and venue evidence selection for scoring."""

from __future__ import annotations

import re
from typing import Any, Iterable, Sequence

from quality.scoring import (
    REPOSITORY_ACCESSIBLE,
    REPOSITORY_ARCHIVED,
    REPOSITORY_INACCESSIBLE,
    RepositoryEvidence,
    VenueEvidence,
    VenueTable,
)

_YEAR_AFTER_VENUE_RE = re.compile(
    r"\A(?:\s*[,:(/\-–—]\s*|\s+)((?:19|20)\d{2})(?!\d)"
)
_YEAR_BEFORE_VENUE_RE = re.compile(
    r"(?<!\d)((?:19|20)\d{2})(?:\s*[:(]\s*|\s+)?\Z"
)
_NEGATIVE_VENUE_RE = re.compile(
    r"\b(?:reject(?:ed|ion)?|submi(?:ssion|tted|tting|t)|under\s+review|"
    r"in\s+review|withdrawn|withdraw|declined|unpublished|preprint|"
    r"resubmit(?:ted)?|resubmission|major\s+revision|minor\s+revision|"
    r"revise[dn]?|"
    r"not\s+(?:yet\s+|currently\s+|formally\s+)?(?:been\s+|be\s+)?"
    r"(?:accepted|published|appear(?:ing)?|presented|oral|spotlight|"
    r"poster|in\s+press|to\s+appear)|"
    r"never\s+(?:yet\s+|currently\s+|formally\s+)?(?:been\s+|be\s+)?"
    r"(?:accepted|published|appear(?:ing)?|presented|oral|spotlight|"
    r"poster|in\s+press|to\s+appear)|"
    r"(?:wasn['’]t|isn['’]t|weren['’]t|aren['’]t|hasn['’]t|haven['’]t|"
    r"hadn['’]t|don['’]t|doesn['’]t|didn['’]t|won['’]t|wouldn['’]t)\s+"
    r"(?:yet\s+|currently\s+|formally\s+)?(?:been\s+|be\s+)?"
    r"(?:accepted|published|appear(?:ing)?|presented|oral|spotlight|"
    r"poster|in\s+press|to\s+appear)|"
    r"no\s+(?:acceptance|publication|presentation)|"
    r"(?:conditional(?:ly)?|tentative(?:ly)?|provisional(?:ly)?)\s+"
    r"accept(?:ed|ance)|"
    r"accept(?:ed|ance)\s+(?:is\s+)?(?:conditional(?:ly)?|"
    r"tentative(?:ly)?|provisional(?:ly)?|pending)|"
    r"(?:subject\s+to|contingent\s+on|upon|if)\s+(?:acceptance|accepted)|"
    r"awaiting\s+(?:decision|review|acceptance|publication)|"
    r"(?:decision|acceptance|publication)\s+pending|"
    r"pending\s+(?:decision|review|acceptance|publication)|"
    r"(?:expected|intended|planned)\s+to\s+appear)\b",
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


def _row_value(row: Any, key: str) -> Any:
    if isinstance(row, dict):
        return row.get(key)
    try:
        return row[key]
    except (KeyError, IndexError, TypeError):
        return None


def _latest_repository_records(
    rows: Iterable[Any],
) -> dict[str, dict[str, Any]]:
    seen_observation_ids: set[int] = set()
    latest: dict[str, dict[str, Any]] = {}
    for row in rows:
        observation_id = int(_row_value(row, "observation_id"))
        if observation_id in seen_observation_ids:
            continue
        seen_observation_ids.add(observation_id)
        raw_repo = str(_row_value(row, "repo_key") or "")
        raw_url = str(_row_value(row, "canonical_url") or "")
        repo_key = raw_repo.strip().lower()
        canonical_url = raw_url.strip().lower()
        identity = repo_key or canonical_url
        if not identity:
            continue
        observed_at = int(_row_value(row, "observed_at"))
        token = _row_value(row, "fetch_token")
        revision = _row_value(row, "revision")
        candidate = {
            "observation_id": observation_id,
            "repo_key": raw_repo,
            "canonical_url": raw_url,
            "archived": bool(_row_value(row, "archived")),
            "observed_at": observed_at,
            "fetch_token": int(token) if token is not None else None,
            "revision": int(revision) if revision is not None else None,
        }
        prior = latest.get(identity)
        if prior is None or (observed_at, observation_id) > (
            int(prior["observed_at"]),
            int(prior["observation_id"]),
        ):
            latest[identity] = candidate
    return latest


def latest_repository_observations(
    rows: Iterable[Any],
) -> list[dict[str, Any]]:
    """Return one latest eligible observation per repository key.

    Rows are expected to already be filtered by caller-side cutoff, active
    association and provenance checks. Duplicate association joins for the same
    observation id are collapsed first; ties use the higher observation id.
    """
    records = _latest_repository_records(rows)
    return [
        {
            "observation_id": item["observation_id"],
            "repo_key": item["repo_key"],
            "canonical_url": item["canonical_url"],
            "archived": item["archived"],
            "observed_at": item["observed_at"],
        }
        for item in (records[key] for key in sorted(records))
    ]


def _latest_inaccessible_attempts(
    rows: Iterable[Any], *, cutoff_ms: int | None
) -> dict[str, dict[str, Any]]:
    latest: dict[str, tuple[tuple[int, int, int, int], dict[str, Any]]] = {}
    for row in rows:
        outcome = str(_row_value(row, "outcome") or "")
        definitive = str(_row_value(row, "definitive_outcome") or "")
        if outcome != REPOSITORY_INACCESSIBLE and definitive != REPOSITORY_INACCESSIBLE:
            continue
        attempted_raw = _row_value(row, "definitive_attempted_at")
        if attempted_raw is None:
            attempted_raw = _row_value(row, "attempted_at")
        if attempted_raw is None:
            continue
        attempted_at = int(attempted_raw)
        if cutoff_ms is not None and attempted_at > int(cutoff_ms):
            continue
        token_raw = _row_value(row, "definitive_fetch_token")
        if token_raw is None:
            token_raw = _row_value(row, "fetch_token")
        token = int(token_raw) if token_raw is not None else None
        revision_raw = _row_value(row, "definitive_revision")
        if revision_raw is None:
            revision_raw = _row_value(row, "revision")
        revision = int(revision_raw) if revision_raw is not None else None
        raw_repo = str(_row_value(row, "repo_key") or "")
        raw_url = str(_row_value(row, "canonical_url") or "")
        identity = raw_repo.strip().lower() or raw_url.strip().lower()
        if not identity:
            continue
        event_raw = _row_value(row, "event_id")
        event_id = int(event_raw) if event_raw is not None else 0
        order = (
            token if token is not None else -1,
            revision if revision is not None else -1,
            attempted_at,
            event_id,
        )
        candidate = {
            "repo_key": raw_repo,
            "canonical_url": raw_url,
            "attempted_at": attempted_at,
            "fetch_token": token,
            "revision": revision,
        }
        prior = latest.get(identity)
        if prior is None or order > prior[0]:
            latest[identity] = (order, candidate)
    return {key: value[1] for key, value in latest.items()}


def _attempt_supersedes(
    attempt: dict[str, Any], observation: dict[str, Any] | None
) -> bool:
    if observation is None:
        return True
    obs_token = observation.get("fetch_token")
    attempt_token = attempt.get("fetch_token")
    if obs_token is not None and attempt_token is not None:
        return int(attempt_token) > int(obs_token)
    return int(attempt["attempted_at"]) >= int(observation["observed_at"])


def load_repository_attempt_rows(
    conn: Any,
    repo_keys: Iterable[str],
    *,
    cutoff_ms: int,
    canonical_urls: Any = None,
) -> list[dict[str, Any]]:
    keys = sorted(
        {str(key).strip().lower() for key in repo_keys if str(key).strip()}
    )
    if not keys:
        return []
    urls = canonical_urls or {}
    rows: list[dict[str, Any]] = []
    for start in range(0, len(keys), 400):
        chunk = keys[start : start + 400]
        placeholders = ",".join("?" for _ in chunk)
        event_rows = conn.execute(
            f"""SELECT repo_key, outcome, attempted_at, fetch_token, revision,
                       definitive_outcome, definitive_reason,
                       definitive_attempted_at, definitive_fetch_token,
                       definitive_revision, event_id
                FROM quality_repository_attempt_events
                WHERE LOWER(repo_key) IN ({placeholders})
                  AND attempted_at <= ?""",
            (*chunk, int(cutoff_ms)),
        ).fetchall()
        for row in event_rows:
            item = {key: row[key] for key in row.keys()}
            item["canonical_url"] = str(
                urls.get(str(item["repo_key"]).strip().lower(), "")
            )
            rows.append(item)
        attempt_rows = conn.execute(
            f"""SELECT repo_key, last_outcome AS outcome,
                       last_attempt_at AS attempted_at,
                       last_fetch_token AS fetch_token,
                       last_revision AS revision,
                       definitive_outcome, definitive_reason,
                       definitive_attempted_at, definitive_fetch_token,
                       definitive_revision
                FROM quality_repository_attempts
                WHERE LOWER(repo_key) IN ({placeholders})""",
            tuple(chunk),
        ).fetchall()
        for row in attempt_rows:
            item = {key: row[key] for key in row.keys()}
            item["canonical_url"] = str(
                urls.get(str(item["repo_key"]).strip().lower(), "")
            )
            rows.append(item)
    return rows


def repository_evidence_from_observations(
    rows: Iterable[Any],
    projects: Sequence[Any],
    *,
    attempt_rows: Iterable[Any] = (),
    cutoff_ms: int | None = None,
) -> tuple[RepositoryEvidence, ...]:
    """Map latest eligible observations and attempts per repository to evidence."""
    observations = _latest_repository_records(rows)
    attempts = _latest_inaccessible_attempts(attempt_rows, cutoff_ms=cutoff_ms)
    evidence: list[RepositoryEvidence] = []
    for identity in sorted(set(observations) | set(attempts)):
        observation = observations.get(identity)
        attempt = attempts.get(identity)
        if attempt is not None and _attempt_supersedes(attempt, observation):
            repo_key = attempt["repo_key"] or (
                observation["repo_key"] if observation is not None else ""
            )
            url = attempt["canonical_url"] or (
                observation["canonical_url"] if observation is not None else ""
            )
            state = REPOSITORY_INACCESSIBLE
            observed_at = int(attempt["attempted_at"])
        elif observation is not None:
            repo_key = observation["repo_key"]
            url = observation["canonical_url"]
            state = (
                REPOSITORY_ARCHIVED
                if observation["archived"]
                else REPOSITORY_ACCESSIBLE
            )
            observed_at = int(observation["observed_at"])
        else:
            continue
        normalized_key = str(repo_key).strip().lower()
        normalized_url = str(url).strip().lower()
        for project in projects:
            if not project_matches_repo(project, normalized_key, normalized_url):
                continue
            evidence.append(
                RepositoryEvidence(
                    project_id=project.project_id,
                    state=state,
                    verified=True,
                    observed_at=observed_at,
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
    for segment in re.split(r"[.;]+", text):
        if (
            not segment.strip()
            or _NEGATIVE_VENUE_RE.search(segment)
            or _WORKSHOP_RE.search(segment)
        ):
            continue
        for venue_id in sorted(venue_table.venues):
            pattern = _venue_token_pattern(venue_id)
            for match in pattern.finditer(segment):
                start, end = match.start(), match.end()
                if basis == "comments" and not _ACCEPTANCE_BEFORE_VENUE_RE.search(
                    segment[:start]
                ):
                    continue
                after = _YEAR_AFTER_VENUE_RE.match(segment[end:])
                before = _YEAR_BEFORE_VENUE_RE.search(segment[:start])
                year_match = after if after is not None else before
                if year_match is None:
                    continue
                year = int(year_match.group(1))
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
    "load_repository_attempt_rows",
    "project_matches_repo",
    "repository_evidence_from_observations",
    "venue_evidence_from_metadata",
]
