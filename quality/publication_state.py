"""Guarded dirty-date, membership, and freshness-transition state in v5 metadata."""

from __future__ import annotations

import functools
import sqlite3
from typing import Any, Callable, Iterable, Mapping

from quality.eligibility import (
    DEFAULT_FRESHNESS_POLICY,
    FreshnessPolicy,
)
from quality.models import (
    ARXIV_SOURCE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage_core import _next_state
from storage.db import write_tx
from storage.schema import dumps_json_strict, is_valid_date_str, parse_json_strict

PUBLICATION_STATE_VERSION = 1
MEMBERSHIP_ACTIVE_KEY = "quality_publication_membership_v1"
MEMBERSHIP_STAGED_KEY = "quality_publication_staged_membership_v1"
FRESHNESS_EVENTS_KEY = "quality_freshness_events_v1"
_MAX_MEMBERSHIP_DATES = 100_000
_MAX_EVENT_COUNT = 1_000_000


class PublicationStateError(ValueError):
    """Raised when persisted publication membership/freshness state is corrupt."""


def _transactional_write(func: Callable[..., Any]) -> Callable[..., Any]:
    """Own a short write transaction when the caller has not opened one."""

    @functools.wraps(func)
    def wrapper(conn: sqlite3.Connection, *args: Any, **kwargs: Any) -> Any:
        if conn.in_transaction:
            return func(conn, *args, **kwargs)
        with write_tx(conn):
            return func(conn, *args, **kwargs)

    return wrapper


def _load_json_object(conn: sqlite3.Connection, key: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (key,)
    ).fetchone()
    if row is None:
        return None
    try:
        value = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise PublicationStateError(f"corrupt metadata object {key}") from exc
    if not isinstance(value, dict):
        raise PublicationStateError(f"corrupt metadata object {key}")
    return value


def _save_json_object(
    conn: sqlite3.Connection, key: str, value: Mapping[str, Any]
) -> None:
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (key, dumps_json_strict(dict(value))),
    )


def _dedupe_versions(values: Iterable[Any]) -> list[int]:
    versions: set[int] = set()
    for value in values:
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise PublicationStateError("invalid membership version")
        versions.add(int(value))
    return sorted(versions)


def normalize_membership(raw: Any) -> dict[str, Any]:
    """Validate one date-membership object into its canonical shape."""
    if not isinstance(raw, Mapping):
        raise PublicationStateError("invalid date membership")
    papers_raw = raw.get("papers", {})
    if not isinstance(papers_raw, Mapping):
        raise PublicationStateError("invalid membership papers")
    papers: dict[str, Any] = {}
    for base, entry in papers_raw.items():
        if not isinstance(base, str) or not base:
            raise PublicationStateError("invalid membership paper id")
        if not isinstance(entry, Mapping):
            raise PublicationStateError("invalid membership paper entry")
        displayed = _dedupe_versions(entry.get("displayed_versions", ()))
        preserved = _dedupe_versions(entry.get("preserved_versions", ()))
        papers[base] = {
            "displayed_versions": displayed,
            "preserved_versions": preserved,
        }
    return {"papers": papers}


def _normalize_membership_map(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise PublicationStateError("invalid membership map")
    if len(raw) > _MAX_MEMBERSHIP_DATES:
        raise PublicationStateError("membership map exceeds bound")
    out: dict[str, Any] = {}
    for date_str, entry in raw.items():
        if not isinstance(date_str, str) or not is_valid_date_str(date_str):
            raise PublicationStateError("invalid membership date")
        out[date_str] = normalize_membership(entry)
    return out


def load_membership_map(
    conn: sqlite3.Connection, key: str = MEMBERSHIP_ACTIVE_KEY
) -> dict[str, Any] | None:
    raw = _load_json_object(conn, key)
    if raw is None:
        return None
    if set(raw.keys()) != {"version", "dates"}:
        raise PublicationStateError("invalid membership metadata shape")
    if raw.get("version") != PUBLICATION_STATE_VERSION:
        raise PublicationStateError("unsupported membership metadata version")
    return _normalize_membership_map(raw.get("dates"))


@_transactional_write
def save_membership_map(
    conn: sqlite3.Connection,
    date_map: Mapping[str, Any],
    key: str = MEMBERSHIP_ACTIVE_KEY,
) -> None:
    normalized = _normalize_membership_map(date_map)
    _save_json_object(
        conn,
        key,
        {"version": PUBLICATION_STATE_VERSION, "dates": normalized},
    )


def merge_membership_entries(
    existing: Mapping[str, Any] | None,
    incoming: Mapping[str, Any] | None,
) -> dict[str, Any]:
    papers: dict[str, Any] = {}
    for source in (existing or {}, incoming or {}):
        normalized = normalize_membership(source) if source else {"papers": {}}
        for base, entry in normalized["papers"].items():
            target = papers.setdefault(
                base, {"displayed_versions": [], "preserved_versions": []}
            )
            target["displayed_versions"] = _dedupe_versions(
                [*target["displayed_versions"], *entry["displayed_versions"]]
            )
            target["preserved_versions"] = _dedupe_versions(
                [*target["preserved_versions"], *entry["preserved_versions"]]
            )
    return {"papers": papers}


def load_fanout_membership(
    conn: sqlite3.Connection,
) -> tuple[dict[str, Any], bool]:
    active = load_membership_map(conn, MEMBERSHIP_ACTIVE_KEY)
    staged = load_membership_map(conn, MEMBERSHIP_STAGED_KEY)
    if active is None and staged is None:
        return {}, False
    dates: dict[str, Any] = {}
    for source in (active or {}, staged or {}):
        for date_str, entry in source.items():
            dates[date_str] = merge_membership_entries(
                dates.get(date_str), entry
            )
    return dates, True


@_transactional_write
def register_staged_membership(
    conn: sqlite3.Connection,
    memberships: Mapping[str, Any],
) -> None:
    staged = load_membership_map(conn, MEMBERSHIP_STAGED_KEY) or {}
    for date_str, entry in memberships.items():
        normalized = normalize_membership(entry)
        staged[date_str] = merge_membership_entries(
            staged.get(date_str), normalized
        )
    save_membership_map(conn, staged, MEMBERSHIP_STAGED_KEY)


@_transactional_write
def recover_staged_membership(conn: sqlite3.Connection) -> list[str]:
    """Merge any interrupted staged membership into active and clear staged."""
    staged = load_membership_map(conn, MEMBERSHIP_STAGED_KEY)
    if not staged:
        return []
    active = load_membership_map(conn, MEMBERSHIP_ACTIVE_KEY) or {}
    for date_str, entry in staged.items():
        active[date_str] = merge_membership_entries(
            active.get(date_str), entry
        )
    save_membership_map(conn, active, MEMBERSHIP_ACTIVE_KEY)
    save_membership_map(conn, {}, MEMBERSHIP_STAGED_KEY)
    return sorted(staged)


@_transactional_write
def promote_staged_membership(
    conn: sqlite3.Connection,
    memberships: Mapping[str, Any],
    *,
    replace_all: bool = False,
) -> list[str]:
    """Promote committed rendered membership into active and remove staged dates."""
    active = {} if replace_all else (
        load_membership_map(conn, MEMBERSHIP_ACTIVE_KEY) or {}
    )
    staged = load_membership_map(conn, MEMBERSHIP_STAGED_KEY) or {}
    for date_str, entry in memberships.items():
        normalized = normalize_membership(entry)
        if not normalized["papers"]:
            active.pop(date_str, None)
        else:
            active[date_str] = normalized
        staged.pop(date_str, None)
    save_membership_map(conn, active, MEMBERSHIP_ACTIVE_KEY)
    save_membership_map(
        conn,
        {} if replace_all else staged,
        MEMBERSHIP_STAGED_KEY,
    )
    return sorted(memberships)


@_transactional_write
def mark_dates_dirty(
    conn: sqlite3.Connection,
    dates: Iterable[str],
    now_ms: int,
) -> list[str]:
    ordered = sorted(
        {
            str(date_str)
            for date_str in dates
            if isinstance(date_str, str) and is_valid_date_str(date_str)
        }
    )
    for date_str in ordered:
        conn.execute(
            """INSERT INTO publisher_dirty_dates (paper_date, updated_at)
               VALUES (?, ?)
               ON CONFLICT(paper_date) DO UPDATE SET
                   updated_at = MAX(
                       excluded.updated_at,
                       publisher_dirty_dates.updated_at + 1
                   )""",
            (date_str, int(now_ms)),
        )
    return ordered


def _paper_date(conn: sqlite3.Connection, arxiv_id: str) -> str | None:
    row = conn.execute(
        """SELECT p.paper_date
           FROM papers p
           WHERE p.arxiv_id=?
             AND EXISTS (
                 SELECT 1 FROM analysis_results r WHERE r.arxiv_id=p.arxiv_id
             )""",
        (arxiv_id,),
    ).fetchone()
    if row is None:
        return None
    value = str(row["paper_date"])
    return value if is_valid_date_str(value) else None


def membership_dates_for_paper(
    conn: sqlite3.Connection, arxiv_id: str
) -> tuple[list[str], bool]:
    membership, has_state = load_fanout_membership(conn)
    dates = sorted(
        date_str
        for date_str, entry in membership.items()
        if arxiv_id in entry.get("papers", {})
    )
    return dates, has_state


def membership_dates_for_version(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> tuple[list[str], bool]:
    membership, has_state = load_fanout_membership(conn)
    dates: list[str] = []
    for date_str, entry in membership.items():
        paper = entry.get("papers", {}).get(arxiv_id)
        if paper is None:
            continue
        if int(version) in paper.get("displayed_versions", ()) or int(
            version
        ) in paper.get("preserved_versions", ()):
            dates.append(date_str)
    return sorted(dates), has_state


def live_repository_associations(
    conn: sqlite3.Connection, repo_key: str
) -> list[tuple[str, int]]:
    rows = conn.execute(
        """SELECT arxiv_id, version
           FROM quality_repository_associations
           WHERE repo_key=? AND ended_at IS NULL
             AND declaration_provenance='verified_exact'
           ORDER BY arxiv_id ASC, version ASC""",
        (repo_key,),
    ).fetchall()
    return [(str(row["arxiv_id"]), int(row["version"])) for row in rows]


def membership_dates_for_repository(
    conn: sqlite3.Connection, repo_key: str
) -> tuple[list[str], bool]:
    membership, has_state = load_fanout_membership(conn)
    dates: set[str] = set()
    for base, version in live_repository_associations(conn, repo_key):
        for date_str, entry in membership.items():
            paper = entry.get("papers", {}).get(base)
            if paper is None:
                continue
            if int(version) in paper.get("displayed_versions", ()) or int(
                version
            ) in paper.get("preserved_versions", ()):
                dates.add(date_str)
    return sorted(dates), has_state


@_transactional_write
def record_evidence_dirty(
    conn: sqlite3.Connection,
    *,
    source: str,
    arxiv_id: str | None = None,
    version: int | None = None,
    repo_key: str | None = None,
    now_ms: int,
) -> list[str]:
    """Mark all currently published dates affected by this evidence change."""
    dates: list[str] = []
    if source == "citation":
        if arxiv_id is None:
            return []
        dates, has_state = membership_dates_for_paper(conn, arxiv_id)
        if not has_state:
            paper_date = _paper_date(conn, arxiv_id)
            if paper_date is not None:
                dates = [paper_date]
    elif source in ("arxiv_metadata", "arxiv_attempt", "declaration"):
        if arxiv_id is None or version is None:
            return []
        dates, has_state = membership_dates_for_version(
            conn, arxiv_id, int(version)
        )
        if not has_state:
            paper_date = _paper_date(conn, arxiv_id)
            if paper_date is not None:
                dates = [paper_date]
    elif source == "repository":
        if repo_key is None:
            return []
        dates, has_state = membership_dates_for_repository(conn, repo_key)
        if not has_state:
            fallback: set[str] = set()
            for base, _ver in live_repository_associations(conn, repo_key):
                paper_date = _paper_date(conn, base)
                if paper_date is not None:
                    fallback.add(paper_date)
            dates = sorted(fallback)
    else:
        return []
    return mark_dates_dirty(conn, dates, now_ms)


def _event_key(
    *,
    source: str,
    arxiv_id: str | None,
    version: int | None,
    repo_key: str | None,
    provider: str | None,
) -> str:
    if source == "citation":
        return f"citation:{arxiv_id}:{provider or SEMANTIC_SCHOLAR_SOURCE}"
    if source in ("arxiv_metadata", "declaration"):
        return f"{source}:{arxiv_id}@{int(version)}"
    if source == "repository":
        return f"repository:{repo_key}"
    raise PublicationStateError(f"unsupported freshness source: {source!r}")


@_transactional_write
def upsert_freshness_event(
    conn: sqlite3.Connection,
    *,
    source: str,
    arxiv_id: str | None = None,
    version: int | None = None,
    repo_key: str | None = None,
    provider: str | None = None,
    revision: int,
    due_at_ms: int,
) -> None:
    loaded = _load_json_object(conn, FRESHNESS_EVENTS_KEY)
    if loaded is None or loaded == {}:
        event_map: dict[str, Any] = {}
    elif set(loaded.keys()) == {"version", "events"}:
        raw_events = loaded.get("events")
        if not isinstance(raw_events, Mapping):
            raise PublicationStateError("invalid freshness events map")
        event_map = dict(raw_events)
    elif "version" not in loaded and "events" not in loaded:
        event_map = dict(loaded)
    else:
        raise PublicationStateError("invalid freshness events shape")
    key = _event_key(
        source=source,
        arxiv_id=arxiv_id,
        version=version,
        repo_key=repo_key,
        provider=provider,
    )
    event_map[key] = {
        "source": source,
        "arxiv_id": arxiv_id,
        "version": int(version) if version is not None else None,
        "repo_key": repo_key,
        "provider": provider,
        "revision": int(revision),
        "due_at_ms": int(due_at_ms),
    }
    if len(event_map) > _MAX_EVENT_COUNT:
        raise PublicationStateError("freshness event map exceeds bound")
    _save_json_object(
        conn,
        FRESHNESS_EVENTS_KEY,
        {"version": PUBLICATION_STATE_VERSION, "events": event_map},
    )


@_transactional_write
def remove_freshness_event(
    conn: sqlite3.Connection,
    *,
    source: str,
    arxiv_id: str | None = None,
    version: int | None = None,
    repo_key: str | None = None,
    provider: str | None = None,
) -> None:
    payload = _load_json_object(conn, FRESHNESS_EVENTS_KEY)
    if payload is None:
        return
    if set(payload.keys()) != {"version", "events"} or not isinstance(
        payload.get("events"), Mapping
    ):
        raise PublicationStateError("invalid freshness events shape")
    event_map = dict(payload["events"])
    key = _event_key(
        source=source,
        arxiv_id=arxiv_id,
        version=version,
        repo_key=repo_key,
        provider=provider,
    )
    if key in event_map:
        event_map.pop(key, None)
        _save_json_object(
            conn,
            FRESHNESS_EVENTS_KEY,
            {"version": PUBLICATION_STATE_VERSION, "events": event_map},
        )


def _latest_observation_revision(
    conn: sqlite3.Connection, source: str, event: Mapping[str, Any]
) -> int | None:
    if source == "citation":
        row = conn.execute(
            """SELECT revision FROM quality_citation_observations
               WHERE arxiv_id=? AND provider=?
               ORDER BY fetch_token DESC, observation_id DESC LIMIT 1""",
            (event.get("arxiv_id"), event.get("provider") or SEMANTIC_SCHOLAR_SOURCE),
        ).fetchone()
    elif source in ("arxiv_metadata", "declaration"):
        row = conn.execute(
            """SELECT revision FROM quality_arxiv_metadata_observations
               WHERE arxiv_id=? AND version=? AND source=?
               ORDER BY fetch_token DESC, observation_id DESC LIMIT 1""",
            (event.get("arxiv_id"), event.get("version"), ARXIV_SOURCE),
        ).fetchone()
    elif source == "repository":
        row = conn.execute(
            """SELECT revision FROM quality_repository_observations
               WHERE repo_key=?
               ORDER BY fetch_token DESC, observation_id DESC LIMIT 1""",
            (event.get("repo_key"),),
        ).fetchone()
    else:
        return None
    return int(row["revision"]) if row is not None else None


def _event_affected_dates(
    conn: sqlite3.Connection, source: str, event: Mapping[str, Any]
) -> list[str]:
    if source == "citation":
        dates, _has_state = membership_dates_for_paper(
            conn, str(event.get("arxiv_id"))
        )
        return dates
    if source in ("arxiv_metadata", "declaration"):
        dates, _has_state = membership_dates_for_version(
            conn, str(event.get("arxiv_id")), int(event.get("version"))
        )
        return dates
    if source == "repository":
        dates, _has_state = membership_dates_for_repository(
            conn, str(event.get("repo_key"))
        )
        return dates
    return []


@_transactional_write
def process_due_freshness_transitions(
    conn: sqlite3.Connection, now_ms: int
) -> list[str]:
    """Advance due revision-bound transitions and dirty their affected dates."""
    payload = _load_json_object(conn, FRESHNESS_EVENTS_KEY)
    if payload is None:
        return []
    if set(payload.keys()) != {"version", "events"} or not isinstance(
        payload.get("events"), Mapping
    ):
        raise PublicationStateError("invalid freshness events shape")
    events = dict(payload["events"])
    if not events:
        return []
    remaining: dict[str, Any] = {}
    dirty_dates: set[str] = set()
    matched_due = False
    for key in sorted(events.keys()):
        event = events[key]
        if not isinstance(event, Mapping):
            raise PublicationStateError("invalid freshness event")
        try:
            due_at_ms = int(event["due_at_ms"])
            revision = int(event["revision"])
            source = str(event["source"])
        except Exception as exc:
            raise PublicationStateError("invalid freshness event") from exc
        if due_at_ms > int(now_ms):
            remaining[key] = dict(event)
            continue
        latest_revision = _latest_observation_revision(conn, source, event)
        if latest_revision == revision:
            matched_due = True
            dirty_dates.update(
                _event_affected_dates(conn, source, event)
            )
    if matched_due:
        _next_state(conn, now_ms, advance_publication=True)
    marked = mark_dates_dirty(conn, dirty_dates, now_ms) if dirty_dates else []
    _save_json_object(
        conn,
        FRESHNESS_EVENTS_KEY,
        {"version": PUBLICATION_STATE_VERSION, "events": remaining},
    )
    return marked


__all__ = [
    "FRESHNESS_EVENTS_KEY",
    "MEMBERSHIP_ACTIVE_KEY",
    "MEMBERSHIP_STAGED_KEY",
    "PUBLICATION_STATE_VERSION",
    "PublicationStateError",
    "load_fanout_membership",
    "load_membership_map",
    "mark_dates_dirty",
    "membership_dates_for_paper",
    "membership_dates_for_repository",
    "membership_dates_for_version",
    "merge_membership_entries",
    "normalize_membership",
    "process_due_freshness_transitions",
    "promote_staged_membership",
    "recover_staged_membership",
    "record_evidence_dirty",
    "register_staged_membership",
    "remove_freshness_event",
    "save_membership_map",
    "upsert_freshness_event",
]
