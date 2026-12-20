"""Guarded dirty-date, membership, freshness events, and effective policy state."""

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
    REPOSITORY_INACCESSIBLE,
    SEMANTIC_SCHOLAR_SOURCE,
)
from quality.storage_core import _next_state
from storage.db import write_tx
from storage.schema import dumps_json_strict, is_valid_date_str, parse_json_strict

PUBLICATION_STATE_VERSION = 1
MEMBERSHIP_ACTIVE_KEY = "quality_publication_membership_v1"
MEMBERSHIP_STAGED_KEY = "quality_publication_staged_membership_v1"
STAGED_INTENT_KEY = "quality_publication_staged_intent_v1"
FRESHNESS_EVENTS_KEY = "quality_freshness_events_v1"
FRESHNESS_SUBJECT_PREFIX = "quality_freshness_event_v1:subject:"
FRESHNESS_DUE_PREFIX = "quality_freshness_due_v1:"
FRESHNESS_POLICY_KEY = "quality_freshness_policy_v1"
FRESHNESS_RECONCILED_KEY = "quality_freshness_reconciled_v1"
FRESHNESS_EVIDENCE_DIRTY_PREFIX = "quality_evidence_dirty_v1:"
MAX_DUE_EVENTS_PER_SWEEP = 1000
_MAX_MEMBERSHIP_DATES = 100_000
_MAX_EVENT_COUNT = 1_000_000

_POLICY_FIELDS = (
    "arxiv_metadata_freshness_ms",
    "citation_freshness_ms",
    "repository_freshness_ms",
    "not_indexed_ttl_ms",
    "transient_retry_ms",
    "auth_pause_ms",
    "rate_limit_pause_ms",
)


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


def _policy_to_dict(policy: FreshnessPolicy) -> dict[str, Any]:
    out: dict[str, Any] = {"version": PUBLICATION_STATE_VERSION}
    for field_name in _POLICY_FIELDS:
        out[field_name] = int(getattr(policy, field_name))
    return out


def _policy_from_dict(raw: Any) -> FreshnessPolicy:
    if not isinstance(raw, Mapping):
        raise PublicationStateError("invalid freshness policy object")
    expected = {"version", *_POLICY_FIELDS}
    if set(raw.keys()) != expected:
        raise PublicationStateError("invalid freshness policy shape")
    if raw.get("version") != PUBLICATION_STATE_VERSION:
        raise PublicationStateError("unsupported freshness policy version")
    values: dict[str, int] = {}
    for field_name in _POLICY_FIELDS:
        value = raw[field_name]
        if (
            isinstance(value, bool)
            or not isinstance(value, int)
            or value <= 0
            or value > 10**18
        ):
            raise PublicationStateError("invalid freshness policy value")
        values[field_name] = int(value)
    return FreshnessPolicy(**values)


def load_effective_policy(conn: sqlite3.Connection) -> FreshnessPolicy | None:
    raw = _load_json_object(conn, FRESHNESS_POLICY_KEY)
    if raw is None:
        return None
    return _policy_from_dict(raw)


def resolve_effective_policy(
    conn: sqlite3.Connection,
    requested: FreshnessPolicy | None = None,
    *,
    persist: bool = False,
) -> tuple[FreshnessPolicy, bool]:
    """Return the root's established effective policy without overwriting it.

    The publisher owns policy changes through ``configure_publication_policy``
    under publication coordination. Every other writer may establish the root
    once when it is absent, but a requested/default policy never replaces an
    already persisted root policy.
    """
    stored = load_effective_policy(conn)
    if stored is not None:
        return stored, False
    chosen = requested if requested is not None else DEFAULT_FRESHNESS_POLICY
    if persist:
        _save_json_object(conn, FRESHNESS_POLICY_KEY, _policy_to_dict(chosen))
    return chosen, True


def configure_publication_policy(
    conn: sqlite3.Connection,
    requested: FreshnessPolicy | None = None,
) -> tuple[FreshnessPolicy, bool]:
    """Authoritatively establish or reconcile the publication root policy."""
    stored = load_effective_policy(conn)
    if requested is None:
        chosen = stored if stored is not None else DEFAULT_FRESHNESS_POLICY
        changed = stored is None
    else:
        chosen = requested
        changed = stored != requested
    if changed:
        _save_json_object(conn, FRESHNESS_POLICY_KEY, _policy_to_dict(chosen))
    return chosen, changed


def remember_effective_policy(
    conn: sqlite3.Connection, policy: FreshnessPolicy
) -> bool:
    stored = load_effective_policy(conn)
    if stored == policy:
        return False
    if stored is not None:
        return False
    if policy == DEFAULT_FRESHNESS_POLICY:
        return False
    _save_json_object(conn, FRESHNESS_POLICY_KEY, _policy_to_dict(policy))
    return True


def freshness_reconciliation_complete(
    conn: sqlite3.Connection,
    policy: FreshnessPolicy | None = None,
) -> bool:
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (FRESHNESS_RECONCILED_KEY,)
    ).fetchone()
    if row is None:
        return False
    if policy is None:
        return True
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception:
        return False
    if (
        not isinstance(payload, dict)
        or set(payload.keys()) != {"version", "policy"}
        or payload.get("version") != PUBLICATION_STATE_VERSION
        or not isinstance(payload.get("policy"), Mapping)
    ):
        return False
    try:
        recorded = _policy_from_dict(payload["policy"])
    except PublicationStateError:
        return False
    return recorded == policy


def mark_freshness_reconciled(
    conn: sqlite3.Connection, policy: FreshnessPolicy
) -> None:
    _save_json_object(
        conn,
        FRESHNESS_RECONCILED_KEY,
        {"version": PUBLICATION_STATE_VERSION, "policy": _policy_to_dict(policy)},
    )


def load_evidence_dirty_tokens(conn: sqlite3.Connection) -> dict[str, int]:
    rows = conn.execute(
        """SELECT key, value FROM schema_meta
           WHERE substr(key,1,?)=? ORDER BY key ASC""",
        (len(FRESHNESS_EVIDENCE_DIRTY_PREFIX), FRESHNESS_EVIDENCE_DIRTY_PREFIX),
    ).fetchall()
    result: dict[str, int] = {}
    for row in rows:
        date_str = str(row["key"])[len(FRESHNESS_EVIDENCE_DIRTY_PREFIX) :]
        if not is_valid_date_str(date_str):
            continue
        try:
            value = int(str(row["value"]))
        except ValueError:
            continue
        if value >= 0:
            result[date_str] = value
    return result


def clear_evidence_dirty_token(
    conn: sqlite3.Connection, date_str: str, token: int
) -> None:
    conn.execute(
        """DELETE FROM schema_meta
           WHERE key=? AND CAST(value AS INTEGER) <= ?""",
        (FRESHNESS_EVIDENCE_DIRTY_PREFIX + str(date_str), int(token)),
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
def merge_active_membership(
    conn: sqlite3.Connection,
    memberships: Mapping[str, Any],
) -> list[str]:
    """Merge legacy or observed memberships into the active map without dropping dates."""
    active = load_membership_map(conn, MEMBERSHIP_ACTIVE_KEY) or {}
    changed: list[str] = []
    for date_str, entry in sorted(memberships.items()):
        normalized = normalize_membership(entry)
        merged = merge_membership_entries(active.get(date_str), normalized)
        if active.get(date_str) != merged:
            active[date_str] = merged
            changed.append(str(date_str))
    if changed:
        save_membership_map(conn, active, MEMBERSHIP_ACTIVE_KEY)
    return changed


@_transactional_write
def replace_staged_membership(
    conn: sqlite3.Connection,
    memberships: Mapping[str, Any],
) -> None:
    normalized = _normalize_membership_map(memberships)
    current = load_membership_map(conn, MEMBERSHIP_STAGED_KEY)
    if current == normalized:
        return
    save_membership_map(conn, normalized, MEMBERSHIP_STAGED_KEY)


def save_staged_membership_intent(
    conn: sqlite3.Connection,
    *,
    mode: str,
    replay_dates: Iterable[str],
) -> None:
    if mode not in ("full", "dirty", "cutover"):
        raise PublicationStateError("invalid staged publication mode")
    dates = sorted(
        {
            str(date_str)
            for date_str in replay_dates
            if isinstance(date_str, str) and is_valid_date_str(date_str)
        }
    )
    _save_json_object(
        conn,
        STAGED_INTENT_KEY,
        {"version": PUBLICATION_STATE_VERSION, "mode": mode, "replay_dates": dates},
    )


def load_staged_membership_intent(
    conn: sqlite3.Connection,
) -> dict[str, Any] | None:
    raw = _load_json_object(conn, STAGED_INTENT_KEY)
    if raw is None:
        return None
    if (
        set(raw.keys()) != {"version", "mode", "replay_dates"}
        or raw.get("version") != PUBLICATION_STATE_VERSION
        or raw.get("mode") not in ("full", "dirty", "cutover")
        or not isinstance(raw.get("replay_dates"), list)
    ):
        raise PublicationStateError("invalid staged publication intent")
    dates: list[str] = []
    for item in raw["replay_dates"]:
        if not isinstance(item, str) or not is_valid_date_str(item):
            raise PublicationStateError("invalid staged publication intent")
        dates.append(item)
    return {
        "version": PUBLICATION_STATE_VERSION,
        "mode": str(raw["mode"]),
        "replay_dates": sorted(set(dates)),
    }


def _delete_staged_membership_intent(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM schema_meta WHERE key=?", (STAGED_INTENT_KEY,))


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
def recover_staged_membership_report(
    conn: sqlite3.Connection,
) -> tuple[list[str], list[str], list[str]]:
    """Merge interrupted staged membership and report staged/changed/replay dates."""
    staged = load_membership_map(conn, MEMBERSHIP_STAGED_KEY)
    if not staged:
        _delete_staged_membership_intent(conn)
        return [], [], []
    intent = load_staged_membership_intent(conn)
    active = load_membership_map(conn, MEMBERSHIP_ACTIVE_KEY) or {}
    changed: list[str] = []
    for date_str, entry in staged.items():
        normalized = normalize_membership(entry)
        merged = merge_membership_entries(active.get(date_str), normalized)
        if active.get(date_str) != merged:
            changed.append(date_str)
        active[date_str] = merged
    replay_dates = (
        list(intent["replay_dates"]) if intent is not None else sorted(staged)
    )
    save_membership_map(conn, active, MEMBERSHIP_ACTIVE_KEY)
    save_membership_map(conn, {}, MEMBERSHIP_STAGED_KEY)
    _delete_staged_membership_intent(conn)
    return sorted(staged), sorted(changed), sorted(replay_dates)


@_transactional_write
def recover_staged_membership(conn: sqlite3.Connection) -> list[str]:
    """Merge any interrupted staged membership into active and clear staged."""
    recovered, _changed, _replay = recover_staged_membership_report(conn)
    return recovered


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
    promoted = set()
    for date_str, entry in memberships.items():
        normalized = normalize_membership(entry)
        if not normalized["papers"]:
            active.pop(date_str, None)
        else:
            active[date_str] = normalized
        staged.pop(date_str, None)
        promoted.add(str(date_str))
    save_membership_map(conn, active, MEMBERSHIP_ACTIVE_KEY)
    save_membership_map(
        conn,
        {} if replace_all else staged,
        MEMBERSHIP_STAGED_KEY,
    )
    if replace_all:
        _delete_staged_membership_intent(conn)
    else:
        intent = load_staged_membership_intent(conn)
        if intent is not None:
            remaining = [
                date_str
                for date_str in intent["replay_dates"]
                if date_str not in promoted
            ]
            if remaining:
                save_staged_membership_intent(
                    conn, mode=intent["mode"], replay_dates=remaining
                )
            else:
                _delete_staged_membership_intent(conn)
    return sorted(memberships)


@_transactional_write
def mark_dates_dirty(
    conn: sqlite3.Connection,
    dates: Iterable[str],
    now_ms: int,
    *,
    evidence_only: bool = False,
) -> list[str]:
    ordered = sorted(
        {
            str(date_str)
            for date_str in dates
            if isinstance(date_str, str) and is_valid_date_str(date_str)
        }
    )
    for date_str in ordered:
        previous = conn.execute(
            "SELECT updated_at FROM publisher_dirty_dates WHERE paper_date=?",
            (date_str,),
        ).fetchone()
        previous_ts = int(previous["updated_at"]) if previous is not None else None
        token_key = FRESHNESS_EVIDENCE_DIRTY_PREFIX + date_str
        previous_token_row = conn.execute(
            "SELECT value FROM schema_meta WHERE key=?", (token_key,)
        ).fetchone()
        previous_token: int | None = None
        if previous_token_row is not None:
            try:
                previous_token = int(str(previous_token_row["value"]))
            except ValueError:
                previous_token = None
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
        row = conn.execute(
            "SELECT updated_at FROM publisher_dirty_dates WHERE paper_date=?",
            (date_str,),
        ).fetchone()
        if row is None or not evidence_only:
            continue
        # Only an unbroken evidence-only dirty chain preserves carried snapshots.
        if previous_ts is not None and previous_token != previous_ts:
            continue
        conn.execute(
            """INSERT INTO schema_meta(key, value) VALUES (?, ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (token_key, str(int(row["updated_at"]))),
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


def dates_with_retained_evidence(
    conn: sqlite3.Connection, dates: Iterable[str]
) -> list[str]:
    """Return dates whose membership already has retained quality evidence."""
    membership, _has_state = load_fanout_membership(conn)
    result: list[str] = []
    for date_str in sorted(set(dates)):
        entry = membership.get(date_str) or {}
        papers = entry.get("papers", {}) if isinstance(entry, Mapping) else {}
        found = False
        for base, paper in papers.items():
            if conn.execute(
                "SELECT 1 FROM quality_citation_observations WHERE arxiv_id=? LIMIT 1",
                (base,),
            ).fetchone() is not None or conn.execute(
                "SELECT 1 FROM quality_citation_attempts WHERE arxiv_id=? LIMIT 1",
                (base,),
            ).fetchone() is not None:
                found = True
                break
            versions = sorted(
                {
                    int(v)
                    for key in ("displayed_versions", "preserved_versions")
                    for v in (paper.get(key) or ())
                }
            )
            for version in versions:
                if conn.execute(
                    """SELECT 1 FROM quality_arxiv_metadata_observations
                       WHERE arxiv_id=? AND version=? LIMIT 1""",
                    (base, version),
                ).fetchone() is not None or conn.execute(
                    """SELECT 1 FROM quality_arxiv_metadata_attempts
                       WHERE arxiv_id=? AND version=? LIMIT 1""",
                    (base, version),
                ).fetchone() is not None:
                    found = True
                    break
                associations = conn.execute(
                    """SELECT repo_key FROM quality_repository_associations
                       WHERE arxiv_id=? AND version=? AND ended_at IS NULL""",
                    (base, version),
                ).fetchall()
                for assoc in associations:
                    repo_key = str(assoc["repo_key"])
                    if conn.execute(
                        """SELECT 1 FROM quality_repository_observations
                           WHERE repo_key=? LIMIT 1""",
                        (repo_key,),
                    ).fetchone() is not None or conn.execute(
                        """SELECT 1 FROM quality_repository_attempts
                           WHERE repo_key=? LIMIT 1""",
                        (repo_key,),
                    ).fetchone() is not None:
                        found = True
                        break
                if found:
                    break
            if found:
                break
        if found:
            result.append(str(date_str))
    return result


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
    elif source == "identity":
        if arxiv_id is None:
            return []
        affected: set[str] = set()
        if version is not None:
            version_dates, _has_state = membership_dates_for_version(
                conn, arxiv_id, int(version)
            )
            affected.update(version_dates)
        else:
            paper_dates, _has_state = membership_dates_for_paper(conn, arxiv_id)
            affected.update(paper_dates)
        paper_date = _paper_date(conn, arxiv_id)
        if paper_date is not None:
            affected.add(paper_date)
        dates = sorted(affected)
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
    return mark_dates_dirty(conn, dates, now_ms, evidence_only=True)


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


def _subject_row_key(event_key: str) -> str:
    return FRESHNESS_SUBJECT_PREFIX + event_key


def _due_row_key(due_at_ms: int, event_key: str) -> str:
    return f"{FRESHNESS_DUE_PREFIX}{int(due_at_ms):020d}:{event_key}"


def _normalize_event_record(event: Mapping[str, Any]) -> dict[str, Any]:
    try:
        source = str(event["source"])
        due_at_ms = int(event["due_at_ms"])
        revision = int(event["revision"])
    except Exception as exc:
        raise PublicationStateError("invalid freshness event") from exc
    arxiv_id = event.get("arxiv_id")
    version = event.get("version")
    repo_key = event.get("repo_key")
    provider = event.get("provider")
    if arxiv_id is not None and not isinstance(arxiv_id, str):
        raise PublicationStateError("invalid freshness event arxiv_id")
    if version is not None:
        if isinstance(version, bool) or not isinstance(version, int):
            raise PublicationStateError("invalid freshness event version")
    if repo_key is not None and not isinstance(repo_key, str):
        raise PublicationStateError("invalid freshness event repo_key")
    if provider is not None and not isinstance(provider, str):
        raise PublicationStateError("invalid freshness event provider")
    if due_at_ms < 0 or revision < 0:
        raise PublicationStateError("invalid freshness event deadline")
    consumed_due = event.get("consumed_due_at_ms")
    if consumed_due is not None:
        if isinstance(consumed_due, bool) or not isinstance(consumed_due, int):
            raise PublicationStateError("invalid consumed freshness deadline")
        if consumed_due < 0:
            raise PublicationStateError("invalid consumed freshness deadline")
    key = _event_key(
        source=source,
        arxiv_id=arxiv_id,
        version=version,
        repo_key=repo_key,
        provider=provider,
    )
    return {
        "event_key": key,
        "source": source,
        "arxiv_id": arxiv_id,
        "version": int(version) if version is not None else None,
        "repo_key": repo_key,
        "provider": provider,
        "revision": revision,
        "due_at_ms": due_at_ms,
        "consumed_due_at_ms": consumed_due,
    }


def _event_payload(event: Mapping[str, Any]) -> dict[str, Any]:
    return {
        key: value for key, value in event.items() if key != "event_key"
    }


def _write_subject_event(
    conn: sqlite3.Connection, event: Mapping[str, Any]
) -> tuple[bool, dict[str, Any] | None]:
    normalized = _normalize_event_record(event)
    event_key = normalized.pop("event_key")
    row_key = _subject_row_key(event_key)
    old = _load_json_object(conn, row_key)
    old_due: int | None = None
    old_normalized: dict[str, Any] | None = None
    if old is not None:
        old_normalized = _normalize_event_record(old)
        old_due = int(old_normalized["due_at_ms"])
        if int(normalized["revision"]) < int(old_normalized["revision"]):
            return False, old_normalized
        if (
            int(normalized["revision"]) == int(old_normalized["revision"])
            and old_due == int(normalized["due_at_ms"])
            and old_normalized.get("consumed_due_at_ms") is not None
            and normalized.get("consumed_due_at_ms") is None
        ):
            normalized["consumed_due_at_ms"] = old_normalized["consumed_due_at_ms"]
        old_payload = _event_payload(old_normalized)
        if old_payload == normalized:
            return False, old_normalized
        if int(normalized["revision"]) == int(old_normalized["revision"]):
            # Same revision and deadline with only another field changed is not
            # a new observation; keep monotonic consumed state stable.
            if (
                old_due == int(normalized["due_at_ms"])
                and normalized["source"] == old_normalized["source"]
            ):
                return False, old_normalized
    subject_changed = old_normalized is None or _event_payload(
        old_normalized
    ) != normalized
    if subject_changed:
        _save_json_object(conn, row_key, normalized)
    due_changed = old_due != int(normalized["due_at_ms"])
    if old_due is not None and (due_changed or old_normalized.get("consumed_due_at_ms") is None):
        conn.execute(
            "DELETE FROM schema_meta WHERE key=?",
            (_due_row_key(old_due, event_key),),
        )
    if normalized.get("consumed_due_at_ms") is None:
        conn.execute(
            """INSERT OR IGNORE INTO schema_meta(key, value) VALUES (?, ?)""",
            (_due_row_key(int(normalized["due_at_ms"]), event_key), "1"),
        )
    return (subject_changed or due_changed), old_normalized


def _migrate_legacy_freshness_events(conn: sqlite3.Connection) -> None:
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (FRESHNESS_EVENTS_KEY,)
    ).fetchone()
    if row is None:
        return
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception as exc:
        raise PublicationStateError("invalid freshness events shape") from exc
    if not isinstance(payload, dict):
        raise PublicationStateError("invalid freshness events shape")
    if set(payload.keys()) == {"version", "events"}:
        if payload.get("version") != PUBLICATION_STATE_VERSION or not isinstance(
            payload.get("events"), Mapping
        ):
            raise PublicationStateError("invalid freshness events shape")
        events = payload["events"]
    elif "version" not in payload and "events" not in payload:
        events = payload
    else:
        raise PublicationStateError("invalid freshness events shape")
    for key, event in sorted(events.items()):
        if not isinstance(event, Mapping):
            raise PublicationStateError("invalid freshness event")
        normalized = _normalize_event_record(event)
        if normalized["event_key"] != str(key):
            normalized["event_key"] = str(key)
        _write_subject_event(conn, normalized)
    conn.execute("DELETE FROM schema_meta WHERE key=?", (FRESHNESS_EVENTS_KEY,))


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
    _migrate_legacy_freshness_events(conn)
    event = {
        "source": source,
        "arxiv_id": arxiv_id,
        "version": int(version) if version is not None else None,
        "repo_key": repo_key,
        "provider": provider,
        "revision": int(revision),
        "due_at_ms": int(due_at_ms),
    }
    _write_subject_event(conn, event)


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
    _migrate_legacy_freshness_events(conn)
    event_key = _event_key(
        source=source,
        arxiv_id=arxiv_id,
        version=version,
        repo_key=repo_key,
        provider=provider,
    )
    row_key = _subject_row_key(event_key)
    old = _load_json_object(conn, row_key)
    if old is None:
        return
    normalized = _normalize_event_record(old)
    conn.execute("DELETE FROM schema_meta WHERE key=?", (row_key,))
    conn.execute(
        "DELETE FROM schema_meta WHERE key=?",
        (_due_row_key(int(normalized["due_at_ms"]), event_key),),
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
        arxiv_id = str(event.get("arxiv_id"))
        dates, has_state = membership_dates_for_paper(conn, arxiv_id)
        if not has_state:
            paper_date = _paper_date(conn, arxiv_id)
            return [paper_date] if paper_date is not None else []
        return dates
    if source in ("arxiv_metadata", "declaration"):
        arxiv_id = str(event.get("arxiv_id"))
        dates, has_state = membership_dates_for_version(
            conn, arxiv_id, int(event.get("version"))
        )
        if not has_state:
            paper_date = _paper_date(conn, arxiv_id)
            return [paper_date] if paper_date is not None else []
        return dates
    if source == "repository":
        repo_key = str(event.get("repo_key"))
        dates, has_state = membership_dates_for_repository(conn, repo_key)
        if not has_state:
            fallback: set[str] = set()
            for base, _ver in live_repository_associations(conn, repo_key):
                paper_date = _paper_date(conn, base)
                if paper_date is not None:
                    fallback.add(paper_date)
            return sorted(fallback)
        return dates
    return []


@_transactional_write
def reconcile_freshness_events(
    conn: sqlite3.Connection,
    *,
    now_ms: int,
    policy: FreshnessPolicy | None = None,
) -> list[str]:
    """Reconcile per-subject events with retained observations and effective policy."""
    _migrate_legacy_freshness_events(conn)
    effective, _changed = resolve_effective_policy(conn, policy, persist=True)
    desired: dict[str, dict[str, Any]] = {}

    citation_rows = conn.execute(
        """SELECT o.arxiv_id, o.provider, o.observed_at, o.revision
           FROM quality_citation_observations o
           WHERE NOT EXISTS (
               SELECT 1 FROM quality_citation_observations n
               WHERE n.arxiv_id=o.arxiv_id AND n.provider=o.provider
                 AND (n.fetch_token > o.fetch_token
                      OR (n.fetch_token=o.fetch_token
                          AND n.observation_id > o.observation_id))
           )"""
    ).fetchall()
    for row in citation_rows:
        event = {
            "source": "citation",
            "arxiv_id": str(row["arxiv_id"]),
            "version": None,
            "repo_key": None,
            "provider": str(row["provider"]),
            "revision": int(row["revision"]),
            "due_at_ms": int(row["observed_at"])
            + effective.citation_freshness_ms,
        }
        key = _event_key(
            source="citation",
            arxiv_id=event["arxiv_id"],
            version=None,
            repo_key=None,
            provider=event["provider"],
        )
        desired[key] = event

    arxiv_rows = conn.execute(
        """SELECT o.arxiv_id, o.version, o.observed_at, o.revision
           FROM quality_arxiv_metadata_observations o
           WHERE o.source=?
             AND NOT EXISTS (
               SELECT 1 FROM quality_arxiv_metadata_observations n
               WHERE n.source=o.source AND n.arxiv_id=o.arxiv_id
                 AND n.version=o.version
                 AND (n.fetch_token > o.fetch_token
                      OR (n.fetch_token=o.fetch_token
                          AND n.observation_id > o.observation_id))
             )""",
        (ARXIV_SOURCE,),
    ).fetchall()
    for row in arxiv_rows:
        base = str(row["arxiv_id"])
        version = int(row["version"])
        due_at = int(row["observed_at"]) + effective.arxiv_metadata_freshness_ms
        event = {
            "source": "arxiv_metadata",
            "arxiv_id": base,
            "version": version,
            "repo_key": None,
            "provider": None,
            "revision": int(row["revision"]),
            "due_at_ms": due_at,
        }
        desired[
            _event_key(
                source="arxiv_metadata",
                arxiv_id=base,
                version=version,
                repo_key=None,
                provider=None,
            )
        ] = event
        active_repo = conn.execute(
            """SELECT 1 FROM quality_repository_associations
               WHERE arxiv_id=? AND version=? AND ended_at IS NULL LIMIT 1""",
            (base, version),
        ).fetchone()
        if active_repo is not None:
            desired[
                _event_key(
                    source="declaration",
                    arxiv_id=base,
                    version=version,
                    repo_key=None,
                    provider=None,
                )
            ] = {**event, "source": "declaration"}

    repo_rows = conn.execute(
        """SELECT o.repo_key, o.observed_at, o.fetch_token, o.revision
           FROM quality_repository_observations o
           WHERE NOT EXISTS (
               SELECT 1 FROM quality_repository_observations n
               WHERE n.repo_key=o.repo_key
                 AND (n.fetch_token > o.fetch_token
                      OR (n.fetch_token=o.fetch_token
                          AND n.observation_id > o.observation_id))
           )"""
    ).fetchall()
    for row in repo_rows:
        repo_key = str(row["repo_key"])
        attempt = conn.execute(
            """SELECT last_outcome, last_fetch_token, definitive_outcome,
                      definitive_fetch_token
               FROM quality_repository_attempts WHERE repo_key=?""",
            (repo_key,),
        ).fetchone()
        blocked = False
        if attempt is not None:
            obs_token = int(row["fetch_token"])
            definitive_token = attempt["definitive_fetch_token"]
            if (
                attempt["definitive_outcome"] == REPOSITORY_INACCESSIBLE
                and definitive_token is not None
                and int(definitive_token) > obs_token
            ):
                blocked = True
            elif (
                attempt["definitive_outcome"] is None
                and attempt["last_outcome"] == REPOSITORY_INACCESSIBLE
                and int(attempt["last_fetch_token"]) > obs_token
            ):
                blocked = True
        if blocked:
            continue
        desired[
            _event_key(
                source="repository",
                arxiv_id=None,
                version=None,
                repo_key=repo_key,
                provider=None,
            )
        ] = {
            "source": "repository",
            "arxiv_id": None,
            "version": None,
            "repo_key": repo_key,
            "provider": None,
            "revision": int(row["revision"]),
            "due_at_ms": int(row["observed_at"])
            + effective.repository_freshness_ms,
        }

    existing_rows = conn.execute(
        """SELECT key FROM schema_meta
           WHERE substr(key,1,?)=? ORDER BY key ASC""",
        (len(FRESHNESS_SUBJECT_PREFIX), FRESHNESS_SUBJECT_PREFIX),
    ).fetchall()
    existing_keys = {
        str(row["key"])[len(FRESHNESS_SUBJECT_PREFIX) :]
        for row in existing_rows
    }
    dirty_dates: set[str] = set()
    changed = False
    for event_key in sorted(desired.keys()):
        event = desired[event_key]
        was_changed, _old = _write_subject_event(conn, event)
        if was_changed:
            changed = True
            dirty_dates.update(
                _event_affected_dates(conn, str(event["source"]), event)
            )
    for event_key in sorted(existing_keys - set(desired.keys())):
        row_key = _subject_row_key(event_key)
        old = _load_json_object(conn, row_key)
        if old is None:
            continue
        old_normalized = _normalize_event_record(old)
        conn.execute("DELETE FROM schema_meta WHERE key=?", (row_key,))
        conn.execute(
            "DELETE FROM schema_meta WHERE key=?",
            (_due_row_key(int(old_normalized["due_at_ms"]), event_key),),
        )
        changed = True
        dirty_dates.update(
            _event_affected_dates(
                conn, str(old_normalized["source"]), old_normalized
            )
        )
    marked = (
        mark_dates_dirty(conn, dirty_dates, now_ms, evidence_only=True)
        if dirty_dates
        else []
    )
    if marked:
        _next_state(conn, now_ms, advance_publication=True)
    return marked if changed else []


def has_due_freshness_events(
    conn: sqlite3.Connection, now_ms: int
) -> bool:
    upper = f"{FRESHNESS_DUE_PREFIX}{int(now_ms):020d}~"
    row = conn.execute(
        """SELECT 1 FROM schema_meta
           WHERE key >= ? AND key < ? LIMIT 1""",
        (FRESHNESS_DUE_PREFIX, upper),
    ).fetchone()
    return row is not None


@_transactional_write
def process_due_freshness_transitions(
    conn: sqlite3.Connection,
    now_ms: int,
    *,
    limit: int = MAX_DUE_EVENTS_PER_SWEEP,
) -> list[str]:
    """Consume one bounded batch of due revision-bound freshness transitions."""
    _migrate_legacy_freshness_events(conn)
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or limit < 1
        or limit > MAX_DUE_EVENTS_PER_SWEEP
    ):
        raise PublicationStateError("invalid freshness sweep limit")
    upper = f"{FRESHNESS_DUE_PREFIX}{int(now_ms):020d}~"
    due_rows = conn.execute(
        """SELECT key FROM schema_meta
           WHERE key >= ? AND key < ?
           ORDER BY key ASC LIMIT ?""",
        (FRESHNESS_DUE_PREFIX, upper, int(limit)),
    ).fetchall()
    if not due_rows:
        return []
    dirty_dates: set[str] = set()
    matched_due = False
    for row in due_rows:
        due_key = str(row["key"])
        rest = due_key[len(FRESHNESS_DUE_PREFIX) :]
        if len(rest) < 22 or rest[20] != ":":
            conn.execute("DELETE FROM schema_meta WHERE key=?", (due_key,))
            continue
        try:
            due_at_ms = int(rest[:20])
        except ValueError:
            conn.execute("DELETE FROM schema_meta WHERE key=?", (due_key,))
            continue
        event_key = rest[21:]
        subject_key = _subject_row_key(event_key)
        event = _load_json_object(conn, subject_key)
        if event is None:
            conn.execute("DELETE FROM schema_meta WHERE key=?", (due_key,))
            continue
        normalized = _normalize_event_record(event)
        if int(normalized["due_at_ms"]) != due_at_ms:
            conn.execute("DELETE FROM schema_meta WHERE key=?", (due_key,))
            continue
        if due_at_ms > int(now_ms):
            continue
        conn.execute("DELETE FROM schema_meta WHERE key=?", (due_key,))
        consumed_event = _event_payload(normalized)
        consumed_event["consumed_due_at_ms"] = due_at_ms
        _save_json_object(conn, subject_key, consumed_event)
        latest_revision = _latest_observation_revision(
            conn, str(normalized["source"]), normalized
        )
        if latest_revision == int(normalized["revision"]):
            matched_due = True
            dirty_dates.update(
                _event_affected_dates(
                    conn, str(normalized["source"]), normalized
                )
            )
    if matched_due:
        _next_state(conn, now_ms, advance_publication=True)
    marked = (
        mark_dates_dirty(conn, dirty_dates, now_ms, evidence_only=True)
        if dirty_dates
        else []
    )
    return marked


__all__ = [
    "FRESHNESS_DUE_PREFIX",
    "FRESHNESS_EVENTS_KEY",
    "FRESHNESS_POLICY_KEY",
    "FRESHNESS_RECONCILED_KEY",
    "FRESHNESS_SUBJECT_PREFIX",
    "MAX_DUE_EVENTS_PER_SWEEP",
    "MEMBERSHIP_ACTIVE_KEY",
    "MEMBERSHIP_STAGED_KEY",
    "STAGED_INTENT_KEY",
    "PUBLICATION_STATE_VERSION",
    "PublicationStateError",
    "FRESHNESS_EVIDENCE_DIRTY_PREFIX",
    "clear_evidence_dirty_token",
    "configure_publication_policy",
    "dates_with_retained_evidence",
    "freshness_reconciliation_complete",
    "load_evidence_dirty_tokens",
    "load_effective_policy",
    "load_fanout_membership",
    "load_membership_map",
    "load_staged_membership_intent",
    "mark_dates_dirty",
    "mark_freshness_reconciled",
    "membership_dates_for_paper",
    "membership_dates_for_repository",
    "membership_dates_for_version",
    "has_due_freshness_events",
    "merge_active_membership",
    "merge_membership_entries",
    "normalize_membership",
    "process_due_freshness_transitions",
    "promote_staged_membership",
    "reconcile_freshness_events",
    "recover_staged_membership",
    "recover_staged_membership_report",
    "record_evidence_dirty",
    "register_staged_membership",
    "remember_effective_policy",
    "remove_freshness_event",
    "replace_staged_membership",
    "resolve_effective_policy",
    "save_membership_map",
    "save_staged_membership_intent",
    "upsert_freshness_event",
]
