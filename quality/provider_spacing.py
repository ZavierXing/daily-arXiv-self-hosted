"""Shared outbound request pacing and redirect resume helpers for provider workers."""

from __future__ import annotations

import json
import shutil
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping

from quality.openalex import (
    openalex_work_lookup_path,
    validate_openalex_redirect,
)
from quality.semantic_scholar import (
    semantic_scholar_identity_lookup_path,
    validate_semantic_scholar_redirect,
)
from storage.db import write_tx
from storage.schema import dumps_json_strict, parse_json_strict

PENDING_REDIRECT_KEY = "quality_identity_pending_redirect_v1"
_MAX_PENDING_REDIRECTS = 64
_MAX_REDIRECT_PATH_LEN = 4096


def advance_request_spacing(
    *,
    hop: int,
    clock: Callable[[], int],
    min_interval_ms: int,
    last_ms: int | None,
) -> tuple[bool, int | None]:
    """Return (allowed, next_last_ms) for one outbound provider request hop."""
    if hop <= 0 or min_interval_ms <= 0:
        return True, last_ms
    try:
        current = clock()
    except Exception:
        current = last_ms
    if (
        isinstance(current, bool)
        or not isinstance(current, int)
        or last_ms is None
        or current - int(last_ms) < min_interval_ms
    ):
        return False, last_ms
    return True, int(current)


def default_disk_free_bytes(conn: sqlite3.Connection) -> int:
    try:
        rows = conn.execute("PRAGMA database_list").fetchall()
        for row in rows:
            file_value = row["file"] if isinstance(row, sqlite3.Row) else row[2]
            if file_value:
                return int(shutil.disk_usage(Path(str(file_value)).parent).free)
    except Exception:
        pass
    return int(shutil.disk_usage(Path.cwd()).free)


def latest_evidence_observed_at(
    observations: Any, fallback: int
) -> int:
    latest = int(fallback)
    for observation in observations or ():
        observed_at = getattr(observation, "observed_at", None)
        if (
            isinstance(observed_at, int)
            and not isinstance(observed_at, bool)
            and observed_at > latest
        ):
            latest = observed_at
    return latest


def select_cached_observation_row(
    conn: Any,
    provider: str,
    arxiv_id: str,
    version: int,
    *,
    evidence_cutoff_ms: int | None,
) -> tuple[Any, bool]:
    """Select the cutoff-bound cached row, falling back to a post-cutoff row."""
    base_sql = """SELECT observation_id, fetch_token, observed_at, source_version,
                         identity_provenance, normalized_payload_json
                  FROM quality_identity_observations
                  WHERE arxiv_id=? AND version=? AND provider=?"""
    order_sql = " ORDER BY fetch_token DESC, observation_id DESC LIMIT 1"
    params = (arxiv_id, int(version), provider)
    if evidence_cutoff_ms is None:
        return conn.execute(base_sql + order_sql, params).fetchone(), False
    cutoff = int(evidence_cutoff_ms)
    row = conn.execute(
        base_sql + " AND observed_at <= ?" + order_sql,
        (*params, cutoff),
    ).fetchone()
    if row is not None:
        return row, False
    row = conn.execute(
        base_sql + " AND observed_at > ?" + order_sql,
        (*params, cutoff),
    ).fetchone()
    return row, row is not None


@dataclass(frozen=True)
class PendingRedirect:
    path: str
    redirects: int
    visited: tuple[str, ...]


def _pending_key(
    provider: str, arxiv_id: str, version: int, fingerprint: str
) -> str:
    return json.dumps(
        [str(provider), str(arxiv_id), int(version), str(fingerprint)],
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _safe_path(value: Any) -> bool:
    return (
        isinstance(value, str)
        and 0 < len(value) <= _MAX_REDIRECT_PATH_LEN
        and not any(
            ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in value
        )
    )


def _load_map(conn: sqlite3.Connection) -> dict[str, PendingRedirect]:
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key=?", (PENDING_REDIRECT_KEY,)
    ).fetchone()
    if row is None:
        return {}
    try:
        payload = parse_json_strict(str(row["value"]))
    except Exception:
        return {}
    if (
        not isinstance(payload, dict)
        or set(payload.keys()) != {"version", "redirects"}
        or payload.get("version") != 1
        or not isinstance(payload.get("redirects"), dict)
    ):
        return {}
    result: dict[str, PendingRedirect] = {}
    for key, entry in payload["redirects"].items():
        if not isinstance(key, str) or not isinstance(entry, dict):
            continue
        path = entry.get("path")
        redirects = entry.get("redirects")
        visited = entry.get("visited")
        if (
            not _safe_path(path)
            or isinstance(redirects, bool)
            or not isinstance(redirects, int)
            or redirects < 0
            or redirects > 10
            or not isinstance(visited, list)
            or len(visited) > 11
            or not all(_safe_path(item) for item in visited)
        ):
            continue
        result[key] = PendingRedirect(
            path=path,
            redirects=redirects,
            visited=tuple(visited),
        )
    return result


def _write_map(
    conn: sqlite3.Connection, pending: Mapping[str, PendingRedirect]
) -> None:
    if not pending:
        conn.execute(
            "DELETE FROM schema_meta WHERE key=?", (PENDING_REDIRECT_KEY,)
        )
        return
    redirects = {
        key: {
            "path": item.path,
            "redirects": item.redirects,
            "visited": list(item.visited),
        }
        for key, item in list(pending.items())[-_MAX_PENDING_REDIRECTS:]
    }
    payload = dumps_json_strict({"version": 1, "redirects": redirects})
    conn.execute(
        """INSERT INTO schema_meta(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (PENDING_REDIRECT_KEY, payload),
    )


def _mutate_map(
    conn: sqlite3.Connection,
    mutator: Callable[[dict[str, PendingRedirect]], dict[str, PendingRedirect]],
) -> None:
    if conn.in_transaction:
        current = _load_map(conn)
        _write_map(conn, mutator(current))
        return
    with write_tx(conn):
        current = _load_map(conn)
        _write_map(conn, mutator(current))


def _validate_pending(
    provider: str,
    arxiv_id: str,
    version: int,
    pending: PendingRedirect,
) -> PendingRedirect | None:
    try:
        if provider == "openalex":
            expected = openalex_work_lookup_path(arxiv_id, version)
            validate = lambda path: validate_openalex_redirect(path, expected)
        else:
            expected = semantic_scholar_identity_lookup_path(arxiv_id, version)
            validate = lambda path: validate_semantic_scholar_redirect(path, expected)
        path = validate(pending.path)
    except Exception:
        return None
    if path is None:
        return None
    visited: list[str] = []
    for raw in pending.visited:
        validated = validate(raw)
        if validated is None:
            return None
        if validated not in visited:
            visited.append(validated)
    if path not in visited:
        visited.append(path)
    return PendingRedirect(
        path=path, redirects=pending.redirects, visited=tuple(visited)
    )


def load_pending_redirect(
    conn: sqlite3.Connection,
    provider: str,
    arxiv_id: str,
    version: int,
    fingerprint: str,
) -> PendingRedirect | None:
    key = _pending_key(provider, arxiv_id, version, fingerprint)
    pending = _load_map(conn).get(key)
    if pending is None:
        return None
    return _validate_pending(provider, arxiv_id, version, pending)


def clear_pending_redirect(
    conn: sqlite3.Connection,
    provider: str,
    arxiv_id: str,
    version: int,
    fingerprint: str,
) -> bool:
    key = _pending_key(provider, arxiv_id, version, fingerprint)
    if key not in _load_map(conn):
        return False
    _mutate_map(conn, lambda current: {k: v for k, v in current.items() if k != key})
    return True


def save_pending_redirect(
    conn: sqlite3.Connection,
    provider: str,
    arxiv_id: str,
    version: int,
    fingerprint: str,
    *,
    path: str,
    redirects: int,
    visited: tuple[str, ...],
) -> None:
    if not _safe_path(path):
        return
    if isinstance(redirects, bool) or not isinstance(redirects, int):
        return
    if redirects < 0 or redirects > 10:
        return
    clean_visited = tuple(
        item for item in visited if _safe_path(item)
    )
    key = _pending_key(provider, arxiv_id, version, fingerprint)
    entry = PendingRedirect(
        path=path, redirects=redirects, visited=clean_visited
    )

    def _store(current: dict[str, PendingRedirect]) -> dict[str, PendingRedirect]:
        current[key] = entry
        return current

    _mutate_map(conn, _store)


def fetch_with_resume(
    adapter: Any,
    conn: sqlite3.Connection,
    *,
    provider: str,
    candidate: Any,
    fetch_kwargs: Mapping[str, Any],
) -> Any:
    pending = load_pending_redirect(
        conn,
        provider,
        candidate.arxiv_id,
        candidate.version,
        candidate.fingerprint,
    )
    if pending is None:
        return adapter.fetch(
            candidate.arxiv_id, candidate.version, **dict(fetch_kwargs)
        )
    return adapter.fetch(
        candidate.arxiv_id,
        candidate.version,
        start_path=pending.path,
        start_redirects=pending.redirects,
        start_visited=pending.visited,
        **dict(fetch_kwargs),
    )


def record_redirect_outcome(
    conn: sqlite3.Connection,
    provider: str,
    candidate: Any,
    outcome: Any,
    *,
    actual_sent: int,
) -> None:
    path = getattr(outcome, "redirect_path", None)
    if _safe_path(path):
        pending = load_pending_redirect(
            conn,
            provider,
            candidate.arxiv_id,
            candidate.version,
            candidate.fingerprint,
        )
        visited = list(pending.visited) if pending is not None else []
        if path not in visited:
            visited.append(path)
        redirects = getattr(outcome, "redirects_followed", 0)
        save_pending_redirect(
            conn,
            provider,
            candidate.arxiv_id,
            candidate.version,
            candidate.fingerprint,
            path=path,
            redirects=redirects if isinstance(redirects, int) else 0,
            visited=tuple(visited),
        )
        return
    if actual_sent > 0:
        clear_pending_redirect(
            conn,
            provider,
            candidate.arxiv_id,
            candidate.version,
            candidate.fingerprint,
        )
