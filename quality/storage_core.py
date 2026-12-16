"""Shared transactional primitives for quality evidence storage."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Any, Iterator

from storage.db import write_tx

from quality.models import (
    CITATION_CONFLICTING_ID,
    CITATION_MATCHED_WITHOUT_COUNT,
    CITATION_MISSING_RETURNED_ID,
    CITATION_NOT_INDEXED,
    PROVIDER_AUTH_FAILURE,
    PROVIDER_NETWORK_ERROR,
    PROVIDER_RATE_LIMITED,
    PROVIDER_SERVER_ERROR,
    PROVIDER_TIMEOUT,
)
from quality.outcomes import strict_normalize_arxiv_id

CITATION_ATTEMPT_NON_ACCEPTED = frozenset(
    {
        CITATION_MATCHED_WITHOUT_COUNT,
        CITATION_MISSING_RETURNED_ID,
        CITATION_CONFLICTING_ID,
        CITATION_NOT_INDEXED,
    }
)
_PROVIDER_WIDE_OUTCOMES = frozenset(
    {
        PROVIDER_AUTH_FAILURE,
        PROVIDER_RATE_LIMITED,
        PROVIDER_TIMEOUT,
        PROVIDER_NETWORK_ERROR,
        PROVIDER_SERVER_ERROR,
    }
)

@contextmanager
def _atomic(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    if conn.in_transaction:
        yield conn
        return
    with write_tx(conn):
        yield conn

def _next_state(
    conn: sqlite3.Connection,
    now_ms: int,
    *,
    advance_publication: bool,
) -> tuple[int, int]:
    if advance_publication:
        row = conn.execute(
            """INSERT INTO quality_state (id, revision, publication_token, updated_at)
               VALUES (1, 1, 1, ?)
               ON CONFLICT(id) DO UPDATE SET
                   revision = quality_state.revision + 1,
                   publication_token = quality_state.publication_token + 1,
                   updated_at = excluded.updated_at
               RETURNING revision, publication_token""",
            (int(now_ms),),
        ).fetchone()
    else:
        row = conn.execute(
            """INSERT INTO quality_state (id, revision, publication_token, updated_at)
               VALUES (1, 1, 0, ?)
               ON CONFLICT(id) DO UPDATE SET
                   revision = quality_state.revision + 1,
                   updated_at = excluded.updated_at
               RETURNING revision, publication_token""",
            (int(now_ms),),
        ).fetchone()
    return int(row["revision"]), int(row["publication_token"])

def _current_publication_token(conn: sqlite3.Connection) -> int:
    row = conn.execute(
        "SELECT publication_token FROM quality_state WHERE id = 1"
    ).fetchone()
    return int(row["publication_token"]) if row is not None else 0

def allocate_fetch_token(conn: sqlite3.Connection, now_ms: int) -> int:
    """Allocate a monotonic token before a network request to fence stale results."""
    with _atomic(conn):
        revision, _ = _next_state(conn, now_ms, advance_publication=False)
        return revision

def _resolve_fetch_token(
    conn: sqlite3.Connection, fetch_token: int | None, now_ms: int
) -> int:
    if fetch_token is None:
        revision, _ = _next_state(conn, now_ms, advance_publication=False)
        return revision
    if isinstance(fetch_token, bool) or not isinstance(fetch_token, int) or fetch_token <= 0:
        raise ValueError(f"fetch_token must be a positive integer, got {fetch_token!r}")
    return fetch_token

def _validate_base_arxiv_id(raw: str) -> str:
    base = strict_normalize_arxiv_id(str(raw or "").strip())
    if base is None:
        raise ValueError(f"Invalid arXiv identifier: {raw!r}")
    return base

def _validate_version(version: Any) -> int:
    if isinstance(version, bool) or not isinstance(version, int):
        raise ValueError(f"version must be an integer, got {version!r}")
    return version

def _latest_arxiv_observation_token(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> int:
    row = conn.execute(
        """SELECT COALESCE(MAX(fetch_token), 0) AS t
           FROM quality_arxiv_metadata_observations
           WHERE arxiv_id=? AND version=?""",
        (arxiv_id, version),
    ).fetchone()
    return int(row["t"] or 0) if row is not None else 0

def _latest_citation_observation_token(
    conn: sqlite3.Connection, arxiv_id: str, provider: str
) -> int:
    row = conn.execute(
        """SELECT COALESCE(MAX(fetch_token), 0) AS t
           FROM quality_citation_observations
           WHERE arxiv_id=? AND provider=?""",
        (arxiv_id, provider),
    ).fetchone()
    return int(row["t"] or 0) if row is not None else 0

def _latest_repository_observation_token(
    conn: sqlite3.Connection, repo_key: str
) -> int:
    row = conn.execute(
        """SELECT COALESCE(MAX(fetch_token), 0) AS t
           FROM quality_repository_observations
           WHERE repo_key=?""",
        (repo_key,),
    ).fetchone()
    return int(row["t"] or 0) if row is not None else 0

def _link_reused_evidence_to_association(
    conn: sqlite3.Connection,
    association_id: int,
    repo_key: str,
    now_ms: int,
) -> None:
    observation = conn.execute(
        """SELECT observation_id FROM quality_repository_observations
           WHERE repo_key=?
           ORDER BY fetch_token DESC, observation_id DESC
           LIMIT 1""",
        (repo_key,),
    ).fetchone()
    if observation is not None:
        conn.execute(
            """INSERT OR IGNORE INTO quality_repository_association_observations (
                   association_id, observation_id, linked_at
               ) VALUES (?, ?, ?)""",
            (int(association_id), int(observation["observation_id"]), int(now_ms)),
        )
    for query in (
        """SELECT event_id FROM quality_repository_attempt_events
           WHERE repo_key=?
           ORDER BY fetch_token DESC, revision DESC, event_id DESC
           LIMIT 1""",
        """SELECT event_id FROM quality_repository_attempt_events
           WHERE repo_key=? AND definitive_outcome IS NOT NULL
           ORDER BY fetch_token DESC, revision DESC, event_id DESC
           LIMIT 1""",
    ):
        event = conn.execute(query, (repo_key,)).fetchone()
        if event is not None:
            conn.execute(
                """INSERT OR IGNORE INTO quality_repository_association_events (
                       association_id, event_id, linked_at
                   ) VALUES (?, ?, ?)""",
                (int(association_id), int(event["event_id"]), int(now_ms)),
            )
