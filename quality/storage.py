"""Transactional persistence and projection for source-backed paper evidence."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Any, Iterable, Iterator

from storage.db import write_tx
from storage.schema import is_valid_arxiv_id, normalize_arxiv_id

from quality.eligibility import (
    DEFAULT_FRESHNESS_POLICY,
    FreshnessPolicy,
    evaluate_citation,
    evaluate_recorded_publication,
    evaluate_repository,
    freshness_deadline,
    is_fresh,
)
from quality.models import (
    ARXIV_ATTEMPT_OUTCOMES,
    ARXIV_SOURCE,
    ArxivMetadataAttempt,
    ArxivMetadataObservation,
    CITATION_ACCEPTED,
    CITATION_ATTEMPT_OUTCOMES,
    CITATION_CONFLICTING_ID,
    CITATION_MATCHED_WITHOUT_COUNT,
    CITATION_MISSING_RETURNED_ID,
    CITATION_NOT_INDEXED,
    CitationAttempt,
    CitationObservation,
    CommitResult,
    GITHUB_SOURCE,
    KNOWN_PROVIDERS,
    PROVIDER_AUTH_FAILURE,
    PROVIDER_MALFORMED,
    PROVIDER_NETWORK_ERROR,
    PROVIDER_PROTOCOL_ERROR,
    PROVIDER_RATE_LIMITED,
    PROVIDER_SERVER_ERROR,
    PROVIDER_TIMEOUT,
    ProviderState,
    REPOSITORY_ACCESSIBLE,
    REPOSITORY_ARCHIVED,
    REPOSITORY_ATTEMPT_OUTCOMES,
    REPOSITORY_IDENTITY_MISMATCH,
    REPOSITORY_INACCESSIBLE,
    REPOSITORY_REDIRECT_ALLOWED,
    REPOSITORY_REDIRECT_REJECTED,
    RepositoryAttempt,
    RepositoryDeclaration,
    RepositoryObservation,
    SEMANTIC_SCHOLAR_SOURCE,
    TRANSIENT_PROVIDER_OUTCOMES,
)
from quality.outcomes import (
    CanonicalRepository,
    SourceOutcome,
    canonical_repository_from_identity,
    parse_github_declarations_from_fields,
)

CITATION_ATTEMPT_NON_ACCEPTED = frozenset(
    {
        CITATION_MATCHED_WITHOUT_COUNT,
        CITATION_MISSING_RETURNED_ID,
        CITATION_CONFLICTING_ID,
        CITATION_NOT_INDEXED,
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


def _clean_optional_text(value: Any, *, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string or None")
    stripped = value.strip()
    return stripped or None


def _validate_base_arxiv_id(raw: str) -> str:
    base = normalize_arxiv_id(str(raw or "").strip())
    if not is_valid_arxiv_id(base):
        raise ValueError(f"Invalid arXiv identifier: {raw!r}")
    return base


def _validate_version(version: Any) -> int:
    if isinstance(version, bool) or not isinstance(version, int):
        raise ValueError(f"version must be an integer, got {version!r}")
    return version


def _latest_arxiv_token(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> int:
    obs_row = conn.execute(
        """SELECT COALESCE(MAX(fetch_token), 0) AS t
           FROM quality_arxiv_metadata_observations
           WHERE arxiv_id=? AND version=?""",
        (arxiv_id, version),
    ).fetchone()
    att_row = conn.execute(
        """SELECT last_fetch_token AS t
           FROM quality_arxiv_metadata_attempts
           WHERE arxiv_id=? AND version=?""",
        (arxiv_id, version),
    ).fetchone()
    return max(
        int(obs_row["t"] or 0) if obs_row is not None else 0,
        int(att_row["t"] or 0) if att_row is not None else 0,
    )


def _latest_citation_token(
    conn: sqlite3.Connection, arxiv_id: str, provider: str
) -> int:
    obs_row = conn.execute(
        """SELECT COALESCE(MAX(fetch_token), 0) AS t
           FROM quality_citation_observations
           WHERE arxiv_id=? AND provider=?""",
        (arxiv_id, provider),
    ).fetchone()
    att_row = conn.execute(
        """SELECT last_fetch_token AS t
           FROM quality_citation_attempts
           WHERE arxiv_id=? AND provider=?""",
        (arxiv_id, provider),
    ).fetchone()
    return max(
        int(obs_row["t"] or 0) if obs_row is not None else 0,
        int(att_row["t"] or 0) if att_row is not None else 0,
    )


def _latest_repository_token(conn: sqlite3.Connection, repo_key: str) -> int:
    obs_row = conn.execute(
        """SELECT COALESCE(MAX(fetch_token), 0) AS t
           FROM quality_repository_observations
           WHERE repo_key=?""",
        (repo_key,),
    ).fetchone()
    att_row = conn.execute(
        """SELECT last_fetch_token AS t
           FROM quality_repository_attempts
           WHERE repo_key=?""",
        (repo_key,),
    ).fetchone()
    return max(
        int(obs_row["t"] or 0) if obs_row is not None else 0,
        int(att_row["t"] or 0) if att_row is not None else 0,
    )


def _upsert_provider_success(
    conn: sqlite3.Connection,
    provider: str,
    now_ms: int,
    revision: int,
) -> None:
    row = conn.execute(
        "SELECT paused_until, retry_at FROM quality_provider_state WHERE provider=?",
        (provider,),
    ).fetchone()
    paused_until = int(row["paused_until"]) if row and row["paused_until"] is not None else None
    retry_at = int(row["retry_at"]) if row and row["retry_at"] is not None else None
    if paused_until is not None and paused_until <= now_ms:
        paused_until = None
    if retry_at is not None and retry_at <= now_ms:
        retry_at = None
    health = "paused" if paused_until is not None else "ok"
    conn.execute(
        """INSERT INTO quality_provider_state (
               provider, health, paused_until, retry_at, last_attempt_at,
               last_success_at, last_error_class, revision, updated_at
           ) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?)
           ON CONFLICT(provider) DO UPDATE SET
               health = excluded.health,
               paused_until = excluded.paused_until,
               retry_at = excluded.retry_at,
               last_attempt_at = excluded.last_attempt_at,
               last_success_at = excluded.last_success_at,
               last_error_class = excluded.last_error_class,
               revision = excluded.revision,
               updated_at = excluded.updated_at""",
        (
            provider,
            health,
            paused_until,
            retry_at,
            int(now_ms),
            int(now_ms),
            int(revision),
            int(now_ms),
        ),
    )


def _provider_failure_values(
    outcome: str,
    *,
    retry_after_ms: int | None,
    policy: FreshnessPolicy,
) -> tuple[str, int | None, int]:
    if outcome == PROVIDER_AUTH_FAILURE:
        delay = int(retry_after_ms) if retry_after_ms is not None else policy.auth_pause_ms
        return "paused", delay, delay
    if outcome == PROVIDER_RATE_LIMITED:
        delay = int(retry_after_ms) if retry_after_ms is not None else policy.rate_limit_pause_ms
        return "paused", delay, delay
    delay = int(retry_after_ms) if retry_after_ms is not None else policy.transient_retry_ms
    return "degraded", None, max(0, delay)


def _upsert_provider_failure(
    conn: sqlite3.Connection,
    provider: str,
    outcome: str,
    now_ms: int,
    revision: int,
    *,
    retry_after_ms: int | None = None,
    error_class: str | None = None,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
) -> None:
    health, pause_delta, retry_delay = _provider_failure_values(
        outcome, retry_after_ms=retry_after_ms, policy=policy
    )
    existing = conn.execute(
        "SELECT paused_until, retry_at, last_success_at FROM quality_provider_state WHERE provider=?",
        (provider,),
    ).fetchone()
    existing_paused = (
        int(existing["paused_until"])
        if existing is not None and existing["paused_until"] is not None
        else None
    )
    existing_retry = (
        int(existing["retry_at"])
        if existing is not None and existing["retry_at"] is not None
        else None
    )
    if existing_paused is not None and existing_paused <= now_ms:
        existing_paused = None
    if existing_retry is not None and existing_retry <= now_ms:
        existing_retry = None

    if health == "paused" and pause_delta is not None:
        new_paused = max(existing_paused or 0, now_ms + pause_delta)
        new_retry = max(existing_retry or 0, now_ms + pause_delta)
        final_health = "paused"
    else:
        new_paused = existing_paused
        new_retry = max(existing_retry or 0, now_ms + retry_delay)
        final_health = "paused" if new_paused is not None else "degraded"

    last_success = (
        int(existing["last_success_at"])
        if existing is not None and existing["last_success_at"] is not None
        else None
    )
    conn.execute(
        """INSERT INTO quality_provider_state (
               provider, health, paused_until, retry_at, last_attempt_at,
               last_success_at, last_error_class, revision, updated_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(provider) DO UPDATE SET
               health = excluded.health,
               paused_until = excluded.paused_until,
               retry_at = excluded.retry_at,
               last_attempt_at = excluded.last_attempt_at,
               last_success_at = excluded.last_success_at,
               last_error_class = excluded.last_error_class,
               revision = excluded.revision,
               updated_at = excluded.updated_at""",
        (
            provider,
            final_health,
            new_paused,
            new_retry,
            int(now_ms),
            last_success,
            error_class or outcome,
            int(revision),
            int(now_ms),
        ),
    )


def record_provider_failure(
    conn: sqlite3.Connection,
    *,
    provider: str,
    outcome: str,
    now_ms: int,
    retry_after_ms: int | None = None,
    error_class: str | None = None,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
) -> CommitResult:
    if provider not in KNOWN_PROVIDERS:
        raise ValueError(f"Unknown provider: {provider!r}")
    if not isinstance(outcome, str) or not outcome:
        raise ValueError("outcome must be a non-empty string")
    with _atomic(conn):
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=False
        )
        _upsert_provider_failure(
            conn,
            provider,
            outcome,
            now_ms,
            revision,
            retry_after_ms=retry_after_ms,
            error_class=error_class,
            policy=policy,
        )
        return CommitResult(
            accepted=False,
            outcome=outcome,
            revision=revision,
            publication_token=publication_token,
        )


def get_provider_state(
    conn: sqlite3.Connection, provider: str
) -> ProviderState | None:
    row = conn.execute(
        "SELECT * FROM quality_provider_state WHERE provider=?", (provider,)
    ).fetchone()
    if row is None:
        return None
    return ProviderState(
        provider=row["provider"],
        health=row["health"],
        paused_until=row["paused_until"],
        retry_at=row["retry_at"],
        last_attempt_at=row["last_attempt_at"],
        last_success_at=row["last_success_at"],
        last_error_class=row["last_error_class"],
        revision=int(row["revision"]),
        updated_at=int(row["updated_at"]),
    )


def record_arxiv_metadata_observation(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    now_ms: int,
    comments: str | None = None,
    journal_ref: str | None = None,
    doi: str | None = None,
    fetch_token: int | None = None,
    source: str = ARXIV_SOURCE,
    source_version: str = "arxiv_metadata_v1",
) -> CommitResult:
    base = _validate_base_arxiv_id(arxiv_id)
    ver = _validate_version(version)
    if ver <= 0:
        return CommitResult(accepted=False, outcome="no_arxiv_version")
    cleaned_comments = _clean_optional_text(comments, field_name="comments")
    cleaned_journal = _clean_optional_text(journal_ref, field_name="journal_ref")
    cleaned_doi = _clean_optional_text(doi, field_name="doi")
    if not isinstance(source, str) or not source.strip():
        raise ValueError("source must be a non-empty string")
    if not isinstance(source_version, str) or not source_version.strip():
        raise ValueError("source_version must be a non-empty string")

    with _atomic(conn):
        exists = conn.execute(
            """SELECT summary FROM paper_versions WHERE arxiv_id=? AND version=?""",
            (base, ver),
        ).fetchone()
        if exists is None:
            return CommitResult(
                accepted=False,
                outcome="subject_missing",
                subject_missing=True,
                publication_token=_current_publication_token(conn),
            )
        version_summary = exists["summary"]
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        duplicate = conn.execute(
            """SELECT observation_id, revision
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id=? AND version=? AND fetch_token=?""",
            (base, ver, token),
        ).fetchone()
        if duplicate is not None:
            return CommitResult(
                accepted=False,
                outcome="duplicate",
                observation_id=int(duplicate["observation_id"]),
                revision=int(duplicate["revision"]),
                publication_token=_current_publication_token(conn),
                duplicate=True,
            )
        if token <= _latest_arxiv_token(conn, base, ver):
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        cur = conn.execute(
            """INSERT INTO quality_arxiv_metadata_observations (
                   arxiv_id, version, comments, journal_ref, doi, observed_at,
                   source, source_version, fetch_token, revision
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                base,
                ver,
                cleaned_comments,
                cleaned_journal,
                cleaned_doi,
                int(now_ms),
                source,
                source_version,
                token,
                revision,
            ),
        )
        observation_id = int(cur.lastrowid)
        declarations = parse_github_declarations_from_fields(
            cleaned_comments, version_summary, cleaned_journal, cleaned_doi
        )
        for declaration in declarations:
            conn.execute(
                """INSERT INTO quality_repository_declarations (
                       observation_id, arxiv_id, version, repo_key,
                       declared_url, declared_at
                   ) VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(observation_id, repo_key) DO NOTHING""",
                (
                    observation_id,
                    base,
                    ver,
                    declaration.key,
                    declaration.canonical_url,
                    int(now_ms),
                ),
            )
        conn.execute(
            """INSERT INTO quality_arxiv_metadata_attempts (
                   arxiv_id, version, last_outcome, last_attempt_at,
                   next_retry_at, error_class, last_fetch_token, last_revision
               ) VALUES (?, ?, 'observed', ?, NULL, NULL, ?, ?)
               ON CONFLICT(arxiv_id, version) DO UPDATE SET
                   last_outcome = 'observed',
                   last_attempt_at = excluded.last_attempt_at,
                   next_retry_at = NULL,
                   error_class = NULL,
                   last_fetch_token = excluded.last_fetch_token,
                   last_revision = excluded.last_revision""",
            (base, ver, int(now_ms), token, revision),
        )
        _upsert_provider_success(conn, source, now_ms, revision)
        return CommitResult(
            accepted=True,
            outcome="observed",
            observation_id=observation_id,
            revision=revision,
            publication_token=publication_token,
        )


def record_arxiv_metadata_attempt(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    outcome: str,
    now_ms: int,
    fetch_token: int | None = None,
    error_class: str | None = None,
    next_retry_at: int | None = None,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
) -> CommitResult:
    base = _validate_base_arxiv_id(arxiv_id)
    ver = _validate_version(version)
    if ver <= 0:
        return CommitResult(accepted=False, outcome="no_arxiv_version")
    if outcome == "observed":
        raise ValueError("Accepted arXiv metadata outcomes require an accepted observation")
    if outcome not in ARXIV_ATTEMPT_OUTCOMES:
        raise ValueError(f"Unsupported arXiv metadata attempt outcome: {outcome!r}")
    with _atomic(conn):
        exists = conn.execute(
            "SELECT 1 FROM paper_versions WHERE arxiv_id=? AND version=?",
            (base, ver),
        ).fetchone()
        if exists is None:
            return CommitResult(
                accepted=False,
                outcome="subject_missing",
                subject_missing=True,
                publication_token=_current_publication_token(conn),
            )
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        existing = conn.execute(
            """SELECT last_outcome, last_fetch_token, last_revision
               FROM quality_arxiv_metadata_attempts
               WHERE arxiv_id=? AND version=?""",
            (base, ver),
        ).fetchone()
        if existing is not None and int(existing["last_fetch_token"]) == token:
            if existing["last_outcome"] == outcome:
                return CommitResult(
                    accepted=False,
                    outcome=outcome,
                    revision=int(existing["last_revision"]),
                    publication_token=_current_publication_token(conn),
                    duplicate=True,
                )
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        latest = _latest_arxiv_token(conn, base, ver)
        if token <= latest:
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        if next_retry_at is None and outcome in TRANSIENT_PROVIDER_OUTCOMES:
            next_retry_at = now_ms + policy.transient_retry_ms
        conn.execute(
            """INSERT INTO quality_arxiv_metadata_attempts (
                   arxiv_id, version, last_outcome, last_attempt_at,
                   next_retry_at, error_class, last_fetch_token, last_revision
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(arxiv_id, version) DO UPDATE SET
                   last_outcome = excluded.last_outcome,
                   last_attempt_at = excluded.last_attempt_at,
                   next_retry_at = excluded.next_retry_at,
                   error_class = excluded.error_class,
                   last_fetch_token = excluded.last_fetch_token,
                   last_revision = excluded.last_revision""",
            (
                base,
                ver,
                outcome,
                int(now_ms),
                next_retry_at,
                error_class,
                token,
                revision,
            ),
        )
        if outcome in TRANSIENT_PROVIDER_OUTCOMES or outcome == PROVIDER_RATE_LIMITED:
            _upsert_provider_failure(
                conn,
                ARXIV_SOURCE,
                outcome,
                now_ms,
                revision,
                error_class=error_class,
                policy=policy,
            )
        return CommitResult(
            accepted=True,
            outcome=outcome,
            revision=revision,
            publication_token=publication_token,
        )


def record_citation_observation(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    citation_count: int,
    returned_arxiv_id: str,
    now_ms: int,
    fetch_token: int | None = None,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
    source_version: str = "semantic_scholar_graph_v1",
) -> CommitResult:
    base = _validate_base_arxiv_id(arxiv_id)
    returned_base = _validate_base_arxiv_id(returned_arxiv_id)
    if returned_base != base:
        raise ValueError(
            f"Returned arXiv identifier {returned_base!r} does not match {base!r}"
        )
    if isinstance(citation_count, bool) or not isinstance(citation_count, int) or citation_count < 0:
        raise ValueError(
            f"citation_count must be a non-negative integer, got {citation_count!r}"
        )
    if not isinstance(provider, str) or not provider.strip():
        raise ValueError("provider must be a non-empty string")
    if not isinstance(source_version, str) or not source_version.strip():
        raise ValueError("source_version must be a non-empty string")

    with _atomic(conn):
        exists = conn.execute(
            "SELECT 1 FROM papers WHERE arxiv_id=?", (base,)
        ).fetchone()
        if exists is None:
            return CommitResult(
                accepted=False,
                outcome="subject_missing",
                subject_missing=True,
                publication_token=_current_publication_token(conn),
            )
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        duplicate = conn.execute(
            """SELECT observation_id, revision
               FROM quality_citation_observations
               WHERE arxiv_id=? AND provider=? AND fetch_token=?""",
            (base, provider, token),
        ).fetchone()
        if duplicate is not None:
            return CommitResult(
                accepted=False,
                outcome="duplicate",
                observation_id=int(duplicate["observation_id"]),
                revision=int(duplicate["revision"]),
                publication_token=_current_publication_token(conn),
                duplicate=True,
            )
        if token <= _latest_citation_token(conn, base, provider):
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        cur = conn.execute(
            """INSERT INTO quality_citation_observations (
                   arxiv_id, provider, returned_arxiv_id, citation_count,
                   observed_at, source_version, fetch_token, revision
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                base,
                provider,
                returned_base,
                int(citation_count),
                int(now_ms),
                source_version,
                token,
                revision,
            ),
        )
        observation_id = int(cur.lastrowid)
        conn.execute(
            """INSERT INTO quality_citation_attempts (
                   arxiv_id, provider, last_outcome, last_attempt_at,
                   next_retry_at, no_record_until, error_class,
                   last_fetch_token, last_revision
               ) VALUES (?, ?, 'matched_count', ?, NULL, NULL, NULL, ?, ?)
               ON CONFLICT(arxiv_id, provider) DO UPDATE SET
                   last_outcome = 'matched_count',
                   last_attempt_at = excluded.last_attempt_at,
                   next_retry_at = NULL,
                   no_record_until = NULL,
                   error_class = NULL,
                   last_fetch_token = excluded.last_fetch_token,
                   last_revision = excluded.last_revision""",
            (base, provider, int(now_ms), token, revision),
        )
        _upsert_provider_success(conn, provider, now_ms, revision)
        return CommitResult(
            accepted=True,
            outcome=CITATION_ACCEPTED,
            observation_id=observation_id,
            revision=revision,
            publication_token=publication_token,
        )


def record_citation_attempt(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    outcome: str,
    now_ms: int,
    fetch_token: int | None = None,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
    error_class: str | None = None,
    next_retry_at: int | None = None,
    no_record_until: int | None = None,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
) -> CommitResult:
    base = _validate_base_arxiv_id(arxiv_id)
    if outcome == "matched_count":
        raise ValueError(
            "Accepted citation outcomes require an accepted citation observation"
        )
    if outcome not in CITATION_ATTEMPT_OUTCOMES:
        raise ValueError(f"Unsupported citation attempt outcome: {outcome!r}")
    if not isinstance(provider, str) or not provider.strip():
        raise ValueError("provider must be a non-empty string")
    with _atomic(conn):
        exists = conn.execute(
            "SELECT 1 FROM papers WHERE arxiv_id=?", (base,)
        ).fetchone()
        if exists is None:
            return CommitResult(
                accepted=False,
                outcome="subject_missing",
                subject_missing=True,
                publication_token=_current_publication_token(conn),
            )
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        existing = conn.execute(
            """SELECT last_outcome, last_fetch_token, last_revision
               FROM quality_citation_attempts
               WHERE arxiv_id=? AND provider=?""",
            (base, provider),
        ).fetchone()
        if existing is not None and int(existing["last_fetch_token"]) == token:
            if existing["last_outcome"] == outcome:
                return CommitResult(
                    accepted=False,
                    outcome=outcome,
                    revision=int(existing["last_revision"]),
                    publication_token=_current_publication_token(conn),
                    duplicate=True,
                )
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        if token <= _latest_citation_token(conn, base, provider):
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        if next_retry_at is None and outcome in TRANSIENT_PROVIDER_OUTCOMES:
            next_retry_at = now_ms + policy.transient_retry_ms
        if outcome == CITATION_NOT_INDEXED and no_record_until is None:
            no_record_until = now_ms + policy.not_indexed_ttl_ms
        conn.execute(
            """INSERT INTO quality_citation_attempts (
                   arxiv_id, provider, last_outcome, last_attempt_at,
                   next_retry_at, no_record_until, error_class,
                   last_fetch_token, last_revision
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(arxiv_id, provider) DO UPDATE SET
                   last_outcome = excluded.last_outcome,
                   last_attempt_at = excluded.last_attempt_at,
                   next_retry_at = excluded.next_retry_at,
                   no_record_until = excluded.no_record_until,
                   error_class = excluded.error_class,
                   last_fetch_token = excluded.last_fetch_token,
                   last_revision = excluded.last_revision""",
            (
                base,
                provider,
                outcome,
                int(now_ms),
                next_retry_at,
                no_record_until,
                error_class,
                token,
                revision,
            ),
        )
        return CommitResult(
            accepted=True,
            outcome=outcome,
            revision=revision,
            publication_token=publication_token,
        )


def _validate_repository_identity(repo_key: str) -> CanonicalRepository:
    identity = canonical_repository_from_identity(repo_key)
    if identity is None:
        raise ValueError(f"Invalid canonical GitHub repository identity: {repo_key!r}")
    return identity


def record_repository_observation(
    conn: sqlite3.Connection,
    *,
    repo_key: str,
    now_ms: int,
    archived: bool = False,
    stars: int | None = None,
    forks: int | None = None,
    pushed_at: str | None = None,
    canonical_url: str | None = None,
    fetch_token: int | None = None,
    source: str = GITHUB_SOURCE,
    source_version: str = "github_repo_v1",
) -> CommitResult:
    identity = _validate_repository_identity(repo_key)
    if not isinstance(archived, bool):
        raise ValueError("archived must be a boolean")
    for name, value in (("stars", stars), ("forks", forks)):
        if value is not None and (
            isinstance(value, bool) or not isinstance(value, int) or value < 0
        ):
            raise ValueError(f"{name} must be a non-negative integer or None")
    if pushed_at is not None and not isinstance(pushed_at, str):
        raise ValueError("pushed_at must be a string or None")
    if canonical_url is not None:
        parsed_url = canonical_repository_from_identity(canonical_url)
        if parsed_url is None or parsed_url.key != identity.key:
            raise ValueError("canonical_url must identify the same repository")
        resolved_url = parsed_url.canonical_url
    else:
        resolved_url = identity.canonical_url
    if not isinstance(source, str) or not source.strip():
        raise ValueError("source must be a non-empty string")
    if not isinstance(source_version, str) or not source_version.strip():
        raise ValueError("source_version must be a non-empty string")

    with _atomic(conn):
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        duplicate = conn.execute(
            """SELECT observation_id, revision
               FROM quality_repository_observations
               WHERE repo_key=? AND fetch_token=?""",
            (identity.key, token),
        ).fetchone()
        if duplicate is not None:
            return CommitResult(
                accepted=False,
                outcome="duplicate",
                observation_id=int(duplicate["observation_id"]),
                revision=int(duplicate["revision"]),
                publication_token=_current_publication_token(conn),
                duplicate=True,
            )
        if token <= _latest_repository_token(conn, identity.key):
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        cur = conn.execute(
            """INSERT INTO quality_repository_observations (
                   repo_key, canonical_url, archived, stars, forks, pushed_at,
                   observed_at, source, source_version, fetch_token, revision
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                identity.key,
                resolved_url,
                1 if archived else 0,
                stars,
                forks,
                pushed_at,
                int(now_ms),
                source,
                source_version,
                token,
                revision,
            ),
        )
        observation_id = int(cur.lastrowid)
        attempt_outcome = REPOSITORY_ARCHIVED if archived else REPOSITORY_ACCESSIBLE
        conn.execute(
            """INSERT INTO quality_repository_attempts (
                   repo_key, last_outcome, last_attempt_at, next_retry_at,
                   error_class, inaccessible_fetch_token,
                   last_fetch_token, last_revision
               ) VALUES (?, ?, ?, NULL, NULL, NULL, ?, ?)
               ON CONFLICT(repo_key) DO UPDATE SET
                   last_outcome = excluded.last_outcome,
                   last_attempt_at = excluded.last_attempt_at,
                   next_retry_at = NULL,
                   error_class = NULL,
                   inaccessible_fetch_token = NULL,
                   last_fetch_token = excluded.last_fetch_token,
                   last_revision = excluded.last_revision""",
            (identity.key, attempt_outcome, int(now_ms), token, revision),
        )
        _upsert_provider_success(conn, source, now_ms, revision)
        return CommitResult(
            accepted=True,
            outcome=attempt_outcome,
            observation_id=observation_id,
            revision=revision,
            publication_token=publication_token,
        )


def record_repository_attempt(
    conn: sqlite3.Connection,
    *,
    repo_key: str,
    outcome: str,
    now_ms: int,
    fetch_token: int | None = None,
    error_class: str | None = None,
    next_retry_at: int | None = None,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
) -> CommitResult:
    identity = _validate_repository_identity(repo_key)
    if outcome in (REPOSITORY_ACCESSIBLE, REPOSITORY_ARCHIVED):
        raise ValueError(
            "Accepted repository outcomes require an accepted repository observation"
        )
    if outcome not in REPOSITORY_ATTEMPT_OUTCOMES:
        raise ValueError(f"Unsupported repository attempt outcome: {outcome!r}")
    with _atomic(conn):
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        existing = conn.execute(
            """SELECT last_outcome, last_fetch_token, last_revision
               FROM quality_repository_attempts
               WHERE repo_key=?""",
            (identity.key,),
        ).fetchone()
        if existing is not None and int(existing["last_fetch_token"]) == token:
            if existing["last_outcome"] == outcome:
                return CommitResult(
                    accepted=False,
                    outcome=outcome,
                    revision=int(existing["last_revision"]),
                    publication_token=_current_publication_token(conn),
                    duplicate=True,
                )
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        if token <= _latest_repository_token(conn, identity.key):
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        if next_retry_at is None and outcome in TRANSIENT_PROVIDER_OUTCOMES:
            next_retry_at = now_ms + policy.transient_retry_ms
        conn.execute(
            """INSERT INTO quality_repository_attempts (
                   repo_key, last_outcome, last_attempt_at, next_retry_at,
                   error_class, inaccessible_fetch_token,
                   last_fetch_token, last_revision
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(repo_key) DO UPDATE SET
                   last_outcome = excluded.last_outcome,
                   last_attempt_at = excluded.last_attempt_at,
                   next_retry_at = excluded.next_retry_at,
                   error_class = excluded.error_class,
                   inaccessible_fetch_token = CASE
                       WHEN excluded.last_outcome = 'inaccessible'
                           THEN excluded.last_fetch_token
                       ELSE quality_repository_attempts.inaccessible_fetch_token
                   END,
                   last_fetch_token = excluded.last_fetch_token,
                   last_revision = excluded.last_revision""",
            (
                identity.key,
                outcome,
                int(now_ms),
                next_retry_at,
                error_class,
                token if outcome == REPOSITORY_INACCESSIBLE else None,
                token,
                revision,
            ),
        )
        return CommitResult(
            accepted=True,
            outcome=outcome,
            revision=revision,
            publication_token=publication_token,
        )


def commit_citation_outcome(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    outcome: SourceOutcome,
    now_ms: int,
    fetch_token: int | None = None,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
    source_version: str = "semantic_scholar_graph_v1",
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
) -> CommitResult:
    base = _validate_base_arxiv_id(arxiv_id)
    name = outcome.outcome
    if name == CITATION_ACCEPTED:
        if not outcome.accepted or outcome.value is None or outcome.returned_arxiv_id is None:
            raise ValueError("Accepted citation outcome is missing its count or returned identity")
        return record_citation_observation(
            conn,
            arxiv_id=base,
            citation_count=outcome.value,
            returned_arxiv_id=outcome.returned_arxiv_id,
            now_ms=now_ms,
            fetch_token=fetch_token,
            provider=provider,
            source_version=source_version,
        )
    if name in CITATION_ATTEMPT_NON_ACCEPTED:
        next_retry_at = None
        no_record_until = None
        if name == CITATION_NOT_INDEXED:
            no_record_until = now_ms + policy.not_indexed_ttl_ms
            next_retry_at = no_record_until
        else:
            next_retry_at = now_ms + policy.transient_retry_ms
        return record_citation_attempt(
            conn,
            arxiv_id=base,
            outcome=name,
            now_ms=now_ms,
            fetch_token=fetch_token,
            provider=provider,
            error_class=outcome.reason,
            next_retry_at=next_retry_at,
            no_record_until=no_record_until,
            policy=policy,
        )
    if name in (PROVIDER_AUTH_FAILURE, PROVIDER_RATE_LIMITED):
        return record_provider_failure(
            conn,
            provider=provider,
            outcome=name,
            now_ms=now_ms,
            retry_after_ms=outcome.retry_after_ms,
            error_class=outcome.reason,
            policy=policy,
        )
    if name in TRANSIENT_PROVIDER_OUTCOMES:
        with _atomic(conn):
            result = record_citation_attempt(
                conn,
                arxiv_id=base,
                outcome=name,
                now_ms=now_ms,
                fetch_token=fetch_token,
                provider=provider,
                error_class=outcome.reason,
                next_retry_at=now_ms + policy.transient_retry_ms,
                policy=policy,
            )
            if result.accepted and result.revision is not None:
                _upsert_provider_failure(
                    conn,
                    provider,
                    name,
                    now_ms,
                    result.revision,
                    retry_after_ms=outcome.retry_after_ms,
                    error_class=outcome.reason,
                    policy=policy,
                )
            return result
    raise ValueError(f"Unsupported citation source outcome: {name!r}")


def commit_repository_outcome(
    conn: sqlite3.Connection,
    *,
    repo_key: str,
    outcome: SourceOutcome,
    now_ms: int,
    fetch_token: int | None = None,
    source_version: str = "github_repo_v1",
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
) -> CommitResult:
    identity = _validate_repository_identity(repo_key)
    name = outcome.outcome
    if name in (REPOSITORY_ACCESSIBLE, REPOSITORY_ARCHIVED):
        if not outcome.accepted:
            raise ValueError("Repository success outcome must be accepted")
        facts = outcome.facts or {}
        canonical_url = facts.get("canonical_url") or identity.canonical_url
        return record_repository_observation(
            conn,
            repo_key=identity.key,
            now_ms=now_ms,
            archived=bool(facts.get("archived", name == REPOSITORY_ARCHIVED)),
            stars=facts.get("stars"),
            forks=facts.get("forks"),
            pushed_at=facts.get("pushed_at"),
            canonical_url=canonical_url,
            fetch_token=fetch_token,
            source=GITHUB_SOURCE,
            source_version=source_version,
        )
    if name == REPOSITORY_REDIRECT_ALLOWED:
        return CommitResult(
            accepted=False,
            outcome=name,
            publication_token=_current_publication_token(conn),
            details={"redirect_url": outcome.redirect_url},
        )
    if name in (PROVIDER_AUTH_FAILURE, PROVIDER_RATE_LIMITED):
        return record_provider_failure(
            conn,
            provider=GITHUB_SOURCE,
            outcome=name,
            now_ms=now_ms,
            retry_after_ms=outcome.retry_after_ms,
            error_class=outcome.reason,
            policy=policy,
        )
    if name in (
        REPOSITORY_INACCESSIBLE,
        REPOSITORY_IDENTITY_MISMATCH,
        REPOSITORY_REDIRECT_REJECTED,
        PROVIDER_TIMEOUT,
        PROVIDER_NETWORK_ERROR,
        PROVIDER_SERVER_ERROR,
        PROVIDER_MALFORMED,
        PROVIDER_PROTOCOL_ERROR,
    ):
        with _atomic(conn):
            result = record_repository_attempt(
                conn,
                repo_key=identity.key,
                outcome=name,
                now_ms=now_ms,
                fetch_token=fetch_token,
                error_class=outcome.reason,
                next_retry_at=(
                    now_ms + policy.transient_retry_ms
                    if name in TRANSIENT_PROVIDER_OUTCOMES
                    else None
                ),
                policy=policy,
            )
            if result.accepted and result.revision is not None and name in TRANSIENT_PROVIDER_OUTCOMES:
                _upsert_provider_failure(
                    conn,
                    GITHUB_SOURCE,
                    name,
                    now_ms,
                    result.revision,
                    retry_after_ms=outcome.retry_after_ms,
                    error_class=outcome.reason,
                    policy=policy,
                )
            return result
    raise ValueError(f"Unsupported repository source outcome: {name!r}")


def _row_to_arxiv_observation(row: sqlite3.Row) -> ArxivMetadataObservation:
    return ArxivMetadataObservation(
        observation_id=int(row["observation_id"]),
        arxiv_id=row["arxiv_id"],
        version=int(row["version"]),
        comments=row["comments"],
        journal_ref=row["journal_ref"],
        doi=row["doi"],
        observed_at=int(row["observed_at"]),
        source=row["source"],
        source_version=row["source_version"],
        fetch_token=int(row["fetch_token"]),
        revision=int(row["revision"]),
    )


def list_arxiv_metadata_observations(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> list[ArxivMetadataObservation]:
    rows = conn.execute(
        """SELECT * FROM quality_arxiv_metadata_observations
           WHERE arxiv_id=? AND version=?
           ORDER BY fetch_token DESC, observation_id DESC""",
        (arxiv_id, int(version)),
    ).fetchall()
    return [_row_to_arxiv_observation(row) for row in rows]


def latest_arxiv_metadata_observation(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> ArxivMetadataObservation | None:
    obs = list_arxiv_metadata_observations(conn, arxiv_id, version)
    return obs[0] if obs else None


def get_arxiv_metadata_attempt(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> ArxivMetadataAttempt | None:
    row = conn.execute(
        "SELECT * FROM quality_arxiv_metadata_attempts WHERE arxiv_id=? AND version=?",
        (arxiv_id, int(version)),
    ).fetchone()
    if row is None:
        return None
    return ArxivMetadataAttempt(
        arxiv_id=row["arxiv_id"],
        version=int(row["version"]),
        last_outcome=row["last_outcome"],
        last_attempt_at=int(row["last_attempt_at"]),
        next_retry_at=row["next_retry_at"],
        error_class=row["error_class"],
        last_fetch_token=int(row["last_fetch_token"]),
        last_revision=int(row["last_revision"]),
    )


def list_repository_declarations(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> list[RepositoryDeclaration]:
    rows = conn.execute(
        """SELECT * FROM quality_repository_declarations
           WHERE arxiv_id=? AND version=?
           ORDER BY declaration_id ASC""",
        (arxiv_id, int(version)),
    ).fetchall()
    return [
        RepositoryDeclaration(
            declaration_id=int(row["declaration_id"]),
            observation_id=int(row["observation_id"]),
            arxiv_id=row["arxiv_id"],
            version=int(row["version"]),
            repo_key=row["repo_key"],
            declared_url=row["declared_url"],
            declared_at=int(row["declared_at"]),
        )
        for row in rows
    ]


def _row_to_citation_observation(row: sqlite3.Row) -> CitationObservation:
    return CitationObservation(
        observation_id=int(row["observation_id"]),
        arxiv_id=row["arxiv_id"],
        provider=row["provider"],
        returned_arxiv_id=row["returned_arxiv_id"],
        citation_count=int(row["citation_count"]),
        observed_at=int(row["observed_at"]),
        source_version=row["source_version"],
        fetch_token=int(row["fetch_token"]),
        revision=int(row["revision"]),
    )


def list_citation_observations(
    conn: sqlite3.Connection,
    arxiv_id: str,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
) -> list[CitationObservation]:
    rows = conn.execute(
        """SELECT * FROM quality_citation_observations
           WHERE arxiv_id=? AND provider=?
           ORDER BY fetch_token DESC, observation_id DESC""",
        (arxiv_id, provider),
    ).fetchall()
    return [_row_to_citation_observation(row) for row in rows]


def latest_citation_observation(
    conn: sqlite3.Connection,
    arxiv_id: str,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
) -> CitationObservation | None:
    obs = list_citation_observations(conn, arxiv_id, provider)
    return obs[0] if obs else None


def get_citation_attempt(
    conn: sqlite3.Connection,
    arxiv_id: str,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
) -> CitationAttempt | None:
    row = conn.execute(
        "SELECT * FROM quality_citation_attempts WHERE arxiv_id=? AND provider=?",
        (arxiv_id, provider),
    ).fetchone()
    if row is None:
        return None
    return CitationAttempt(
        arxiv_id=row["arxiv_id"],
        provider=row["provider"],
        last_outcome=row["last_outcome"],
        last_attempt_at=int(row["last_attempt_at"]),
        next_retry_at=row["next_retry_at"],
        no_record_until=row["no_record_until"],
        error_class=row["error_class"],
        last_fetch_token=int(row["last_fetch_token"]),
        last_revision=int(row["last_revision"]),
    )


def _row_to_repository_observation(row: sqlite3.Row) -> RepositoryObservation:
    return RepositoryObservation(
        observation_id=int(row["observation_id"]),
        repo_key=row["repo_key"],
        canonical_url=row["canonical_url"],
        archived=bool(row["archived"]),
        stars=row["stars"],
        forks=row["forks"],
        pushed_at=row["pushed_at"],
        observed_at=int(row["observed_at"]),
        source=row["source"],
        source_version=row["source_version"],
        fetch_token=int(row["fetch_token"]),
        revision=int(row["revision"]),
    )


def list_repository_observations(
    conn: sqlite3.Connection, repo_key: str
) -> list[RepositoryObservation]:
    rows = conn.execute(
        """SELECT * FROM quality_repository_observations
           WHERE repo_key=?
           ORDER BY fetch_token DESC, observation_id DESC""",
        (repo_key,),
    ).fetchall()
    return [_row_to_repository_observation(row) for row in rows]


def get_repository_attempt(
    conn: sqlite3.Connection, repo_key: str
) -> RepositoryAttempt | None:
    row = conn.execute(
        "SELECT * FROM quality_repository_attempts WHERE repo_key=?",
        (repo_key,),
    ).fetchone()
    if row is None:
        return None
    return RepositoryAttempt(
        repo_key=row["repo_key"],
        last_outcome=row["last_outcome"],
        last_attempt_at=int(row["last_attempt_at"]),
        next_retry_at=row["next_retry_at"],
        error_class=row["error_class"],
        last_fetch_token=int(row["last_fetch_token"]),
        last_revision=int(row["last_revision"]),
        inaccessible_fetch_token=row["inaccessible_fetch_token"],
    )


def project_paper_evidence(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    now_ms: int,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
) -> dict[str, Any]:
    """Build one locale-neutral evidence projection from stored observations and attempts."""
    base = _validate_base_arxiv_id(arxiv_id)
    ver = _validate_version(version)

    arxiv_obs = (
        list_arxiv_metadata_observations(conn, base, ver) if ver > 0 else []
    )
    recorded_publication = evaluate_recorded_publication(
        arxiv_obs, version=ver, now_ms=now_ms, policy=policy
    )

    citations = list_citation_observations(conn, base, provider)
    citation_attempt = get_citation_attempt(conn, base, provider)
    citation_evidence = evaluate_citation(
        citations,
        latest_attempt=citation_attempt,
        now_ms=now_ms,
        policy=policy,
        provider=provider,
    )

    all_declarations = (
        list_repository_declarations(conn, base, ver) if ver > 0 else []
    )
    latest_metadata = arxiv_obs[0] if arxiv_obs else None
    latest_obs_id = latest_metadata.observation_id if latest_metadata is not None else None
    metadata_observed_at = latest_metadata.observed_at if latest_metadata is not None else None
    current_declarations = [
        decl for decl in all_declarations if decl.observation_id == latest_obs_id
    ]

    repositories: list[dict[str, Any]] = []
    for declaration in current_declarations:
        repo_observations = list_repository_observations(conn, declaration.repo_key)
        repo_attempt = get_repository_attempt(conn, declaration.repo_key)
        repo_entry = evaluate_repository(
            declaration,
            metadata_observed_at=metadata_observed_at,
            observations=repo_observations,
            latest_attempt=repo_attempt,
            now_ms=now_ms,
            policy=policy,
        )
        repositories.append(repo_entry)

    declaration_history = [
        {
            "repo_key": decl.repo_key,
            "declared_url": decl.declared_url,
            "declared_at": int(decl.declared_at),
            "observation_id": int(decl.observation_id),
            "active": bool(latest_obs_id is not None and decl.observation_id == latest_obs_id),
        }
        for decl in all_declarations
    ]

    repo_status: dict[str, Any] = {
        "scope": "version",
        "version": ver,
        "state": "unavailable",
        "current": False,
        "unavailable_reason": None,
        "metadata_observed_at": metadata_observed_at,
        "metadata_freshness_deadline": freshness_deadline(
            metadata_observed_at, policy.arxiv_metadata_freshness_ms
        ),
        "declaration_history": declaration_history,
    }
    if ver <= 0:
        repo_status["unavailable_reason"] = "no_arxiv_version"
    elif latest_metadata is None:
        repo_status["unavailable_reason"] = "metadata_not_observed"
    elif not is_fresh(
        latest_metadata.observed_at, policy.arxiv_metadata_freshness_ms, now_ms
    ):
        if repositories:
            repo_status["state"] = "stale"
            repo_status["unavailable_reason"] = "metadata_freshness_expired"
        elif all_declarations:
            repo_status["unavailable_reason"] = "declaration_removed"
        else:
            repo_status["unavailable_reason"] = "no_declared_repository"
    elif not repositories:
        if all_declarations:
            repo_status["unavailable_reason"] = "declaration_removed"
        else:
            repo_status["unavailable_reason"] = "no_declared_repository"
    else:
        if any(entry["current"] for entry in repositories):
            repo_status["state"] = "current"
            repo_status["current"] = True
        elif any(entry["state"] == "stale" for entry in repositories):
            repo_status["state"] = "stale"
            repo_status["unavailable_reason"] = "freshness_expired"
        elif all(entry["state"] == "inaccessible" for entry in repositories):
            repo_status["state"] = "inaccessible"
            repo_status["unavailable_reason"] = "repository_inaccessible"
        else:
            repo_status["unavailable_reason"] = next(
                (
                    entry["unavailable_reason"]
                    for entry in repositories
                    if entry["unavailable_reason"]
                ),
                "no_declared_repository",
            )

    return {
        "schema_version": 1,
        "paper_id": base,
        "version": ver,
        "recorded_publication": recorded_publication,
        "citation_count": citation_evidence,
        "repositories": repositories,
        "repository_status": repo_status,
    }


def prune_unreferenced_repository_evidence(
    conn: sqlite3.Connection,
) -> dict[str, int]:
    """Remove shared repository observations/attempts after their last declaration disappears."""
    with _atomic(conn):
        obs_deleted = int(
            conn.execute(
                """DELETE FROM quality_repository_observations
                   WHERE repo_key NOT IN (
                       SELECT DISTINCT repo_key FROM quality_repository_declarations
                   )"""
            ).rowcount
            or 0
        )
        attempts_deleted = int(
            conn.execute(
                """DELETE FROM quality_repository_attempts
                   WHERE repo_key NOT IN (
                       SELECT DISTINCT repo_key FROM quality_repository_declarations
                   )"""
            ).rowcount
            or 0
        )
    return {"observations_deleted": obs_deleted, "attempts_deleted": attempts_deleted}
