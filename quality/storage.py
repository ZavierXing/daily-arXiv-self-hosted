"""Transactional persistence and projection for source-backed paper evidence."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from dataclasses import replace
from typing import Any, Iterator

from storage.db import write_tx

from quality.eligibility import (
    DEFAULT_FRESHNESS_POLICY,
    FreshnessPolicy,
    evaluate_citation,
    evaluate_recorded_publication,
    evaluate_repository,
    freshness_deadline,
    is_fresh,
    repository_history_entry,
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
    parse_provider_arxiv_id,
    strict_normalize_arxiv_id,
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


def _provider_failure_values(
    outcome: str,
    *,
    retry_after_ms: int | None,
    policy: FreshnessPolicy,
) -> tuple[str, int | None, int]:
    if outcome == PROVIDER_AUTH_FAILURE:
        delay = int(retry_after_ms) if retry_after_ms is not None else policy.auth_pause_ms
        return "paused", max(0, delay), max(0, delay)
    if outcome == PROVIDER_RATE_LIMITED:
        delay = int(retry_after_ms) if retry_after_ms is not None else policy.rate_limit_pause_ms
        return "paused", max(0, delay), max(0, delay)
    delay = int(retry_after_ms) if retry_after_ms is not None else policy.transient_retry_ms
    return "degraded", None, max(0, delay)


def _compute_provider_failure_update(
    existing: sqlite3.Row | None,
    outcome: str,
    now_ms: int,
    retry_after_ms: int | None,
    policy: FreshnessPolicy,
) -> dict[str, Any]:
    health, pause_delta, retry_delay = _provider_failure_values(
        outcome, retry_after_ms=retry_after_ms, policy=policy
    )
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
        target = int(now_ms) + pause_delta
        new_paused = max(existing_paused or 0, target)
        new_retry = max(existing_retry or 0, target, new_paused)
        final_health = "paused"
    else:
        new_paused = existing_paused
        new_retry = max(existing_retry or 0, int(now_ms) + retry_delay)
        final_health = "paused" if new_paused is not None else "degraded"
    effective = max(new_paused or 0, new_retry or 0)
    return {
        "health": final_health,
        "paused_until": new_paused,
        "retry_at": new_retry,
        "effective_retry_at": effective or None,
    }


def _preview_provider_failure(
    conn: sqlite3.Connection,
    provider: str,
    outcome: str,
    now_ms: int,
    fetch_token: int,
    retry_after_ms: int | None,
    policy: FreshnessPolicy,
) -> tuple[bool, dict[str, Any]]:
    existing = conn.execute(
        "SELECT * FROM quality_provider_state WHERE provider=?", (provider,)
    ).fetchone()
    existing_token = (
        int(existing["last_failure_token"])
        if existing is not None and existing["last_failure_token"] is not None
        else None
    )
    update_needed = (
        existing is None
        or existing_token is None
        or fetch_token > existing_token
    )
    computed = _compute_provider_failure_update(
        existing, outcome, now_ms, retry_after_ms, policy
    )
    return update_needed, computed


def _provider_details_from_row(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    paused = row["paused_until"]
    retry = row["retry_at"]
    candidates = [int(v) for v in (paused, retry) if v is not None]
    return {
        "provider": row["provider"],
        "outcome": row["last_outcome"],
        "health": row["health"],
        "paused_until": paused,
        "retry_at": retry,
        "effective_retry_at": max(candidates) if candidates else None,
        "last_failure_token": row["last_failure_token"],
        "error_class": row["last_error_class"],
    }


def _write_provider_failure_state(
    conn: sqlite3.Connection,
    provider: str,
    outcome: str,
    now_ms: int,
    revision: int,
    fetch_token: int,
    error_class: str | None,
    computed: dict[str, Any],
    existing: sqlite3.Row | None,
) -> None:
    last_success = (
        int(existing["last_success_at"])
        if existing is not None and existing["last_success_at"] is not None
        else None
    )
    conn.execute(
        """INSERT INTO quality_provider_state (
               provider, health, paused_until, retry_at, last_attempt_at,
               last_success_at, last_outcome, last_error_class,
               last_failure_token, revision, updated_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(provider) DO UPDATE SET
               health = excluded.health,
               paused_until = excluded.paused_until,
               retry_at = excluded.retry_at,
               last_attempt_at = excluded.last_attempt_at,
               last_success_at = excluded.last_success_at,
               last_outcome = excluded.last_outcome,
               last_error_class = excluded.last_error_class,
               last_failure_token = excluded.last_failure_token,
               revision = excluded.revision,
               updated_at = excluded.updated_at""",
        (
            provider,
            computed["health"],
            computed["paused_until"],
            computed["retry_at"],
            int(now_ms),
            last_success,
            outcome,
            error_class or outcome,
            int(fetch_token),
            int(revision),
            int(now_ms),
        ),
    )


def _upsert_provider_success(
    conn: sqlite3.Connection,
    provider: str,
    now_ms: int,
    revision: int,
) -> None:
    row = conn.execute(
        "SELECT * FROM quality_provider_state WHERE provider=?",
        (provider,),
    ).fetchone()
    paused_until = (
        int(row["paused_until"]) if row is not None and row["paused_until"] is not None else None
    )
    retry_at = (
        int(row["retry_at"]) if row is not None and row["retry_at"] is not None else None
    )
    if paused_until is not None and paused_until <= now_ms:
        paused_until = None
    if retry_at is not None and retry_at <= now_ms:
        retry_at = None
    if paused_until is not None:
        health = "paused"
    elif retry_at is not None:
        health = "degraded"
    else:
        health = "ok"
    last_outcome = row["last_outcome"] if row is not None else None
    last_error_class = row["last_error_class"] if row is not None else None
    last_failure_token = (
        row["last_failure_token"]
        if row is not None and row["last_failure_token"] is not None
        else None
    )
    if health == "ok":
        last_outcome = "success"
        last_error_class = None
    conn.execute(
        """INSERT INTO quality_provider_state (
               provider, health, paused_until, retry_at, last_attempt_at,
               last_success_at, last_outcome, last_error_class,
               last_failure_token, revision, updated_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(provider) DO UPDATE SET
               health = excluded.health,
               paused_until = excluded.paused_until,
               retry_at = excluded.retry_at,
               last_attempt_at = excluded.last_attempt_at,
               last_success_at = excluded.last_success_at,
               last_outcome = excluded.last_outcome,
               last_error_class = excluded.last_error_class,
               last_failure_token = excluded.last_failure_token,
               revision = excluded.revision,
               updated_at = excluded.updated_at""",
        (
            provider,
            health,
            paused_until,
            retry_at,
            int(now_ms),
            int(now_ms),
            last_outcome,
            last_error_class,
            last_failure_token,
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
    fetch_token: int | None = None,
    retry_after_ms: int | None = None,
    error_class: str | None = None,
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
) -> CommitResult:
    if provider not in KNOWN_PROVIDERS:
        raise ValueError(f"Unknown provider: {provider!r}")
    if not isinstance(outcome, str) or not outcome:
        raise ValueError("outcome must be a non-empty string")
    with _atomic(conn):
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        existing = conn.execute(
            "SELECT * FROM quality_provider_state WHERE provider=?", (provider,)
        ).fetchone()
        existing_token = (
            int(existing["last_failure_token"])
            if existing is not None and existing["last_failure_token"] is not None
            else None
        )
        if existing is not None and existing_token is not None:
            if token == existing_token:
                return CommitResult(
                    accepted=False,
                    outcome=outcome,
                    revision=int(existing["revision"]),
                    publication_token=_current_publication_token(conn),
                    duplicate=True,
                    details=_provider_details_from_row(existing),
                )
            if token < existing_token:
                return CommitResult(
                    accepted=False,
                    outcome=outcome,
                    revision=int(existing["revision"]),
                    publication_token=_current_publication_token(conn),
                    stale=True,
                    details=_provider_details_from_row(existing),
                )
        computed = _compute_provider_failure_update(
            existing, outcome, now_ms, retry_after_ms, policy
        )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=False
        )
        _write_provider_failure_state(
            conn,
            provider,
            outcome,
            now_ms,
            revision,
            token,
            error_class,
            computed,
            existing,
        )
        row = conn.execute(
            "SELECT * FROM quality_provider_state WHERE provider=?", (provider,)
        ).fetchone()
        return CommitResult(
            accepted=False,
            outcome=outcome,
            revision=revision,
            publication_token=publication_token,
            details=_provider_details_from_row(row),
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
        last_outcome=row["last_outcome"],
        last_error_class=row["last_error_class"],
        last_failure_token=row["last_failure_token"],
        revision=int(row["revision"]),
        updated_at=int(row["updated_at"]),
    )


def provider_wait_until(conn: sqlite3.Connection, provider: str) -> int | None:
    state = get_provider_state(conn, provider)
    if state is None:
        return None
    candidates = [
        int(value)
        for value in (state.paused_until, state.retry_at)
        if value is not None
    ]
    return max(candidates) if candidates else None


def record_arxiv_metadata_observation(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    version: int,
    now_ms: int,
    comments: str | None = None,
    journal_ref: str | None = None,
    doi: str | None = None,
    summary: str | None = None,
    title: str | None = None,
    returned_id: str | None = None,
    returned_version: int | None = None,
    fetch_token: int | None = None,
    source: str = ARXIV_SOURCE,
    source_version: str = "arxiv_metadata_v1",
) -> CommitResult:
    base = _validate_base_arxiv_id(arxiv_id)
    ver = _validate_version(version)
    if ver <= 0:
        return CommitResult(accepted=False, outcome="no_arxiv_version")
    if source != ARXIV_SOURCE:
        raise ValueError(f"arXiv metadata observation source must be {ARXIV_SOURCE!r}")
    cleaned_comments = _clean_optional_text(comments, field_name="comments")
    cleaned_journal = _clean_optional_text(journal_ref, field_name="journal_ref")
    cleaned_doi = _clean_optional_text(doi, field_name="doi")
    cleaned_summary = _clean_optional_text(summary, field_name="summary")
    cleaned_title = _clean_optional_text(title, field_name="title")
    if not isinstance(source_version, str) or not source_version.strip():
        raise ValueError("source_version must be a non-empty string")

    if returned_id is not None:
        parsed_returned = parse_provider_arxiv_id(returned_id)
        if parsed_returned is None:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                details={"reason": "invalid_returned_id"},
            )
        returned_base, returned_ver, has_returned_version = parsed_returned
        if returned_base != base:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                details={"reason": "returned_base_mismatch"},
            )
        if has_returned_version and returned_ver != ver:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                details={"reason": "returned_version_mismatch"},
            )
    if returned_version is not None:
        if isinstance(returned_version, bool) or not isinstance(returned_version, int):
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                details={"reason": "invalid_returned_version"},
            )
        if returned_version != ver:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                details={"reason": "returned_version_mismatch"},
            )

    declarations = parse_github_declarations_from_fields(
        cleaned_title,
        cleaned_summary,
        cleaned_comments,
        cleaned_journal,
        cleaned_doi,
    )

    with _atomic(conn):
        exists = conn.execute(
            """SELECT 1 FROM paper_versions WHERE arxiv_id=? AND version=?""",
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
        duplicate = conn.execute(
            """SELECT observation_id, revision, comments, journal_ref, doi,
                      source, source_version
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id=? AND version=? AND fetch_token=?""",
            (base, ver, token),
        ).fetchone()
        if duplicate is not None:
            same_payload = (
                duplicate["comments"] == cleaned_comments
                and duplicate["journal_ref"] == cleaned_journal
                and duplicate["doi"] == cleaned_doi
                and duplicate["source"] == ARXIV_SOURCE
                and duplicate["source_version"] == source_version
            )
            if same_payload:
                return CommitResult(
                    accepted=False,
                    outcome="duplicate",
                    observation_id=int(duplicate["observation_id"]),
                    revision=int(duplicate["revision"]),
                    publication_token=_current_publication_token(conn),
                    duplicate=True,
                )
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        if token <= _latest_arxiv_observation_token(conn, base, ver):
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
                ARXIV_SOURCE,
                source_version,
                token,
                revision,
            ),
        )
        observation_id = int(cur.lastrowid)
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
        existing_attempt = conn.execute(
            """SELECT last_fetch_token FROM quality_arxiv_metadata_attempts
               WHERE arxiv_id=? AND version=?""",
            (base, ver),
        ).fetchone()
        if existing_attempt is None or token > int(
            existing_attempt["last_fetch_token"]
        ):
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
        _upsert_provider_success(conn, ARXIV_SOURCE, now_ms, revision)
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
    retry_after_ms: int | None = None,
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
        if existing is not None and token < int(existing["last_fetch_token"]):
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        provider_update: dict[str, Any] | None = None
        provider_update_needed = False
        if outcome in TRANSIENT_PROVIDER_OUTCOMES or outcome == PROVIDER_RATE_LIMITED:
            provider_update_needed, provider_update = _preview_provider_failure(
                conn,
                ARXIV_SOURCE,
                outcome,
                now_ms,
                token,
                retry_after_ms,
                policy,
            )
            if next_retry_at is None:
                next_retry_at = provider_update["effective_retry_at"]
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
        details = None
        if provider_update is not None:
            if provider_update_needed:
                existing_provider = conn.execute(
                    "SELECT * FROM quality_provider_state WHERE provider=?",
                    (ARXIV_SOURCE,),
                ).fetchone()
                _write_provider_failure_state(
                    conn,
                    ARXIV_SOURCE,
                    outcome,
                    now_ms,
                    revision,
                    token,
                    error_class,
                    provider_update,
                    existing_provider,
                )
            provider_row = conn.execute(
                "SELECT * FROM quality_provider_state WHERE provider=?",
                (ARXIV_SOURCE,),
            ).fetchone()
            details = _provider_details_from_row(provider_row)
        return CommitResult(
            accepted=True,
            outcome=outcome,
            revision=revision,
            publication_token=publication_token,
            details=details,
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
    if provider != SEMANTIC_SCHOLAR_SOURCE:
        raise ValueError(f"Citation provider must be {SEMANTIC_SCHOLAR_SOURCE!r}")
    parsed_returned = parse_provider_arxiv_id(returned_arxiv_id)
    if parsed_returned is None:
        raise ValueError(f"Invalid returned arXiv identifier: {returned_arxiv_id!r}")
    returned_base = parsed_returned[0]
    if returned_base != base:
        raise ValueError(
            f"Returned arXiv identifier {returned_base!r} does not match {base!r}"
        )
    if isinstance(citation_count, bool) or not isinstance(citation_count, int) or citation_count < 0:
        raise ValueError(
            f"citation_count must be a non-negative integer, got {citation_count!r}"
        )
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
            """SELECT observation_id, revision, returned_arxiv_id,
                      citation_count, source_version
               FROM quality_citation_observations
               WHERE arxiv_id=? AND provider=? AND fetch_token=?""",
            (base, provider, token),
        ).fetchone()
        if duplicate is not None:
            same_payload = (
                duplicate["returned_arxiv_id"] == returned_base
                and int(duplicate["citation_count"]) == int(citation_count)
                and duplicate["source_version"] == source_version
            )
            if same_payload:
                return CommitResult(
                    accepted=False,
                    outcome="duplicate",
                    observation_id=int(duplicate["observation_id"]),
                    revision=int(duplicate["revision"]),
                    publication_token=_current_publication_token(conn),
                    duplicate=True,
                )
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        if token <= _latest_citation_observation_token(conn, base, provider):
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
        existing_attempt = conn.execute(
            """SELECT last_fetch_token FROM quality_citation_attempts
               WHERE arxiv_id=? AND provider=?""",
            (base, provider),
        ).fetchone()
        if existing_attempt is None or token > int(
            existing_attempt["last_fetch_token"]
        ):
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
    if provider != SEMANTIC_SCHOLAR_SOURCE:
        raise ValueError(f"Citation provider must be {SEMANTIC_SCHOLAR_SOURCE!r}")
    if outcome == "matched_count":
        raise ValueError(
            "Accepted citation outcomes require an accepted citation observation"
        )
    if outcome not in CITATION_ATTEMPT_OUTCOMES:
        raise ValueError(f"Unsupported citation attempt outcome: {outcome!r}")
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
        if existing is not None and token < int(existing["last_fetch_token"]):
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


def _active_declarations_for_repo(
    conn: sqlite3.Connection,
    repo_key: str,
    declaration_id: int | None = None,
) -> list[sqlite3.Row]:
    sql = """
        SELECT d.declaration_id, d.arxiv_id, d.version, d.observation_id, d.repo_key
        FROM quality_repository_declarations d
        JOIN quality_arxiv_metadata_observations o
          ON o.observation_id = d.observation_id
         AND o.arxiv_id = d.arxiv_id
         AND o.version = d.version
        JOIN paper_versions pv
          ON pv.arxiv_id = o.arxiv_id
         AND pv.version = o.version
        JOIN papers p
          ON p.arxiv_id = pv.arxiv_id
        WHERE d.repo_key = ?
          AND o.source = 'arxiv'
          AND d.observation_id = (
              SELECT o2.observation_id
              FROM quality_arxiv_metadata_observations o2
              WHERE o2.arxiv_id = d.arxiv_id AND o2.version = d.version
                AND o2.source = 'arxiv'
              ORDER BY o2.fetch_token DESC, o2.observation_id DESC
              LIMIT 1
          )
    """
    params: list[Any] = [repo_key]
    if declaration_id is not None:
        sql += " AND d.declaration_id = ?"
        params.append(int(declaration_id))
    sql += " ORDER BY d.declaration_id ASC"
    return conn.execute(sql, params).fetchall()


def _check_repository_declaration(
    conn: sqlite3.Connection,
    repo_key: str,
    declaration_id: int | None,
) -> CommitResult | None:
    rows = _active_declarations_for_repo(conn, repo_key, declaration_id)
    if rows:
        return None
    return CommitResult(
        accepted=False,
        outcome="declaration_missing",
        subject_missing=True,
        publication_token=_current_publication_token(conn),
        details={"repo_key": repo_key, "declaration_id": declaration_id},
    )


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
    declaration_id: int | None = None,
    source: str = GITHUB_SOURCE,
    source_version: str = "github_repo_v1",
) -> CommitResult:
    identity = _validate_repository_identity(repo_key)
    if source != GITHUB_SOURCE:
        raise ValueError(f"Repository observation source must be {GITHUB_SOURCE!r}")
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
    if not isinstance(source_version, str) or not source_version.strip():
        raise ValueError("source_version must be a non-empty string")

    with _atomic(conn):
        declaration_error = _check_repository_declaration(
            conn, identity.key, declaration_id
        )
        if declaration_error is not None:
            return declaration_error
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        duplicate = conn.execute(
            """SELECT observation_id, revision, canonical_url, archived,
                      stars, forks, pushed_at, source, source_version
               FROM quality_repository_observations
               WHERE repo_key=? AND fetch_token=?""",
            (identity.key, token),
        ).fetchone()
        if duplicate is not None:
            same_payload = (
                duplicate["canonical_url"] == resolved_url
                and int(duplicate["archived"]) == (1 if archived else 0)
                and duplicate["stars"] == stars
                and duplicate["forks"] == forks
                and duplicate["pushed_at"] == pushed_at
                and duplicate["source"] == GITHUB_SOURCE
                and duplicate["source_version"] == source_version
            )
            if same_payload:
                return CommitResult(
                    accepted=False,
                    outcome="duplicate",
                    observation_id=int(duplicate["observation_id"]),
                    revision=int(duplicate["revision"]),
                    publication_token=_current_publication_token(conn),
                    duplicate=True,
                )
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        if token <= _latest_repository_observation_token(conn, identity.key):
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
                GITHUB_SOURCE,
                source_version,
                token,
                revision,
            ),
        )
        observation_id = int(cur.lastrowid)
        attempt_outcome = REPOSITORY_ARCHIVED if archived else REPOSITORY_ACCESSIBLE
        existing_attempt = conn.execute(
            "SELECT * FROM quality_repository_attempts WHERE repo_key=?",
            (identity.key,),
        ).fetchone()
        if existing_attempt is None:
            conn.execute(
                """INSERT INTO quality_repository_attempts (
                       repo_key, last_outcome, last_attempt_at, next_retry_at,
                       error_class, definitive_outcome, definitive_reason,
                       definitive_attempted_at, definitive_fetch_token,
                       definitive_revision, last_fetch_token, last_revision
                   ) VALUES (?, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, NULL, ?, ?)""",
                (identity.key, attempt_outcome, int(now_ms), token, revision),
            )
        else:
            latest_update = token > int(existing_attempt["last_fetch_token"])
            existing_definitive_token = existing_attempt["definitive_fetch_token"]
            clear_definitive = (
                existing_definitive_token is not None
                and token > int(existing_definitive_token)
            )
            last_outcome = (
                attempt_outcome if latest_update else existing_attempt["last_outcome"]
            )
            last_attempt_at = (
                int(now_ms)
                if latest_update
                else existing_attempt["last_attempt_at"]
            )
            next_retry_at = None if latest_update else existing_attempt["next_retry_at"]
            error_class = None if latest_update else existing_attempt["error_class"]
            last_fetch_token = (
                token if latest_update else existing_attempt["last_fetch_token"]
            )
            last_revision = (
                revision if latest_update else existing_attempt["last_revision"]
            )
            if clear_definitive:
                definitive_outcome = None
                definitive_reason = None
                definitive_attempted_at = None
                definitive_fetch_token = None
                definitive_revision = None
            else:
                definitive_outcome = existing_attempt["definitive_outcome"]
                definitive_reason = existing_attempt["definitive_reason"]
                definitive_attempted_at = existing_attempt["definitive_attempted_at"]
                definitive_fetch_token = existing_attempt["definitive_fetch_token"]
                definitive_revision = existing_attempt["definitive_revision"]
            conn.execute(
                """UPDATE quality_repository_attempts
                   SET last_outcome=?, last_attempt_at=?, next_retry_at=?,
                       error_class=?, definitive_outcome=?, definitive_reason=?,
                       definitive_attempted_at=?, definitive_fetch_token=?,
                       definitive_revision=?, last_fetch_token=?, last_revision=?
                   WHERE repo_key=?""",
                (
                    last_outcome,
                    last_attempt_at,
                    next_retry_at,
                    error_class,
                    definitive_outcome,
                    definitive_reason,
                    definitive_attempted_at,
                    definitive_fetch_token,
                    definitive_revision,
                    last_fetch_token,
                    last_revision,
                    identity.key,
                ),
            )
        _upsert_provider_success(conn, GITHUB_SOURCE, now_ms, revision)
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
    declaration_id: int | None = None,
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
        declaration_error = _check_repository_declaration(
            conn, identity.key, declaration_id
        )
        if declaration_error is not None:
            return declaration_error
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        existing = conn.execute(
            "SELECT * FROM quality_repository_attempts WHERE repo_key=?",
            (identity.key,),
        ).fetchone()
        if existing is not None:
            if token == int(existing["last_fetch_token"]):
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
            if (
                outcome == REPOSITORY_INACCESSIBLE
                and existing["definitive_fetch_token"] is not None
                and token == int(existing["definitive_fetch_token"])
            ):
                return CommitResult(
                    accepted=False,
                    outcome=outcome,
                    revision=int(
                        existing["definitive_revision"]
                        if existing["definitive_revision"] is not None
                        else existing["last_revision"]
                    ),
                    publication_token=_current_publication_token(conn),
                    duplicate=True,
                )
        latest_obs_token = _latest_repository_observation_token(conn, identity.key)
        latest_attempt_update = (
            existing is None or token > int(existing["last_fetch_token"])
        )
        definitive_update = (
            outcome == REPOSITORY_INACCESSIBLE
            and token > latest_obs_token
            and (
                existing is None
                or existing["definitive_fetch_token"] is None
                or token > int(existing["definitive_fetch_token"])
            )
        )
        if not latest_attempt_update and not definitive_update:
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

        if existing is None:
            last_outcome = outcome
            last_attempt_at = int(now_ms)
            final_retry_at = next_retry_at
            final_error = error_class
            definitive_outcome = (
                REPOSITORY_INACCESSIBLE if definitive_update else None
            )
            definitive_reason = error_class if definitive_update else None
            definitive_attempted_at = int(now_ms) if definitive_update else None
            definitive_fetch_token = token if definitive_update else None
            definitive_revision = revision if definitive_update else None
            last_fetch_token = token
            last_revision = revision
            conn.execute(
                """INSERT INTO quality_repository_attempts (
                       repo_key, last_outcome, last_attempt_at, next_retry_at,
                       error_class, definitive_outcome, definitive_reason,
                       definitive_attempted_at, definitive_fetch_token,
                       definitive_revision, last_fetch_token, last_revision
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    identity.key,
                    last_outcome,
                    last_attempt_at,
                    final_retry_at,
                    final_error,
                    definitive_outcome,
                    definitive_reason,
                    definitive_attempted_at,
                    definitive_fetch_token,
                    definitive_revision,
                    last_fetch_token,
                    last_revision,
                ),
            )
        else:
            last_outcome = (
                outcome if latest_attempt_update else existing["last_outcome"]
            )
            last_attempt_at = (
                int(now_ms)
                if latest_attempt_update
                else existing["last_attempt_at"]
            )
            final_retry_at = (
                next_retry_at if latest_attempt_update else existing["next_retry_at"]
            )
            final_error = (
                error_class if latest_attempt_update else existing["error_class"]
            )
            last_fetch_token = (
                token if latest_attempt_update else existing["last_fetch_token"]
            )
            last_revision = (
                revision if latest_attempt_update else existing["last_revision"]
            )
            if definitive_update:
                definitive_outcome = REPOSITORY_INACCESSIBLE
                definitive_reason = error_class
                definitive_attempted_at = int(now_ms)
                definitive_fetch_token = token
                definitive_revision = revision
            else:
                definitive_outcome = existing["definitive_outcome"]
                definitive_reason = existing["definitive_reason"]
                definitive_attempted_at = existing["definitive_attempted_at"]
                definitive_fetch_token = existing["definitive_fetch_token"]
                definitive_revision = existing["definitive_revision"]
            conn.execute(
                """UPDATE quality_repository_attempts
                   SET last_outcome=?, last_attempt_at=?, next_retry_at=?,
                       error_class=?, definitive_outcome=?, definitive_reason=?,
                       definitive_attempted_at=?, definitive_fetch_token=?,
                       definitive_revision=?, last_fetch_token=?, last_revision=?
                   WHERE repo_key=?""",
                (
                    last_outcome,
                    last_attempt_at,
                    final_retry_at,
                    final_error,
                    definitive_outcome,
                    definitive_reason,
                    definitive_attempted_at,
                    definitive_fetch_token,
                    definitive_revision,
                    last_fetch_token,
                    last_revision,
                    identity.key,
                ),
            )
        return CommitResult(
            accepted=True,
            outcome=outcome,
            revision=revision,
            publication_token=publication_token,
            details={
                "latest_attempt_updated": bool(latest_attempt_update),
                "definitive_updated": bool(definitive_update),
            },
        )


def _attach_provider_details(
    conn: sqlite3.Connection, result: CommitResult, provider: str
) -> CommitResult:
    row = conn.execute(
        "SELECT * FROM quality_provider_state WHERE provider=?", (provider,)
    ).fetchone()
    return replace(result, details=_provider_details_from_row(row))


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
            fetch_token=fetch_token,
            retry_after_ms=outcome.retry_after_ms,
            error_class=outcome.reason,
            policy=policy,
        )
    if name in TRANSIENT_PROVIDER_OUTCOMES:
        with _atomic(conn):
            token = _resolve_fetch_token(conn, fetch_token, now_ms)
            update_needed, computed = _preview_provider_failure(
                conn,
                provider,
                name,
                now_ms,
                token,
                outcome.retry_after_ms,
                policy,
            )
            effective_retry_at = computed["effective_retry_at"] or (
                now_ms + policy.transient_retry_ms
            )
            result = record_citation_attempt(
                conn,
                arxiv_id=base,
                outcome=name,
                now_ms=now_ms,
                fetch_token=token,
                provider=provider,
                error_class=outcome.reason,
                next_retry_at=effective_retry_at,
                policy=policy,
            )
            if result.accepted and result.revision is not None and update_needed:
                existing = conn.execute(
                    "SELECT * FROM quality_provider_state WHERE provider=?",
                    (provider,),
                ).fetchone()
                _write_provider_failure_state(
                    conn,
                    provider,
                    name,
                    now_ms,
                    result.revision,
                    token,
                    outcome.reason,
                    computed,
                    existing,
                )
            if result.accepted:
                return _attach_provider_details(conn, result, provider)
            return result
    raise ValueError(f"Unsupported citation source outcome: {name!r}")


def commit_repository_outcome(
    conn: sqlite3.Connection,
    *,
    repo_key: str,
    outcome: SourceOutcome,
    now_ms: int,
    fetch_token: int | None = None,
    declaration_id: int | None = None,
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
            declaration_id=declaration_id,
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
            fetch_token=fetch_token,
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
        if name in TRANSIENT_PROVIDER_OUTCOMES:
            with _atomic(conn):
                declaration_error = _check_repository_declaration(
                    conn, identity.key, declaration_id
                )
                if declaration_error is not None:
                    return declaration_error
                token = _resolve_fetch_token(conn, fetch_token, now_ms)
                update_needed, computed = _preview_provider_failure(
                    conn,
                    GITHUB_SOURCE,
                    name,
                    now_ms,
                    token,
                    outcome.retry_after_ms,
                    policy,
                )
                effective_retry_at = computed["effective_retry_at"] or (
                    now_ms + policy.transient_retry_ms
                )
                result = record_repository_attempt(
                    conn,
                    repo_key=identity.key,
                    outcome=name,
                    now_ms=now_ms,
                    fetch_token=token,
                    declaration_id=declaration_id,
                    error_class=outcome.reason,
                    next_retry_at=effective_retry_at,
                    policy=policy,
                )
                if result.accepted and result.revision is not None and update_needed:
                    existing = conn.execute(
                        "SELECT * FROM quality_provider_state WHERE provider=?",
                        (GITHUB_SOURCE,),
                    ).fetchone()
                    _write_provider_failure_state(
                        conn,
                        GITHUB_SOURCE,
                        name,
                        now_ms,
                        result.revision,
                        token,
                        outcome.reason,
                        computed,
                        existing,
                    )
                if result.accepted:
                    return _attach_provider_details(conn, result, GITHUB_SOURCE)
                return result
        return record_repository_attempt(
            conn,
            repo_key=identity.key,
            outcome=name,
            now_ms=now_ms,
            fetch_token=fetch_token,
            declaration_id=declaration_id,
            error_class=outcome.reason,
            next_retry_at=None,
            policy=policy,
        )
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
        """SELECT d.*
           FROM quality_repository_declarations d
           JOIN quality_arxiv_metadata_observations o
             ON o.observation_id = d.observation_id
            AND o.arxiv_id = d.arxiv_id
            AND o.version = d.version
           WHERE o.arxiv_id=? AND o.version=? AND o.source='arxiv'
           ORDER BY d.declaration_id ASC""",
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
        definitive_outcome=row["definitive_outcome"],
        definitive_reason=row["definitive_reason"],
        definitive_attempted_at=row["definitive_attempted_at"],
        definitive_fetch_token=row["definitive_fetch_token"],
        definitive_revision=row["definitive_revision"],
    )


def _repository_attempt_public_dict(
    attempt: RepositoryAttempt | None,
) -> dict[str, Any] | None:
    if attempt is None:
        return None
    out: dict[str, Any] = {
        "outcome": attempt.last_outcome,
        "attempted_at": int(attempt.last_attempt_at),
        "error_class": attempt.error_class,
        "next_retry_at": attempt.next_retry_at,
    }
    if attempt.definitive_outcome is not None:
        out["definitive"] = {
            "outcome": attempt.definitive_outcome,
            "reason": attempt.definitive_reason,
            "attempted_at": (
                int(attempt.definitive_attempted_at)
                if attempt.definitive_attempted_at is not None
                else None
            ),
            "fetch_token": attempt.definitive_fetch_token,
            "revision": attempt.definitive_revision,
        }
    return out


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
        [
            obs
            for obs in list_arxiv_metadata_observations(conn, base, ver)
            if obs.source == ARXIV_SOURCE
        ]
        if ver > 0
        else []
    )
    arxiv_attempt = get_arxiv_metadata_attempt(conn, base, ver) if ver > 0 else None
    recorded_publication = evaluate_recorded_publication(
        arxiv_obs,
        version=ver,
        now_ms=now_ms,
        policy=policy,
        latest_attempt=arxiv_attempt,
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

    repo_history_cache: dict[str, dict[str, Any]] = {}

    def _repository_history_payload(repo_key: str) -> dict[str, Any]:
        cached = repo_history_cache.get(repo_key)
        if cached is not None:
            return cached
        observations = list_repository_observations(conn, repo_key)
        observations_payload = [
            repository_history_entry(
                obs,
                freshness_deadline(
                    obs.observed_at, policy.repository_freshness_ms
                ),
            )
            for obs in observations
        ]
        attempt = get_repository_attempt(conn, repo_key)
        payload = {
            "observations": observations_payload,
            "latest_attempt": _repository_attempt_public_dict(attempt),
        }
        repo_history_cache[repo_key] = payload
        return payload

    declaration_history = []
    for decl in all_declarations:
        payload = _repository_history_payload(decl.repo_key)
        declaration_history.append(
            {
                "repo_key": decl.repo_key,
                "declared_url": decl.declared_url,
                "declared_at": int(decl.declared_at),
                "observation_id": int(decl.observation_id),
                "active": bool(
                    latest_obs_id is not None
                    and decl.observation_id == latest_obs_id
                ),
                "observations": payload["observations"],
                "latest_attempt": payload["latest_attempt"],
            }
        )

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
    else:
        if not is_fresh(
            latest_metadata.observed_at,
            policy.arxiv_metadata_freshness_ms,
            now_ms,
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
