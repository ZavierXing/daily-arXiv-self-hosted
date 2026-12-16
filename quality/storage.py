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
    MAX_ARXIV_COMMENTS_LENGTH,
    MAX_ARXIV_DOI_LENGTH,
    MAX_ARXIV_JOURNAL_REF_LENGTH,
    MAX_ARXIV_SUMMARY_LENGTH,
    MAX_ARXIV_TITLE_LENGTH,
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
    RepositoryAssociation,
    RepositoryAttempt,
    RepositoryDeclaration,
    RepositoryObservation,
    SEMANTIC_SCHOLAR_SOURCE,
    SQLITE_MAX_INT,
    TRANSIENT_PROVIDER_OUTCOMES,
)
from quality.outcomes import (
    CanonicalRepository,
    SourceOutcome,
    canonical_repository_from_identity,
    is_valid_provider_timestamp,
    parse_github_declarations_from_fields,
    parse_provider_arxiv_id,
    sanitize_outcome_reason,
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


_METADATA_TEXT_LIMITS: dict[str, int] = {
    "title": MAX_ARXIV_TITLE_LENGTH,
    "summary": MAX_ARXIV_SUMMARY_LENGTH,
    "comments": MAX_ARXIV_COMMENTS_LENGTH,
    "journal_ref": MAX_ARXIV_JOURNAL_REF_LENGTH,
    "doi": MAX_ARXIV_DOI_LENGTH,
}


def _validate_metadata_text(
    value: Any, *, field_name: str
) -> tuple[str | None, str | None]:
    if value is None:
        return None, None
    if not isinstance(value, str):
        return None, "invalid_text_type"
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return None, "invalid_text_encoding"
    if "\x00" in value:
        return None, "invalid_text_control"
    limit = _METADATA_TEXT_LIMITS[field_name]
    if len(value) > limit:
        return None, "text_too_long"
    stripped = value.strip()
    return stripped or None, None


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


_PROVIDER_MAX_WAIT_MS = 365 * 24 * 60 * 60 * 1000


def _safe_retry_after_ms(retry_after_ms: Any) -> int | None:
    if isinstance(retry_after_ms, bool) or not isinstance(retry_after_ms, int):
        return None
    if retry_after_ms < 0 or retry_after_ms > _PROVIDER_MAX_WAIT_MS:
        return None
    return int(retry_after_ms)


def _provider_failure_values(
    outcome: str,
    *,
    retry_after_ms: int | None,
    policy: FreshnessPolicy,
) -> tuple[str, int | None, int]:
    explicit_wait = _safe_retry_after_ms(retry_after_ms)
    if outcome == PROVIDER_AUTH_FAILURE:
        delay = explicit_wait if explicit_wait is not None else policy.auth_pause_ms
        return "paused", max(0, delay), max(0, delay)
    if outcome == PROVIDER_RATE_LIMITED:
        delay = explicit_wait if explicit_wait is not None else policy.rate_limit_pause_ms
        return "paused", max(0, delay), max(0, delay)
    delay = explicit_wait if explicit_wait is not None else policy.transient_retry_ms
    return "degraded", None, max(0, delay)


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
        "failure_token_cutoff": row["failure_token_cutoff"],
        "error_class": row["last_error_class"],
    }


def _provider_token_outcome(
    conn: sqlite3.Connection, provider: str, fetch_token: int
) -> str | None:
    row = conn.execute(
        """SELECT outcome FROM quality_provider_attempts
           WHERE provider=? AND fetch_token=?""",
        (provider, int(fetch_token)),
    ).fetchone()
    return str(row["outcome"]) if row is not None else None


def _current_quality_revision(conn: sqlite3.Connection) -> int:
    row = conn.execute(
        "SELECT revision FROM quality_state WHERE id = 1"
    ).fetchone()
    return int(row["revision"]) if row is not None else 0


def _citation_token_outcomes(
    conn: sqlite3.Connection, provider: str, fetch_token: int
) -> set[str]:
    outcomes: set[str] = set()
    receipt = _provider_token_outcome(conn, provider, fetch_token)
    if receipt is not None:
        outcomes.add(receipt)
    observation = conn.execute(
        """SELECT 1 FROM quality_citation_observations
           WHERE provider=? AND fetch_token=? LIMIT 1""",
        (provider, int(fetch_token)),
    ).fetchone()
    if observation is not None:
        outcomes.add("matched_count")
    attempts = conn.execute(
        """SELECT DISTINCT last_outcome FROM quality_citation_attempts
           WHERE provider=? AND last_fetch_token=?""",
        (provider, int(fetch_token)),
    ).fetchall()
    for row in attempts:
        outcomes.add(str(row["last_outcome"]))
    return outcomes


def _consumed_citation_result(
    conn: sqlite3.Connection,
    *,
    provider: str,
    fetch_token: int,
    expected_outcome: str,
    outcome_on_consumed_same: str = "stale_ignored",
) -> CommitResult | None:
    outcomes = _citation_token_outcomes(conn, provider, fetch_token)
    if not outcomes:
        return None
    for existing in sorted(outcomes):
        if existing != expected_outcome:
            return CommitResult(
                accepted=False,
                outcome="conflicting_replay",
                publication_token=_current_publication_token(conn),
                stale=True,
                details={
                    "reason": "conflicting_result_for_token",
                    "existing_outcome": existing,
                    "conflicting_outcome": expected_outcome,
                    "fetch_token": int(fetch_token),
                },
            )
    if outcome_on_consumed_same == "duplicate":
        return CommitResult(
            accepted=False,
            outcome="duplicate",
            publication_token=_current_publication_token(conn),
            duplicate=True,
            details={
                "reason": "token_consumed",
                "existing_outcome": expected_outcome,
                "fetch_token": int(fetch_token),
            },
        )
    return CommitResult(
        accepted=False,
        outcome="stale_ignored",
        publication_token=_current_publication_token(conn),
        stale=True,
        details={
            "reason": "token_consumed",
            "existing_outcome": expected_outcome,
            "fetch_token": int(fetch_token),
        },
    )


def _consumed_citation_observation_result(
    conn: sqlite3.Connection,
    *,
    provider: str,
    fetch_token: int,
    arxiv_id: str,
    returned_arxiv_id: str,
    citation_count: int,
    source_version: str,
) -> CommitResult | None:
    outcomes = _citation_token_outcomes(conn, provider, fetch_token)
    if not outcomes:
        return None
    for existing in sorted(outcomes):
        if existing != "matched_count":
            return CommitResult(
                accepted=False,
                outcome="conflicting_replay",
                publication_token=_current_publication_token(conn),
                stale=True,
                details={
                    "reason": "conflicting_result_for_token",
                    "existing_outcome": existing,
                    "conflicting_outcome": "matched_count",
                    "fetch_token": int(fetch_token),
                },
            )
    observations = conn.execute(
        """SELECT observation_id, revision, arxiv_id, returned_arxiv_id,
                  citation_count, source_version
           FROM quality_citation_observations
           WHERE provider=? AND fetch_token=?
           ORDER BY observation_id ASC""",
        (provider, int(fetch_token)),
    ).fetchall()
    for row in observations:
        if (
            row["arxiv_id"] == arxiv_id
            and row["returned_arxiv_id"] == returned_arxiv_id
            and int(row["citation_count"]) == int(citation_count)
            and row["source_version"] == source_version
        ):
            return CommitResult(
                accepted=False,
                outcome="duplicate",
                observation_id=int(row["observation_id"]),
                revision=int(row["revision"]),
                publication_token=_current_publication_token(conn),
                duplicate=True,
            )
    return CommitResult(
        accepted=False,
        outcome="stale_ignored",
        publication_token=_current_publication_token(conn),
        stale=True,
        details={
            "reason": "token_consumed",
            "existing_outcome": "matched_count",
            "fetch_token": int(fetch_token),
        },
    )


def _insert_citation_terminal_outcome_locked(
    conn: sqlite3.Connection,
    *,
    provider: str,
    fetch_token: int,
    outcome: str,
    error_class: str | None,
    now_ms: int,
    revision: int,
) -> CommitResult | None:
    existing_outcome = _provider_token_outcome(conn, provider, fetch_token)
    if existing_outcome is not None:
        if existing_outcome != outcome:
            return CommitResult(
                accepted=False,
                outcome="conflicting_replay",
                publication_token=_current_publication_token(conn),
                stale=True,
                details={
                    "reason": "conflicting_result_for_token",
                    "existing_outcome": existing_outcome,
                    "conflicting_outcome": outcome,
                    "fetch_token": int(fetch_token),
                },
            )
        return None
    # Terminal lookup dispositions live in the provider-attempt ledger for replay
    # fencing only; their NULL wait columns never affect provider pause calculation.
    conn.execute(
        """INSERT INTO quality_provider_attempts (
               provider, fetch_token, outcome, error_class, received_at,
               pause_until, retry_at, revision
           ) VALUES (?, ?, ?, ?, ?, NULL, NULL, ?)""",
        (
            provider,
            int(fetch_token),
            outcome,
            error_class,
            int(now_ms),
            int(revision),
        ),
    )
    return None


def _record_provider_failure_locked(
    conn: sqlite3.Connection,
    *,
    provider: str,
    outcome: str,
    now_ms: int,
    fetch_token: int,
    retry_after_ms: int | None,
    error_class: str | None,
    policy: FreshnessPolicy,
) -> CommitResult:
    error_class = sanitize_outcome_reason(outcome, error_class)
    existing = conn.execute(
        "SELECT * FROM quality_provider_state WHERE provider=?", (provider,)
    ).fetchone()
    already = conn.execute(
        """SELECT outcome FROM quality_provider_attempts
           WHERE provider=? AND fetch_token=?""",
        (provider, fetch_token),
    ).fetchone()
    if already is not None:
        if already["outcome"] != outcome:
            return CommitResult(
                accepted=False,
                outcome="conflicting_replay",
                revision=int(existing["revision"]) if existing is not None else None,
                publication_token=_current_publication_token(conn),
                stale=True,
                details={
                    "reason": "conflicting_result_for_token",
                    "existing_outcome": already["outcome"],
                    "conflicting_outcome": outcome,
                    "fetch_token": int(fetch_token),
                    **_provider_details_from_row(existing),
                },
            )
        return CommitResult(
            accepted=False,
            outcome=outcome,
            revision=int(existing["revision"]) if existing is not None else None,
            publication_token=_current_publication_token(conn),
            duplicate=True,
            details=_provider_details_from_row(existing),
        )
    if (
        existing is not None
        and existing["failure_token_cutoff"] is not None
        and int(fetch_token) <= int(existing["failure_token_cutoff"])
    ):
        return CommitResult(
            accepted=False,
            outcome=outcome,
            revision=int(existing["revision"]),
            publication_token=_current_publication_token(conn),
            stale=True,
            details=_provider_details_from_row(existing),
        )

    health, pause_delta, retry_delay = _provider_failure_values(
        outcome, retry_after_ms=retry_after_ms, policy=policy
    )
    if health == "paused" and pause_delta is not None:
        attempt_pause = int(now_ms) + pause_delta
        attempt_retry = attempt_pause
    else:
        attempt_pause = None
        attempt_retry = int(now_ms) + retry_delay

    revision, publication_token = _next_state(
        conn, now_ms, advance_publication=False
    )
    conn.execute(
        """INSERT INTO quality_provider_attempts (
               provider, fetch_token, outcome, error_class, received_at,
               pause_until, retry_at, revision
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            provider,
            int(fetch_token),
            outcome,
            error_class,
            int(now_ms),
            attempt_pause,
            attempt_retry,
            revision,
        ),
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
    new_paused = max(existing_paused or 0, attempt_pause or 0) or None
    new_retry = max(existing_retry or 0, attempt_retry or 0) or None
    if new_paused is not None:
        final_health = "paused"
    elif new_retry is not None:
        final_health = "degraded"
    else:
        final_health = "ok"

    existing_last_token = (
        int(existing["last_failure_token"])
        if existing is not None and existing["last_failure_token"] is not None
        else None
    )
    if existing_last_token is None or fetch_token > existing_last_token:
        last_failure_token: int | None = int(fetch_token)
        last_outcome = outcome
        last_error_class = error_class or outcome
        last_attempt_at: int | None = int(now_ms)
    else:
        last_failure_token = existing_last_token
        last_outcome = existing["last_outcome"]
        last_error_class = existing["last_error_class"]
        last_attempt_at = existing["last_attempt_at"]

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
            final_health,
            new_paused,
            new_retry,
            last_attempt_at,
            last_success,
            last_outcome,
            last_error_class,
            last_failure_token,
            int(revision),
            int(now_ms),
        ),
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
        return _record_provider_failure_locked(
            conn,
            provider=provider,
            outcome=outcome,
            now_ms=now_ms,
            fetch_token=token,
            retry_after_ms=retry_after_ms,
            error_class=error_class,
            policy=policy,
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
        failure_token_cutoff=row["failure_token_cutoff"],
        revision=int(row["revision"]),
        updated_at=int(row["updated_at"]),
    )


def provider_wait_until(
    conn: sqlite3.Connection,
    provider: str,
    now_ms: int | None = None,
) -> int | None:
    state = get_provider_state(conn, provider)
    if state is None:
        return None
    candidates = [
        int(value)
        for value in (state.paused_until, state.retry_at)
        if value is not None and (now_ms is None or int(value) > int(now_ms))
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
    cleaned_values: dict[str, str | None] = {}
    for field_name, value in (
        ("comments", comments),
        ("journal_ref", journal_ref),
        ("doi", doi),
        ("summary", summary),
        ("title", title),
    ):
        cleaned, error = _validate_metadata_text(value, field_name=field_name)
        if error is not None:
            return CommitResult(
                accepted=False,
                outcome="invalid_input",
                publication_token=_current_publication_token(conn),
                details={"reason": error, "field": field_name},
            )
        cleaned_values[field_name] = cleaned
    cleaned_comments = cleaned_values["comments"]
    cleaned_journal = cleaned_values["journal_ref"]
    cleaned_doi = cleaned_values["doi"]
    cleaned_summary = cleaned_values["summary"]
    cleaned_title = cleaned_values["title"]
    if (
        not isinstance(source_version, str)
        or not source_version.strip()
        or len(source_version) > 128
    ):
        return CommitResult(
            accepted=False,
            outcome="invalid_input",
            publication_token=_current_publication_token(conn),
            details={"reason": "invalid_source_version"},
        )

    if returned_id is None:
        return CommitResult(
            accepted=False,
            outcome="identity_mismatch",
            details={"reason": "missing_returned_id"},
        )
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
    explicit_version: int | None = returned_ver if has_returned_version else None
    if returned_version is not None:
        if isinstance(returned_version, bool) or not isinstance(returned_version, int):
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                details={"reason": "invalid_returned_version"},
            )
        if explicit_version is not None and returned_version != explicit_version:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                details={"reason": "returned_version_mismatch"},
            )
        explicit_version = returned_version
    if explicit_version is None:
        return CommitResult(
            accepted=False,
            outcome="identity_mismatch",
            details={"reason": "unversioned_returned_id"},
        )
    if explicit_version != ver:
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
                      source, source_version, identity_provenance
               FROM quality_arxiv_metadata_observations
               WHERE arxiv_id=? AND version=? AND fetch_token=?""",
            (base, ver, token),
        ).fetchone()
        if duplicate is not None:
            existing_decl_rows = conn.execute(
                """SELECT repo_key, declared_url
                   FROM quality_repository_declarations
                   WHERE observation_id=?
                   ORDER BY repo_key ASC, declared_url ASC""",
                (int(duplicate["observation_id"]),),
            ).fetchall()
            existing_decl_set = tuple(
                (row["repo_key"], row["declared_url"]) for row in existing_decl_rows
            )
            incoming_decl_set = tuple(
                sorted(
                    (declaration.key, declaration.canonical_url)
                    for declaration in declarations
                )
            )
            same_payload = (
                duplicate["comments"] == cleaned_comments
                and duplicate["journal_ref"] == cleaned_journal
                and duplicate["doi"] == cleaned_doi
                and duplicate["source"] == ARXIV_SOURCE
                and duplicate["source_version"] == source_version
                and duplicate["identity_provenance"] == "verified_exact"
                and existing_decl_set == incoming_decl_set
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
                   source, source_version, fetch_token, revision,
                   identity_provenance
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'verified_exact')""",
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
                       declared_url, declared_at, declaration_provenance
                   ) VALUES (?, ?, ?, ?, ?, ?, 'verified_exact')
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
        active_associations = conn.execute(
            """SELECT association_id, repo_key
               FROM quality_repository_associations
               WHERE arxiv_id=? AND version=? AND ended_at IS NULL""",
            (base, ver),
        ).fetchall()
        active_by_key = {row["repo_key"]: int(row["association_id"]) for row in active_associations}
        declaration_keys = {declaration.key for declaration in declarations}
        for row in active_associations:
            if row["repo_key"] not in declaration_keys:
                conn.execute(
                    """UPDATE quality_repository_associations
                       SET ended_at=?, ended_observation_id=?, ended_revision=?
                       WHERE association_id=?""",
                    (int(now_ms), observation_id, revision, int(row["association_id"])),
                )
        new_associations: list[tuple[int, str]] = []
        for declaration in declarations:
            existing_assoc = active_by_key.get(declaration.key)
            if existing_assoc is not None:
                conn.execute(
                    """UPDATE quality_repository_associations
                       SET declared_url=?, declaration_provenance='verified_exact'
                       WHERE association_id=?""",
                    (declaration.canonical_url, existing_assoc),
                )
            else:
                cur_assoc = conn.execute(
                    """INSERT INTO quality_repository_associations (
                           arxiv_id, version, repo_key, declared_url,
                           started_at, started_observation_id, started_revision,
                           declaration_provenance
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, 'verified_exact')""",
                    (
                        base,
                        ver,
                        declaration.key,
                        declaration.canonical_url,
                        int(now_ms),
                        observation_id,
                        revision,
                    ),
                )
                new_associations.append(
                    (int(cur_assoc.lastrowid), declaration.key)
                )
        for assoc_id, repo_key in new_associations:
            _link_reused_evidence_to_association(
                conn, assoc_id, repo_key, now_ms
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
    error_class = sanitize_outcome_reason(outcome, error_class)
    with _atomic(conn):
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        details: dict[str, Any] | None = None
        provider_wait: int | None = None
        is_provider_failure = (
            outcome in TRANSIENT_PROVIDER_OUTCOMES
            or outcome == PROVIDER_RATE_LIMITED
        )
        if is_provider_failure:
            provider_res = _record_provider_failure_locked(
                conn,
                provider=ARXIV_SOURCE,
                outcome=outcome,
                now_ms=now_ms,
                fetch_token=token,
                retry_after_ms=retry_after_ms,
                error_class=error_class,
                policy=policy,
            )
            details = provider_res.details
            provider_wait = provider_wait_until(conn, ARXIV_SOURCE, now_ms=now_ms)
            if next_retry_at is None:
                next_retry_at = provider_wait
        if next_retry_at is None and outcome in TRANSIENT_PROVIDER_OUTCOMES:
            next_retry_at = now_ms + policy.transient_retry_ms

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
                details=details,
            )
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
                    details=details,
                )
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
                details=details,
            )
        if existing is not None and token < int(existing["last_fetch_token"]):
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
                details=details,
            )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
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
    if (
        isinstance(citation_count, bool)
        or not isinstance(citation_count, int)
        or citation_count < 0
        or citation_count > SQLITE_MAX_INT
    ):
        raise ValueError(
            f"citation_count must be a non-negative SQLite integer, got {citation_count!r}"
        )
    if not isinstance(source_version, str) or not source_version.strip():
        raise ValueError("source_version must be a non-empty string")

    with _atomic(conn):
        token: int | None = None
        if fetch_token is not None:
            token = _resolve_fetch_token(conn, fetch_token, now_ms)
            consumed = _consumed_citation_observation_result(
                conn,
                provider=provider,
                fetch_token=token,
                arxiv_id=base,
                returned_arxiv_id=returned_base,
                citation_count=int(citation_count),
                source_version=source_version,
            )
            if consumed is not None:
                return consumed
        exists = conn.execute(
            "SELECT 1 FROM papers WHERE arxiv_id=?", (base,)
        ).fetchone()
        if exists is None:
            if token is not None:
                terminal_error = _insert_citation_terminal_outcome_locked(
                    conn,
                    provider=provider,
                    fetch_token=token,
                    outcome="matched_count",
                    error_class=None,
                    now_ms=now_ms,
                    revision=_current_quality_revision(conn),
                )
                if terminal_error is not None:
                    return terminal_error
            return CommitResult(
                accepted=False,
                outcome="subject_missing",
                subject_missing=True,
                publication_token=_current_publication_token(conn),
            )
        if token is None:
            token = _resolve_fetch_token(conn, fetch_token, now_ms)
        existing_attempt_token = conn.execute(
            """SELECT last_outcome, last_fetch_token, last_revision
               FROM quality_citation_attempts
               WHERE arxiv_id=? AND provider=?""",
            (base, provider),
        ).fetchone()
        if (
            existing_attempt_token is not None
            and int(existing_attempt_token["last_fetch_token"]) == token
            and existing_attempt_token["last_outcome"] != "matched_count"
        ):
            return CommitResult(
                accepted=False,
                outcome="conflicting_replay",
                publication_token=_current_publication_token(conn),
                stale=True,
                details={
                    "reason": "conflicting_result_for_token",
                    "existing_outcome": existing_attempt_token["last_outcome"],
                    "conflicting_outcome": "matched_count",
                    "fetch_token": token,
                },
            )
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
            terminal_error = _insert_citation_terminal_outcome_locked(
                conn,
                provider=provider,
                fetch_token=token,
                outcome="matched_count",
                error_class=None,
                now_ms=now_ms,
                revision=_current_quality_revision(conn),
            )
            if terminal_error is not None:
                return terminal_error
            return CommitResult(
                accepted=False,
                outcome="stale_ignored",
                stale=True,
                publication_token=_current_publication_token(conn),
            )
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        terminal_error = _insert_citation_terminal_outcome_locked(
            conn,
            provider=provider,
            fetch_token=token,
            outcome="matched_count",
            error_class=None,
            now_ms=now_ms,
            revision=revision,
        )
        if terminal_error is not None:
            return terminal_error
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


def _write_citation_attempt_locked(
    conn: sqlite3.Connection,
    *,
    base: str,
    outcome: str,
    now_ms: int,
    fetch_token: int | None,
    provider: str,
    error_class: str | None,
    next_retry_at: int | None,
    no_record_until: int | None,
    policy: FreshnessPolicy,
    check_consumption: bool,
) -> CommitResult:
    error_class = sanitize_outcome_reason(outcome, error_class)
    with _atomic(conn):
        token: int | None = None
        if fetch_token is not None:
            token = _resolve_fetch_token(conn, fetch_token, now_ms)
            if check_consumption:
                consumed = _consumed_citation_result(
                    conn,
                    provider=provider,
                    fetch_token=token,
                    expected_outcome=outcome,
                )
                if consumed is not None:
                    return consumed
        exists = conn.execute(
            "SELECT 1 FROM papers WHERE arxiv_id=?", (base,)
        ).fetchone()
        if exists is None:
            if token is not None:
                terminal_error = _insert_citation_terminal_outcome_locked(
                    conn,
                    provider=provider,
                    fetch_token=token,
                    outcome=outcome,
                    error_class=error_class,
                    now_ms=now_ms,
                    revision=_current_quality_revision(conn),
                )
                if terminal_error is not None:
                    return terminal_error
            return CommitResult(
                accepted=False,
                outcome="subject_missing",
                subject_missing=True,
                publication_token=_current_publication_token(conn),
            )
        if token is None:
            token = _resolve_fetch_token(conn, fetch_token, now_ms)
        existing_observation_token = conn.execute(
            """SELECT revision FROM quality_citation_observations
               WHERE arxiv_id=? AND provider=? AND fetch_token=?""",
            (base, provider, token),
        ).fetchone()
        if existing_observation_token is not None:
            return CommitResult(
                accepted=False,
                outcome="conflicting_replay",
                publication_token=_current_publication_token(conn),
                stale=True,
                details={
                    "reason": "conflicting_result_for_token",
                    "existing_outcome": "matched_count",
                    "conflicting_outcome": outcome,
                    "fetch_token": token,
                },
            )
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
            terminal_error = _insert_citation_terminal_outcome_locked(
                conn,
                provider=provider,
                fetch_token=token,
                outcome=outcome,
                error_class=error_class,
                now_ms=now_ms,
                revision=_current_quality_revision(conn),
            )
            if terminal_error is not None:
                return terminal_error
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
        terminal_error = _insert_citation_terminal_outcome_locked(
            conn,
            provider=provider,
            fetch_token=token,
            outcome=outcome,
            error_class=error_class,
            now_ms=now_ms,
            revision=revision,
        )
        if terminal_error is not None:
            return terminal_error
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
    return _write_citation_attempt_locked(
        conn,
        base=base,
        outcome=outcome,
        now_ms=now_ms,
        fetch_token=fetch_token,
        provider=provider,
        error_class=error_class,
        next_retry_at=next_retry_at,
        no_record_until=no_record_until,
        policy=policy,
        check_consumption=True,
    )


def _validate_repository_identity(repo_key: str) -> CanonicalRepository:
    identity = canonical_repository_from_identity(repo_key)
    if identity is None:
        raise ValueError(f"Invalid canonical GitHub repository identity: {repo_key!r}")
    return identity


_VALID_ASSOCIATION_SQL = """
    a.repo_key = ?
    AND a.ended_at IS NULL
    AND a.declaration_provenance = 'verified_exact'
    AND EXISTS (
        SELECT 1
        FROM paper_versions pv
        JOIN papers p ON p.arxiv_id = pv.arxiv_id
        WHERE pv.arxiv_id = a.arxiv_id AND pv.version = a.version
    )
    AND EXISTS (
        SELECT 1
        FROM quality_arxiv_metadata_observations o
        JOIN quality_repository_declarations d
          ON d.observation_id = o.observation_id
         AND d.arxiv_id = o.arxiv_id
         AND d.version = o.version
         AND d.repo_key = a.repo_key
         AND d.declaration_provenance = 'verified_exact'
        WHERE o.arxiv_id = a.arxiv_id
          AND o.version = a.version
          AND o.source = 'arxiv'
          AND o.identity_provenance = 'verified_exact'
          AND o.observation_id = (
              SELECT o2.observation_id
              FROM quality_arxiv_metadata_observations o2
              WHERE o2.arxiv_id = a.arxiv_id
                AND o2.version = a.version
                AND o2.source = 'arxiv'
              ORDER BY o2.fetch_token DESC, o2.observation_id DESC
              LIMIT 1
          )
    )
"""


def _validate_open_association(
    conn: sqlite3.Connection,
    repo_key: str,
    association_id: int,
) -> bool:
    row = conn.execute(
        f"""SELECT 1 FROM quality_repository_associations a
            WHERE a.association_id = ? AND {_VALID_ASSOCIATION_SQL}
            LIMIT 1""",
        (int(association_id), repo_key),
    ).fetchone()
    return row is not None


def _resolve_repository_binding(
    conn: sqlite3.Connection,
    repo_key: str,
    *,
    declaration_id: int | None = None,
    association_id: int | None = None,
) -> int | None:
    if association_id is None and declaration_id is None:
        return None
    if association_id is not None:
        return (
            int(association_id)
            if _validate_open_association(conn, repo_key, int(association_id))
            else None
        )
    row = conn.execute(
        f"""SELECT a.association_id
            FROM quality_repository_declarations d
            JOIN quality_arxiv_metadata_observations o
              ON o.observation_id = d.observation_id
             AND o.arxiv_id = d.arxiv_id
             AND o.version = d.version
            JOIN quality_repository_associations a
              ON a.arxiv_id = d.arxiv_id
             AND a.version = d.version
             AND a.repo_key = d.repo_key
             AND a.started_revision <= o.revision
             AND (a.ended_revision IS NULL OR o.revision < a.ended_revision)
            WHERE d.declaration_id = ?
              AND d.repo_key = ?
              AND {_VALID_ASSOCIATION_SQL}
            ORDER BY a.association_id DESC
            LIMIT 1""",
        (int(declaration_id), repo_key, repo_key),
    ).fetchone()
    return int(row["association_id"]) if row is not None else None


def resolve_repository_declaration_binding(
    conn: sqlite3.Connection, declaration_id: int
) -> tuple[CanonicalRepository, int] | None:
    """Resolve an open verified exact-version declaration for GitHub acquisition."""
    if isinstance(declaration_id, bool) or not isinstance(declaration_id, int):
        return None
    if declaration_id <= 0:
        return None
    row = conn.execute(
        """SELECT d.repo_key, d.declared_url, d.declaration_provenance,
                  o.source, o.identity_provenance
           FROM quality_repository_declarations d
           JOIN quality_arxiv_metadata_observations o
             ON o.observation_id = d.observation_id
            AND o.arxiv_id = d.arxiv_id
            AND o.version = d.version
           WHERE d.declaration_id = ?""",
        (int(declaration_id),),
    ).fetchone()
    if row is None:
        return None
    if (
        row["declaration_provenance"] != "verified_exact"
        or row["source"] != ARXIV_SOURCE
        or row["identity_provenance"] != "verified_exact"
    ):
        return None
    identity = canonical_repository_from_identity(row["declared_url"])
    if identity is None or identity.key != row["repo_key"]:
        identity = canonical_repository_from_identity(row["repo_key"])
    if identity is None:
        return None
    association_id = _resolve_repository_binding(
        conn, identity.key, declaration_id=int(declaration_id)
    )
    if association_id is None:
        return None
    return identity, association_id


def find_open_repository_declarations(
    conn: sqlite3.Connection, repo_key: str
) -> list[tuple[CanonicalRepository, int, int]]:
    """Return one current declaration per open verified exact-version association.

    The selected declaration is the latest verified exact-version observation's
    declaration for that association, using fetch-token/observation order.
    """
    identity = canonical_repository_from_identity(repo_key)
    if identity is None:
        return []
    rows = conn.execute(
        """SELECT a.association_id, a.declared_url AS assoc_url,
                  d.declaration_id, d.declared_url AS decl_url
           FROM quality_repository_associations a
           JOIN quality_arxiv_metadata_observations o
             ON o.arxiv_id = a.arxiv_id
            AND o.version = a.version
            AND o.source = 'arxiv'
            AND o.identity_provenance = 'verified_exact'
            AND o.revision >= a.started_revision
            AND o.observation_id = (
                SELECT o2.observation_id
                FROM quality_arxiv_metadata_observations o2
                WHERE o2.arxiv_id = a.arxiv_id
                  AND o2.version = a.version
                  AND o2.source = 'arxiv'
                ORDER BY o2.fetch_token DESC, o2.observation_id DESC
                LIMIT 1
            )
           JOIN quality_repository_declarations d
             ON d.observation_id = o.observation_id
            AND d.arxiv_id = o.arxiv_id
            AND d.version = o.version
            AND d.repo_key = a.repo_key
            AND d.declaration_provenance = 'verified_exact'
           WHERE a.repo_key = ?
             AND a.ended_at IS NULL
             AND a.declaration_provenance = 'verified_exact'
             AND EXISTS (
                 SELECT 1
                 FROM paper_versions pv
                 JOIN papers p ON p.arxiv_id = pv.arxiv_id
                 WHERE pv.arxiv_id = a.arxiv_id
                   AND pv.version = a.version
             )
           ORDER BY a.association_id ASC""",
        (identity.key,),
    ).fetchall()
    bindings: list[tuple[CanonicalRepository, int, int]] = []
    for row in rows:
        declared_url = row["decl_url"] or row["assoc_url"]
        declared_identity = canonical_repository_from_identity(declared_url)
        if declared_identity is None or declared_identity.key != identity.key:
            declared_identity = identity
        assert declared_identity is not None
        bindings.append(
            (
                declared_identity,
                int(row["declaration_id"]),
                int(row["association_id"]),
            )
        )
    return bindings


def find_open_repository_declaration(
    conn: sqlite3.Connection, repo_key: str
) -> tuple[CanonicalRepository, int, int] | None:
    """Compatibility helper for a unique open verified declaration."""
    bindings = find_open_repository_declarations(conn, repo_key)
    if len(bindings) != 1:
        return None
    return bindings[0]


def _check_repository_declaration(
    conn: sqlite3.Connection,
    repo_key: str,
    declaration_id: int | None,
    association_id: int | None = None,
) -> CommitResult | None:
    resolved = _resolve_repository_binding(
        conn,
        repo_key,
        declaration_id=declaration_id,
        association_id=association_id,
    )
    if resolved is not None:
        return None
    return CommitResult(
        accepted=False,
        outcome="declaration_missing",
        subject_missing=True,
        publication_token=_current_publication_token(conn),
        details={
            "repo_key": repo_key,
            "declaration_id": declaration_id,
            "association_id": association_id,
            "reason": (
                "binding_required"
                if declaration_id is None and association_id is None
                else "binding_not_open_or_verified"
            ),
        },
    )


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


def _link_observation_to_active_associations(
    conn: sqlite3.Connection,
    repo_key: str,
    observation_id: int,
    now_ms: int,
) -> None:
    rows = conn.execute(
        """SELECT association_id FROM quality_repository_associations
           WHERE repo_key=? AND ended_at IS NULL""",
        (repo_key,),
    ).fetchall()
    for row in rows:
        conn.execute(
            """INSERT OR IGNORE INTO quality_repository_association_observations (
                   association_id, observation_id, linked_at
               ) VALUES (?, ?, ?)""",
            (int(row["association_id"]), int(observation_id), int(now_ms)),
        )


def _link_event_to_active_associations(
    conn: sqlite3.Connection,
    repo_key: str,
    event_id: int,
    now_ms: int,
) -> None:
    rows = conn.execute(
        """SELECT association_id FROM quality_repository_associations
           WHERE repo_key=? AND ended_at IS NULL""",
        (repo_key,),
    ).fetchall()
    for row in rows:
        conn.execute(
            """INSERT OR IGNORE INTO quality_repository_association_events (
                   association_id, event_id, linked_at
               ) VALUES (?, ?, ?)""",
            (int(row["association_id"]), int(event_id), int(now_ms)),
        )


def _repository_event_for_token(
    conn: sqlite3.Connection, repo_key: str, fetch_token: int
) -> sqlite3.Row | None:
    return conn.execute(
        """SELECT * FROM quality_repository_attempt_events
           WHERE repo_key=? AND fetch_token=?""",
        (repo_key, int(fetch_token)),
    ).fetchone()


def _insert_repository_attempt_event(
    conn: sqlite3.Connection,
    *,
    repo_key: str,
    outcome: str,
    error_class: str | None,
    attempted_at: int,
    next_retry_at: int | None,
    definitive_outcome: str | None,
    definitive_reason: str | None,
    definitive_attempted_at: int | None,
    definitive_fetch_token: int | None,
    definitive_revision: int | None,
    fetch_token: int,
    revision: int,
) -> int | None:
    conn.execute(
        """INSERT OR IGNORE INTO quality_repository_attempt_events (
               repo_key, outcome, error_class, attempted_at, next_retry_at,
               definitive_outcome, definitive_reason, definitive_attempted_at,
               definitive_fetch_token, definitive_revision,
               fetch_token, revision
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            repo_key,
            outcome,
            error_class,
            int(attempted_at),
            next_retry_at,
            definitive_outcome,
            definitive_reason,
            definitive_attempted_at,
            definitive_fetch_token,
            definitive_revision,
            int(fetch_token),
            int(revision),
        ),
    )
    row = conn.execute(
        """SELECT event_id FROM quality_repository_attempt_events
           WHERE repo_key=? AND fetch_token=?""",
        (repo_key, int(fetch_token)),
    ).fetchone()
    return int(row["event_id"]) if row is not None else None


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
    association_id: int | None = None,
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
            isinstance(value, bool)
            or not isinstance(value, int)
            or value < 0
            or value > SQLITE_MAX_INT
        ):
            raise ValueError(f"{name} must be a non-negative SQLite integer or None")
    if pushed_at is not None and not is_valid_provider_timestamp(pushed_at):
        raise ValueError("pushed_at must be a valid ISO-8601 timestamp or None")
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
            conn, identity.key, declaration_id, association_id
        )
        if declaration_error is not None:
            return declaration_error
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        intended_outcome = REPOSITORY_ARCHIVED if archived else REPOSITORY_ACCESSIBLE
        existing_event = _repository_event_for_token(conn, identity.key, token)
        if existing_event is not None and existing_event["outcome"] != intended_outcome:
            return CommitResult(
                accepted=False,
                outcome="conflicting_replay",
                publication_token=_current_publication_token(conn),
                stale=True,
                details={
                    "reason": "conflicting_result_for_token",
                    "existing_outcome": existing_event["outcome"],
                    "conflicting_outcome": intended_outcome,
                    "fetch_token": token,
                },
            )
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
                outcome="conflicting_replay",
                stale=True,
                publication_token=_current_publication_token(conn),
                details={
                    "reason": "conflicting_observation_payload",
                    "fetch_token": token,
                },
            )
        if existing_event is not None:
            return CommitResult(
                accepted=False,
                outcome=existing_event["outcome"],
                revision=int(existing_event["revision"]),
                publication_token=_current_publication_token(conn),
                duplicate=True,
                details={"reason": "duplicate_outcome_for_token"},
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
                   observed_at, source, source_version, fetch_token, revision,
                   fact_provenance
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'verified_exact')""",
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
        event_id = _insert_repository_attempt_event(
            conn,
            repo_key=identity.key,
            outcome=attempt_outcome,
            error_class=None,
            attempted_at=now_ms,
            next_retry_at=None,
            definitive_outcome=None,
            definitive_reason=None,
            definitive_attempted_at=None,
            definitive_fetch_token=None,
            definitive_revision=None,
            fetch_token=token,
            revision=revision,
        )
        _link_observation_to_active_associations(
            conn, identity.key, observation_id, now_ms
        )
        if event_id is not None:
            _link_event_to_active_associations(
                conn, identity.key, event_id, now_ms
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
    association_id: int | None = None,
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
    error_class = sanitize_outcome_reason(outcome, error_class)
    with _atomic(conn):
        declaration_error = _check_repository_declaration(
            conn, identity.key, declaration_id, association_id
        )
        if declaration_error is not None:
            return declaration_error
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        existing_event = _repository_event_for_token(conn, identity.key, token)
        if existing_event is not None:
            if existing_event["outcome"] != outcome:
                return CommitResult(
                    accepted=False,
                    outcome="conflicting_replay",
                    publication_token=_current_publication_token(conn),
                    stale=True,
                    details={
                        "reason": "conflicting_result_for_token",
                        "existing_outcome": existing_event["outcome"],
                        "conflicting_outcome": outcome,
                        "fetch_token": token,
                    },
                )
            return CommitResult(
                accepted=False,
                outcome=outcome,
                revision=int(existing_event["revision"]),
                publication_token=_current_publication_token(conn),
                duplicate=True,
                details={"reason": "duplicate_outcome_for_token"},
            )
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
        event_definitive_outcome = (
            REPOSITORY_INACCESSIBLE if definitive_update else None
        )
        event_id = _insert_repository_attempt_event(
            conn,
            repo_key=identity.key,
            outcome=outcome,
            error_class=error_class,
            attempted_at=now_ms,
            next_retry_at=next_retry_at,
            definitive_outcome=event_definitive_outcome,
            definitive_reason=error_class if definitive_update else None,
            definitive_attempted_at=now_ms if definitive_update else None,
            definitive_fetch_token=token if definitive_update else None,
            definitive_revision=revision if definitive_update else None,
            fetch_token=token,
            revision=revision,
        )
        if event_id is not None:
            _link_event_to_active_associations(
                conn, identity.key, event_id, now_ms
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
    details = dict(result.details or {})
    provider_details = _provider_details_from_row(row) or {}
    details.update(provider_details)
    return replace(result, details=details)


def _replay_conflict(
    conn: sqlite3.Connection,
    *,
    existing_outcomes: set[str],
    expected_outcome: str,
    fetch_token: int,
) -> CommitResult | None:
    for existing in sorted(existing_outcomes):
        if existing != expected_outcome:
            return CommitResult(
                accepted=False,
                outcome="conflicting_replay",
                publication_token=_current_publication_token(conn),
                stale=True,
                details={
                    "reason": "conflicting_result_for_token",
                    "existing_outcome": existing,
                    "conflicting_outcome": expected_outcome,
                    "fetch_token": int(fetch_token),
                },
            )
    return None


def _citation_recorded_token_outcomes(
    conn: sqlite3.Connection,
    arxiv_id: str,
    provider: str,
    fetch_token: int,
) -> set[str]:
    # Token consumption is provider-global: changing the subject or deleting the
    # original target must not make an already consumed fetch token reusable.
    return _citation_token_outcomes(conn, provider, int(fetch_token))


def _repository_recorded_token_outcomes(
    conn: sqlite3.Connection,
    repo_key: str,
    fetch_token: int,
) -> set[str]:
    outcomes: set[str] = set()
    provider_row = conn.execute(
        """SELECT outcome FROM quality_provider_attempts
           WHERE provider=? AND fetch_token=?""",
        (GITHUB_SOURCE, int(fetch_token)),
    ).fetchone()
    if provider_row is not None:
        outcomes.add(str(provider_row["outcome"]))
    event = conn.execute(
        """SELECT outcome FROM quality_repository_attempt_events
           WHERE repo_key=? AND fetch_token=?""",
        (repo_key, int(fetch_token)),
    ).fetchone()
    if event is not None:
        outcomes.add(str(event["outcome"]))
    observation = conn.execute(
        """SELECT archived FROM quality_repository_observations
           WHERE repo_key=? AND fetch_token=?""",
        (repo_key, int(fetch_token)),
    ).fetchone()
    if observation is not None:
        outcomes.add(
            REPOSITORY_ARCHIVED
            if int(observation["archived"])
            else REPOSITORY_ACCESSIBLE
        )
    return outcomes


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
    provider_wide = name in _PROVIDER_WIDE_OUTCOMES
    requested_arxiv = outcome.requested_arxiv_id
    if not provider_wide:
        if requested_arxiv is None:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                publication_token=_current_publication_token(conn),
                details={"reason": "missing_request_identity"},
            )
        if requested_arxiv != base:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                publication_token=_current_publication_token(conn),
                details={
                    "reason": "outcome_request_mismatch",
                    "outcome_requested_arxiv_id": requested_arxiv,
                },
            )
    requested_matches = requested_arxiv == base
    if name == CITATION_ACCEPTED:
        if not outcome.accepted or outcome.value is None or outcome.returned_arxiv_id is None:
            raise ValueError("Accepted citation outcome is missing its count or returned identity")
        if strict_normalize_arxiv_id(outcome.returned_arxiv_id) != base:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                publication_token=_current_publication_token(conn),
                details={
                    "reason": "returned_identity_mismatch",
                    "returned_arxiv_id": outcome.returned_arxiv_id,
                },
            )

    with _atomic(conn):
        if fetch_token is not None:
            token = _resolve_fetch_token(conn, fetch_token, now_ms)
            expected = "matched_count" if name == CITATION_ACCEPTED else name
            conflict = _replay_conflict(
                conn,
                existing_outcomes=_citation_recorded_token_outcomes(
                    conn, base, provider, token
                ),
                expected_outcome=expected,
                fetch_token=token,
            )
            if conflict is not None:
                return _attach_provider_details(conn, conflict, provider)

        if name == CITATION_ACCEPTED:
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
            token = _resolve_fetch_token(conn, fetch_token, now_ms)
            if fetch_token is not None:
                consumed = _consumed_citation_result(
                    conn,
                    provider=provider,
                    fetch_token=token,
                    expected_outcome=name,
                )
                if consumed is not None:
                    return _attach_provider_details(conn, consumed, provider)
            provider_result = _record_provider_failure_locked(
                conn,
                provider=provider,
                outcome=name,
                now_ms=now_ms,
                fetch_token=token,
                retry_after_ms=outcome.retry_after_ms,
                error_class=outcome.reason,
                policy=policy,
            )
            if not requested_matches or provider_result.stale:
                return _attach_provider_details(conn, provider_result, provider)
            effective_retry_at = provider_wait_until(
                conn, provider, now_ms=now_ms
            ) or (now_ms + policy.transient_retry_ms)
            result = _write_citation_attempt_locked(
                conn,
                base=base,
                outcome=name,
                now_ms=now_ms,
                fetch_token=token,
                provider=provider,
                error_class=outcome.reason,
                next_retry_at=effective_retry_at,
                no_record_until=None,
                policy=policy,
                check_consumption=False,
            )
            return _attach_provider_details(conn, result, provider)
    raise ValueError(f"Unsupported citation source outcome: {name!r}")


def commit_repository_outcome(
    conn: sqlite3.Connection,
    *,
    repo_key: str,
    outcome: SourceOutcome,
    now_ms: int,
    fetch_token: int | None = None,
    declaration_id: int | None = None,
    association_id: int | None = None,
    source_version: str = "github_repo_v1",
    policy: FreshnessPolicy = DEFAULT_FRESHNESS_POLICY,
) -> CommitResult:
    identity = _validate_repository_identity(repo_key)
    name = outcome.outcome
    provider_wide = name in _PROVIDER_WIDE_OUTCOMES
    requested_repo = outcome.requested_repo
    if not provider_wide:
        if requested_repo is None:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                publication_token=_current_publication_token(conn),
                details={"reason": "missing_request_identity"},
            )
        if requested_repo != identity.key:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                publication_token=_current_publication_token(conn),
                details={
                    "reason": "outcome_request_mismatch",
                    "outcome_requested_repo": requested_repo,
                },
            )
    requested_matches = requested_repo == identity.key
    if name in (REPOSITORY_ACCESSIBLE, REPOSITORY_ARCHIVED):
        if not outcome.accepted:
            raise ValueError("Repository success outcome must be accepted")
        returned_identity = (
            canonical_repository_from_identity(outcome.returned_repo)
            if isinstance(outcome.returned_repo, str)
            else None
        )
        if returned_identity is None or returned_identity.key != identity.key:
            return CommitResult(
                accepted=False,
                outcome="identity_mismatch",
                publication_token=_current_publication_token(conn),
                details={
                    "reason": "returned_identity_mismatch",
                    "returned_repo": outcome.returned_repo,
                },
            )

    with _atomic(conn):
        if fetch_token is not None:
            token = _resolve_fetch_token(conn, fetch_token, now_ms)
            conflict = _replay_conflict(
                conn,
                existing_outcomes=_repository_recorded_token_outcomes(
                    conn, identity.key, token
                ),
                expected_outcome=name,
                fetch_token=token,
            )
            if conflict is not None:
                return _attach_provider_details(conn, conflict, GITHUB_SOURCE)

        if provider_wide:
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
            if name in TRANSIENT_PROVIDER_OUTCOMES:
                token = _resolve_fetch_token(conn, fetch_token, now_ms)
                provider_result = _record_provider_failure_locked(
                    conn,
                    provider=GITHUB_SOURCE,
                    outcome=name,
                    now_ms=now_ms,
                    fetch_token=token,
                    retry_after_ms=outcome.retry_after_ms,
                    error_class=outcome.reason,
                    policy=policy,
                )
                if not requested_matches or provider_result.stale:
                    return _attach_provider_details(
                        conn, provider_result, GITHUB_SOURCE
                    )
                effective_retry_at = provider_wait_until(
                    conn, GITHUB_SOURCE, now_ms=now_ms
                ) or (now_ms + policy.transient_retry_ms)
                result = record_repository_attempt(
                    conn,
                    repo_key=identity.key,
                    outcome=name,
                    now_ms=now_ms,
                    fetch_token=token,
                    declaration_id=declaration_id,
                    association_id=association_id,
                    error_class=outcome.reason,
                    next_retry_at=effective_retry_at,
                    policy=policy,
                )
                return _attach_provider_details(conn, result, GITHUB_SOURCE)
            raise ValueError(f"Unsupported repository source outcome: {name!r}")

        declaration_error = _check_repository_declaration(
            conn, identity.key, declaration_id, association_id
        )
        if declaration_error is not None:
            return declaration_error
        if name in (REPOSITORY_ACCESSIBLE, REPOSITORY_ARCHIVED):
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
                association_id=association_id,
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
        if name in (
            REPOSITORY_INACCESSIBLE,
            REPOSITORY_IDENTITY_MISMATCH,
            REPOSITORY_REDIRECT_REJECTED,
            PROVIDER_MALFORMED,
            PROVIDER_PROTOCOL_ERROR,
        ):
            if name in TRANSIENT_PROVIDER_OUTCOMES:
                token = _resolve_fetch_token(conn, fetch_token, now_ms)
                provider_result = _record_provider_failure_locked(
                    conn,
                    provider=GITHUB_SOURCE,
                    outcome=name,
                    now_ms=now_ms,
                    fetch_token=token,
                    retry_after_ms=outcome.retry_after_ms,
                    error_class=outcome.reason,
                    policy=policy,
                )
                if provider_result.stale:
                    return _attach_provider_details(
                        conn, provider_result, GITHUB_SOURCE
                    )
                effective_retry_at = provider_wait_until(
                    conn, GITHUB_SOURCE, now_ms=now_ms
                ) or (now_ms + policy.transient_retry_ms)
                result = record_repository_attempt(
                    conn,
                    repo_key=identity.key,
                    outcome=name,
                    now_ms=now_ms,
                    fetch_token=token,
                    declaration_id=declaration_id,
                    association_id=association_id,
                    error_class=outcome.reason,
                    next_retry_at=effective_retry_at,
                    policy=policy,
                )
                return _attach_provider_details(conn, result, GITHUB_SOURCE)
            return record_repository_attempt(
                conn,
                repo_key=identity.key,
                outcome=name,
                now_ms=now_ms,
                fetch_token=fetch_token,
                declaration_id=declaration_id,
                association_id=association_id,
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
        identity_provenance=row["identity_provenance"],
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
            declaration_provenance=row["declaration_provenance"],
        )
        for row in rows
    ]


def list_repository_associations(
    conn: sqlite3.Connection, arxiv_id: str, version: int
) -> list[RepositoryAssociation]:
    rows = conn.execute(
        """SELECT *
           FROM quality_repository_associations
           WHERE arxiv_id=? AND version=?
           ORDER BY association_id ASC""",
        (arxiv_id, int(version)),
    ).fetchall()
    return [
        RepositoryAssociation(
            association_id=int(row["association_id"]),
            arxiv_id=row["arxiv_id"],
            version=int(row["version"]),
            repo_key=row["repo_key"],
            declared_url=row["declared_url"],
            started_at=int(row["started_at"]),
            started_observation_id=int(row["started_observation_id"]),
            started_revision=int(row["started_revision"]),
            ended_at=row["ended_at"],
            ended_observation_id=row["ended_observation_id"],
            ended_revision=row["ended_revision"],
            declaration_provenance=row["declaration_provenance"],
        )
        for row in rows
    ]


def _repository_event_public_dict(row: sqlite3.Row) -> dict[str, Any]:
    out: dict[str, Any] = {
        "outcome": row["outcome"],
        "attempted_at": int(row["attempted_at"]),
        "error_class": row["error_class"],
        "next_retry_at": row["next_retry_at"],
        "fetch_token": int(row["fetch_token"]),
        "revision": int(row["revision"]),
    }
    if row["definitive_outcome"] is not None:
        out["definitive"] = {
            "outcome": row["definitive_outcome"],
            "reason": row["definitive_reason"],
            "attempted_at": (
                int(row["definitive_attempted_at"])
                if row["definitive_attempted_at"] is not None
                else None
            ),
            "fetch_token": row["definitive_fetch_token"],
            "revision": row["definitive_revision"],
        }
    return out


def list_repository_attempt_events(
    conn: sqlite3.Connection, repo_key: str
) -> list[tuple[int, dict[str, Any]]]:
    rows = conn.execute(
        """SELECT * FROM quality_repository_attempt_events
           WHERE repo_key=?
           ORDER BY revision ASC, event_id ASC""",
        (repo_key,),
    ).fetchall()
    return [(int(row["revision"]), _repository_event_public_dict(row)) for row in rows]


def _association_linked_observations(
    conn: sqlite3.Connection, association_id: int
) -> list[RepositoryObservation]:
    rows = conn.execute(
        """SELECT o.*
           FROM quality_repository_association_observations ao
           JOIN quality_repository_observations o
             ON o.observation_id = ao.observation_id
           WHERE ao.association_id=?
           ORDER BY o.fetch_token DESC, o.observation_id DESC""",
        (int(association_id),),
    ).fetchall()
    return [_row_to_repository_observation(row) for row in rows]


def _association_linked_events(
    conn: sqlite3.Connection, association_id: int
) -> list[dict[str, Any]]:
    rows = conn.execute(
        """SELECT e.*
           FROM quality_repository_association_events ae
           JOIN quality_repository_attempt_events e
             ON e.event_id = ae.event_id
           WHERE ae.association_id=?
           ORDER BY e.revision ASC, e.event_id ASC""",
        (int(association_id),),
    ).fetchall()
    return [_repository_event_public_dict(row) for row in rows]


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
        fact_provenance=row["fact_provenance"],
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
    latest_verified = (
        latest_metadata is not None
        and latest_metadata.identity_provenance == "verified_exact"
    )
    latest_declarations = [
        decl for decl in all_declarations if decl.observation_id == latest_obs_id
    ]
    current_declarations = (
        [
            decl
            for decl in latest_declarations
            if decl.declaration_provenance == "verified_exact"
        ]
        if latest_verified
        else []
    )

    repositories: list[dict[str, Any]] = []
    for declaration in current_declarations:
        shared_observations = list_repository_observations(
            conn, declaration.repo_key
        )
        association_row = conn.execute(
            """SELECT association_id
               FROM quality_repository_associations
               WHERE arxiv_id=? AND version=? AND repo_key=?
                 AND ended_at IS NULL
                 AND declaration_provenance='verified_exact'
               ORDER BY association_id DESC
               LIMIT 1""",
            (base, ver, declaration.repo_key),
        ).fetchone()
        if association_row is not None:
            history_observations = _association_linked_observations(
                conn, int(association_row["association_id"])
            )
        else:
            history_observations = shared_observations
        repo_attempt = get_repository_attempt(conn, declaration.repo_key)
        repo_entry = evaluate_repository(
            declaration,
            metadata_observed_at=metadata_observed_at,
            observations=shared_observations,
            latest_attempt=repo_attempt,
            now_ms=now_ms,
            policy=policy,
            history_observations=history_observations,
        )
        repositories.append(repo_entry)

    associations = (
        list_repository_associations(conn, base, ver) if ver > 0 else []
    )
    declaration_history = []
    for association in associations:
        linked_observations = _association_linked_observations(
            conn, association.association_id
        )
        observations_payload = [
            repository_history_entry(
                obs,
                freshness_deadline(
                    obs.observed_at, policy.repository_freshness_ms
                ),
            )
            for obs in linked_observations
        ]
        outcomes_payload = _association_linked_events(
            conn, association.association_id
        )
        latest_attempt = (
            max(
                outcomes_payload,
                key=lambda event: (
                    int(event.get("fetch_token") or 0),
                    int(event.get("revision") or 0),
                ),
            )
            if outcomes_payload
            else None
        )
        definitive_candidates = [
            event["definitive"]
            for event in outcomes_payload
            if isinstance(event.get("definitive"), dict)
        ]
        latest_definitive = (
            max(
                definitive_candidates,
                key=lambda item: (
                    int(item.get("fetch_token") or 0),
                    int(item.get("revision") or 0),
                ),
            )
            if definitive_candidates
            else None
        )
        success_tokens = [
            int(event.get("fetch_token") or 0)
            for event in outcomes_payload
            if event.get("outcome") in ("accessible", "archived")
        ]
        success_tokens.extend(int(obs.fetch_token) for obs in linked_observations)
        latest_success_token = max(success_tokens, default=-1)
        definitive_state = (
            latest_definitive
            if latest_definitive is not None
            and int(latest_definitive.get("fetch_token") or 0) > latest_success_token
            else None
        )
        declaration_history.append(
            {
                "association_id": association.association_id,
                "repo_key": association.repo_key,
                "declared_url": association.declared_url,
                "declared_at": association.started_at,
                "started_at": association.started_at,
                "ended_at": association.ended_at,
                "started_revision": association.started_revision,
                "ended_revision": association.ended_revision,
                "observation_id": association.started_observation_id,
                "declaration_provenance": association.declaration_provenance,
                "active": association.ended_at is None,
                "observations": observations_payload,
                "outcomes": outcomes_payload,
                "latest_attempt": latest_attempt,
                "definitive": definitive_state,
                "definitive_history": definitive_candidates,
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
    elif latest_metadata.identity_provenance != "verified_exact":
        repo_status["unavailable_reason"] = "unverified_version_provenance"
    elif latest_declarations and not current_declarations:
        repo_status["unavailable_reason"] = "unverified_declaration_provenance"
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
        events_deleted = int(
            conn.execute(
                """DELETE FROM quality_repository_attempt_events
                   WHERE repo_key NOT IN (
                       SELECT DISTINCT repo_key FROM quality_repository_declarations
                   )"""
            ).rowcount
            or 0
        )
    return {
        "observations_deleted": obs_deleted,
        "attempts_deleted": attempts_deleted,
        "attempt_events_deleted": events_deleted,
    }
