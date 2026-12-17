"""Provider, arXiv metadata, and citation evidence persistence helpers."""

from __future__ import annotations

import sqlite3
from dataclasses import replace
from typing import Any

from quality.arxiv_metadata import (
    ArxivMetadataPreparationError,
    PreparedArxivObservation,
    _METADATA_TEXT_LIMITS,
    _validate_metadata_text,
    prepare_arxiv_metadata_observation,
    verify_prepared_observation,
)
from quality.eligibility import (
    DEFAULT_FRESHNESS_POLICY,
    FreshnessPolicy,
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
    SEMANTIC_SCHOLAR_SOURCE,
    SQLITE_MAX_INT,
    TRANSIENT_PROVIDER_OUTCOMES,
)
from quality.outcomes import (
    SourceOutcome,
    parse_github_declarations_from_fields,
    parse_provider_arxiv_id,
    sanitize_outcome_reason,
    strict_normalize_arxiv_id,
)
from quality.publication_state import (
    record_evidence_dirty,
    remember_effective_policy,
    remove_freshness_event,
    resolve_effective_policy,
    upsert_freshness_event,
)
from quality.storage_core import (
    CITATION_ATTEMPT_NON_ACCEPTED,
    _PROVIDER_WIDE_OUTCOMES,
    _atomic,
    _current_publication_token,
    _latest_arxiv_observation_token,
    _latest_citation_observation_token,
    _link_reused_evidence_to_association,
    _next_state,
    _resolve_fetch_token,
    _validate_base_arxiv_id,
    _validate_version,
)

_PROVIDER_MAX_WAIT_MS = 365 * 24 * 60 * 60 * 1000


def _safe_retry_after_ms(retry_after_ms: Any) -> int | None:
    if isinstance(retry_after_ms, bool) or not isinstance(retry_after_ms, int):
        return None
    if retry_after_ms <= 0 or retry_after_ms > _PROVIDER_MAX_WAIT_MS:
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
    policy: FreshnessPolicy | None = None,
) -> CommitResult:
    if provider not in KNOWN_PROVIDERS:
        raise ValueError(f"Unknown provider: {provider!r}")
    if not isinstance(outcome, str) or not outcome:
        raise ValueError("outcome must be a non-empty string")
    with _atomic(conn):
        effective_policy, _ = resolve_effective_policy(
            conn, policy, persist=False
        )
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        result = _record_provider_failure_locked(
            conn,
            provider=provider,
            outcome=outcome,
            now_ms=now_ms,
            fetch_token=token,
            retry_after_ms=retry_after_ms,
            error_class=error_class,
            policy=effective_policy,
        )
        if not result.stale and not result.duplicate:
            remember_effective_policy(conn, effective_policy)
        return result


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


def _normalize_declaration_input(raw_declarations: Any) -> tuple[tuple[str, str], ...]:
    declarations: list[tuple[str, str]] = []
    try:
        iterator = tuple(raw_declarations)
    except TypeError as exc:
        raise ValueError("preparsed declarations must be iterable") from exc
    for declaration in iterator:
        if isinstance(declaration, (tuple, list)) and len(declaration) == 2:
            declarations.append((str(declaration[0]), str(declaration[1])))
        elif isinstance(declaration, dict):
            declarations.append(
                (str(declaration["key"]), str(declaration["canonical_url"]))
            )
        else:
            declarations.append(
                (str(declaration.key), str(declaration.canonical_url))
            )
    return tuple(sorted(declarations))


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
    policy: FreshnessPolicy | None = None,
    preparsed_declarations: Any = None,
) -> CommitResult:
    base = _validate_base_arxiv_id(arxiv_id)
    ver = _validate_version(version)
    if ver <= 0:
        return CommitResult(accepted=False, outcome="no_arxiv_version")
    if source != ARXIV_SOURCE:
        raise ValueError(f"arXiv metadata observation source must be {ARXIV_SOURCE!r}")
    try:
        prepared = prepare_arxiv_metadata_observation(
            arxiv_id=base,
            version=ver,
            comments=comments,
            journal_ref=journal_ref,
            doi=doi,
            summary=summary,
            title=title,
            returned_id=returned_id,
            returned_version=returned_version,
            source_version=source_version,
        )
    except ArxivMetadataPreparationError as exc:
        details: dict[str, Any] = {"reason": exc.reason}
        if exc.field is not None:
            details["field"] = exc.field
        return CommitResult(
            accepted=False,
            outcome=exc.outcome,
            publication_token=_current_publication_token(conn),
            details=details,
        )
    if preparsed_declarations is not None:
        supplied = _normalize_declaration_input(preparsed_declarations)
        if supplied != prepared.declarations:
            return CommitResult(
                accepted=False,
                outcome="invalid_input",
                publication_token=_current_publication_token(conn),
                details={"reason": "declaration_mismatch"},
            )
    return persist_prepared_arxiv_metadata_observation(
        conn,
        prepared,
        now_ms=now_ms,
        fetch_token=fetch_token,
        policy=policy,
    )


def persist_prepared_arxiv_metadata_observation(
    conn: sqlite3.Connection,
    prepared: PreparedArxivObservation,
    *,
    now_ms: int,
    fetch_token: int | None = None,
    policy: FreshnessPolicy | None = None,
) -> CommitResult:
    """Persist one already-validated exact-version metadata preparation."""
    if not isinstance(prepared, PreparedArxivObservation):
        raise ValueError("prepared metadata observation is required")
    try:
        prepared = verify_prepared_observation(prepared)
    except ArxivMetadataPreparationError as exc:
        raise ValueError("invalid prepared metadata observation") from exc
    base = prepared.arxiv_id
    ver = prepared.version
    cleaned_comments = prepared.comments
    cleaned_journal = prepared.journal_ref
    cleaned_doi = prepared.doi
    source_version = prepared.source_version
    declarations = list(prepared.declarations)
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
            incoming_decl_set = tuple(sorted(declarations))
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
        effective_policy, _ = resolve_effective_policy(conn, policy, persist=False)
        remember_effective_policy(conn, effective_policy)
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
        for repo_key, canonical_url in declarations:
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
                    repo_key,
                    canonical_url,
                    int(now_ms),
                ),
            )
        active_associations = conn.execute(
            """SELECT association_id, repo_key
               FROM quality_repository_associations
               WHERE arxiv_id=? AND version=? AND ended_at IS NULL""",
            (base, ver),
        ).fetchall()
        active_by_key = {
            row["repo_key"]: int(row["association_id"])
            for row in active_associations
        }
        declaration_keys = {repo_key for repo_key, _url in declarations}
        for row in active_associations:
            if row["repo_key"] not in declaration_keys:
                conn.execute(
                    """UPDATE quality_repository_associations
                       SET ended_at=?, ended_observation_id=?, ended_revision=?
                       WHERE association_id=?""",
                    (
                        int(now_ms),
                        observation_id,
                        revision,
                        int(row["association_id"]),
                    ),
                )
        new_associations: list[tuple[int, str]] = []
        for repo_key, canonical_url in declarations:
            existing_assoc = active_by_key.get(repo_key)
            if existing_assoc is not None:
                conn.execute(
                    """UPDATE quality_repository_associations
                       SET declared_url=?, declaration_provenance='verified_exact'
                       WHERE association_id=?""",
                    (canonical_url, existing_assoc),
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
                        repo_key,
                        canonical_url,
                        int(now_ms),
                        observation_id,
                        revision,
                    ),
                )
                new_associations.append((int(cur_assoc.lastrowid), repo_key))
        for assoc_id, repo_key in new_associations:
            _link_reused_evidence_to_association(conn, assoc_id, repo_key, now_ms)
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
        record_evidence_dirty(
            conn,
            source="arxiv_metadata",
            arxiv_id=base,
            version=ver,
            now_ms=now_ms,
        )
        due_at_ms = int(now_ms) + effective_policy.arxiv_metadata_freshness_ms
        upsert_freshness_event(
            conn,
            source="arxiv_metadata",
            arxiv_id=base,
            version=ver,
            revision=revision,
            due_at_ms=due_at_ms,
        )
        has_repositories = bool(declarations) or (
            conn.execute(
                """SELECT 1 FROM quality_repository_associations
                   WHERE arxiv_id=? AND version=? AND ended_at IS NULL
                   LIMIT 1""",
                (base, ver),
            ).fetchone()
            is not None
        )
        if has_repositories:
            upsert_freshness_event(
                conn,
                source="declaration",
                arxiv_id=base,
                version=ver,
                revision=revision,
                due_at_ms=due_at_ms,
            )
        else:
            remove_freshness_event(
                conn,
                source="declaration",
                arxiv_id=base,
                version=ver,
            )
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
    policy: FreshnessPolicy | None = None,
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
        effective_policy, _ = resolve_effective_policy(
            conn, policy, persist=False
        )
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
                policy=effective_policy,
            )
            details = provider_res.details
            provider_wait = provider_wait_until(conn, ARXIV_SOURCE, now_ms=now_ms)
            if next_retry_at is None:
                next_retry_at = provider_wait
        if next_retry_at is None and outcome in TRANSIENT_PROVIDER_OUTCOMES:
            next_retry_at = now_ms + effective_policy.transient_retry_ms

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
        remember_effective_policy(conn, effective_policy)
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
        record_evidence_dirty(
            conn,
            source="arxiv_attempt",
            arxiv_id=base,
            version=ver,
            now_ms=now_ms,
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
    policy: FreshnessPolicy | None = None,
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
        effective_policy, _ = resolve_effective_policy(conn, policy, persist=False)
        remember_effective_policy(conn, effective_policy)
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
        record_evidence_dirty(
            conn,
            source="citation",
            arxiv_id=base,
            now_ms=now_ms,
        )
        upsert_freshness_event(
            conn,
            source="citation",
            arxiv_id=base,
            provider=provider,
            revision=revision,
            due_at_ms=int(now_ms) + effective_policy.citation_freshness_ms,
        )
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
    policy: FreshnessPolicy | None,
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
        effective_policy, _ = resolve_effective_policy(conn, policy, persist=False)
        remember_effective_policy(conn, effective_policy)
        revision, publication_token = _next_state(
            conn, now_ms, advance_publication=True
        )
        if next_retry_at is None and outcome in TRANSIENT_PROVIDER_OUTCOMES:
            next_retry_at = now_ms + effective_policy.transient_retry_ms
        if outcome == CITATION_NOT_INDEXED and no_record_until is None:
            no_record_until = now_ms + effective_policy.not_indexed_ttl_ms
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
        record_evidence_dirty(
            conn,
            source="citation",
            arxiv_id=base,
            now_ms=now_ms,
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
    policy: FreshnessPolicy | None = None,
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

def record_citation_provider_attempt(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    outcome: str,
    now_ms: int,
    fetch_token: int | None = None,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
    error_class: str | None = None,
    next_retry_at: int | None = None,
    retry_after_ms: int | None = None,
    policy: FreshnessPolicy | None = None,
) -> CommitResult:
    base = _validate_base_arxiv_id(arxiv_id)
    if provider != SEMANTIC_SCHOLAR_SOURCE:
        raise ValueError(f"Citation provider must be {SEMANTIC_SCHOLAR_SOURCE!r}")
    if outcome not in TRANSIENT_PROVIDER_OUTCOMES:
        raise ValueError(
            f"Unsupported citation provider attempt outcome: {outcome!r}"
        )
    error_class = sanitize_outcome_reason(outcome, error_class)
    with _atomic(conn):
        effective_policy, _ = resolve_effective_policy(
            conn, policy, persist=False
        )
        token = _resolve_fetch_token(conn, fetch_token, now_ms)
        if fetch_token is not None:
            consumed = _consumed_citation_result(
                conn,
                provider=provider,
                fetch_token=token,
                expected_outcome=outcome,
            )
            if consumed is not None:
                return _attach_provider_details(conn, consumed, provider)
        provider_result = _record_provider_failure_locked(
            conn,
            provider=provider,
            outcome=outcome,
            now_ms=now_ms,
            fetch_token=token,
            retry_after_ms=retry_after_ms,
            error_class=error_class,
            policy=effective_policy,
        )
        if provider_result.stale or provider_result.duplicate:
            return provider_result
        effective_next_retry = (
            next_retry_at
            if next_retry_at is not None
            else (
                provider_wait_until(conn, provider, now_ms=now_ms)
                or (now_ms + effective_policy.transient_retry_ms)
            )
        )
        result = _write_citation_attempt_locked(
            conn,
            base=base,
            outcome=outcome,
            now_ms=now_ms,
            fetch_token=token,
            provider=provider,
            error_class=error_class,
            next_retry_at=effective_next_retry,
            no_record_until=None,
            policy=effective_policy,
            check_consumption=False,
        )
        return _attach_provider_details(conn, result, provider)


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

def commit_citation_outcome(
    conn: sqlite3.Connection,
    *,
    arxiv_id: str,
    outcome: SourceOutcome,
    now_ms: int,
    fetch_token: int | None = None,
    provider: str = SEMANTIC_SCHOLAR_SOURCE,
    source_version: str = "semantic_scholar_graph_v1",
    policy: FreshnessPolicy | None = None,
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
        effective_policy, _ = resolve_effective_policy(
            conn, policy, persist=False
        )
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
                policy=effective_policy,
            )
        if name in CITATION_ATTEMPT_NON_ACCEPTED:
            next_retry_at = None
            no_record_until = None
            if name == CITATION_NOT_INDEXED:
                no_record_until = now_ms + effective_policy.not_indexed_ttl_ms
                next_retry_at = no_record_until
            else:
                next_retry_at = now_ms + effective_policy.transient_retry_ms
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
                policy=effective_policy,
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
                policy=effective_policy,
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
                policy=effective_policy,
            )
            if not requested_matches or provider_result.stale:
                return _attach_provider_details(conn, provider_result, provider)
            effective_retry_at = provider_wait_until(
                conn, provider, now_ms=now_ms
            ) or (now_ms + effective_policy.transient_retry_ms)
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
                policy=effective_policy,
                check_consumption=False,
            )
            return _attach_provider_details(conn, result, provider)
    raise ValueError(f"Unsupported citation source outcome: {name!r}")
